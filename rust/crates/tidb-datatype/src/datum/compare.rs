// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Cross-kind datum ordering.
//!
//! Mirrors the `Datum.Compare` family of `pkg/types/datum.go`: the public
//! entry point plus the per-right-hand-kind helpers (`compareInt64`,
//! `compareFloat64`, `compareString`, `compareMysqlDecimal`,
//! `compareMysqlDuration`, `compareMysqlEnum`, `compareBinaryLiteral`,
//! `compareMysqlSet`, `compareMysqlJSON`, `compareMysqlTime`,
//! `compareVectorFloat32`) and the NULL/range-sentinel rank they share.

use crate::CollationCollator;
use std::cmp::Ordering;
use std::sync::LazyLock;

use super::{decimal_from_bytes, Datum, DatumValueError};
use crate::{
    compare_binary_json, parse_datetime, parse_duration, parse_mysql_duration, str_to_float, BinaryJSON, BinaryLiteral,
    Collation, ConversionContext, CoreTime, Decimal, MySqlDuration, SessionTimeZone, Time,
    TimeType, VectorFloat32,
};

// Go's default type context shares time.UTC across comparisons.
static DEFAULT_COMPARISON_ZONE: LazyLock<SessionTimeZone> = LazyLock::new(SessionTimeZone::utc);

impl Datum {
    /// Compares the source-defined NULL/range-sentinel part of `Datum.Compare`.
    ///
    /// Go TiDB orders these four classes as
    /// `NULL < MinNotNull < ordinary scalar < MaxValue`. If both operands are
    /// ordinary scalars, this returns `None`: their comparison needs the
    /// caller's statement context and collator and must not be guessed by the
    /// dependency-leaf representation crate.
    pub fn compare_sentinel_order(&self, other: &Self) -> Option<Ordering> {
        match (sentinel_rank(self), sentinel_rank(other)) {
            (Some(left), Some(right)) => Some(left.cmp(&right)),
            (Some(SentinelRank::MaxValue), None) => Some(Ordering::Greater),
            (Some(_), None) => Some(Ordering::Less),
            (None, Some(SentinelRank::MaxValue)) => Some(Ordering::Less),
            (None, Some(_)) => Some(Ordering::Greater),
            (None, None) => None,
        }
    }

    /// Source `Datum.Compare` with an explicit collator.
    ///
    /// This follows Go's right-hand-kind dispatch. That detail matters for
    /// mixed numeric, string, temporal, enum/set, binary-literal, and JSON
    /// comparisons because the right operand selects the conversion domain.
    pub fn compare(&self, other: &Self, comparer: Collation) -> Result<Ordering, DatumValueError> {
        self.compare_in(other, comparer, true, false, &DEFAULT_COMPARISON_ZONE)
    }

    /// Source `Datum.Compare` with statement conversion flags and location.
    ///
    /// Go's comparison API receives a `types.Context`; temporal string
    /// operands therefore obey the statement's zero/invalid-date flags and
    /// timezone. The legacy [`Self::compare`] wrapper remains UTC and
    /// permissive for callers that intentionally use the context-free value
    /// API. This method returns the source's ordering/error pair so callers
    /// can apply their own statement warning policy.
    pub fn compare_with_context(
        &self,
        other: &Self,
        comparer: Collation,
        context: &ConversionContext<'_>,
        timezone: &SessionTimeZone,
    ) -> (Ordering, Option<DatumValueError>) {
        let flags = context.flags();
        match self.compare_in(
            other,
            comparer,
            flags.ignore_zero_in_date_err(),
            flags.ignore_invalid_date_err(),
            timezone,
        ) {
            Ok(ordering) => (
                ordering,
                string_comparison_event(self, other).map(DatumValueError::Comparison),
            ),
            Err(error) => match temporal_zero_ordering(self, other) {
                Some(ordering) => (ordering, Some(error)),
                None => (Ordering::Equal, Some(error)),
            },
        }
    }

    fn compare_in(
        &self,
        other: &Self,
        comparer: Collation,
        allow_zero_in_date: bool,
        allow_invalid_date: bool,
        timezone: &SessionTimeZone,
    ) -> Result<Ordering, DatumValueError> {
        if matches!(self, Self::Json(_)) && !matches!(other, Self::Json(_)) {
            return other
                .compare_in(
                    self,
                    comparer,
                    allow_zero_in_date,
                    allow_invalid_date,
                    timezone,
                )
                .map(Ordering::reverse);
        }
        if let Self::Json(value) = other {
            return self.compare_json(value);
        }
        if let Some(ordering) = self.compare_sentinel_order(other) {
            return Ok(ordering);
        }
        match other {
            Self::Int(value) => self.compare_i64(*value),
            Self::UInt(value) => self.compare_u64(*value),
            Self::Real(value) | Self::Float32(value) => self.compare_f64(*value),
            Self::String(value) => self.compare_string(
                value.bytes(),
                comparer,
                allow_zero_in_date,
                allow_invalid_date,
                timezone,
            ),
            Self::Bytes(value) => self.compare_string(
                value,
                comparer,
                allow_zero_in_date,
                allow_invalid_date,
                timezone,
            ),
            Self::Decimal(value) => self.compare_decimal(value),
            Self::Duration(value) => self.compare_duration(*value, allow_zero_in_date, allow_invalid_date, timezone),
            Self::Enum(value, _) => {
                self.compare_named_number(value.name_bytes(), value.to_number(), comparer)
            }
            Self::BinaryLiteral(value) | Self::Bit(value) => {
                self.compare_binary_literal(value, comparer)
            }
            Self::Set(value, _) => {
                self.compare_named_number(value.name_bytes(), value.to_number(), comparer)
            }
            Self::Json(_) => unreachable!("JSON comparison returned above"),
            Self::Time(value) => {
                self.compare_time(*value, allow_zero_in_date, allow_invalid_date, timezone)
            }
            Self::VectorFloat32(value) => self.compare_vector(value),
            Self::Raw(_) => Ok(Ordering::Equal),
            Self::Null | Self::MinNotNull | Self::MaxValue => {
                unreachable!("sentinel comparison returned above")
            }
        }
    }

    /// Source `Datum.Compare`'s paired return value: an ordering is retained
    /// even when parsing the string operand reports an error. Go's temporal,
    /// duration, and decimal comparison helpers all compare against the
    /// zero-value receiver produced beside the error; strict Rust callers can
    /// continue using [`Self::compare`], while warning-policy callers consume
    /// this method and decide how to publish the error.
    pub fn compare_with_error(
        &self,
        other: &Self,
        comparer: Collation,
    ) -> (Ordering, Option<DatumValueError>) {
        match self.compare_in(other, comparer, true, false, &DEFAULT_COMPARISON_ZONE) {
            Ok(ordering) => (
                ordering,
                string_comparison_event(self, other).map(DatumValueError::Comparison),
            ),
            Err(error) => match temporal_zero_ordering(self, other) {
                Some(ordering) => (ordering, Some(error)),
                None => (Ordering::Equal, Some(error)),
            },
        }
    }

    fn compare_i64(&self, value: i64) -> Result<Ordering, DatumValueError> {
        match self {
            Self::Int(left) => Ok(left.cmp(&value)),
            Self::UInt(left) => Ok(if value < 0 {
                Ordering::Greater
            } else {
                left.cmp(&(value as u64))
            }),
            _ => self.compare_f64(value as f64),
        }
    }

    fn compare_u64(&self, value: u64) -> Result<Ordering, DatumValueError> {
        match self {
            Self::Int(left) => Ok(if *left < 0 {
                Ordering::Less
            } else {
                (*left as u64).cmp(&value)
            }),
            Self::UInt(left) => Ok(left.cmp(&value)),
            _ => self.compare_f64(value as f64),
        }
    }

    fn compare_f64(&self, value: f64) -> Result<Ordering, DatumValueError> {
        let left = match self {
            Self::Int(left) => *left as f64,
            Self::UInt(left) => *left as f64,
            Self::Real(left) | Self::Float32(left) => *left,
            Self::String(left) => numeric_bytes_to_float(left.bytes())?,
            Self::Bytes(left) => numeric_bytes_to_float(left)?,
            Self::Decimal(left) => left.to_f64(),
            Self::Duration(left) => left.nanoseconds() as f64 / 1_000_000_000.0,
            Self::Enum(left, _) => left.to_number(),
            Self::BinaryLiteral(left) | Self::Bit(left) => left.to_int().value() as f64,
            Self::Set(left, _) => left.to_number(),
            Self::Time(left) => left.to_number().to_f64(),
            _ => return Ok(Ordering::Less),
        };
        Ok(float_order(left, value))
    }

    fn compare_string(
        &self,
        value: &[u8],
        comparer: Collation,
        allow_zero_in_date: bool,
        allow_invalid_date: bool,
        timezone: &SessionTimeZone,
    ) -> Result<Ordering, DatumValueError> {
        match self {
            Self::String(left) => Ok(comparer.compare(left.bytes(), value)),
            Self::Bytes(left) => Ok(comparer.compare(left, value)),
            Self::Decimal(left) => Ok(left.cmp(&decimal_from_bytes(value)?.value)),
            Self::Time(left) => {
                compare_time_bytes(value, *left, allow_zero_in_date, allow_invalid_date, timezone)
                    .map(Ordering::reverse)
            }
            Self::Duration(left) => {
                compare_duration_bytes(value, *left, allow_zero_in_date, allow_invalid_date, timezone)
                    .map(Ordering::reverse)
            }
            Self::Set(left, _) => Ok(comparer.compare(left.name().as_bytes(), value)),
            Self::Enum(left, _) => Ok(comparer.compare(left.name().as_bytes(), value)),
            Self::BinaryLiteral(left) | Self::Bit(left) => {
                Ok(comparer.compare(left.get_binary_literal4_cmp(), value))
            }
            _ => self.compare_f64(numeric_bytes_to_float(value)?),
        }
    }

    fn compare_decimal(&self, value: &Decimal) -> Result<Ordering, DatumValueError> {
        let left = match self {
            Self::Decimal(left) => return Ok(left.cmp(value)),
            Self::String(left) => decimal_from_bytes(left.bytes())?.value,
            Self::Bytes(left) => decimal_from_bytes(left)?.value,
            _ => self.to_decimal()?.value,
        };
        Ok(left.cmp(value))
    }

    fn compare_duration(
        &self,
        value: MySqlDuration,
        allow_zero_in_date: bool,
        allow_invalid_date: bool,
        timezone: &SessionTimeZone,
    ) -> Result<Ordering, DatumValueError> {
        let left = match self {
            Self::Duration(left) => return Ok(left.compare(value)),
            Self::String(left) => left.bytes(),
            Self::Bytes(left) => left,
            _ => return self.compare_f64(value.nanoseconds() as f64 / 1_000_000_000.0),
        };
        compare_duration_bytes(left, value, allow_zero_in_date, allow_invalid_date, timezone)
    }

    /// The shared rule of `compareMysqlEnum` and `compareMysqlSet`, whose Go
    /// bodies are identical: a right-hand ENUM or SET compares by NAME when
    /// the left operand also has a string view, and by its ordinal NUMBER
    /// against every other kind.
    fn compare_named_number(
        &self,
        name: &[u8],
        number: f64,
        comparer: Collation,
    ) -> Result<Ordering, DatumValueError> {
        let left = match self {
            Self::String(left) => left.bytes(),
            Self::Bytes(left) => left,
            Self::Enum(left, _) => left.name().as_bytes(),
            Self::Set(left, _) => left.name().as_bytes(),
            _ => return self.compare_f64(number),
        };
        Ok(comparer.compare(left, name))
    }

    fn compare_binary_literal(
        &self,
        value: &BinaryLiteral,
        comparer: Collation,
    ) -> Result<Ordering, DatumValueError> {
        // Go's `KindString`/`KindBytes` case falls through into the literal
        // case, so both operands are read through `GetBinaryLiteral4Cmp`.
        let left = match self {
            Self::String(left) => left.bytes(),
            Self::Bytes(left) => left,
            Self::BinaryLiteral(left) | Self::Bit(left) => left.as_bytes(),
            _ => return self.compare_f64(value.to_int().value() as f64),
        };
        Ok(comparer.compare(BinaryLiteral::compare_bytes_of(left), value.get_binary_literal4_cmp()))
    }

    fn compare_json(&self, value: &BinaryJSON) -> Result<Ordering, DatumValueError> {
        if matches!(self, Self::Null) {
            return Ok(Ordering::Greater);
        }
        Ok(compare_binary_json(&self.to_mysql_json()?, value))
    }

    fn compare_time(
        &self,
        value: Time,
        allow_zero_in_date: bool,
        allow_invalid_date: bool,
        timezone: &SessionTimeZone,
    ) -> Result<Ordering, DatumValueError> {
        match self {
            Self::String(left) => compare_time_bytes(
                left.bytes(),
                value,
                allow_zero_in_date,
                allow_invalid_date,
                timezone,
            ),
            Self::Bytes(left) => compare_time_bytes(
                left,
                value,
                allow_zero_in_date,
                allow_invalid_date,
                timezone,
            ),
            Self::Time(left) => Ok(left.compare(value)),
            _ => self.compare_f64(value.to_number().to_f64()),
        }
    }

    fn compare_vector(&self, value: &VectorFloat32) -> Result<Ordering, DatumValueError> {
        match self {
            Self::VectorFloat32(left) => Ok(left.compare(value)),
            _ => Err(DatumValueError::Comparison(
                "cannot compare vector and non-vector, cast is required".to_owned(),
            )),
        }
    }
}

fn numeric_bytes_to_float(bytes: &[u8]) -> Result<f64, DatumValueError> {
    // Go's `string` values are byte sequences, and `getValidFloatPrefix`
    // stops at the first non-ASCII byte while retaining the accepted prefix.
    // A lossy view is safe here: every byte that can participate in the
    // numeric prefix is ASCII, while an invalid sequence becomes a non-ASCII
    // replacement character and therefore triggers the same zero/truncation
    // result instead of a Rust-only UTF-8 refusal.
    let text = String::from_utf8_lossy(bytes);
    Ok(str_to_float(&text, false).value)
}

/// Go `ParseDuration(ctx, text, MaxFsp)`, which reads a datetime too.
fn compare_duration_bytes(
    bytes: &[u8],
    value: MySqlDuration,
    allow_zero_in_date: bool,
    allow_invalid_date: bool,
    timezone: &SessionTimeZone,
) -> Result<Ordering, DatumValueError> {
    let text = String::from_utf8_lossy(bytes);
    let parsed = parse_mysql_duration(&text, 6, timezone, allow_zero_in_date, allow_invalid_date)
        .map_err(|error| DatumValueError::Comparison(error.to_string()))?;
    Ok(parsed.nanoseconds().cmp(&value.nanoseconds()))
}

fn compare_time_bytes(
    bytes: &[u8],
    value: Time,
    allow_zero_in_date: bool,
    allow_invalid_date: bool,
    timezone: &SessionTimeZone,
) -> Result<Ordering, DatumValueError> {
    let text = String::from_utf8_lossy(bytes);
    let parsed = parse_datetime(&text, timezone, allow_zero_in_date, allow_invalid_date)
        .map_err(|error| DatumValueError::Comparison(error.to_string()))?;
    Ok(parsed.time.compare(value))
}

/// Returns the source ordering against the zero temporal value when parsing
/// the string side failed. `Datum.Compare` returns this ordering beside the
/// parse error, rather than discarding it as a Rust-only `Result` would.
fn temporal_zero_ordering(left: &Datum, right: &Datum) -> Option<Ordering> {
    let zero_time = || Time::new(CoreTime::default(), TimeType::DateTime, 0).ok();
    match (left, right) {
        (Datum::Time(value), Datum::String(_) | Datum::Bytes(_)) => {
            Some(value.compare(zero_time()?))
        }
        (Datum::String(_) | Datum::Bytes(_), Datum::Time(value)) => {
            Some(zero_time()?.compare(*value))
        }
        (Datum::Duration(value), Datum::String(_) | Datum::Bytes(_)) => {
            Some(value.nanoseconds().cmp(&0))
        }
        (Datum::String(_) | Datum::Bytes(_), Datum::Duration(value)) => {
            Some(0.cmp(&value.nanoseconds()))
        }
        _ => None,
    }
}

/// Returns the source truncation diagnostic for a string conversion that the
/// value-only comparison path deliberately keeps as a best-effort result.
fn string_comparison_event(left: &Datum, right: &Datum) -> Option<String> {
    let bytes = match (left, right) {
        (Datum::String(value), _) => Some(value.bytes()),
        (Datum::Bytes(value), _) => Some(value.as_slice()),
        (_, Datum::String(value)) => Some(value.bytes()),
        (_, Datum::Bytes(value)) => Some(value.as_slice()),
        _ => None,
    }?;
    // Go `ParseDuration` answers a clamped or cut value beside its error.
    if matches!(left, Datum::Duration(_)) || matches!(right, Datum::Duration(_)) {
        return parse_duration(bytes, 6).ok().and_then(|parsed| parsed.event()).map(|_| {
            format!("Truncated incorrect time value: '{}'", String::from_utf8_lossy(bytes))
        });
    }
    let is_decimal = matches!(left, Datum::Decimal(_)) || matches!(right, Datum::Decimal(_));
    if is_decimal {
        return decimal_from_bytes(bytes)
            .ok()
            .and_then(|converted| converted.event)
            .map(|_| {
                format!(
                    "Truncated incorrect DECIMAL value: '{}'",
                    String::from_utf8_lossy(bytes)
                )
            });
    }
    let numeric_domain = matches!(
        (left, right),
        (
            Datum::String(_) | Datum::Bytes(_),
            Datum::Int(_) | Datum::UInt(_)
        ) | (
            Datum::String(_) | Datum::Bytes(_),
            Datum::Real(_) | Datum::Float32(_)
        ) | (
            Datum::Int(_) | Datum::UInt(_) | Datum::Real(_) | Datum::Float32(_),
            Datum::String(_) | Datum::Bytes(_)
        )
    );
    if numeric_domain {
        let text = String::from_utf8_lossy(bytes);
        return str_to_float(&text, false).event.map(|_| {
            format!(
                "Truncated incorrect DOUBLE value: '{}'",
                String::from_utf8_lossy(bytes)
            )
        });
    }
    None
}

fn float_order(left: f64, right: f64) -> Ordering {
    left.partial_cmp(&right).unwrap_or_else(|| {
        if left.is_nan() {
            if right.is_nan() {
                Ordering::Equal
            } else {
                Ordering::Less
            }
        } else {
            Ordering::Greater
        }
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum SentinelRank {
    Null,
    MinNotNull,
    MaxValue,
}

const fn sentinel_rank(datum: &Datum) -> Option<SentinelRank> {
    match datum {
        Datum::Null => Some(SentinelRank::Null),
        Datum::MinNotNull => Some(SentinelRank::MinNotNull),
        Datum::MaxValue => Some(SentinelRank::MaxValue),
        Datum::Int(_)
        | Datum::UInt(_)
        | Datum::Decimal(_)
        | Datum::Real(_)
        | Datum::Float32(_)
        | Datum::String(_)
        | Datum::Bytes(_)
        | Datum::BinaryLiteral(_)
        | Datum::Duration(_)
        | Datum::Enum(_, _)
        | Datum::Bit(_)
        | Datum::Set(_, _)
        | Datum::Time(_)
        | Datum::Json(_)
        | Datum::Raw(_)
        | Datum::VectorFloat32(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::Datum;
    use crate::{
        parse_datetime, parse_enum_value, parse_set_value, BinaryJSON, BinaryLiteral, Collation,
        ConversionContext, DatumValueError, Decimal, MySqlDuration, SessionTimeZone, STRICT_FLAGS,
    };

    /// Source: `pkg/types/compare_test.go::TestCompare`. Every source row is
    /// kept, including duplicates whose Go operands differ only by `int`
    /// versus `int64`. Each row is also checked in reverse because the Go
    /// table makes antisymmetry part of the contract.
    #[test]
    fn test_compare() {
        use std::cmp::Ordering::{Equal, Greater, Less};

        let decimal_zero = || Datum::new_decimal(Decimal::from_int(0));
        let decimal_one = || Datum::new_decimal(Decimal::from_int(1));
        let literal = |value| Datum::new_binary_literal(BinaryLiteral::from_uint(value, None));
        let enum_one = || Datum::new_enum(parse_enum_value(&["a"], 1).unwrap(), Collation::Binary);
        let set_one = || Datum::new_set(parse_set_value(&["a"], 1).unwrap(), Collation::Binary);
        let zero_time = Datum::new_time(
            parse_datetime("0000-00-00 00:00:00", &chrono_tz::UTC, true, false)
                .unwrap()
                .time,
        );
        // The Go source uses `time.Now()` and `time.Now().Add(10s)`. Fixed
        // instants preserve the intended ordering without making the test
        // depend on wall-clock time.
        let current_time = Datum::new_time(
            parse_datetime("2026-08-10 12:00:00", &chrono_tz::UTC, true, false)
                .unwrap()
                .time,
        );
        let future_time = Datum::new_time(
            parse_datetime("2026-08-10 12:00:10", &chrono_tz::UTC, true, false)
                .unwrap()
                .time,
        );
        let zero_duration = Datum::new_duration(MySqlDuration::from_nanoseconds(0, 0).unwrap());
        let duration = |nanoseconds| {
            Datum::new_duration(MySqlDuration::from_nanoseconds(nanoseconds, 2).unwrap())
        };

        let rows = vec![
            (Datum::Real(1.0), Datum::Real(1.0), Equal),
            (Datum::Real(1.0), Datum::new_string_datum("1"), Equal),
            (Datum::Int(1), Datum::Int(1), Equal),
            (Datum::Int(-1), Datum::UInt(1), Less),
            (Datum::Int(-1), Datum::new_string_datum("-1"), Equal),
            (Datum::UInt(1), Datum::UInt(1), Equal),
            (Datum::UInt(1), Datum::Int(-1), Greater),
            (Datum::UInt(1), Datum::new_string_datum("1"), Equal),
            (decimal_one(), decimal_one(), Equal),
            (decimal_one(), Datum::new_string_datum("1"), Equal),
            (decimal_one(), Datum::new_bytes_datum(b"1"), Equal),
            (Datum::new_string_datum("1"), Datum::new_string_datum("1"), Equal),
            (Datum::new_string_datum("1"), Datum::Int(-1), Greater),
            (Datum::new_string_datum("1"), Datum::Real(2.0), Less),
            (Datum::new_string_datum("1"), Datum::UInt(1), Equal),
            (Datum::new_string_datum("1"), decimal_one(), Equal),
            (
                Datum::new_string_datum("2011-01-01 11:11:11"),
                current_time.clone(),
                Less,
            ),
            (
                Datum::new_string_datum("12:00:00"),
                zero_duration.clone(),
                Greater,
            ),
            (zero_duration.clone(), zero_duration.clone(), Equal),
            (future_time, current_time.clone(), Greater),
            (Datum::Null, Datum::Int(2), Less),
            (Datum::Null, Datum::Null, Equal),
            (Datum::Int(0), Datum::Null, Greater),
            (Datum::Int(0), Datum::Int(1), Less),
            (Datum::Int(1), Datum::Int(1), Equal),
            (Datum::Int(0), Datum::Int(0), Equal),
            (Datum::Int(1), Datum::Int(2), Less),
            (Datum::Real(1.23), Datum::Null, Greater),
            (Datum::Real(0.0), Datum::Real(3.45), Less),
            (Datum::Real(354.23), Datum::Real(3.45), Greater),
            (Datum::Real(3.452), Datum::Real(3.452), Equal),
            (Datum::Int(432), Datum::Null, Greater),
            (Datum::Int(-4), Datum::Int(32), Less),
            (Datum::Int(4), Datum::Int(-32), Greater),
            (Datum::Int(432), Datum::Int(12), Greater),
            (Datum::Int(23), Datum::Int(128), Less),
            (Datum::Int(123), Datum::Int(123), Equal),
            (Datum::Int(432), Datum::Int(12), Greater),
            (Datum::Int(23), Datum::Int(123), Less),
            (Datum::Int(133), Datum::Int(183), Less),
            (Datum::UInt(133), Datum::UInt(183), Less),
            (Datum::UInt(2), Datum::Int(-2), Greater),
            (Datum::UInt(2), Datum::Int(1), Greater),
            (Datum::new_string_datum(""), Datum::Null, Greater),
            (Datum::new_string_datum(""), Datum::new_string_datum("24"), Less),
            (Datum::new_string_datum("aasf"), Datum::new_string_datum("4"), Greater),
            (Datum::new_string_datum(""), Datum::new_string_datum(""), Equal),
            (Datum::new_bytes_datum(b""), Datum::Null, Greater),
            (Datum::new_bytes_datum(b""), Datum::new_bytes_datum(b"sff"), Less),
            (zero_time.clone(), Datum::Null, Greater),
            (zero_time.clone(), current_time.clone(), Less),
            (
                current_time,
                Datum::new_string_datum("0000-00-00 00:00:00"),
                Greater,
            ),
            (duration(34), Datum::Null, Greater),
            (duration(34), duration(29_034), Less),
            (duration(3_340), duration(34), Greater),
            (duration(34), duration(34), Equal),
            (Datum::new_bytes_datum(b""), Datum::new_bytes_datum(b""), Equal),
            (Datum::new_bytes_datum(b"abc"), Datum::new_bytes_datum(b"ab"), Greater),
            (Datum::new_bytes_datum(b"123"), Datum::Int(1234), Less),
            (Datum::new_bytes_datum(b""), Datum::Null, Greater),
            (literal(1), Datum::Int(1), Equal),
            (
                Datum::new_binary_literal(BinaryLiteral::from_uint(0x004D_7953_514C, None)),
                Datum::new_string_datum("MySQL"),
                Equal,
            ),
            (literal(0), Datum::UInt(10), Less),
            (literal(1), Datum::Real(0.0), Greater),
            (literal(1), decimal_one(), Equal),
            (literal(1), literal(0), Greater),
            (literal(1), literal(1), Equal),
            (enum_one(), Datum::Int(1), Equal),
            (enum_one(), Datum::new_string_datum("a"), Equal),
            (enum_one(), Datum::UInt(10), Less),
            (enum_one(), Datum::Real(0.0), Greater),
            (enum_one(), decimal_one(), Equal),
            (enum_one(), literal(2), Less),
            (enum_one(), literal(1), Equal),
            (enum_one(), enum_one(), Equal),
            (set_one(), Datum::Int(1), Equal),
            (set_one(), Datum::new_string_datum("a"), Equal),
            (set_one(), Datum::UInt(10), Less),
            (set_one(), Datum::Real(0.0), Greater),
            (set_one(), decimal_one(), Equal),
            (set_one(), literal(2), Less),
            (set_one(), literal(1), Equal),
            (set_one(), enum_one(), Equal),
            (set_one(), set_one(), Equal),
            (Datum::new_string_datum("hello"), decimal_zero(), Equal),
            (decimal_zero(), Datum::new_string_datum("hello"), Equal),
        ];
        assert_eq!(rows.len(), 86, "one entry per Go TestCompare source row");

        for (index, (left, right, expected)) in rows.into_iter().enumerate() {
            assert_eq!(
                left.compare(&right, Collation::Binary).unwrap(),
                expected,
                "forward row {index}: {left:?} versus {right:?}"
            );
            assert_eq!(
                right.compare(&left, Collation::Binary).unwrap(),
                expected.reverse(),
                "reverse row {index}: {right:?} versus {left:?}"
            );
        }
    }

    /// Source: `pkg/types/datum.go::Datum.GetBinaryLiteral4Cmp`. A `BIT(16)`
    /// payload is stored zero-padded, so comparison must not let the declared
    /// width decide the order: `b'1'` is `b'1'` at every width.
    #[test]
    fn bit_comparison_ignores_declared_width() {
        let literal = |value| Datum::new_binary_literal(BinaryLiteral::from_uint(value, None));
        let rows = [
            (
                Datum::new_mysql_bit(BinaryLiteral::from(vec![0x00, 0x01])),
                literal(1),
            ),
            (
                Datum::new_mysql_bit(BinaryLiteral::from(vec![0x00, 0x01])),
                Datum::new_string_datum(vec![0x01]),
            ),
            (
                Datum::new_mysql_bit(BinaryLiteral::from(vec![0x00, 0x00])),
                literal(0),
            ),
        ];

        for (left, right) in rows {
            assert_eq!(
                left.compare(&right, Collation::Binary).unwrap(),
                std::cmp::Ordering::Equal
            );
            assert_eq!(
                right.compare(&left, Collation::Binary).unwrap(),
                std::cmp::Ordering::Equal
            );
        }
    }

    /// Go's `StrToFloat` scans the raw string bytes and keeps the zero prefix
    /// when the first byte is not numeric. Invalid UTF-8 in a `Bytes` datum
    /// therefore compares as numeric zero (with a source truncation event),
    /// rather than becoming a Rust UTF-8 conversion error.
    #[test]
    fn non_utf8_numeric_bytes_keep_go_zero_prefix_ordering() {
        let invalid = Datum::new_bytes_datum(vec![0xff]);
        assert_eq!(
            invalid.compare(&Datum::Int(0), Collation::Binary).unwrap(),
            std::cmp::Ordering::Equal
        );

        let invalid = Datum::new_bytes_datum(vec![0xff]);
        let zero = Datum::new_decimal(crate::Decimal::from_int(0));
        assert_eq!(
            invalid.compare(&zero, Collation::Binary).unwrap(),
            std::cmp::Ordering::Equal
        );
    }

    /// Go's temporal comparison keeps the zero DATETIME returned beside a
    /// parse error. The strict Rust wrapper still reports the error, while
    /// the paired API exposes the `Greater` ordering to a warning-policy
    /// caller.
    #[test]
    fn compare_with_error_keeps_temporal_ordering_beside_parse_error() {
        let value = Datum::new_time(
            parse_datetime("2011-01-01 00:00:00", &chrono_tz::UTC, true, false)
                .unwrap()
                .time,
        );
        let invalid = Datum::new_string_datum("not a date");

        let (ordering, error) = value.compare_with_error(&invalid, Collation::Binary);
        assert_eq!(ordering, std::cmp::Ordering::Greater);
        assert!(matches!(error, Some(DatumValueError::Comparison(_))));

        let (ordering, error) = invalid.compare_with_error(&value, Collation::Binary);
        assert_eq!(ordering, std::cmp::Ordering::Less);
        assert!(matches!(error, Some(DatumValueError::Comparison(_))));
    }

    /// Go's numeric string comparison keeps the best-effort prefix and
    /// returns its truncation error beside the ordering. Rust's value-only
    /// path already computes the prefix; this regression pins the paired
    /// diagnostic channel as well.
    #[test]
    fn compare_with_error_keeps_numeric_prefix_ordering_beside_error() {
        let (ordering, error) =
            Datum::Int(1).compare_with_error(&Datum::new_string_datum("1abc"), Collation::Binary);
        assert_eq!(ordering, std::cmp::Ordering::Equal);
        assert!(matches!(
            error,
            Some(DatumValueError::Comparison(message))
                if message == "Truncated incorrect DOUBLE value: '1abc'"
        ));
    }

    /// Go's `Datum.Compare` parses temporal strings with the statement
    /// context's date flags. A strict context rejects an invalid calendar
    /// date, while `ALLOW_INVALID_DATES` compares the written calendar fields
    /// instead of silently forcing the legacy UTC/permissive behavior.
    #[test]
    fn compare_with_context_uses_statement_date_flags() {
        let zone = SessionTimeZone::utc();
        let left = Datum::new_time(
            parse_datetime("2020-02-28", &zone, true, true)
                .unwrap()
                .time,
        );
        let right = Datum::new_string_datum("2020-02-31");
        let strict = ConversionContext::strict();
        let relaxed = strict.with_flags(
            STRICT_FLAGS
                .with_ignore_zero_in_date_err(true)
                .with_ignore_invalid_date_err(true),
        );

        let (ordering, error) =
            left.compare_with_context(&right, Collation::Binary, &strict, &zone);
        assert_eq!(ordering, std::cmp::Ordering::Greater);
        assert!(error.is_some());

        let (ordering, error) =
            left.compare_with_context(&right, Collation::Binary, &relaxed, &zone);
        assert_eq!(ordering, std::cmp::Ordering::Less);
        assert_eq!(error, None);
    }

    #[test]
    fn compare_with_context_uses_statement_timezone() {
        let utc = SessionTimeZone::utc();
        let plus_two = SessionTimeZone::Fixed {
            name: "+02:00".into(),
            offset_secs: 2 * 60 * 60,
        };
        let left = Datum::new_time(
            parse_datetime("2020-01-01 00:00:00", &utc, true, false)
                .unwrap()
                .time,
        );
        let right = Datum::new_string_datum("2020-01-01 00:00:00+01:00");
        let context = ConversionContext::strict();

        // Both context-free forms use UTC when parsing an explicit offset.
        assert_eq!(
            left.compare(&right, Collation::Binary).unwrap(),
            std::cmp::Ordering::Greater
        );
        assert_eq!(
            left.compare_with_error(&right, Collation::Binary),
            (std::cmp::Ordering::Greater, None)
        );

        let (ordering, error) =
            left.compare_with_context(&right, Collation::Binary, &context, &utc);
        assert_eq!(ordering, std::cmp::Ordering::Greater);
        assert_eq!(error, None);

        let (ordering, error) =
            left.compare_with_context(&right, Collation::Binary, &context, &plus_two);
        assert_eq!(ordering, std::cmp::Ordering::Less);
        assert_eq!(error, None);
    }

    #[test]
    fn test_null_not_equal_with_others() {
        let zero_time = Datum::new_time(
            parse_datetime("0000-00-00 00:00:00", &chrono_tz::UTC, true, false)
                .unwrap()
                .time,
        );
        let zero_duration = Datum::new_duration(MySqlDuration::from_nanoseconds(0, 0).unwrap());
        let datums = vec![
            Datum::Int(0),
            Datum::UInt(0),
            Datum::Float32(0.0),
            Datum::Real(0.0),
            Datum::Real(f64::INFINITY),
            Datum::new_decimal(Decimal::from_int(0)),
            Datum::new_string_datum(""),
            Datum::new_collation_string_datum("", Collation::Binary),
            zero_duration,
            zero_time,
            Datum::new_bytes_datum([]),
            Datum::new_binary_literal(BinaryLiteral::from(Vec::<u8>::new())),
            Datum::new_mysql_bit(BinaryLiteral::from(vec![0, 0, 0, 0])),
            Datum::new_json(BinaryJSON::parse("null").unwrap()),
            Datum::MinNotNull,
            Datum::MaxValue,
        ];

        for datum in datums {
            assert_ne!(
                datum.compare(&Datum::Null, Collation::Binary).unwrap(),
                std::cmp::Ordering::Equal,
                "{datum:?}"
            );
        }
    }
}
