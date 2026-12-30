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

//! Source-shaped `pkg/types/datum.go::Datum.ConvertTo` implementation.
//!
//! Contextful conversion reports typed diagnostics at their originating stage
//! through the caller's warning sink. The legacy value/event interface shares
//! the value engine, but cannot represent multiple diagnostics for one value.

use std::borrow::Cow;

use crate::RuntimeCollator;
use chrono::Utc;
use tidb_goruntime::go_unicode::trim_space;
use tidb_terror::TerrorError;

use crate::encoding_base::TransformResult;
use crate::EncodingResult;

pub(crate) mod diagnostics;
use tidb_parser_types::parser_types_errors::ERR_TRUNCATED_WRONG_VALUE;
use crate::types_errors::{ERR_DATA_TOO_LONG, ERR_OVERFLOW, ERR_TRUNCATED};
pub use diagnostics::DatumConversion;
use diagnostics::Diagnostics;

use crate::{
    convert_decimal_to_uint, convert_float_to_int, convert_float_to_uint, convert_int_to_int,
    convert_int_to_uint, convert_uint_to_int, convert_uint_to_uint, integer_signed_lower_bound,
    integer_signed_upper_bound, integer_unsigned_upper_bound, parse_enum, parse_enum_value,
    parse_set, parse_set_value, parse_time_from_num, truncate_float, BinaryJSON, BinaryLiteral,
    BinaryLiteralWidth, Charset, Collation, ConversionFlags, Converted, CoreTime, Datum,
    DatumValueError, Decimal, FieldType, FieldTypeCode, MySqlDuration, ScalarConversionError,
    ScalarConversionEvent, SessionTimeZone, Time, TimeType, VectorFloat32, UNSPECIFIED_LENGTH,
};

/// Direction used by reverse expression evaluation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RoundingType {
    /// Round toward positive infinity.
    Ceiling,
    /// Round toward negative infinity.
    Floor,
}

/// The type, scale and policy of one conversion to a time.
struct MysqlTimeTarget<'a> {
    kind: TimeType,
    fsp: i64,
    flags: ConversionFlags,
    zone: &'a SessionTimeZone,
}

impl MysqlTimeTarget<'_> {
    fn finish(&self, time: Time, event: Option<ScalarConversionEvent>) -> Result<Converted<Datum>, DatumValueError> {
        // Datum's DATE conversion clears the clock after conversion.
        let time = time.truncated_for(self.kind);
        Ok(Converted { value: Datum::Time(time), event })
    }

    fn failure(
        &self,
        fallback: Time,
        text: &dyn Fn() -> String,
        diagnostics: &mut Diagnostics<'_, '_>,
    ) -> Result<Converted<Datum>, DatumValueError> {
        if !diagnostics.enabled() {
            return Err(DatumValueError::IncorrectTemporal(fallback));
        }
        diagnostics.error(|| crate::types_errors::ERR_WRONG_VALUE.generate(text()));
        self.finish(fallback, Some(ScalarConversionEvent::Truncated))
    }

    fn dst_transition(&self, text: &str) -> TerrorError {
        crate::types_errors::ERR_TIMESTAMP_IN_DST_TRANSITION
            .fast_gen_by_args(&[text.into(), self.zone.dag_zone().0.into()])
    }

    /// `KindMysqlTime`.
    fn convert_time(&self, value: &Time, diagnostics: &mut Diagnostics<'_, '_>) -> Result<Converted<Datum>, DatumValueError> {
        use crate::types_errors::wrong_value_text;
        let (converted, adjusted) =
            match value.convert_kind(self.kind, self.flags.ignore_zero_in_date_err(), self.flags.ignore_invalid_date_err(), self.zone) {
                Ok(value) => value,
                Err(_) => {
                    let mut fallback = *value;
                    fallback.set_kind(self.kind);
                    let label = if self.kind == TimeType::Timestamp {
                        "timestamp"
                    } else {
                        "datetime"
                    };
                    return self.failure(fallback, &|| wrong_value_text(label, fallback), diagnostics);
                }
            };
        if adjusted {
            diagnostics.warn(|| self.dst_transition(&format!("{:?}", value.core_time())));
        }
        let mut rounded = match converted.round_frac(self.fsp, self.zone) {
            Ok(value) => value,
            Err(_) => return self.failure(converted, &|| wrong_value_text("datetime", value), diagnostics),
        };
        // convertToMysqlTimestamp reimposes its target after Convert,
        // including Convert's adjusted DATETIME result.
        if self.kind == TimeType::Timestamp {
            rounded.set_kind(self.kind);
        }
        self.finish(
            rounded,
            adjusted.then_some(ScalarConversionEvent::TimestampInDSTTransition),
        )
    }

    /// `KindMysqlDuration`.
    fn convert_duration(&self, value: &MySqlDuration, diagnostics: &mut Diagnostics<'_, '_>) -> Result<Converted<Datum>, DatumValueError> {
        use crate::types_errors::wrong_value_text;
        let zero = Time::new(CoreTime::default(), self.kind, 0).map_err(conversion_error)?;
        let time = value
            .convert_to_time(session_now(self.zone), self.kind, self.flags.ignore_zero_in_date_err(), self.flags.ignore_invalid_date_err())
            .and_then(|time| time.round_frac(self.fsp, self.zone));
        match time {
            Ok(time) => self.finish(time, None),
            Err(_) => self.failure(zero, &|| wrong_value_text("datetime", value), diagnostics),
        }
    }

    /// The kinds Go parses, from the text or the number `value` holds.
    fn parse(&self, value: &Datum, text: &[u8], diagnostics: &mut Diagnostics<'_, '_>) -> Result<Converted<Datum>, DatumValueError> {
        use crate::types_errors::wrong_value_text;
        let zero = Time::new(CoreTime::default(), self.kind, 0).map_err(conversion_error)?;
        let shown = || String::from_utf8_lossy(text);
        // `parseDatetime` appends this directly, including in strict mode and
        // beside a later error.
        let truncated = |diagnostics: &mut Diagnostics<'_, '_>| {
            diagnostics.warn(|| {
                ERR_TRUNCATED_WRONG_VALUE
                    .generate(crate::types_errors::truncated_wrong_value_text("datetime", shown()))
            });
        };
        let parsed = match value {
            Datum::Int(value) => parse_time_from_num(
                *value,
                self.kind,
                self.fsp,
                self.flags.ignore_zero_in_date_err(),
                self.flags.ignore_invalid_date_err(),
                self.flags.ignore_zero_date_err(),
                self.zone,
            ),
            Datum::UInt(value) => {
                if *value > i64::MAX as u64 {
                    let zero_date = Time::new(CoreTime::default(), TimeType::Date, 0)
                        .map_err(conversion_error)?;
                    return self.failure(zero_date, &|| wrong_value_text("time", shown()), diagnostics);
                }
                parse_time_from_num(
                    *value as i64,
                    self.kind,
                    self.fsp,
                    self.flags.ignore_zero_in_date_err(),
                    self.flags.ignore_invalid_date_err(),
                    self.flags.ignore_zero_date_err(),
                    self.zone,
                )
            }
            _ => crate::time_parse::parse_time_with_flags(
                text,
                self.kind,
                self.fsp,
                matches!(value, Datum::Decimal(_)),
                self.flags,
                self.zone,
            ),
        };
        let parsed = match parsed {
            Ok(parsed) => parsed,
            // Go `ParseTimeFromNum` has the zero time beside this error.
            Err(crate::TimeError::TimestampInDSTTransition(_)) => {
                diagnostics.error(|| match value {
                    Datum::Int(value) => self.dst_transition(&crate::numeric_dst_clock_text(*value)),
                    Datum::UInt(value) => self.dst_transition(&crate::numeric_dst_clock_text(*value as i64)),
                    _ => self.dst_transition(&shown()),
                });
                return self.finish(zero, Some(ScalarConversionEvent::TimestampInDSTTransition));
            }
            Err(error) => {
                let message = || match value {
                    Datum::Int(value) => crate::parse_time_num_error_text(*value, self.kind, self.flags, self.zone),
                    Datum::UInt(value) => {
                        crate::parse_time_num_error_text(*value as i64, self.kind, self.flags, self.zone)
                    }
                    _ => crate::parse_time_error_text(
                        text,
                        self.kind,
                        self.fsp,
                        matches!(value, Datum::Decimal(_)),
                        self.flags,
                        self.zone,
                    ),
                };
                if !matches!(value, Datum::Int(_) | Datum::UInt(_))
                    && crate::time_parse::truncates_datetime(
                        text,
                        matches!(value, Datum::Decimal(_)),
                        self.flags,
                        self.zone,
                    )
                {
                    truncated(diagnostics);
                }
                // Go `scanTimeArgs` returns the strconv error as is, which
                // `ErrWrongValue.Equal` does not match.
                if let (crate::TimeError::Syntax(text), true) = (&error, diagnostics.enabled()) {
                    diagnostics.error(|| {
                        TerrorError::compatible(tidb_terror::CODE_UNKNOWN, text.clone())
                    });
                    return self.finish(zero, Some(ScalarConversionEvent::Truncated));
                }
                return self.failure(zero, &message, diagnostics);
            }
        };
        if parsed.truncated {
            truncated(diagnostics);
        }
        if parsed.dst_adjusted {
            diagnostics.error(|| self.dst_transition(&shown()));
        }
        self.finish(
            parsed.time,
            if parsed.dst_adjusted {
                Some(ScalarConversionEvent::TimestampInDSTTransition)
            } else if parsed.truncated {
                Some(ScalarConversionEvent::Truncated)
            } else {
                None
            },
        )
    }
}

impl Datum {
    /// Converts this datum into the target MySQL field domain.
    ///
    /// This is the pure value/event half of Go `Datum.ConvertTo`. Callers own
    /// statement warning/error policy and consume [`Converted::event`].
    ///
    /// Go's `Datum.ConvertTo` takes a `types.Context`, which carries a
    /// LOCATION beside the flags, and hands it to `ParseTime`. This overload
    /// keeps the zone-free callers unchanged by supplying UTC; a caller that
    /// owns a session zone must use [`Datum::convert_to_in`], because a
    /// `TIMESTAMP` target is range-checked in that zone.
    pub(crate) fn convert_to(
        &self,
        target: &FieldType,
        flags: ConversionFlags,
    ) -> Result<Converted<Self>, DatumValueError> {
        self.convert_to_in(target, flags, SessionTimeZone::utc_ref())
    }

    /// Go `Datum.ConvertTo(ctx, target)` with the statement's own
    /// `ctx.Location()`.
    ///
    /// The zone is not decoration: Go's `checkTimestampType` converts a
    /// `TIMESTAMP` out of `ctx.Location()` into UTC before comparing it
    /// against `MinTimestamp`/`MaxTimestamp`, so which literals a
    /// `TIMESTAMP` column admits MOVES with the session zone -- on the write
    /// path and on the DDL `DEFAULT` path alike.
    pub(crate) fn convert_to_in(
        &self,
        target: &FieldType,
        flags: ConversionFlags,
        zone: &SessionTimeZone,
    ) -> Result<Converted<Self>, DatumValueError> {
        // These targets need the source's handled-error state before their next
        // stage, even when the legacy caller only consumes a value/event pair.
        let context = matches!(
            target.code(),
            FieldTypeCode::Year | FieldTypeCode::Enum | FieldTypeCode::Set | FieldTypeCode::Bit
        )
        .then(|| {
            crate::ConversionContext::without_warnings(flags, zone)
        });
        self.convert_to_reported(target, flags, zone, &mut Diagnostics::new(context.as_ref()))
    }

    /// Go `Datum.ToFloat64`: conversion diagnostics belong to the source
    /// value, without ConvertTo's destination-width or non-finite checks.
    pub fn to_f64_in_context(
        &self,
        context: &crate::ConversionContext<'_>,
    ) -> Result<DatumConversion, DatumValueError> {
        let mut diagnostics = Diagnostics::new(Some(context));
        let converted = self.to_float_reported(context.flags(), &mut diagnostics)?;
        if diagnostics.unmapped {
            return Err(DatumValueError::Unsupported(
                self.kind(),
                "float conversion diagnostic",
            ));
        }
        Ok(DatumConversion {
            value: Datum::Real(converted.value),
            error: diagnostics.error,
        })
    }

    fn to_float_reported(
        &self,
        flags: ConversionFlags,
        diagnostics: &mut Diagnostics<'_, '_>,
    ) -> Result<Converted<f64>, DatumValueError> {
        Ok(match self {
            Self::BinaryLiteral(value) | Self::Bit(value) => {
                let (integer, failed) = diagnostics.binary_integer(value, flags);
                Converted {
                    value: integer as f64,
                    event: failed.then_some(ScalarConversionEvent::Truncated),
                }
            }
            Self::String(value) => {
                crate::convert::str_to_float_reported(value.bytes(), false, diagnostics)
            }
            Self::Bytes(value) => crate::convert::str_to_float_reported(value, false, diagnostics),
            Self::Json(value) => crate::convert::json_to_float_reported(value, diagnostics),
            _ => {
                let converted = self.to_f64()?;
                diagnostics.unhandled(converted.event.as_ref());
                converted
            }
        })
    }

    /// Converts through the same value engine while preserving each stage's
    /// typed diagnostics and the caller-owned warning order. The zone is the
    /// evaluated session location; the context supplies flags and warning policy.
    /// Unported diagnostic stages return `DatumValueError::Unsupported`; they
    /// must not be treated as successful contextful conversions.
    pub fn convert_to_in_context(
        &self,
        target: &FieldType,
        context: &crate::ConversionContext<'_>,
        zone: &SessionTimeZone,
    ) -> Result<DatumConversion, DatumValueError> {
        let mut diagnostics = Diagnostics::new(Some(context));
        let converted =
            self.convert_to_reported(target, context.flags(), zone, &mut diagnostics)?;
        if diagnostics.unmapped {
            return Err(DatumValueError::Unsupported(
                self.kind(),
                "conversion diagnostic",
            ));
        }
        Ok(DatumConversion {
            value: converted.value,
            error: diagnostics.error,
        })
    }

    fn convert_to_reported(
        &self,
        target: &FieldType,
        flags: ConversionFlags,
        zone: &SessionTimeZone,
        diagnostics: &mut Diagnostics<'_, '_>,
    ) -> Result<Converted<Self>, DatumValueError> {
        if self.is_null() || matches!(target.code(), FieldTypeCode::Null) {
            return Ok(exact(Self::Null));
        }
        match target.code() {
            FieldTypeCode::Tiny
            | FieldTypeCode::Short
            | FieldTypeCode::Int24
            | FieldTypeCode::Long
            | FieldTypeCode::LongLong => {
                if target.is_unsigned() {
                    if matches!(self, Self::VectorFloat32(_)) && diagnostics.enabled() {
                        diagnostics.invalid_conversion(self.kind(), target.code());
                        return Ok(exact(Self::Null));
                    }
                    self.convert_to_unsigned_reported(target.code(), flags, diagnostics)
                        .map(map_converted(Self::UInt))
                } else {
                    self.convert_to_signed_reported(target.code(), flags, zone, diagnostics)
                        .map(map_converted(Self::Int))
                }
            }
            FieldTypeCode::Float | FieldTypeCode::Double => {
                if matches!(
                    self,
                    Self::VectorFloat32(_) | Self::MinNotNull | Self::MaxValue
                ) {
                    if !diagnostics.enabled() {
                        return Err(DatumValueError::Unsupported(self.kind(), "float"));
                    }
                    diagnostics.invalid_conversion(self.kind(), target.code());
                    return Ok(exact(Self::Null));
                }
                let converted = self.to_float_reported(flags, diagnostics)?;
                let produced = produce_float_reported(converted.value, target, diagnostics);
                let event = numeric_conversion_event(converted.event, produced.event, flags);
                Ok(Converted {
                    value: if matches!(target.code(), FieldTypeCode::Float) {
                        Self::Float32(f64::from(produced.value as f32))
                    } else {
                        Self::Real(produced.value)
                    },
                    event,
                })
            }
            FieldTypeCode::String
            | FieldTypeCode::Varchar
            | FieldTypeCode::VarString
            | FieldTypeCode::Blob
            | FieldTypeCode::TinyBlob
            | FieldTypeCode::MediumBlob
            | FieldTypeCode::LongBlob => {
                let (bytes, error) = self.string_conversion_bytes(target, flags)?.into_parts();
                let produced = if let Some(error) = error {
                    if !diagnostics.enabled() {
                        return Err(DatumValueError::Comparison(error.to_string()));
                    }
                    // Go returns the transformed bytes and parser error together,
                    // without applying width production or HandleTruncate.
                    diagnostics.error(|| error.to_terror());
                    Converted {
                        value: bytes,
                        event: None,
                    }
                } else {
                    produce_string_reported(bytes, target, true, diagnostics)?
                };
                Ok(Converted {
                    value: if target.charset() == Charset::Binary {
                        Self::new_bytes_datum(produced.value)
                    } else {
                        Self::new_collation_string_datum(produced.value, target.collation())
                    },
                    event: produced.event,
                })
            }
            FieldTypeCode::NewDecimal => self.convert_to_decimal_target(target, flags, diagnostics),
            FieldTypeCode::Date | FieldTypeCode::Datetime | FieldTypeCode::Timestamp => {
                self.convert_to_mysql_time(target, flags, zone, diagnostics)
            }
            FieldTypeCode::Duration => {
                self.convert_to_duration_target(target, flags, zone, diagnostics)
            }
            FieldTypeCode::Year => self.convert_to_year(flags, zone, diagnostics),
            FieldTypeCode::Enum => self.convert_to_enum(target, flags, diagnostics),
            FieldTypeCode::Set => self.convert_to_set(target, flags, diagnostics),
            FieldTypeCode::Bit => self.convert_to_bit(target, flags, diagnostics),
            FieldTypeCode::Json => diagnostics.unreported(self.convert_to_json_target()),
            FieldTypeCode::VectorFloat32 => self.convert_to_vector_float32(target, diagnostics),
            other => Err(DatumValueError::Unsupported(
                self.kind(),
                field_target_name(other),
            )),
        }
    }

    /// Go's string charset stage, before width production and table error policy.
    /// The transformed bytes remain available even when encoding fails.
    pub fn string_conversion_encoding(
        &self,
        target: &FieldType,
        flags: ConversionFlags,
    ) -> Option<EncodingResult> {
        if !matches!(
            target.code(),
            FieldTypeCode::String
                | FieldTypeCode::Varchar
                | FieldTypeCode::VarString
                | FieldTypeCode::Blob
                | FieldTypeCode::TinyBlob
                | FieldTypeCode::MediumBlob
                | FieldTypeCode::LongBlob
        ) {
            return None;
        }
        match self {
            Self::String(_) | Self::Bytes(_) => {
                let from_binary = self.collation() == Some(Collation::Binary);
                let to_binary = target.charset() == Charset::Binary;
                Some(if from_binary && to_binary {
                    TransformResult::new(self.as_raw_bytes().unwrap().to_vec(), None)
                } else if from_binary {
                    self.binary_string_decoded(flags, target.charset().name())
                } else if to_binary {
                    TransformResult::new(self.get_binary_string_encoded().unwrap(), None)
                } else {
                    self.get_string_with_check(flags, target.charset().name())
                        .unwrap()
                })
            }
            Self::BinaryLiteral(_) => {
                Some(self.binary_string_decoded(flags, target.charset().name()))
            }
            _ => None,
        }
    }

    fn string_conversion_bytes(
        &self,
        target: &FieldType,
        flags: ConversionFlags,
    ) -> Result<EncodingResult, DatumValueError> {
        if let Some(transformed) = self.string_conversion_encoding(target, flags) {
            return Ok(transformed);
        }
        let bytes = if let Self::Bit(value) = self {
            let integer = value.to_int();
            if integer.is_truncated() {
                value.as_bytes().to_vec()
            } else {
                integer.value().to_string().into_bytes()
            }
        } else {
            self.to_bytes().map_err(|error| {
                DatumValueError::Comparison(format!("string conversion failed: {error}"))
            })?
        };
        Ok(TransformResult::new(bytes, None))
    }

    fn convert_to_signed_reported(
        &self,
        target: FieldTypeCode,
        flags: ConversionFlags,
        zone: &SessionTimeZone,
        diagnostics: &mut Diagnostics<'_, '_>,
    ) -> Result<Converted<i64>, DatumValueError> {
        let lower = integer_signed_lower_bound(target);
        let upper = integer_signed_upper_bound(target);
        let converted = match self {
            Self::Int(value) => crate::convert::converted_result(convert_int_to_int(*value, lower, upper, target)),
            Self::UInt(value) => crate::convert::converted_result(convert_uint_to_int(*value, upper, target)),
            Self::Real(value) | Self::Float32(value) => {
                crate::convert::converted_result(convert_float_to_int(*value, lower, upper, target))
            }
            Self::String(_) | Self::Bytes(_) => {
                let parsed = crate::convert::str_to_int_reported(
                    self.go_bytes(),
                    false,
                    flags.truncate_as_warning() || flags.ignore_truncate_err(),
                    diagnostics,
                );
                let bounded =
                    crate::convert::converted_result(convert_int_to_int(parsed.value, lower, upper, target));
                diagnostics.numeric_overflow(bounded.event.as_ref());
                Converted {
                    value: bounded.value,
                    event: numeric_conversion_event(parsed.event, bounded.event, flags),
                }
            }
            // Go rounds the temporal value itself before rendering it as a
            // number, so a carry propagates through the sexagesimal fields:
            // `11:59:59.999999` becomes 120000, not 115960.
            //
            // The zone is load-bearing, not decoration. Go's
            // `Time.RoundFrac` (pkg/types/time.go) rounds through
            // `t.GoTime(ctx.Location())`, so when the carry lands exactly on
            // a DST transition instant the wall clock read back is the
            // SESSION zone's, not UTC's. Measured against Go:
            // `2011-03-13 01:59:59.999999` rounds to 20110313020000 in UTC
            // but 20110313030000 in America/Los_Angeles (02:00 does not
            // exist there), and `2011-11-06 01:59:59.999999` rounds to
            // 20111106020000 in UTC but 20111106010000 in
            // America/Los_Angeles (the repeated hour). Passing `Utc` here
            // silently returned the UTC answer for every session.
            Self::Time(value) => decimal_to_signed(
                &value
                    .round_frac(crate::DEFAULT_FSP, zone)
                    .map_err(conversion_error)?
                    .to_number(),
                lower,
                upper,
                target,
            ),
            Self::Duration(value) => decimal_to_signed(
                &value
                    .round_frac(crate::DEFAULT_FSP)
                    .map_err(conversion_error)?
                    .to_number(),
                lower,
                upper,
                target,
            ),
            Self::Decimal(value) => decimal_to_signed(value, lower, upper, target),
            Self::Enum(value, _) => crate::convert::converted_result(convert_float_to_int(
                value.to_number(),
                lower,
                upper,
                target,
            )),
            Self::Set(value, _) => crate::convert::converted_result(convert_float_to_int(
                value.to_number(),
                lower,
                upper,
                target,
            )),
            Self::BinaryLiteral(value) | Self::Bit(value) => {
                let (integer, failed) = diagnostics.binary_integer(value, flags);
                if failed {
                    // Go signed conversion returns zero on a literal error.
                    Converted {
                        value: 0,
                        event: Some(ScalarConversionEvent::Truncated),
                    }
                } else {
                    let bounded = crate::convert::converted_result(convert_uint_to_int(integer, upper, target));
                    diagnostics.numeric_overflow(bounded.event.as_ref());
                    bounded
                }
            }
            Self::Json(value) => {
                crate::convert::json_to_int_reported(value, false, target, flags, diagnostics)
            }
            // Go `Datum.toInt64`'s default arm, a plain error beside zero.
            Self::VectorFloat32(value) if diagnostics.enabled() => {
                diagnostics.error(|| {
                    TerrorError::compatible(
                        tidb_terror::CODE_UNKNOWN,
                        format!("cannot convert {value}(type types.VectorFloat32) to int64"),
                    )
                });
                return Ok(exact(0));
            }
            _ => return Err(DatumValueError::Unsupported(self.kind(), "signed integer")),
        };
        match self {
            Self::String(_)
            | Self::Bytes(_)
            | Self::BinaryLiteral(_)
            | Self::Bit(_)
            | Self::Json(_) => {}
            Self::Int(_) | Self::UInt(_) | Self::Time(_) | Self::Duration(_) => {
                diagnostics.numeric_overflow(converted.event.as_ref());
            }
            Self::Real(_) | Self::Float32(_) | Self::Enum(..) | Self::Set(..)
                if converted.event.is_some() =>
            {
                let value = match self {
                    Self::Real(value) | Self::Float32(value) => *value,
                    Self::Enum(value, _) => value.to_number(),
                    Self::Set(value, _) => value.to_number(),
                    _ => unreachable!(),
                };
                diagnostics.error(|| {
                    ERR_OVERFLOW.generate(format!(
                        "constant {} overflows {}",
                        crate::format_float_g_shortest(crate::round_float(value)),
                        crate::type_str(target),
                    ))
                });
            }
            Self::Decimal(value) if converted.event.is_some() => {
                if value.round_to_int().1.is_some() {
                    diagnostics.error(|| ERR_OVERFLOW.clone());
                } else {
                    diagnostics.numeric_overflow(converted.event.as_ref());
                }
            }
            _ => diagnostics.unhandled(converted.event.as_ref()),
        }
        Ok(converted)
    }

    fn convert_to_unsigned_reported(
        &self,
        target: FieldTypeCode,
        flags: ConversionFlags,
        diagnostics: &mut Diagnostics<'_, '_>,
    ) -> Result<Converted<u64>, DatumValueError> {
        let upper = integer_unsigned_upper_bound(target);
        let converted = match self {
            Self::Int(value) => crate::convert::converted_result(convert_int_to_uint(flags, *value, upper, target)),
            Self::UInt(value) => crate::convert::converted_result(convert_uint_to_uint(*value, upper, target)),
            Self::Real(value) | Self::Float32(value) => {
                crate::convert::converted_result(convert_float_to_uint(flags, *value, upper, target))
            }
            Self::String(_) | Self::Bytes(_) => {
                let parsed = crate::convert::str_to_uint_reported(
                    self.go_bytes(),
                    false,
                    flags.truncate_as_warning() || flags.ignore_truncate_err(),
                    diagnostics,
                );
                let bounded = crate::convert::converted_result(convert_uint_to_uint(parsed.value, upper, target));
                // Go unsigned conversion gives a width error precedence over
                // the prefix/parser error, while preserving any warning.
                if let Some(ScalarConversionEvent::Overflow(ScalarConversionError::Overflow {
                    value,
                    target,
                })) = &bounded.event
                {
                    diagnostics.replace_error(|| {
                        ERR_OVERFLOW.generate(format!(
                            "constant {value} overflows {}",
                            crate::type_str(*target)
                        ))
                    });
                }
                Converted {
                    value: bounded.value,
                    event: prefer_event(parsed.event, bounded.event),
                }
            }
            Self::Time(value) => decimal_to_unsigned(&value.to_number(), upper, target),
            Self::Duration(value) => decimal_to_unsigned(&value.to_number(), upper, target),
            Self::Decimal(value) => decimal_to_unsigned(value, upper, target),
            Self::Enum(value, _) => crate::convert::converted_result(convert_float_to_uint(
                flags,
                value.to_number(),
                upper,
                target,
            )),
            Self::Set(value, _) => crate::convert::converted_result(convert_float_to_uint(
                flags,
                value.to_number(),
                upper,
                target,
            )),
            Self::BinaryLiteral(value) | Self::Bit(value) => {
                let (integer, failed) = diagnostics.binary_integer(value, flags);
                if failed {
                    // Go keeps MaxUint64 and skips target bounds on error.
                    Converted {
                        value: integer,
                        event: Some(ScalarConversionEvent::Truncated),
                    }
                } else {
                    let bounded = crate::convert::converted_result(convert_uint_to_uint(integer, upper, target));
                    diagnostics.numeric_overflow(bounded.event.as_ref());
                    bounded
                }
            }
            Self::Json(value) => {
                let converted =
                    crate::convert::json_to_int_reported(value, true, target, flags, diagnostics);
                Converted {
                    value: converted.value as u64,
                    event: converted.event,
                }
            }
            _ => {
                return Err(DatumValueError::Unsupported(
                    self.kind(),
                    "unsigned integer",
                ))
            }
        };
        match self {
            Self::String(_)
            | Self::Bytes(_)
            | Self::BinaryLiteral(_)
            | Self::Bit(_)
            | Self::Json(_) => {}
            Self::Int(_)
            | Self::UInt(_)
            | Self::Real(_)
            | Self::Float32(_)
            | Self::Decimal(_)
            | Self::Enum(..)
            | Self::Set(..)
            | Self::Time(_)
            | Self::Duration(_) => {
                diagnostics.numeric_overflow(converted.event.as_ref());
            }
            _ => diagnostics.unhandled(converted.event.as_ref()),
        }
        Ok(converted)
    }

    fn convert_to_decimal_target(
        &self,
        target: &FieldType,
        flags: ConversionFlags,
        diagnostics: &mut Diagnostics<'_, '_>,
    ) -> Result<Converted<Self>, DatumValueError> {
        use crate::MyDecimal;
        let parsed = match self {
            Self::Real(value) => Some(MyDecimal::from_float64(*value)),
            Self::Float32(value) => Some(MyDecimal::from_float64(f64::from(*value as f32))),
            Self::String(value) => Some(MyDecimal::from_string(value.bytes())),
            Self::Bytes(value) => Some(MyDecimal::from_string(value)),
            // Datum.ConvertTo uses ToNumber (float64), unlike ToDecimal's
            // direct unsigned conversion used by other callers.
            Self::Enum(value, _) => Some(MyDecimal::from_float64(value.value() as f64)),
            Self::Set(value, _) => Some(MyDecimal::from_float64(value.value() as f64)),
            _ => None,
        };
        let converted = if let Some((value, error)) = parsed {
            let value = Decimal::from_my_decimal(&value);
            let event = error.map(|error| {
                diagnostics.error(|| {
                    crate::convert::decimal_conversion_error(
                        error,
                        self.as_raw_bytes().unwrap_or_default(),
                    )
                });
                if matches!(error, crate::DecimalError::Overflow) {
                    overflow_event(value.to_string(), target.code())
                } else {
                    ScalarConversionEvent::Truncated
                }
            });
            Converted { value, event }
        } else {
            match self {
                Self::BinaryLiteral(value) | Self::Bit(value) => {
                    let (integer, failed) = diagnostics.binary_integer(value, flags);
                    Converted {
                        value: Decimal::from_uint(integer),
                        event: failed.then_some(ScalarConversionEvent::Truncated),
                    }
                }
                Self::Json(value) => {
                    let converted = crate::convert::json_to_decimal_reported(value, diagnostics);
                    if converted.event.is_some()
                        && !flags.ignore_truncate_err()
                        && !flags.truncate_as_warning()
                    {
                        return Ok(Converted {
                            value: Self::Null,
                            event: converted.event,
                        });
                    }
                    converted
                }
                Self::Int(_)
                | Self::UInt(_)
                | Self::Decimal(_)
                | Self::Time(_)
                | Self::Duration(_) => self.to_decimal()?,
                _ => {
                    if !diagnostics.enabled() {
                        return Err(DatumValueError::Unsupported(self.kind(), "decimal"));
                    }
                    diagnostics.invalid_conversion(self.kind(), target.code());
                    return Ok(exact(Self::Null));
                }
            }
        };
        if !diagnostics.enabled()
            && target.flen() != UNSPECIFIED_LENGTH
            && target.decimal() != UNSPECIFIED_LENGTH
            && target.flen() < target.decimal()
        {
            return Err(DatumValueError::Comparison(
                "For float(M,D), double(M,D) or decimal(M,D), M must be >= D".to_owned(),
            ));
        }
        let original = converted.value;
        let produced = produce_decimal_reported(original.clone(), target, diagnostics);
        let (mut value, mut event) = match produced {
            Some(produced) => (produced.value, converted.event.or(produced.event)),
            None => (
                original.clone(),
                converted.event.or(Some(ScalarConversionEvent::Truncated)),
            ),
        };
        // Go FromUint(0) keeps the negative sign in the production result.
        // Table conversion subsequently replaces it with zeroMyDecimal and
        // reports overflow; expression production keeps its separate policy.
        if target.is_unsigned() && value.is_negative() {
            diagnostics.error(|| decimal_target_overflow(target));
            value = Decimal::from_int(0);
            event = event
                .filter(|event| !matches!(event, ScalarConversionEvent::RoundedToScale))
                .or_else(|| Some(overflow_event(original.to_string(), target.code())));
        }
        // Go `convertToMysqlDecimal` opens with
        // `ret.SetLength(target.GetFlen()); ret.SetFrac(target.GetDecimal())`,
        // and the row-v2 encoder hands that pair to `codec.EncodeDecimal`. The
        // declared shape decides the stored byte width, so it must survive the
        // conversion even though the value itself never learns it. Stamping is
        // skipped when the target leaves either half unspecified, because a
        // `-1` written into Go's `uint32`/`uint16` fields is garbage no real
        // column produces: every DECIMAL column carries a resolved `(M, D)`.
        if target.flen() != UNSPECIFIED_LENGTH && target.decimal() != UNSPECIFIED_LENGTH {
            value = value.with_declared_shape(target.flen(), target.decimal());
        }
        Ok(Converted {
            value: Self::new_decimal(value),
            event,
        })
    }

    /// Go `Datum.convertToMysqlTime` and `Datum.convertToMysqlTimestamp`.
    /// Calendar parser warnings and the final error have different owners:
    /// preserve both until table or expression policy handles the returned
    /// value.
    fn convert_to_mysql_time(
        &self,
        target: &FieldType,
        flags: ConversionFlags,
        zone: &SessionTimeZone,
        diagnostics: &mut Diagnostics<'_, '_>,
    ) -> Result<Converted<Self>, DatumValueError> {
        let to = MysqlTimeTarget {
            kind: TimeType::from(target.code()),
            fsp: if target.decimal() == UNSPECIFIED_LENGTH { 0 } else { target.decimal() },
            flags,
            zone,
        };
        let text = match self {
            Self::Time(value) => return to.convert_time(value, diagnostics),
            Self::Duration(value) => return to.convert_duration(value, diagnostics),
            Self::String(_) | Self::Bytes(_) => Cow::Borrowed(self.go_bytes()),
            Self::Json(value) => Cow::Owned(value.unquote()?.into_bytes()),
            Self::Int(_) | Self::Decimal(_) => {
                Cow::Owned(self.sql_string().map_err(conversion_error)?.into_bytes())
            }
            Self::UInt(_) if to.kind != TimeType::Timestamp => {
                Cow::Owned(self.sql_string().map_err(conversion_error)?.into_bytes())
            }
            _ => {
                if !diagnostics.enabled() {
                    return Err(DatumValueError::Unsupported(self.kind(), "time"));
                }
                diagnostics.invalid_conversion(self.kind(), target.code());
                return Ok(Converted {
                    value: Self::Null,
                    event: Some(ScalarConversionEvent::Truncated),
                });
            }
        };
        to.parse(self, &text, diagnostics)
    }

    fn convert_to_duration_target(
        &self,
        target: &FieldType,
        flags: ConversionFlags,
        zone: &SessionTimeZone,
        diagnostics: &mut Diagnostics<'_, '_>,
    ) -> Result<Converted<Self>, DatumValueError> {
        let fsp = if target.decimal() == UNSPECIFIED_LENGTH {
            0
        } else {
            target.decimal()
        };
        match self {
            Self::Time(value) => {
                return value
                    .to_duration()
                    .map_err(conversion_error)?
                    .round_frac(fsp)
                    .map(|v| exact(Self::new_duration(v)))
                    .map_err(conversion_error)
            }
            Self::Duration(value) => {
                return value
                    .round_frac(fsp)
                    .map(|v| exact(Self::new_duration(v)))
                    .map_err(conversion_error)
            }
            _ => {}
        }
        let text = match self {
            Self::String(_) | Self::Bytes(_) => Cow::Borrowed(self.go_bytes()),
            Self::Json(value) => Cow::Owned(value.unquote()?.into_bytes()),
            Self::Int(_) | Self::UInt(_) | Self::Real(_) | Self::Float32(_) | Self::Decimal(_) => {
                let text = self.sql_string().map_err(conversion_error)?;
                // Datum.ConvertTo has a numeric admission step before
                // ParseDuration; expression cast signatures deliberately do not.
                let number = self.convert_to_signed_reported(
                    FieldTypeCode::LongLong,
                    flags,
                    zone,
                    diagnostics,
                )?;
                if diagnostics.error.is_some()
                    || matches!(number.event, Some(ScalarConversionEvent::Overflow(_)))
                {
                    return Ok(Converted {
                        value: Self::Null,
                        event: number.event,
                    });
                }
                const MAX_DURATION: i64 = 838 * 10000 + 59 * 100 + 59;
                if (number.value > MAX_DURATION && number.value < 10_000_000_000)
                    || number.value < -MAX_DURATION
                {
                    diagnostics.error(|| {
                        crate::types_errors::ERR_WRONG_VALUE
                            .generate(crate::types_errors::wrong_value_text("time", &text))
                    });
                    return Ok(Converted {
                        value: if number.value > 0 {
                            Self::new_duration(MySqlDuration::maximum(0).map_err(conversion_error)?)
                        } else {
                            Self::Null
                        },
                        event: Some(ScalarConversionEvent::Truncated),
                    });
                }
                Cow::Owned(text.into_bytes())
            }
            _ => {
                if !diagnostics.enabled() {
                    return Err(DatumValueError::Unsupported(self.kind(), "duration"));
                }
                diagnostics.invalid_conversion(self.kind(), target.code());
                return Ok(exact(Self::Null));
            }
        };
        // Go `parseDatetime` appends this warning itself.
        let parsed = crate::parse_duration_in_context(&text, fsp, flags, zone, |message| {
            diagnostics.warn(|| ERR_TRUNCATED_WRONG_VALUE.generate(message.to_owned()));
        });
        let converted = match parsed {
            Ok(converted) => converted,
            Err(error) => {
                if !diagnostics.enabled() {
                    return Err(conversion_error(error));
                }
                Converted {
                    value: MySqlDuration::from_raw_parts(0, 0),
                    event: Some(ScalarConversionEvent::Truncated),
                }
            }
        };
        if converted.event.is_some() {
            // Return the raw error beside the value; table.CastColumnValue
            // applies HandleTruncate and each write caller completes its text.
            diagnostics.error(|| {
                ERR_TRUNCATED_WRONG_VALUE
                    .generate(crate::types_errors::truncated_wrong_value_text("time", String::from_utf8_lossy(&text)))
            });
        }
        Ok(map_converted(Self::new_duration)(converted))
    }

    fn convert_to_year(
        &self,
        flags: ConversionFlags,
        zone: &SessionTimeZone,
        diagnostics: &mut Diagnostics<'_, '_>,
    ) -> Result<Converted<Self>, DatumValueError> {
        let (year, adjust_zero, event) = match self {
            Self::String(_) | Self::Bytes(_) => {
                let text = self.go_bytes();
                let trimmed = trim_space(text);
                let converted = crate::convert::str_to_int_reported(
                    trimmed,
                    false,
                    flags.truncate_as_warning() || flags.ignore_truncate_err(),
                    diagnostics,
                );
                if diagnostics.error.is_some() {
                    return Ok(Converted {
                        value: Self::Int(0),
                        event: converted.event,
                    });
                }
                (
                    converted.value,
                    text.len() != 4 && converted.value == 0 && trimmed.starts_with(b"0"),
                    converted.event,
                )
            }
            Self::Time(value) => (i64::from(value.core_time().year()), false, None),
            Self::Duration(value) => {
                let converted = value
                    .convert_to_year_with_event(
                        session_now(zone),
                        flags.cast_time_to_year_through_concat(),
                    )
                    .map_err(conversion_error)?;
                if converted.event.is_some() {
                    diagnostics.error(|| crate::types_errors::ERR_WARN_DATA_OUT_OF_RANGE.clone());
                }
                return Ok(map_converted(Self::Int)(converted));
            }
            Self::Json(value) => {
                let converted = crate::convert::json_to_int_reported(
                    value,
                    false,
                    FieldTypeCode::LongLong,
                    flags,
                    diagnostics,
                );
                if diagnostics.error.is_some() {
                    return Ok(Converted {
                        value: Self::Int(0),
                        event: converted.event,
                    });
                }
                (converted.value, false, converted.event)
            }
            _ => {
                let converted = self
                    .convert_to_signed_reported(FieldTypeCode::LongLong, flags, zone, diagnostics)
                    .unwrap_or_else(|_| {
                        diagnostics.invalid_conversion(self.kind(), FieldTypeCode::Year);
                        Converted {
                            value: 0,
                            event: Some(ScalarConversionEvent::Truncated),
                        }
                    });
                if diagnostics.error.is_some() {
                    diagnostics.invalid_conversion(self.kind(), FieldTypeCode::Year);
                    return Ok(Converted {
                        value: Self::Int(0),
                        event: converted.event,
                    });
                }
                (converted.value, false, converted.event)
            }
        };
        let adjusted = crate::time_parse::adjust_year_with_event(year, adjust_zero);
        if adjusted.event.is_some() {
            diagnostics.error(|| crate::types_errors::ERR_WARN_DATA_OUT_OF_RANGE.clone());
        }
        Ok(Converted {
            value: Self::Int(adjusted.value),
            event: prefer_event(event, adjusted.event),
        })
    }

    fn convert_to_enum(
        &self,
        target: &FieldType,
        flags: ConversionFlags,
        diagnostics: &mut Diagnostics<'_, '_>,
    ) -> Result<Converted<Self>, DatumValueError> {
        let parsed = target.with_elems_visible(|elements| match self {
            Self::String(value) => {
                parse_enum(elements, value.bytes(), target.runtime_collator()).ok()
            }
            Self::Bytes(value) => {
                parse_enum(elements, value.as_slice(), target.runtime_collator()).ok()
            }
            Self::BinaryLiteral(value) => {
                parse_enum(elements, value.as_bytes(), target.runtime_collator()).ok()
            }
            Self::Enum(value, _) if value.value() == 0 => Some(crate::MysqlEnum::default()),
            Self::Enum(value, _) => {
                parse_enum(elements, value.name(), target.runtime_collator()).ok()
            }
            Self::Set(value, _) => {
                parse_enum(elements, value.name(), target.runtime_collator()).ok()
            }
            _ => match self.convert_to_unsigned_reported(target.code(), flags, diagnostics) {
                Ok(number) if diagnostics.error.is_none() => {
                    parse_enum_value(elements, number.value).ok()
                }
                _ => None,
            },
        });
        Ok(match parsed {
            Some(value) => exact(Self::new_enum(value, target.collation())),
            None => {
                // Go wraps the source error in ErrTruncated; the SQL cause is
                // 1265, while already-emitted source warnings remain intact.
                diagnostics.replace_error(|| ERR_TRUNCATED.clone());
                Converted {
                    value: Self::new_enum(crate::MysqlEnum::default(), target.collation()),
                    event: Some(ScalarConversionEvent::Truncated),
                }
            }
        })
    }

    fn convert_to_set(
        &self,
        target: &FieldType,
        flags: ConversionFlags,
        diagnostics: &mut Diagnostics<'_, '_>,
    ) -> Result<Converted<Self>, DatumValueError> {
        if matches!(self, Self::VectorFloat32(_)) {
            diagnostics.invalid_conversion(self.kind(), FieldTypeCode::Set);
            return Ok(Converted {
                value: Self::Null,
                event: Some(ScalarConversionEvent::Truncated),
            });
        }
        let parsed = target.with_elems_visible(|elements| match self {
            Self::String(value) => {
                parse_set(elements, value.bytes(), target.runtime_collator()).ok()
            }
            Self::Bytes(value) => {
                parse_set(elements, value.as_slice(), target.runtime_collator()).ok()
            }
            Self::BinaryLiteral(value) => {
                parse_set(elements, value.as_bytes(), target.runtime_collator()).ok()
            }
            Self::Enum(value, _) => {
                parse_set(elements, value.name(), target.runtime_collator()).ok()
            }
            Self::Set(value, _) => {
                parse_set(elements, value.name(), target.runtime_collator()).ok()
            }
            _ => match self.convert_to_unsigned_reported(target.code(), flags, diagnostics) {
                Ok(number) if diagnostics.error.is_none() => {
                    parse_set_value(elements, number.value).ok()
                }
                _ => None,
            },
        });
        Ok(match parsed {
            Some(value) => exact(Self::new_set(value, target.collation())),
            None => {
                diagnostics.replace_error(|| ERR_TRUNCATED.clone());
                Converted {
                    value: Self::new_set(crate::MysqlSet::default(), target.collation()),
                    event: Some(ScalarConversionEvent::Truncated),
                }
            }
        })
    }

    fn convert_to_bit(
        &self,
        target: &FieldType,
        flags: ConversionFlags,
        diagnostics: &mut Diagnostics<'_, '_>,
    ) -> Result<Converted<Self>, DatumValueError> {
        let converted = match self {
            Self::String(_) | Self::Bytes(_) => {
                let bytes = match self {
                    Self::String(value) => value.bytes(),
                    Self::Bytes(value) => value.as_slice(),
                    _ => unreachable!(),
                };
                let (value, failed) =
                    diagnostics.binary_integer(&BinaryLiteral::from(bytes), flags);
                Converted {
                    value,
                    event: failed.then_some(ScalarConversionEvent::Truncated),
                }
            }
            Self::Int(value) => Self::UInt(*value as u64).convert_to_unsigned_reported(
                target.code(),
                flags,
                diagnostics,
            )?,
            _ => self
                .convert_to_unsigned_reported(target.code(), flags, diagnostics)
                .unwrap_or_else(|_| {
                    diagnostics.invalid_conversion(self.kind(), target.code());
                    Converted {
                        value: 0,
                        event: Some(ScalarConversionEvent::Truncated),
                    }
                }),
        };
        let flen = target.flen();
        if flen <= 0 || flen >= 128 {
            diagnostics.replace_error(|| {
                ERR_DATA_TOO_LONG.generate(format!("Data Too Long, field len {flen}"))
            });
            return Ok(Converted {
                value: Self::Null,
                event: Some(ScalarConversionEvent::Truncated),
            });
        }
        let mut value = converted.value;
        let mut event = converted.event;
        if flen < 64 && value >= (1_u64 << flen) {
            value = (1_u64 << flen) - 1;
            event = Some(ScalarConversionEvent::Truncated);
            diagnostics.replace_error(|| {
                ERR_DATA_TOO_LONG.generate(format!("Data Too Long, field len {flen}"))
            });
        }
        // Go's constructor panics above eight bytes. Keep Rust's checked
        // width instead of introducing a panic for an invalid SQL BIT type.
        let width = BinaryLiteralWidth::try_from(((flen + 7) / 8) as u8)
            .map_err(|error| DatumValueError::Comparison(error.to_string()))?;
        Ok(Converted {
            value: Self::new_mysql_bit(BinaryLiteral::from_uint(value, Some(width))),
            event,
        })
    }

    fn convert_to_json_target(&self) -> Result<Converted<Self>, DatumValueError> {
        let json = match self {
            Self::String(_) | Self::Bytes(_) | Self::Enum(..) | Self::Set(..) => {
                BinaryJSON::parse(&tidb_goruntime::go_utf8_text(self.go_bytes()))?
            }
            Self::BinaryLiteral(_) => return Err(DatumValueError::InvalidJsonCharset),
            Self::Json(value) => value.clone(),
            _ => self.to_mysql_json()?,
        };
        Ok(exact(Self::new_json(json)))
    }

    /// Go `Datum.convertToVectorFloat32`.
    fn convert_to_vector_float32(
        &self,
        target: &FieldType,
        diagnostics: &mut Diagnostics<'_, '_>,
    ) -> Result<Converted<Self>, DatumValueError> {
        let value = match self {
            Self::VectorFloat32(value) => value.clone(),
            Self::String(value) => VectorFloat32::parse(&String::from_utf8_lossy(value.bytes()))
                .map_err(|error| DatumValueError::Comparison(error.to_string()))?,
            Self::Bytes(value) => VectorFloat32::parse(&String::from_utf8_lossy(value))
                .map_err(|error| DatumValueError::Comparison(error.to_string()))?,
            _ => {
                if !diagnostics.enabled() {
                    return Err(DatumValueError::Unsupported(self.kind(), "vector float32"));
                }
                diagnostics.invalid_conversion(self.kind(), target.code());
                return Ok(exact(Self::Null));
            }
        };
        let expected = (target.flen() != UNSPECIFIED_LENGTH)
            .then(|| usize::try_from(target.flen()).unwrap_or(usize::MAX));
        value
            .check_dims_fit_column(expected)
            .map_err(|error| DatumValueError::Comparison(error.to_string()))?;
        Ok(exact(Self::new_vector_float32(value)))
    }
}

/// Go `ProduceDecWithSpecifiedTp`, distinct from `Datum.ConvertTo(DECIMAL)`.
/// Scale loss is a direct warning; overflow is returned for statement policy.
pub fn produce_dec_with_specified_tp(
    value: Decimal,
    target: &FieldType,
    context: &crate::ConversionContext<'_>,
) -> DatumConversion {
    let mut diagnostics = Diagnostics::new(Some(context));
    let produced = produce_decimal_reported(value, target, &mut diagnostics);
    DatumConversion {
        value: produced.map_or(Datum::Null, |produced| Datum::Decimal(produced.value)),
        error: diagnostics.error,
    }
}

/// Common value production; callers retain their source errors and completion.
/// Go returns nil for invalid M,D, allowing table conversion to keep its source.
fn produce_decimal_reported(
    mut value: Decimal,
    target: &FieldType,
    diagnostics: &mut Diagnostics<'_, '_>,
) -> Option<Converted<Decimal>> {
    let mut event = None;
    if target.flen() != UNSPECIFIED_LENGTH && target.decimal() != UNSPECIFIED_LENGTH {
        if target.flen() < target.decimal() {
            diagnostics.error(|| {
                crate::types_errors::ERR_M_BIGGER_THAN_D.generate(
                    "For float(M,D), double(M,D) or decimal(M,D), M must be >= D".to_owned(),
                )
            });
            return None;
        }
        let (flen, decimal) = (target.flen() as i32, target.decimal() as i32);
        let old = (value.storage_scale() as i32 > decimal).then_some(value);
        if value.storage_scale() as i32 != decimal {
            // Go leaves the error to the check of the integer digits below.
            value = value.round_to_scale(decimal);
        }
        // The integer digits count after the rounding: "99.9999" becomes
        // "100.000" at scale 3.
        if flen - decimal < value.significant_integer_digits() {
            diagnostics.error(|| decimal_target_overflow(target));
            value = Decimal::new_max_or_min_dec(value.is_negative(), flen, decimal);
            event = Some(overflow_event(value.to_string(), target.code()));
        } else if let Some(old) = old.filter(|old| *old != value) {
            diagnostics.warn(|| {
                ERR_TRUNCATED_WRONG_VALUE
                    .generate(crate::types_errors::truncated_wrong_value_text("DECIMAL", &old))
            });
            event = Some(ScalarConversionEvent::RoundedToScale);
        }
    }
    if target.is_unsigned() && value.is_negative() {
        value = value.unsigned_production_zero();
    }
    Some(Converted { value, event })
}

/// Source `ProduceFloatWithSpecifiedTp`.
pub fn produce_float_with_specified_tp(value: f64, target: &FieldType) -> Converted<f64> {
    produce_float_reported(value, target, &mut Diagnostics::new(None))
}

/// Go float production with its original error, without general Datum conversion.
pub fn produce_float_with_type_in_context(
    value: f64,
    target: &FieldType,
    context: &crate::ConversionContext<'_>,
) -> DatumConversion {
    let mut diagnostics = Diagnostics::new(Some(context));
    let produced = produce_float_reported(value, target, &mut diagnostics);
    DatumConversion {
        value: Datum::Real(produced.value),
        error: diagnostics.error,
    }
}

fn produce_float_reported(
    value: f64,
    target: &FieldType,
    diagnostics: &mut Diagnostics<'_, '_>,
) -> Converted<f64> {
    if value.is_nan() {
        diagnostics.error(|| float_target_overflow(value, target));
        return Converted {
            value: 0.0,
            event: Some(overflow_event(value.to_string(), target.code())),
        };
    }
    if value.is_infinite() {
        diagnostics.error(|| float_target_overflow(value, target));
        return Converted {
            value,
            event: Some(overflow_event(value.to_string(), target.code())),
        };
    }
    let mut value = value;
    let mut event = None;
    if target.flen() != UNSPECIFIED_LENGTH && target.decimal() != UNSPECIFIED_LENGTH {
        match truncate_float(value, target.flen() as i32, target.decimal() as i32) {
            Ok(produced) => value = produced,
            Err((produced, error)) => {
                value = produced;
                event = Some(ScalarConversionEvent::Overflow(
                    ScalarConversionError::Overflow {
                        value: error.to_string(),
                        target: target.code(),
                    },
                ));
            }
        }
    }
    if target.is_unsigned() && value < 0.0 {
        diagnostics.error(|| float_target_overflow(value, target));
        return Converted {
            value: 0.0,
            event: Some(overflow_event(value.to_string(), target.code())),
        };
    }
    if event.is_some() {
        diagnostics.error(|| ERR_OVERFLOW.generate("DOUBLE value is out of range in ''"));
        // Go returns TruncateFloat's value/error before applying the FLOAT
        // storage range. The enclosing conversion still casts this to f32.
        return Converted { value, event };
    }
    if matches!(target.code(), FieldTypeCode::Float)
        && !(-f64::from(f32::MAX)..=f64::from(f32::MAX)).contains(&value)
    {
        let source = value;
        diagnostics.error(|| float_target_overflow(source, target));
        value = if value.is_sign_positive() {
            f64::from(f32::MAX)
        } else {
            -f64::from(f32::MAX)
        };
        event = Some(overflow_event(source.to_string(), target.code()));
    }
    Converted { value, event }
}

/// Source `ProduceStrWithSpecifiedTp`, retaining truncation as an event.
pub fn produce_string_with_type(
    value: Vec<u8>,
    target: &FieldType,
    pad_zero: bool,
) -> Result<Converted<Vec<u8>>, DatumValueError> {
    produce_string_reported(value, target, pad_zero, &mut Diagnostics::new(None))
}

/// Go `ProduceStrWithSpecifiedTp` with statement diagnostics, without the
/// charset conversion performed by general `Datum.ConvertTo`. Callers choose
/// whether fixed binary targets should be padded after checking allocation limits.
pub fn produce_str_with_specified_tp(
    value: Vec<u8>,
    target: &FieldType,
    pad_zero: bool,
    context: &crate::ConversionContext<'_>,
) -> Result<DatumConversion, DatumValueError> {
    let mut diagnostics = Diagnostics::new(Some(context));
    let produced = produce_string_reported(value, target, pad_zero, &mut diagnostics)?;
    Ok(DatumConversion {
        value: if target.charset() == Charset::Binary {
            Datum::new_bytes_datum(produced.value)
        } else {
            Datum::new_collation_string_datum(produced.value, target.collation())
        },
        error: diagnostics.error,
    })
}

fn produce_string_reported(
    mut value: Vec<u8>,
    target: &FieldType,
    pad_zero: bool,
    diagnostics: &mut Diagnostics<'_, '_>,
) -> Result<Converted<Vec<u8>>, DatumValueError> {
    let flen = target.flen();
    if flen < 0 {
        return Ok(exact(value));
    }
    let flen = flen as usize;
    let binary = target.charset() == Charset::Binary;
    let byte_limited = binary || target.code().is_type_blob();
    let split = if byte_limited {
        (value.len() > flen).then(|| {
            if binary {
                flen
            } else {
                complete_utf8_prefix(&value, flen)
            }
        })
    } else if value.len() <= flen && value.is_ascii() {
        None
    } else {
        utf8_split_at(&value, flen)?
    };
    let mut event = None;
    if let Some(split) = split {
        // Only the error path needs the original logical length for messages.
        let data_len = if byte_limited || !diagnostics.enabled() {
            value.len()
        } else {
            crate::collation::go_rune_count(&value)
        };
        let overflow = &value[split..];
        let whitespace_only = overflow
            .iter()
            .all(|byte| matches!(byte, b' ' | b'\t' | b'\n' | b'\r'));
        if whitespace_only && !binary && target.code().is_type_char() {
            if matches!(target.code(), FieldTypeCode::Varchar) {
                diagnostics.warn(|| {
                    ERR_TRUNCATED.generate(format!(
                        "Data truncated, field len {flen}, data len {data_len}",
                    ))
                });
                event = Some(ScalarConversionEvent::Truncated);
            }
        } else {
            diagnostics.truncate(|| {
                ERR_DATA_TOO_LONG.generate(format!(
                    "Data Too Long, field len {flen}, data len {data_len}",
                ))
            });
            event = Some(ScalarConversionEvent::Truncated);
        }
        value.truncate(split);
    }
    if pad_zero && binary && matches!(target.code(), FieldTypeCode::String) && value.len() < flen {
        value.resize(flen, 0);
    }
    Ok(Converted { value, event })
}

fn float_target_overflow(value: f64, target: &FieldType) -> TerrorError {
    ERR_OVERFLOW.generate(format!(
        "constant {} overflows {}",
        crate::format_float_g_shortest(value),
        crate::type_str(target.code()),
    ))
}

fn decimal_target_overflow(target: &FieldType) -> TerrorError {
    ERR_OVERFLOW.generate(crate::types_errors::overflow_text("DECIMAL", format_args!("({}, {})", target.flen(), target.decimal())))
}

/// Source `GetMaxValue`.
pub fn get_max_value(target: &FieldType) -> Datum {
    match target.code() {
        code @ (FieldTypeCode::Tiny
        | FieldTypeCode::Short
        | FieldTypeCode::Int24
        | FieldTypeCode::Long
        | FieldTypeCode::LongLong) => {
            if target.is_unsigned() {
                Datum::UInt(integer_unsigned_upper_bound(code))
            } else {
                Datum::Int(integer_signed_upper_bound(code))
            }
        }
        FieldTypeCode::Float => Datum::Float32(f64::from(crate::get_max_float(
            target.flen() as i32,
            target.decimal() as i32,
        ) as f32)),
        FieldTypeCode::Double => Datum::Real(crate::get_max_float(
            target.flen() as i32,
            target.decimal() as i32,
        )),
        FieldTypeCode::String
        | FieldTypeCode::Varchar
        | FieldTypeCode::VarString
        | FieldTypeCode::Blob
        | FieldTypeCode::TinyBlob
        | FieldTypeCode::MediumBlob
        | FieldTypeCode::LongBlob => Datum::new_collation_string_datum([250], target.collation()),
        FieldTypeCode::NewDecimal => {
            Datum::new_decimal(max_or_min_decimal_of(false, target))
        }
        FieldTypeCode::Duration => {
            Datum::new_duration(MySqlDuration::maximum(0).expect("FSP zero is valid"))
        }
        FieldTypeCode::Date | FieldTypeCode::Datetime => Datum::new_time(
            Time::new(
                CoreTime::from_date(9999, 12, 31, 23, 59, 59, 999_999),
                if matches!(target.code(), FieldTypeCode::Date) {
                    TimeType::Date
                } else {
                    TimeType::DateTime
                },
                0,
            )
            .expect("source maximum datetime is valid"),
        ),
        FieldTypeCode::Timestamp => Datum::new_time(
            Time::new(
                CoreTime::from_date(2038, 1, 19, 3, 14, 7, 999_999),
                TimeType::Timestamp,
                0,
            )
            .expect("source maximum timestamp is valid"),
        ),
        _ => Datum::Null,
    }
}

/// Source `GetMinValue`.
pub fn get_min_value(target: &FieldType) -> Datum {
    match target.code() {
        code @ (FieldTypeCode::Tiny
        | FieldTypeCode::Short
        | FieldTypeCode::Int24
        | FieldTypeCode::Long
        | FieldTypeCode::LongLong) => {
            if target.is_unsigned() {
                Datum::UInt(0)
            } else {
                Datum::Int(integer_signed_lower_bound(code))
            }
        }
        FieldTypeCode::Float => Datum::Float32(-f64::from(crate::get_max_float(
            target.flen() as i32,
            target.decimal() as i32,
        ) as f32)),
        FieldTypeCode::Double => Datum::Real(-crate::get_max_float(
            target.flen() as i32,
            target.decimal() as i32,
        )),
        FieldTypeCode::String
        | FieldTypeCode::Varchar
        | FieldTypeCode::VarString
        | FieldTypeCode::Blob
        | FieldTypeCode::TinyBlob
        | FieldTypeCode::MediumBlob
        | FieldTypeCode::LongBlob => Datum::new_collation_string_datum([1], target.collation()),
        FieldTypeCode::NewDecimal => Datum::new_decimal(max_or_min_decimal_of(true, target)),
        FieldTypeCode::Duration => Datum::new_duration(
            MySqlDuration::from_nanoseconds(crate::MIN_TIME_NANOS, 0)
                .expect("source minimum duration is valid"),
        ),
        FieldTypeCode::Date | FieldTypeCode::Datetime => Datum::new_time(
            Time::new(
                CoreTime::from_date(1, 1, 1, 0, 0, 0, 0),
                if matches!(target.code(), FieldTypeCode::Date) {
                    TimeType::Date
                } else {
                    TimeType::DateTime
                },
                0,
            )
            .expect("source minimum datetime is valid"),
        ),
        FieldTypeCode::Timestamp => Datum::new_time(
            Time::new(
                CoreTime::from_date(1970, 1, 1, 0, 0, 1, 0),
                TimeType::Timestamp,
                0,
            )
            .expect("source minimum timestamp is valid"),
        ),
        _ => Datum::Null,
    }
}

/// Source `ChangeReverseResultByUpperLowerBound`.
pub fn change_reverse_result_by_upper_lower_bound(
    target: &FieldType,
    result: &Datum,
    rounding: RoundingType,
    flags: ConversionFlags,
) -> Result<Converted<Datum>, DatumValueError> {
    let mut converted = result.convert_to(target, flags)?;
    if matches!(converted.event, Some(ScalarConversionEvent::Overflow(_))) {
        return Ok(converted);
    }
    let source_bound = source_kind_bound(result, rounding);
    if converted
        .value
        .compare(
            &source_bound,
            source_bound.collation().unwrap_or(Collation::Binary),
        )?
        .is_eq()
    {
        converted.value = match rounding {
            RoundingType::Ceiling => get_max_value(target),
            RoundingType::Floor => get_min_value(target),
        };
    } else if matches!(rounding, RoundingType::Ceiling) {
        converted.value = increment_for_reverse(converted.value, target);
    }
    Ok(converted)
}

fn source_kind_bound(source: &Datum, rounding: RoundingType) -> Datum {
    let maximum = matches!(rounding, RoundingType::Ceiling);
    match source {
        Datum::Int(_) => Datum::Int(if maximum { i64::MAX } else { i64::MIN }),
        Datum::UInt(_) => Datum::UInt(if maximum { u64::MAX } else { 0 }),
        Datum::Float32(_) => Datum::Float32(if maximum {
            f64::from(f32::MAX)
        } else {
            -f64::from(f32::MAX)
        }),
        Datum::Real(_) => Datum::Real(if maximum { f64::MAX } else { -f64::MAX }),
        Datum::Decimal(value) => {
            // Go takes the integer digits for the scale of the bound.
            let digits_int = i32::from(value.digits_int());
            let flen = digits_int + i32::from(value.digits_frac());
            Datum::new_decimal(Decimal::new_max_or_min_dec(
                !maximum,
                flen.min(tidb_mysql::consts::MaxDecimalWidth as i32),
                digits_int.min(tidb_mysql::consts::MaxDecimalScale as i32),
            ))
        }
        _ => {
            if maximum {
                Datum::MaxValue
            } else {
                Datum::MinNotNull
            }
        }
    }
}

fn increment_for_reverse(value: Datum, target: &FieldType) -> Datum {
    match value {
        Datum::Int(value) => Datum::Int(
            value
                .checked_add(1)
                .filter(|next| *next <= integer_signed_upper_bound(target.code()))
                .unwrap_or(value),
        ),
        Datum::UInt(value) => Datum::UInt(
            value
                .checked_add(1)
                .filter(|next| *next <= integer_unsigned_upper_bound(target.code()))
                .unwrap_or(value),
        ),
        Datum::Float32(value) => Datum::Float32(if value < f64::from(f32::MAX) {
            value + 1.0
        } else {
            value
        }),
        Datum::Real(value) => Datum::Real(if value < f64::MAX { value + 1.0 } else { value }),
        Datum::Decimal(value) => {
            let maximum = get_max_value(target);
            if maximum
                .compare(&Datum::new_decimal(value.clone()), Collation::Binary)
                .is_ok_and(|ordering| ordering.is_eq())
            {
                Datum::new_decimal(value)
            } else {
                Datum::new_decimal(value.add(&Decimal::from_int(1)))
            }
        }
        other => other,
    }
}

fn decimal_to_signed(
    value: &Decimal,
    lower: i64,
    upper: i64,
    target: FieldTypeCode,
) -> Converted<i64> {
    let (raw, error) = value.round_to_int();
    let bounded = crate::convert::converted_result(convert_int_to_int(raw, lower, upper, target));
    Converted {
        value: bounded.value,
        event: if error.is_some() {
            Some(overflow_event(value.to_string(), target))
        } else {
            bounded.event
        },
    }
}

fn decimal_to_unsigned(value: &Decimal, upper: u64, target: FieldTypeCode) -> Converted<u64> {
    let converted = convert_decimal_to_uint(value, upper, target);
    crate::convert::converted_result(converted)
}

/// Go's `gotime.Now()` projected with `.In(ctx.Location())`: the one place
/// this file decides what "now" means.
///
/// The two Duration arms -- `ConvertToTime` and `ConvertToYearFromNow` --
/// both read it, and Go hands both the SAME `ctx`, so it is one decision
/// rather than two that can disagree. `Utc::now()` here is the instant, not a
/// zone choice; `with_timezone` is Go's `In`.
fn session_now(zone: &SessionTimeZone) -> chrono::DateTime<SessionTimeZone> {
    Utc::now().with_timezone(zone)
}

/// The byte offset `flen` characters into `bytes`, or `None` when the value
/// is already short enough.
///
/// Go `ProduceStrWithSpecifiedTp` measures with `utf8.RuneCountInString`,
/// which never fails: a byte that starts no valid sequence counts as one
/// RuneError rune one byte wide. Rejecting such a value instead would refuse
/// writes TiDB accepts -- captured, `INSERT INTO l1 VALUES (0xE9)` into a
/// `latin1` column stores the byte `E9` unchanged, because TiDB's `latin1`
/// is byte-preserving and never validates.
fn utf8_split_at(bytes: &[u8], flen: usize) -> Result<Option<usize>, DatumValueError> {
    let mut index = 0;
    for _ in 0..flen {
        if index >= bytes.len() {
            return Ok(None);
        }
        index += crate::collation::rune_width(&bytes[index..]);
    }
    Ok((index < bytes.len()).then_some(index))
}

/// Go's text/blob byte limit must end with a complete, valid rune. Invalid
/// trailing bytes do not become part of the accepted prefix; preceding bytes
/// remain byte-preserving, like DecodeLastRuneInString in ProduceStrWithSpecifiedTp.
fn complete_utf8_prefix(bytes: &[u8], limit: usize) -> usize {
    let mut end = limit;
    while end > 0 {
        if bytes[end - 1].is_ascii() {
            return end;
        }
        let mut start = end - 1;
        let minimum_start = end.saturating_sub(4);
        while start > minimum_start && bytes[start] & 0xc0 == 0x80 {
            start -= 1;
        }
        let width = crate::collation::rune_width(&bytes[start..end]);
        if width > 1 && start + width == end {
            return end;
        }
        end -= 1;
    }
    end
}

/// Go `NewMaxOrMinDec` for a column's type.
fn max_or_min_decimal_of(negative: bool, target: &FieldType) -> Decimal {
    Decimal::new_max_or_min_dec(negative, target.flen().max(0) as i32, target.decimal().max(0) as i32)
}

fn exact<T>(value: T) -> Converted<T> {
    Converted { value, event: None }
}

fn map_converted<T, U>(map: impl FnOnce(T) -> U) -> impl FnOnce(Converted<T>) -> Converted<U> {
    move |converted| Converted {
        value: map(converted.value),
        event: converted.event,
    }
}

fn prefer_event(
    first: Option<ScalarConversionEvent>,
    second: Option<ScalarConversionEvent>,
) -> Option<ScalarConversionEvent> {
    second.or(first)
}

fn numeric_conversion_event(
    parsed: Option<ScalarConversionEvent>,
    bounded: Option<ScalarConversionEvent>,
    flags: ConversionFlags,
) -> Option<ScalarConversionEvent> {
    if matches!(parsed, Some(ScalarConversionEvent::Truncated))
        && (flags.truncate_as_warning() || flags.ignore_truncate_err())
    {
        bounded.or(parsed)
    } else {
        parsed.or(bounded)
    }
}

fn overflow_event(value: String, target: FieldTypeCode) -> ScalarConversionEvent {
    ScalarConversionEvent::Overflow(ScalarConversionError::Overflow { value, target })
}

fn conversion_error(error: impl std::fmt::Display) -> DatumValueError {
    DatumValueError::Comparison(error.to_string())
}

const fn field_target_name(code: FieldTypeCode) -> &'static str {
    match code {
        FieldTypeCode::Unspecified => "unspecified",
        FieldTypeCode::NewDate => "new date",
        FieldTypeCode::Geometry => "geometry",
        FieldTypeCode::Unknown(_) => "unknown",
        _ => "field type",
    }
}

#[cfg(test)]
#[path = "datum_convert_go_tests.rs"]
mod go_tests;

#[cfg(test)]
mod tests {
    /// Go `ProduceStrWithSpecifiedTp` for a CHAR column: its length counts
    /// characters, and white space past it is cut without an error.
    #[test]
    fn a_char_column_admits_its_length_in_characters() {
        let mut char_type = FieldType::new(FieldTypeCode::String);
        char_type.set_charset_name("utf8mb4");
        char_type.set_collation_name("utf8mb4_bin");
        for (value, flen, expected, too_long) in [
            ("abc", 5, "abc", false),
            ("abcde", 5, "abcde", false),
            ("", 0, "", false),
            ("€€€", 3, "€€€", false),
            ("€€€€", 3, "€€€", true),
            ("abcdef", 5, "abcde", true),
            ("abc   ", 3, "abc", false),
            ("abc\t\n\r", 3, "abc", false),
            ("abc  x", 3, "abc", true),
        ] {
            char_type.set_flen(flen);
            let produced = produce_string_with_type(value.as_bytes().to_vec(), &char_type, false).unwrap();
            assert_eq!(produced.value, expected.as_bytes(), "{value:?} in CHAR({flen})");
            assert_eq!(produced.event.is_some(), too_long, "{value:?} in CHAR({flen})");
        }
    }

    #[test]
    fn calendar_batch_date_conversion_clears_clock_for_supported_sources() {
        let time = crate::parse_datetime("2024-01-02 03:04:05.123456", &chrono::Utc, true, false)
            .unwrap()
            .time;
        for source in [
            Datum::Time(time),
            Datum::new_string_datum("2024-01-02 03:04:05.123456"),
            Datum::Json(BinaryJSON::parse("\"2024-01-02 03:04:05.123456\"").unwrap()),
        ] {
            let converted = source
                .convert_to(
                    &FieldType::new(FieldTypeCode::Date),
                    crate::DEFAULT_STATEMENT_FLAGS,
                )
                .unwrap();
            let Datum::Time(value) = converted.value else {
                panic!("calendar value")
            };
            assert_eq!(value.to_duration().unwrap().nanoseconds(), 0, "{source:?}");
        }
        // Unlike the expression JSON signature, Datum.ConvertTo calls
        // Unquote: native JSON time keeps its quotes and is not a date string.
        assert!(Datum::Json(BinaryJSON::from_time(time))
            .convert_to(
                &FieldType::new(FieldTypeCode::Date),
                crate::DEFAULT_STATEMENT_FLAGS
            )
            .is_err());
    }

    #[test]
    fn calendar_batch_context_retains_parser_warning_and_unsigned_error() {
        struct Warnings(std::cell::RefCell<Vec<tidb_terror::TerrorError>>);
        impl tidb_context::ConversionWarningAppender for Warnings {
            fn append_conversion_warning(&self, e: tidb_terror::TerrorError) {
                self.0.borrow_mut().push(e);
            }
        }
        let warnings = Warnings(Default::default());
        let ctx = crate::ConversionContext::new(
            crate::STRICT_FLAGS,
            crate::ConversionLocation::UTC,
            &warnings,
        );
        let field = FieldType::new(FieldTypeCode::Datetime).with_decimal(3);
        let parsed = Datum::new_string_datum("150101.a")
            .convert_to_in_context(&field, &ctx, SessionTimeZone::utc_ref())
            .unwrap();
        assert_eq!(
            parsed.value.sql_string().unwrap(),
            "2015-01-01 00:00:00.000"
        );
        assert!(parsed.error.is_none());
        assert_eq!(warnings.0.borrow().len(), 1);
        assert_eq!(
            warnings.0.borrow()[0].to_sql_error().message,
            "Truncated incorrect datetime value: '150101.a'"
        );
        let overflow = Datum::UInt(u64::MAX)
            .convert_to_in_context(&field, &ctx, SessionTimeZone::utc_ref())
            .unwrap();
        assert_eq!(overflow.value.sql_string().unwrap(), "0000-00-00");
        assert_eq!(
            overflow.error.unwrap().to_sql_error().message,
            "Incorrect time value: '18446744073709551615'"
        );
    }

    #[test]
    fn calendar_batch_context_distinguishes_typed_and_string_dst() {
        struct Warnings(std::cell::RefCell<Vec<tidb_terror::TerrorError>>);
        impl tidb_context::ConversionWarningAppender for Warnings {
            fn append_conversion_warning(&self, e: tidb_terror::TerrorError) {
                self.0.borrow_mut().push(e);
            }
        }
        let warnings = Warnings(Default::default());
        let zone = SessionTimeZone::Named(tidb_go_zoneinfo::Location::load("America/Los_Angeles").unwrap());
        let ctx = crate::ConversionContext::new(
            crate::STRICT_FLAGS,
            crate::ConversionLocation::from_time_zone(&zone),
            &warnings,
        );
        let field = FieldType::new(FieldTypeCode::Timestamp);
        let text = "2011-03-13 02:30:00";
        let time = crate::parse_datetime(text, &zone, true, false)
            .unwrap()
            .time;
        let typed = Datum::Time(time)
            .convert_to_in_context(&field, &ctx, &zone)
            .unwrap();
        assert!(typed.error.is_none());
        assert_eq!(typed.value.sql_string().unwrap(), "2011-03-13 03:00:00");
        assert_eq!(warnings.0.borrow().len(), 1);
        assert_eq!(warnings.0.borrow()[0].to_sql_error().code, 8179);
        let string = Datum::new_string_datum(text)
            .convert_to_in_context(&field, &ctx, &zone)
            .unwrap();
        assert_eq!(string.error.unwrap().to_sql_error().code, 8179);
        assert_eq!(warnings.0.borrow().len(), 1);
    }

    #[test]
    fn calendar_batch_typed_timestamp_error_retains_original_fields() {
        let time = crate::parse_datetime("1960-01-01 12:34:56", &chrono::Utc, true, false)
            .unwrap()
            .time;
        let result = Datum::Time(time)
            .convert_to_in_context(
                &FieldType::new(FieldTypeCode::Timestamp),
                &crate::ConversionContext::strict(),
                SessionTimeZone::utc_ref(),
            )
            .unwrap();
        assert_eq!(result.value.sql_string().unwrap(), "1960-01-01 12:34:56");
        assert_eq!(
            result.error.unwrap().to_sql_error().message,
            "Incorrect timestamp value: '1960-01-01 12:34:56'"
        );
        assert!(Datum::UInt(20240102030405)
            .convert_to(
                &FieldType::new(FieldTypeCode::Timestamp),
                crate::DEFAULT_STATEMENT_FLAGS
            )
            .is_err());
    }
    #[test]
    fn duration_batch_datum_uses_parse_duration_and_caller_date_flags() {
        let target = crate::FieldType::new(crate::FieldTypeCode::Duration).with_decimal(0);
        let zone = crate::SessionTimeZone::utc();
        let flags = crate::DEFAULT_STATEMENT_FLAGS.with_ignore_invalid_date_err(true);
        for (input, expected) in [
            ("2024-01-01 23:59:59.999999", "24:00:00"),
            ("2024-02-31 12:34:56", "12:34:56"),
        ] {
            let converted = crate::Datum::new_string_datum(input.to_owned())
                .convert_to_in(&target, flags, &zone)
                .unwrap();
            assert_eq!(converted.value.sql_string().unwrap(), expected, "{input}");
        }
    }

    #[test]
    fn duration_batch_numeric_admission_retains_go_error_side_values() {
        let target = crate::FieldType::new(crate::FieldTypeCode::Duration).with_decimal(3);
        let context = crate::ConversionContext::new(
            crate::DEFAULT_STATEMENT_FLAGS,
            crate::ConversionLocation::UTC,
            &tidb_context::IGNORE_CONVERSION_WARNINGS,
        );
        for (input, expected) in [(8_390_000, "838:59:59"), (-8_390_000, "")] {
            let result = crate::Datum::Int(input)
                .convert_to_in_context(&target, &context, &crate::SessionTimeZone::utc())
                .unwrap();
            assert_eq!(result.value.sql_string().unwrap(), expected);
            assert_eq!(result.value.is_null(), input < 0);
            let error = result.error.unwrap().to_sql_error();
            assert_eq!(error.code, 1292);
            assert_eq!(error.message, format!("Incorrect time value: '{input}'"));
        }
    }

    use super::*;
    use crate::{parse_enum_value, parse_set_value, FieldTypeFlags};

    #[test]
    fn decimal_temporal_conversion_uses_float_string_parser() {
        // TestDecimalTemporalConversionOracle: 96 source conversions.
        for (zone, daylight) in [
            (SessionTimeZone::utc(), false),
            (
                SessionTimeZone::Named(tidb_go_zoneinfo::Location::load("America/Los_Angeles").unwrap()),
                true,
            ),
        ] {
            for code in [
                FieldTypeCode::Date,
                FieldTypeCode::Datetime,
                FieldTypeCode::Timestamp,
            ] {
                for fsp in [0, 6] {
                    for (text, expected) in [
                        ("0.0", Some("0000-00-00 00:00:00")),
                        ("0.01", Some("0000-00-00 00:00:00")),
                        ("0.1", None),
                        ("20170118.123", Some("2017-01-18 00:00:00")),
                        (
                            "20110313015959.9",
                            Some(if fsp == 6 {
                                "2011-03-13 01:59:59.900000"
                            } else if daylight {
                                "2011-03-13 03:00:00"
                            } else {
                                "2011-03-13 02:00:00"
                            }),
                        ),
                        (
                            "20111106015959.9",
                            Some(if fsp == 6 {
                                "2011-11-06 01:59:59.900000"
                            } else if daylight {
                                "2011-11-06 01:00:00"
                            } else {
                                "2011-11-06 02:00:00"
                            }),
                        ),
                        ("20240809235959.9999999", Some("2024-08-10 00:00:00")),
                        ("201705051315111.22", None),
                    ] {
                        let input = Datum::Decimal(Decimal::from_string(text).0);
                        let target = FieldType::new(code).with_decimal(fsp);
                        let actual = input.convert_to_in(&target, crate::STRICT_FLAGS, &zone);
                        let case = format!("{zone:?} {code:?} fsp={fsp} input={text}");
                        if let Some(expected) = expected {
                            let actual = actual.unwrap_or_else(|error| panic!("{case}: {error:?}"));
                            assert!(actual.event.is_none(), "{case}");
                            let expected = if code == FieldTypeCode::Date {
                                expected[..10].to_string()
                            } else if fsp == 6
                                && !text.starts_with("0.0")
                                && !expected.contains('.')
                            {
                                format!("{expected}.000000")
                            } else {
                                expected.to_string()
                            };
                            assert_eq!(actual.value.sql_string().unwrap(), expected, "{case}");
                        } else {
                            assert!(actual.is_err(), "{case}: {actual:?}");
                        }
                    }
                }
            }
        }
    }

    /// Casting a `TIME` to `YEAR` reads BOTH statement inputs Go reads:
    /// `ctx.Flags().CastTimeToYearThroughConcat()` and `ctx.Location()`.
    ///
    /// Go `Duration.ConvertToYearFromNow` (`pkg/types/time.go`):
    ///
    /// ```go
    /// if ctx.Flags().CastTimeToYearThroughConcat() {
    ///     dur, _ := d.RoundFrac(DefaultFsp, ctx.Location())
    ///     ival, _ := dur.ToNumber().ToInt()
    ///     return AdjustYear(ival, false)
    /// }
    /// year, month, day := now.In(ctx.Location()).Date()
    /// ```
    ///
    /// The flag was hardcoded `false` here, which made the concat branch --
    /// Go's only source for `MODIFY COLUMN ... YEAR` reorg
    /// (`pkg/ddl/reorg.go`'s `WithCastTimeToYearThroughConcat(true)`) --
    /// unreachable whatever the statement said. `00:20:12` is
    /// `pkg/types/time_test.go`'s own row: it concatenates to `2012`, a year
    /// the calendar branch could not produce.
    ///
    /// The other half, `now.In(ctx.Location())`, is [`session_now`] -- the
    /// one place this file decides what "now" means, read by the
    /// Duration->DATETIME arm too -- and is pinned by the test above rather
    /// than here: its effect on the YEAR is only visible on New Year's Eve,
    /// but its effect on the DATE is visible every second of every day.
    /// Go's `now.In(ctx.Location())` picks the session's CALENDAR DAY, and
    /// two zones 25 hours apart are never on the same one -- whatever the
    /// instant, whatever the day this runs. That is what makes the zone half
    /// of the Duration conversions testable without waiting for midnight:
    /// hardcoding `Utc` collapses both sides onto the UTC date.
    #[test]
    fn session_now_lands_on_the_zones_own_calendar_day() {
        let at = |name: &str, offset_secs: i32| {
            session_now(&SessionTimeZone::Fixed {
                name: name.to_owned().into(),
                offset_secs,
            })
            .date_naive()
        };
        assert_ne!(at("+14:00", 14 * 3600), at("-11:00", -11 * 3600));
    }

    #[test]
    fn a_time_to_year_cast_reads_the_statements_concat_flag() {
        let year = FieldType::new(FieldTypeCode::Year);
        let time = Datum::new_duration(MySqlDuration::new(0, 20, 12, 0, 0).unwrap());
        let zone = SessionTimeZone::Fixed {
            name: "+05:30".into(),
            offset_secs: 5 * 3600 + 1800,
        };

        assert_eq!(
            time.convert_to_in(
                &year,
                crate::DEFAULT_STATEMENT_FLAGS.with_cast_time_to_year_through_concat(true),
                &zone,
            )
            .unwrap()
            .value,
            Datum::Int(2012)
        );

        // Without the flag Go takes TODAY's year in the session zone, so the
        // assertion is the branch, not a literal: a fixed year would be a
        // test that expires.
        let calendar = time
            .convert_to_in(&year, crate::DEFAULT_STATEMENT_FLAGS, &zone)
            .unwrap()
            .value;
        assert_eq!(
            calendar,
            Datum::Int(i64::from(
                chrono::Datelike::year(&session_now(&zone)).unsigned_abs()
            )),
            "the calendar branch reads the session zone's own date"
        );
        assert_ne!(calendar, Datum::Int(2012));
    }

    #[test]
    fn duration_year_cast_preserves_clamped_value_and_overflow_event() {
        let year = FieldType::new(FieldTypeCode::Year);
        let duration = Datum::new_duration(MySqlDuration::new(200, 0, 0, 0, 0).unwrap());
        let converted = duration
            .convert_to(
                &year,
                crate::DEFAULT_STATEMENT_FLAGS.with_cast_time_to_year_through_concat(true),
            )
            .unwrap();

        assert_eq!(converted.value, Datum::Int(2155));
        assert_eq!(
            converted.event,
            Some(ScalarConversionEvent::Overflow(
                ScalarConversionError::Overflow {
                    value: "2000000".to_owned(),
                    target: FieldTypeCode::Year,
                }
            ))
        );
    }

    #[test]
    fn overflowing_year_text_returns_zero_beside_the_error() {
        let converted = Datum::new_string_datum("99999999999999999999999999999999999")
            .convert_to(
                &FieldType::new(FieldTypeCode::Year),
                crate::DEFAULT_STATEMENT_FLAGS.with_ignore_truncate_err(true),
            )
            .unwrap();

        assert_eq!(converted.value, Datum::Int(0));
        assert!(matches!(
            converted.event,
            Some(ScalarConversionEvent::Overflow(_))
        ));
    }

    #[test]
    fn contextual_legacy_numeric_events_preserve_first_fatal_error() {
        let source = Datum::new_string_datum("128tail");
        let float = FieldType::new(FieldTypeCode::Double)
            .with_flen(3)
            .with_decimal(1);
        assert_eq!(
            source
                .convert_to(&float, crate::STRICT_FLAGS)
                .unwrap()
                .event,
            Some(ScalarConversionEvent::Truncated)
        );
    }

    #[test]
    fn contextual_legacy_decimal_events_preserve_first_fatal_error() {
        let source = Datum::new_string_datum("128tail");
        let decimal = FieldType::new(FieldTypeCode::NewDecimal)
            .with_flen(3)
            .with_decimal(1);
        for flags in [
            crate::STRICT_FLAGS,
            crate::STRICT_FLAGS.with_truncate_as_warning(true),
            crate::STRICT_FLAGS.with_ignore_truncate_err(true),
        ] {
            assert_eq!(
                source.convert_to(&decimal, flags).unwrap().event,
                Some(ScalarConversionEvent::Truncated)
            );
        }
        let unsigned = FieldType::new(FieldTypeCode::NewDecimal)
            .with_flen(10)
            .with_decimal(2)
            .with_added_flags(FieldTypeFlags::UNSIGNED);
        let converted = Datum::new_string_datum("-12.345")
            .convert_to(&unsigned, crate::STRICT_FLAGS)
            .unwrap();
        assert!(
            matches!(converted.event, Some(ScalarConversionEvent::Overflow(_))),
            "a rounding warning must not hide a later fatal unsigned overflow"
        );
    }

    #[test]
    fn contextual_string_conversion_preserves_binary_and_utf8_boundaries() {
        let binary = FieldType::new(FieldTypeCode::String)
            .with_flen(2)
            .with_collation(Collation::Binary);
        let converted = Datum::new_string_datum("ab  ")
            .convert_to(&binary, crate::STRICT_FLAGS)
            .unwrap();
        assert_eq!(converted.value.as_raw_bytes(), Some(&b"ab"[..]));
        assert_eq!(converted.event, Some(ScalarConversionEvent::Truncated));

        let text = FieldType::new(FieldTypeCode::Blob)
            .with_flen(3)
            .with_collation(Collation::Utf8Mb4Bin);
        let converted = Datum::new_string_datum("a界z")
            .convert_to(&text, crate::STRICT_FLAGS)
            .unwrap();
        assert_eq!(converted.value.as_raw_bytes(), Some(&b"a"[..]));

        // ProduceStrWithSpecifiedTp checks only the final rune, preserving
        // earlier invalid bytes. A valid U+FFFD is not an invalid one-byte rune.
        for (input, limit, expected) in [
            (&b"abc"[..], 0, &b""[..]),
            ("界z".as_bytes(), 1, &b""[..]),
            ("界z".as_bytes(), 2, &b""[..]),
            ("界z".as_bytes(), 3, "界".as_bytes()),
            ("a😀z".as_bytes(), 4, &b"a"[..]),
            ("a😀z".as_bytes(), 5, "a😀".as_bytes()),
            ("�z".as_bytes(), 3, "�".as_bytes()),
            (&b"\xffa\xffz"[..], 3, &b"\xffa"[..]),
            (&b"\xff\xffz"[..], 2, &b""[..]),
        ] {
            let target = text.clone().with_flen(limit);
            let converted = produce_string_with_type(input.to_vec(), &target, false).unwrap();
            assert_eq!(converted.value, expected, "{input:?} / {limit}");
            assert_eq!(converted.event, Some(ScalarConversionEvent::Truncated));
        }
    }

    #[test]
    fn source_convert_to_integer_float_string_decimal_rows() {
        let signed_tiny = FieldType::new(FieldTypeCode::Tiny);
        let unsigned_tiny =
            FieldType::new(FieldTypeCode::Tiny).with_added_flags(FieldTypeFlags::UNSIGNED);
        assert_eq!(
            Datum::Int(128)
                .convert_to(&signed_tiny, crate::DEFAULT_STATEMENT_FLAGS)
                .unwrap()
                .value,
            Datum::Int(127)
        );
        assert_eq!(
            Datum::Int(-1)
                .convert_to(&unsigned_tiny, crate::DEFAULT_STATEMENT_FLAGS)
                .unwrap()
                .value,
            Datum::UInt(255)
        );

        let float = FieldType::new(FieldTypeCode::Float)
            .with_flen(5)
            .with_decimal(2);
        assert_eq!(
            Datum::Real(123.456)
                .convert_to(&float, crate::DEFAULT_STATEMENT_FLAGS)
                .unwrap()
                .value,
            Datum::Float32(f64::from(123.46_f32))
        );

        let string = FieldType::new(FieldTypeCode::Varchar)
            .with_flen(3)
            .with_collation(Collation::Utf8Mb4Bin);
        let converted = Datum::new_string_datum("abcd")
            .convert_to(&string, crate::DEFAULT_STATEMENT_FLAGS)
            .unwrap();
        assert_eq!(converted.value.as_raw_bytes(), Some(&b"abc"[..]));
        assert!(converted.event.is_some());

        let decimal = FieldType::new(FieldTypeCode::NewDecimal)
            .with_flen(5)
            .with_decimal(2);
        assert_eq!(
            Datum::new_decimal(Decimal::from_literal("12.345"))
                .convert_to(&decimal, crate::DEFAULT_STATEMENT_FLAGS)
                .unwrap()
                .value,
            Datum::new_decimal(Decimal::from_literal("12.35"))
        );
    }

    #[test]
    fn contextual_integer_conversion_keeps_first_fatal_error() {
        let target = FieldType::new(FieldTypeCode::Tiny);
        let source = Datum::new_string_datum("128tail".to_owned());
        let strict = source.convert_to(&target, crate::STRICT_FLAGS).unwrap();
        assert_eq!(strict.value, Datum::Int(127));
        // Go StrToInt retains the prefix error after successful ParseInt;
        // toSignedInteger only substitutes the range error if err == nil.
        assert_eq!(strict.event, Some(ScalarConversionEvent::Truncated));
        let warn = source
            .convert_to(
                &target,
                crate::DEFAULT_STATEMENT_FLAGS.with_truncate_as_warning(true),
            )
            .unwrap();
        assert!(matches!(
            warn.event,
            Some(ScalarConversionEvent::Overflow(_))
        ));
    }

    /// Go's signed string conversion keeps the parse/truncation error when a
    /// narrower integer target also reports a range clamp; unsigned conversion
    /// deliberately retains the opposite precedence.
    #[test]
    fn signed_string_conversion_prefers_source_truncation_over_clamp() {
        let signed_tiny = FieldType::new(FieldTypeCode::Tiny);
        let unsigned_tiny =
            FieldType::new(FieldTypeCode::Tiny).with_added_flags(FieldTypeFlags::UNSIGNED);

        for input in [
            Datum::new_string_datum("999abc"),
            Datum::new_bytes_datum(b"999abc".to_vec()),
        ] {
            let signed = input
                .clone()
                .convert_to(&signed_tiny, crate::DEFAULT_STATEMENT_FLAGS)
                .unwrap();
            assert_eq!(signed.value, Datum::Int(127));
            assert_eq!(signed.event, Some(ScalarConversionEvent::Truncated));

            let unsigned = input
                .convert_to(&unsigned_tiny, crate::DEFAULT_STATEMENT_FLAGS)
                .unwrap();
            assert_eq!(unsigned.value, Datum::UInt(255));
            assert!(matches!(
                unsigned.event,
                Some(ScalarConversionEvent::Overflow(_))
            ));
        }
    }

    /// Go `pkg/types/convert_test.go::TestGetValidIntPrefix` keeps the
    /// decimal/exponent prefix when `Context.HandleTruncate` returns an
    /// error. `strconv.ParseInt`/`ParseUint` then replaces the truncation
    /// with BIGINT overflow and value zero. A warning or ignored truncation
    /// instead continues through `floatStrToIntStr` and returns the rounded
    /// integer prefix.
    #[test]
    fn strict_datum_integer_conversion_uses_source_truncation_policy() {
        let signed = FieldType::new(FieldTypeCode::LongLong);
        let unsigned = FieldType::new(FieldTypeCode::LongLong).with_unsigned(true);

        for input in [
            Datum::new_string_datum("123..34"),
            Datum::new_bytes_datum(b"123..34".to_vec()),
        ] {
            for (target, strict_value, warning_value) in [
                (&signed, Datum::Int(0), Datum::Int(123)),
                (&unsigned, Datum::UInt(0), Datum::UInt(123)),
            ] {
                let strict = input.convert_to(target, crate::STRICT_FLAGS).unwrap();
                assert_eq!(strict.value, strict_value);
                assert!(matches!(
                    strict.event,
                    Some(ScalarConversionEvent::Overflow(_))
                ));

                for flags in [
                    crate::STRICT_FLAGS.with_truncate_as_warning(true),
                    crate::STRICT_FLAGS.with_ignore_truncate_err(true),
                ] {
                    let converted = input.convert_to(target, flags).unwrap();
                    assert_eq!(converted.value, warning_value);
                    assert_eq!(converted.event, Some(ScalarConversionEvent::Truncated));
                }
            }
        }
    }

    /// Source: `pkg/types/convert_test.go::TestConvertToBinaryString`.
    #[test]
    fn test_convert_to_binary_string() {
        let utf8 = "你好".as_bytes().to_vec();
        let gbk = vec![0xC4, 0xE3, 0xBA, 0xC3];
        let invalid_utf8 = [utf8.as_slice(), &[0x81]].concat();
        let invalid_gbk = [gbk.as_slice(), &[0x81]].concat();

        for (input, input_collation, output_collation, expected) in [
            (
                utf8.clone(),
                Collation::Utf8Bin,
                Collation::Utf8Bin,
                Some(utf8.clone()),
            ),
            (
                utf8.clone(),
                Collation::Utf8Mb4Bin,
                Collation::Utf8Mb4Bin,
                Some(utf8.clone()),
            ),
            (
                utf8.clone(),
                Collation::GbkBin,
                Collation::Utf8Bin,
                Some(utf8.clone()),
            ),
            (
                utf8.clone(),
                Collation::GbkBin,
                Collation::GbkBin,
                Some(utf8.clone()),
            ),
            (
                utf8.clone(),
                Collation::Binary,
                Collation::Utf8Mb4Bin,
                Some(utf8.clone()),
            ),
            (
                gbk.clone(),
                Collation::Binary,
                Collation::GbkBin,
                Some(utf8.clone()),
            ),
            (
                utf8.clone(),
                Collation::Utf8Bin,
                Collation::Binary,
                Some(utf8.clone()),
            ),
            (
                utf8.clone(),
                Collation::GbkBin,
                Collation::Binary,
                Some(gbk.clone()),
            ),
            (invalid_utf8, Collation::Utf8Bin, Collation::Utf8Bin, None),
            (invalid_gbk, Collation::GbkBin, Collation::GbkBin, None),
        ] {
            let input = Datum::new_collation_string_datum(input, input_collation);
            let target = FieldType::new(FieldTypeCode::Varchar)
                .with_flen(255)
                .with_collation(output_collation);
            let converted = input.convert_to(&target, crate::DEFAULT_STATEMENT_FLAGS);
            match expected {
                Some(expected) => {
                    assert_eq!(
                        converted.unwrap().value.as_raw_bytes(),
                        Some(expected.as_slice())
                    );
                }
                None => assert!(converted.is_err()),
            }
        }
    }

    #[test]
    fn source_convert_to_enum_set_bit_json_vector_and_temporal_rows() {
        let enum_type = FieldType::new(FieldTypeCode::Enum)
            .with_elems(["a", "b"])
            .with_collation(Collation::Binary);
        assert_eq!(
            Datum::new_string_datum("b")
                .convert_to(&enum_type, crate::DEFAULT_STATEMENT_FLAGS)
                .unwrap()
                .value,
            Datum::new_enum(parse_enum_value(&["a", "b"], 2).unwrap(), Collation::Binary)
        );

        let set_type = FieldType::new(FieldTypeCode::Set)
            .with_elems(["a", "b"])
            .with_collation(Collation::Binary);
        assert_eq!(
            Datum::UInt(3)
                .convert_to(&set_type, crate::DEFAULT_STATEMENT_FLAGS)
                .unwrap()
                .value,
            Datum::new_set(parse_set_value(&["a", "b"], 3).unwrap(), Collation::Binary)
        );

        let bit_type = FieldType::new(FieldTypeCode::Bit).with_flen(9);
        assert_eq!(
            Datum::UInt(0x101)
                .convert_to(&bit_type, crate::DEFAULT_STATEMENT_FLAGS)
                .unwrap()
                .value,
            Datum::new_mysql_bit(BinaryLiteral::from(&[0x01, 0x01]))
        );

        let json_type = FieldType::new(FieldTypeCode::Json);
        assert_eq!(
            Datum::new_string_datum(r#"{"a":1}"#)
                .convert_to(&json_type, crate::DEFAULT_STATEMENT_FLAGS)
                .unwrap()
                .value,
            Datum::new_json(BinaryJSON::parse(r#"{"a":1}"#).unwrap())
        );

        let vector_type = FieldType::new(FieldTypeCode::VectorFloat32).with_flen(2);
        assert_eq!(
            Datum::new_string_datum("[1,2]")
                .convert_to(&vector_type, crate::DEFAULT_STATEMENT_FLAGS)
                .unwrap()
                .value,
            Datum::new_vector_float32(VectorFloat32::parse("[1,2]").unwrap())
        );

        let datetime = FieldType::new(FieldTypeCode::Datetime).with_decimal(0);
        assert_eq!(
            Datum::new_string_datum("2011-01-01 11:11:11")
                .convert_to(&datetime, crate::DEFAULT_STATEMENT_FLAGS)
                .unwrap()
                .value
                .sql_string()
                .unwrap(),
            "2011-01-01 11:11:11"
        );
        let duration = FieldType::new(FieldTypeCode::Duration).with_decimal(0);
        assert_eq!(
            Datum::new_string_datum("12:34:56")
                .convert_to(&duration, crate::DEFAULT_STATEMENT_FLAGS)
                .unwrap()
                .value
                .sql_string()
                .unwrap(),
            "12:34:56"
        );
    }

    /// Go `Datum.ConvertTo` threads `FlagIgnoreZeroDateErr` into
    /// `ParseTimeFromNum`: strict flags return the zero temporal value beside
    /// `ErrTruncatedWrongVal`, while default statement flags keep it silently.
    #[test]
    fn numeric_zero_temporal_conversion_obeys_zero_date_flag() {
        let datetime = FieldType::new(FieldTypeCode::Datetime);
        let strict = Datum::Int(0)
            .convert_to(&datetime, crate::STRICT_FLAGS)
            .expect_err("strict numeric zero must be rejected by ParseTimeFromNum");
        assert_eq!(
            strict,
            DatumValueError::IncorrectTemporal(
                Time::new(CoreTime::default(), TimeType::DateTime, 0).unwrap()
            )
        );

        let permissive = Datum::Int(0)
            .convert_to(&datetime, crate::DEFAULT_STATEMENT_FLAGS)
            .expect("DefaultStmtFlags ignore zero-date errors");
        assert!(matches!(permissive.value, Datum::Time(time) if time.is_zero()));
    }

    /// Source: `pkg/types/datum_test.go::TestConvertToFloat`.
    #[test]
    fn test_convert_to_float() {
        let double = FieldType::new(FieldTypeCode::Double);
        let double_rows = [
            (Datum::Float32(f64::from(3.0_f32)), 3.0),
            (Datum::Real(12_345.678), 12_345.678),
            (Datum::new_string_datum("12345.678"), 12_345.678),
            (Datum::new_bytes_datum(b"12345.678"), 12_345.678),
            (Datum::Int(12_345), 12_345.0),
            (Datum::UInt(123_456), 123_456.0),
        ];
        for (input, expected) in double_rows {
            let converted = input
                .convert_to(&double, crate::DEFAULT_STATEMENT_FLAGS)
                .unwrap();
            assert_eq!(converted.value, Datum::Real(expected), "{input:?}");
            assert_eq!(converted.event, None, "{input:?}");
        }

        // Go's `byte(123)` becomes its unsupported KindInterface. Raw is the
        // corresponding unsupported stored kind in the Rust representation.
        assert!(Datum::new_raw([123])
            .convert_to(&double, crate::DEFAULT_STATEMENT_FLAGS)
            .is_err());

        for (input, expected) in [
            (f64::NAN, 0.0),
            (f64::NEG_INFINITY, f64::NEG_INFINITY),
            (f64::INFINITY, f64::INFINITY),
        ] {
            let converted = Datum::Real(input)
                .convert_to(&double, crate::DEFAULT_STATEMENT_FLAGS)
                .unwrap();
            let Datum::Real(actual) = converted.value else {
                panic!("DOUBLE conversion returned another datum kind")
            };
            assert_eq!(actual, expected);
            assert!(matches!(
                converted.event,
                Some(ScalarConversionEvent::Overflow(_))
            ));
        }

        let float = FieldType::new(FieldTypeCode::Float);
        for input in [
            Datum::Float32(f64::from(281.37_f32)),
            Datum::new_string_datum("281.37"),
        ] {
            let converted = input
                .convert_to(&float, crate::DEFAULT_STATEMENT_FLAGS)
                .unwrap();
            assert_eq!(converted.value, Datum::Float32(f64::from(281.37_f32)));
            assert_eq!(converted.event, None);
        }
    }

    #[test]
    fn test_to_uint32() {
        let uint32 = FieldType::new(FieldTypeCode::Long).with_unsigned(true);
        for (input, expected, overflow) in [
            (Datum::Int(5_000_000_000), u32::MAX as u64, true),
            (Datum::Int(-1), u32::MAX as u64, true),
            (Datum::new_string_datum("5000000000"), u32::MAX as u64, true),
            (Datum::Int(12_345), 12_345, false),
            (Datum::Int(0), 0, false),
            (Datum::Int(2_147_483_648), 2_147_483_648, false),
            (
                Datum::new_enum(parse_enum_value(&["a"], 1).unwrap(), Collation::Binary),
                1,
                false,
            ),
            (
                Datum::new_set(parse_set_value(&["a"], 1).unwrap(), Collation::Binary),
                1,
                false,
            ),
        ] {
            let converted = input
                .convert_to(&uint32, crate::DEFAULT_STATEMENT_FLAGS)
                .unwrap();
            assert_eq!(converted.value, Datum::UInt(expected));
            assert_eq!(converted.event.is_some(), overflow);
        }
    }

    #[test]
    fn test_to_json() {
        let target = FieldType::new(FieldTypeCode::Json);
        let timestamp = crate::parse_time(
            "2011-11-10 11:11:11.111111",
            TimeType::Timestamp,
            6,
            false,
            true,
            false,
            &tidb_go_zoneinfo::Location::UTC,
        )
        .unwrap()
        .time;

        for (input, expected) in [
            (
                Datum::Int(1),
                BinaryJSON::from_typed_value(&crate::BinaryJSONValue::Int64(1)).unwrap(),
            ),
            (
                Datum::Real(2.0),
                BinaryJSON::from_typed_value(&crate::BinaryJSONValue::Float64(2.0)).unwrap(),
            ),
            (
                Datum::new_string_datum("\"hello, 世界\""),
                BinaryJSON::parse("\"hello, 世界\"").unwrap(),
            ),
            (
                Datum::new_string_datum("[1, 2, 3]"),
                BinaryJSON::parse("[1, 2, 3]").unwrap(),
            ),
            (Datum::new_string_datum("{}"), BinaryJSON::parse("{}").unwrap()),
            (Datum::new_time(timestamp), BinaryJSON::from_time(timestamp)),
            (
                Datum::new_string_datum(r#"{"a": "9223372036854775809"}"#),
                BinaryJSON::parse(r#"{"a": "9223372036854775809"}"#).unwrap(),
            ),
        ] {
            let converted = input
                .convert_to(&target, crate::DEFAULT_STATEMENT_FLAGS)
                .unwrap();
            assert_eq!(converted.value, Datum::new_json(expected), "{input:?}");
            assert_eq!(converted.event, None, "{input:?}");
        }

        for input in [
            Datum::new_binary_literal(BinaryLiteral::from(vec![0x81])),
            Datum::new_string_datum("hello, 世界"),
        ] {
            assert!(
                input
                    .convert_to(&target, crate::DEFAULT_STATEMENT_FLAGS)
                    .is_err(),
                "{input:?}"
            );
        }
    }

    #[test]
    fn test_string_to_mysql_bit() {
        for (text, flen, expected, truncated) in [
            ("true", 1, vec![1], true),
            ("true", 32, b"true".to_vec(), false),
            ("false", 1, vec![1], true),
            ("false", 40, b"false".to_vec(), false),
            ("1", 1, vec![1], true),
            ("1", 8, vec![0x31], false),
            ("0", 1, vec![1], true),
            ("0", 8, vec![0x30], false),
            ("b'1'", 32, b"b'1'".to_vec(), false),
            ("b'0'", 32, b"b'0'".to_vec(), false),
        ] {
            let target = FieldType::new(FieldTypeCode::Bit).with_flen(flen);
            let converted = Datum::new_string_datum(text)
                .convert_to(&target, crate::DEFAULT_STATEMENT_FLAGS)
                .unwrap();
            let Datum::Bit(value) = converted.value else {
                panic!("BIT conversion returned another datum kind");
            };
            assert_eq!(value.as_bytes(), expected, "{text} BIT({flen})");
            assert_eq!(converted.event.is_some(), truncated, "{text} BIT({flen})");
        }
    }

    #[test]
    fn test_produce_dec_with_specified_tp() {
        for (input, flen, scale, expected, overflow, rounded) in [
            ("0.0000", 4, 3, "0.000", false, false),
            ("0.0001", 4, 3, "0.000", false, true),
            ("123", 8, 5, "123.00000", false, false),
            ("-123", 8, 5, "-123.00000", false, false),
            ("123.899", 5, 2, "123.90", false, true),
            ("-123.899", 5, 2, "-123.90", false, true),
            ("123.899", 6, 2, "123.90", false, true),
            ("-123.899", 6, 2, "-123.90", false, true),
            ("123.99", 4, 1, "124.0", false, true),
            ("123.99", 3, 0, "124", false, true),
            ("-123.99", 3, 0, "-124", false, true),
            ("123.99", 3, 1, "99.9", true, false),
            ("-123.99", 3, 1, "-99.9", true, false),
            ("99.9999", 5, 3, "99.999", true, false),
            ("-99.9999", 5, 3, "-99.999", true, false),
            ("99.9999", 6, 3, "100.000", false, true),
            ("-99.9999", 6, 3, "-100.000", false, true),
        ] {
            let target = FieldType::new(FieldTypeCode::NewDecimal)
                .with_flen(flen)
                .with_decimal(scale);
            let converted = Datum::new_decimal(Decimal::from_literal(input))
                .convert_to(&target, crate::DEFAULT_STATEMENT_FLAGS)
                .unwrap();
            assert_eq!(
                converted.value.as_decimal().unwrap().to_string(),
                expected,
                "{input} DECIMAL({flen},{scale})"
            );
            assert_eq!(
                matches!(converted.event, Some(ScalarConversionEvent::Overflow(_))),
                overflow,
                "overflow: {input} DECIMAL({flen},{scale})"
            );
            assert_eq!(
                converted.event == Some(ScalarConversionEvent::RoundedToScale),
                rounded,
                "rounded: {input} DECIMAL({flen},{scale})"
            );
        }
    }

    #[test]
    fn test_change_reverse_result_by_upper_lower_bound() {
        let unsigned = FieldType::new(FieldTypeCode::LongLong).with_unsigned(true);
        assert_eq!(get_min_value(&unsigned), Datum::UInt(0));
        assert_eq!(get_max_value(&unsigned), Datum::UInt(u64::MAX));

        let double = FieldType::new(FieldTypeCode::Double)
            .with_flen(23)
            .with_decimal(UNSPECIFIED_LENGTH);
        let decimal = FieldType::new(FieldTypeCode::NewDecimal)
            .with_flen(30)
            .with_decimal(3);
        for (input, target, rounding, expected) in vec![
            (
                Datum::Int(1),
                unsigned.clone(),
                RoundingType::Ceiling,
                Datum::UInt(2),
            ),
            (
                Datum::Int(1),
                unsigned.clone(),
                RoundingType::Floor,
                Datum::UInt(1),
            ),
            (
                Datum::Int(i64::MAX),
                unsigned.clone(),
                RoundingType::Ceiling,
                Datum::UInt(u64::MAX),
            ),
            (
                Datum::Int(i64::MAX),
                unsigned,
                RoundingType::Floor,
                Datum::UInt(i64::MAX as u64),
            ),
            (
                Datum::Int(1),
                double.clone(),
                RoundingType::Ceiling,
                Datum::Real(2.0),
            ),
            (
                Datum::Int(1),
                double.clone(),
                RoundingType::Floor,
                Datum::Real(1.0),
            ),
            (
                Datum::Int(i64::MAX),
                double.clone(),
                RoundingType::Ceiling,
                get_max_value(&double),
            ),
            (
                Datum::Int(i64::MAX),
                double,
                RoundingType::Floor,
                Datum::Real(i64::MAX as f64),
            ),
            (
                Datum::Int(1),
                decimal.clone(),
                RoundingType::Ceiling,
                Datum::new_decimal(Decimal::from_int(2)),
            ),
            (
                Datum::Int(1),
                decimal.clone(),
                RoundingType::Floor,
                Datum::new_decimal(Decimal::from_int(1)),
            ),
            (
                Datum::Int(i64::MAX),
                decimal.clone(),
                RoundingType::Ceiling,
                get_max_value(&decimal),
            ),
            (
                Datum::Int(i64::MAX),
                decimal,
                RoundingType::Floor,
                Datum::new_decimal(Decimal::from_int(i64::MAX)),
            ),
        ] {
            let converted = change_reverse_result_by_upper_lower_bound(
                &target,
                &input,
                rounding,
                crate::DEFAULT_STATEMENT_FLAGS,
            )
            .unwrap();
            assert_eq!(converted.event, None, "{input:?} -> {target:?}");
            assert_eq!(
                converted
                    .value
                    .compare(&expected, Collation::Binary)
                    .unwrap(),
                std::cmp::Ordering::Equal,
                "{input:?} -> {target:?}: {:?} versus {expected:?}",
                converted.value
            );
        }
        // Go `NewMaxOrMinDec(true, 3, 3)`: no integer digit.
        let mut fraction = FieldType::new(FieldTypeCode::NewDecimal);
        fraction.set_flen(3);
        fraction.set_decimal(3);
        assert_eq!(get_min_value(&fraction).as_decimal().unwrap().to_string(), "-0.999");
        assert_eq!(get_max_value(&fraction).as_decimal().unwrap().to_string(), "0.999");
    }
}
