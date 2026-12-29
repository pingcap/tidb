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

//! Optimizer fix-control parsing from `pkg/planner/util/fixcontrol/set.go`.
//!
//! This leaf owns only the source's text-to-map parser. Session variables,
//! warning plumbing lives in `tidb-session`; this module owns the source-shaped
//! parser, issue-number catalog, and typed getters shared by planner consumers.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::{collections::BTreeMap, fmt};

use tidb_go_strconv::NumError;

/// Disables PointGet and BatchPointGet fast paths when enabled.
pub const FIX_52592: u64 = 52592;
/// Disables plan cache for partitioned tables when enabled.
pub const FIX_33031: u64 = 33031;
/// Controls optimizer evaluation of non-correlated subqueries.
pub const FIX_43817: u64 = 43817;
/// Controls dynamic-mode access to partitioned tables without global stats.
pub const FIX_44262: u64 = 44262;
/// Controls whether non-point CNF ranges participate in range building.
pub const FIX_44389: u64 = 44389;
/// Controls caching PointGet and BatchPointGet in complex scenarios.
pub const FIX_44830: u64 = 44830;
/// Controls the plan-cache parameter-count limit.
pub const FIX_44823: u64 = 44823;
/// Controls the index-join range-scan row-count upper bound.
pub const FIX_44855: u64 = 44855;
/// Controls skyline pruning's use of access-range row counts.
pub const FIX_45132: u64 = 45132;
/// Controls elimination of Apply operators.
pub const FIX_45822: u64 = 45822;
/// Controls caching plans that access generated columns.
pub const FIX_45798: u64 = 45798;
/// Controls exploration of enforced DataSource plans.
pub const FIX_46177: u64 = 46177;
/// Deprecated control for allowing row estimates below one.
pub const FIX_47400: u64 = 47400;
/// Test-only control that forces risky plans into plan cache.
pub const FIX_49736: u64 = 49736;
/// Controls automatic index-merge generation beside range scans.
pub const FIX_52869: u64 = 52869;
/// Controls range intersection for index access.
pub const FIX_54337: u64 = 54337;
/// Controls HeavyFunctionOptimize in TopN operators.
pub const FIX_56318: u64 = 56318;

/// A session's parsed `tidb_opt_fix_control` assignments.
///
/// Values stay as strings because each consumer owns its fallback type, just
/// as Go's `map[uint64]string` does. The typed accessors distinguish an absent
/// key from a present value that does not parse; the `*_with_default` forms
/// collapse both cases to the caller's chosen default, matching `get.go`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct OptimizerFixControl {
    values: BTreeMap<u64, String>,
}

impl OptimizerFixControl {
    /// Parses the system-variable text and returns its duplicate warnings.
    pub fn parse(input: &str) -> Result<(Self, Vec<String>), ParseError> {
        let ParsedFixControls { values, warnings } = parse_to_map(input)?;
        Ok((Self { values }, warnings))
    }

    /// Assigns `value` to `key`, as Go does on the session's map.
    pub fn set(&mut self, key: u64, value: &str) {
        self.values.insert(key, value.to_owned());
    }

    /// The raw source-shaped map, in numeric-key order.
    pub fn as_map(&self) -> &BTreeMap<u64, String> {
        &self.values
    }

    /// Fetches a raw string value and preserves key absence.
    pub fn get_str(&self, key: u64) -> Option<&str> {
        self.values.get(&key).map(String::as_str)
    }

    /// Fetches a raw string value or the caller's default.
    pub fn get_str_with_default<'a>(&'a self, key: u64, default: &'a str) -> &'a str {
        self.get_str(key).unwrap_or(default)
    }

    /// Fetches a boolean value; only case-insensitive `ON` and exact `1` are true.
    pub fn get_bool(&self, key: u64) -> Option<bool> {
        self.get_str(key)
            .map(|value| value.eq_ignore_ascii_case("ON") || value == "1")
    }

    /// Fetches a boolean value or the caller's default when the key is absent.
    pub fn get_bool_with_default(&self, key: u64, default: bool) -> bool {
        self.get_bool(key).unwrap_or(default)
    }

    /// Fetches a signed decimal integer as Go's `(value, exists, parseErr)` triple.
    pub fn get_int(&self, key: u64) -> (i64, bool, Option<NumError>) {
        let Some(raw) = self.get_str(key) else {
            return (0, false, None);
        };
        let (value, error) = value_and_error(tidb_go_strconv::parse_int(raw, 10, 64));
        (value, true, error)
    }

    /// Fetches an integer or the caller's default on absence or parse failure.
    pub fn get_int_with_default(&self, key: u64, default: i64) -> i64 {
        let (value, exists, error) = self.get_int(key);
        if exists && error.is_none() {
            value
        } else {
            default
        }
    }

    /// Fetches a float as Go's `(value, exists, parseErr)` triple.
    pub fn get_float(&self, key: u64) -> (f64, bool, Option<NumError>) {
        let Some(raw) = self.get_str(key) else {
            return (0.0, false, None);
        };
        let (value, error) = value_and_error(tidb_go_strconv::parse_float(raw));
        (value, true, error)
    }

    /// Fetches a float or the caller's default on absence or parse failure.
    pub fn get_float_with_default(&self, key: u64, default: f64) -> f64 {
        let (value, exists, error) = self.get_float(key);
        if exists && error.is_none() {
            value
        } else {
            default
        }
    }
}

/// A strconv answer as Go's `(value, parseErr)` pair.
fn value_and_error<T>(parsed: Result<T, (T, NumError)>) -> (T, Option<NumError>) {
    match parsed {
        Ok(value) => (value, None),
        Err((value, error)) => (value, Some(error)),
    }
}

impl From<BTreeMap<u64, String>> for OptimizerFixControl {
    fn from(values: BTreeMap<u64, String>) -> Self {
        Self { values }
    }
}

/// Parsed fix-control assignments and duplicate-key warnings.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedFixControls {
    /// The final value for each fix-control number.
    pub values: BTreeMap<u64, String>,
    /// Warnings emitted when a key is assigned different values repeatedly.
    pub warnings: Vec<String>,
}

/// Errors emitted by the source-shaped fix-control parser.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParseError {
    /// An assignment did not contain a colon.
    MissingColon,
    /// The text before a colon was not an unsigned decimal key.
    InvalidKey(NumError),
    /// A quoted value did not contain its closing quote.
    MissingQuote,
}

impl fmt::Display for ParseError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::MissingColon => "invalid fix control: expected colon not found",
            Self::InvalidKey(error) => return error.fmt(formatter),
            Self::MissingQuote => "invalid fix control: expected quote not found",
        };
        formatter.write_str(message)
    }
}

impl std::error::Error for ParseError {}

/// Parses comma-separated optimizer fix-control assignments.
///
/// This follows the source's intentionally small grammar: values may be
/// unquoted (trimmed through the next comma) or quoted with either quote
/// character, and a repeated key replaces the previous value while warning
/// only when the value changed.
pub fn parse_to_map(input: &str) -> Result<ParsedFixControls, ParseError> {
    let mut values = BTreeMap::new();
    let mut warnings = Vec::new();
    let mut remaining = input;

    while !remaining.is_empty() {
        let colon = remaining.find(':').ok_or(ParseError::MissingColon)?;
        let key_text = remaining[..colon].trim();
        let key = tidb_go_strconv::parse_uint(key_text, 10, 64)
            .map_err(|(_, error)| ParseError::InvalidKey(error))?;
        remaining = remaining[colon + 1..].trim();

        let mut value = String::new();
        if let Some(quote) = remaining
            .as_bytes()
            .first()
            .copied()
            .filter(|byte| *byte == b'\'' || *byte == b'"')
        {
            let quote = char::from(quote);
            let closing = remaining[1..].find(quote).ok_or(ParseError::MissingQuote)?;
            let end = closing + 1;
            value.push_str(&remaining[1..end]);
            remaining = &remaining[end + 1..];
        }

        let end = remaining.find(',').unwrap_or(remaining.len());
        let next = remaining
            .find(',')
            .map_or(remaining.len(), |comma| comma + 1);
        if value.is_empty() {
            value.push_str(remaining[..end].trim());
        }

        if let Some(previous) = values.insert(key, value.clone()) {
            if previous != value {
                warnings.push(format!(
                    "repeated assignment for fix control: {key}. existing value: {}. new value: {}.",
                    tidb_go_strconv::quote_bytes(previous.as_bytes()),
                    tidb_go_strconv::quote_bytes(value.as_bytes()),
                ));
            }
        }
        remaining = remaining[next..].trim();
    }

    Ok(ParsedFixControls { values, warnings })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{parse_to_map, OptimizerFixControl, FIX_52592};

    #[test]
    fn empty_value_is_a_present_empty_string() {
        let parsed = parse_to_map("123:").expect("Go accepts an empty value");
        assert_eq!(parsed.values, BTreeMap::from([(123, String::new())]));
        assert!(parsed.warnings.is_empty());
    }

    #[test]
    fn float_getter_uses_go_parse_float_grammar() {
        for (source, expected) in [
            ("0x1p2", 4.0),
            ("-0X1.8p+1", -3.0),
            ("1_2.5", 12.5),
            ("+Inf", f64::INFINITY),
            ("-Inf", f64::NEG_INFINITY),
        ] {
            let (control, warnings) = OptimizerFixControl::parse(&format!("{FIX_52592}:{source}"))
                .expect("the fix-control assignment is syntactically valid");
            assert!(warnings.is_empty());
            let (value, exists, error) = control.get_float(FIX_52592);
            assert!(exists, "{source}");
            assert_eq!(error, None, "{source}");
            assert_eq!(value, expected, "{source}");
        }

        let (nan, _) = OptimizerFixControl::parse(&format!("{FIX_52592}:NaN")).unwrap();
        let (value, exists, error) = nan.get_float(FIX_52592);
        assert!(exists && error.is_none() && value.is_nan());

        for malformed in ["not-a-number", "+NaN", "0x1", "0x.p1", "0x1p"] {
            let (control, _) =
                OptimizerFixControl::parse(&format!("{FIX_52592}:{malformed}")).unwrap();
            let (value, exists, error) = control.get_float(FIX_52592);
            assert_eq!(value, 0.0, "{malformed}");
            assert!(exists && error.is_some(), "{malformed}");
            assert_eq!(control.get_float_with_default(FIX_52592, 1234.5), 1234.5);
        }

        for (source, value, has_error) in [
            ("0x.p-18446744073709551616", 0.0, true),
            ("0x0p+18446744073709551616", 0.0, false),
            ("0x1p-9223372036854775808", 0.0, false),
            ("0x1p+18446744073709551616", f64::INFINITY, true),
        ] {
            let (control, _) =
                OptimizerFixControl::parse(&format!("{FIX_52592}:{source}")).unwrap();
            let (actual, exists, error) = control.get_float(FIX_52592);
            assert!(exists, "{source}");
            assert_eq!(actual, value, "{source}");
            assert_eq!(error.is_some(), has_error, "{source}");
        }

        for (source, expected_bits, has_error) in [
            ("0x1.fffffffffffffp1023", 0x7fef_ffff_ffff_ffff, false),
            ("0x1.fffffffffffff7fffp1023", 0x7fef_ffff_ffff_ffff, false),
            ("0x1.fffffffffffff8p1023", 0x7ff0_0000_0000_0000, true),
            ("0x0.00000003456788p-1022", 0x0034_5678, false),
            ("0x0.00000003456788000000000001p-1022", 0x0034_5679, false),
            ("0x0.00000000000008p-1022", 0, false),
            ("0x0.000000000000081p-1022", 1, false),
        ] {
            let (control, _) =
                OptimizerFixControl::parse(&format!("{FIX_52592}:{source}")).unwrap();
            let (actual, exists, error) = control.get_float(FIX_52592);
            assert!(exists, "{source}");
            assert_eq!(actual.to_bits(), expected_bits, "{source}");
            assert_eq!(error.is_some(), has_error, "{source}");
        }
    }

    #[test]
    fn hex_float_rejects_invalid_suffix_after_exponent_overflow() {
        for source in [
            "0x1p18446744073709551616x",
            "0x1p-18446744073709551616x",
            "0x0p18446744073709551616x",
            "-0x1p-18446744073709551616x",
        ] {
            let control = OptimizerFixControl::from(BTreeMap::from([(1, source.to_owned())]));
            let (value, exists, error) = control.get_float(1);
            assert!(exists);
            assert_eq!(value.to_bits(), 0.0_f64.to_bits(), "{source}");
            assert_eq!(
                error.unwrap().to_string(),
                format!("strconv.ParseFloat: parsing \"{source}\": invalid syntax")
            );
            assert_eq!(control.get_float_with_default(1, 1234.5), 1234.5);
        }
    }

    #[test]
    fn integer_getter_reports_go_parse_int_errors() {
        for (source, expected) in [("+7", 7), ("-8", -8), ("0", 0)] {
            let (control, _) =
                OptimizerFixControl::parse(&format!("{FIX_52592}:{source}")).unwrap();
            assert_eq!(control.get_int(FIX_52592), (expected, true, None));
        }
        for (source, message) in [
            ("55.5", "strconv.ParseInt: parsing \"55.5\": invalid syntax"),
            (
                "9223372036854775808",
                "strconv.ParseInt: parsing \"9223372036854775808\": value out of range",
            ),
            (
                "-9223372036854775809",
                "strconv.ParseInt: parsing \"-9223372036854775809\": value out of range",
            ),
        ] {
            let (control, _) =
                OptimizerFixControl::parse(&format!("{FIX_52592}:{source}")).unwrap();
            let (value, exists, error) = control.get_int(FIX_52592);
            assert!(exists);
            assert_eq!(
                error
                    .expect("the value is outside Go's signed decimal grammar")
                    .to_string(),
                message
            );
            assert_eq!(
                value,
                if source.starts_with('-') {
                    i64::MIN
                } else if source == "55.5" {
                    0
                } else {
                    i64::MAX
                }
            );
            assert_eq!(control.get_int_with_default(FIX_52592, 12345), 12345);
        }

        for (source, expected_value, expected_message) in [
            (
                "9223372036854775808x",
                0,
                "strconv.ParseInt: parsing \"9223372036854775808x\": invalid syntax",
            ),
            (
                "-9223372036854775809x",
                0,
                "strconv.ParseInt: parsing \"-9223372036854775809x\": invalid syntax",
            ),
            (
                "18446744073709551616x",
                i64::MAX,
                "strconv.ParseInt: parsing \"18446744073709551616x\": value out of range",
            ),
            (
                "-18446744073709551616x",
                i64::MIN,
                "strconv.ParseInt: parsing \"-18446744073709551616x\": value out of range",
            ),
        ] {
            let (control, _) =
                OptimizerFixControl::parse(&format!("{FIX_52592}:{source}")).unwrap();
            let (value, exists, error) = control.get_int(FIX_52592);
            assert!(exists, "{source}");
            assert_eq!(value, expected_value, "{source}");
            assert_eq!(error.unwrap().to_string(), expected_message, "{source}");
        }
    }

    #[test]
    fn fix_number_rejects_every_sign_prefix() {
        for source in ["+1:ON", "-1:ON"] {
            assert_eq!(
                OptimizerFixControl::parse(source)
                    .expect_err("strconv.ParseUint base 10 rejects sign prefixes")
                    .to_string(),
                format!(
                    "strconv.ParseUint: parsing {:?}: invalid syntax",
                    &source[..2]
                )
            );
        }
        assert_eq!(
            OptimizerFixControl::parse("18446744073709551616x:ON")
                .expect_err("Go reports range as soon as ParseUint crosses uint64")
                .to_string(),
            "strconv.ParseUint: parsing \"18446744073709551616x\": value out of range"
        );
    }

    #[test]
    fn diagnostics_use_go_string_quoting() {
        assert_eq!(
            OptimizerFixControl::parse("\0:ON").unwrap_err().to_string(),
            "strconv.ParseUint: parsing \"\\x00\": invalid syntax"
        );
        let (_, warnings) = OptimizerFixControl::parse("1:'\0',1:'\u{7f}'").unwrap();
        assert_eq!(
            warnings,
            ["repeated assignment for fix control: 1. existing value: \"\\x00\". new value: \"\\x7f\"."]
        );
        let (_, warnings) = OptimizerFixControl::parse("1:'\u{85}',1:'\u{200b}'").unwrap();
        assert_eq!(
            warnings,
            ["repeated assignment for fix control: 1. existing value: \"\\u0085\". new value: \"\\u200b\"."]
        );
    }
}
