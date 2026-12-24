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
// See the License for the specific language governing permissions and
// limitations under the License.

//! `SYSDATE`, and how `ADDTIME` / `SUBTIME` / `TIMESTAMP` classify a text
//! operand, from `pkg/expression/builtin_time.go`.
//!
//! `builtinSysDateWithoutFspSig` calls `time.Now()` per evaluation, where
//! `NOW` returns the one statement timestamp. `tidb_sysdate_is_now` changes
//! `SYSDATE` into the latter before evaluation.

use std::sync::OnceLock;

use tidb_datatype::Datum;
use tidb_goruntime::go_unicode::is_space_byte;

use crate::{Columns, EvalError};

const MAX_FSP: i32 = tidb_datatype::MAX_FSP as i32;

/// Go `isDuration`: whether the text matches `durationPattern`, which only
/// ASCII text does.
pub(crate) fn is_duration(value: &[u8]) -> bool {
    static PATTERN: OnceLock<regex::bytes::Regex> = OnceLock::new();
    PATTERN
        .get_or_init(|| {
            regex::bytes::Regex::new(
                r"(?-u:^[\t\n\f\r ]*-?(?:(?:\d{1,2}[\t\n\f\r ]+)?0*\d{0,3}(?::0*\d{1,2}){0,2}|\d{1,7})?(?:\.\d*)?[\t\n\f\r ]*$)",
            )
            .expect("the source durationPattern is a valid regex")
        })
        .is_match(value)
}

/// Go `getFsp4TimeAddSub`: `MaxFsp` for a fraction that is not zero, `MinFsp`
/// otherwise.
pub(crate) fn get_fsp_4_time_add_sub(value: &[u8]) -> i64 {
    match value.iter().position(|byte| *byte == b'.') {
        Some(dot) if value[dot + 1..].iter().any(|digit| *digit != b'0') => {
            tidb_datatype::MAX_FSP
        }
        _ => tidb_datatype::MIN_FSP,
    }
}

/// The tail of Go `builtinAddStringAndStringSig.evalString`: `<digits>-<more>`.
pub(crate) fn is_number_and_dash(value: &[u8]) -> bool {
    let spaces = value.iter().take_while(|&&byte| is_space_byte(byte)).count();
    let value = &value[spaces..];
    let digits = value.iter().take_while(|byte| byte.is_ascii_digit()).count();
    std::str::from_utf8(&value[..digits]).is_ok_and(|digits| digits.parse::<i64>().is_ok())
        && value[digits..].strip_prefix(b"-").is_some_and(|rest| !rest.is_empty())
}

/// `builtinSysDateWithFspSig`/`builtinSysDateWithoutFspSig`: `time.Now()` in
/// the session zone, ROUNDED half-up to `fsp` digits -- not the statement
/// clock `NOW` reads, which is why two `SYSDATE()` calls in one statement can
/// differ and `SYSDATE() = NOW()` is `0` on a session whose statement clock
/// was taken earlier. With `tidb_sysdate_is_now=ON`, Go builds `NOW` instead,
/// including its truncating FSP behavior.
pub(crate) fn sysdate(vals: &[Datum], cols: &dyn Columns) -> Result<Datum, EvalError> {
    if vals.len() > 1 {
        return Err(EvalError::Unsupported("bad function arity"));
    }
    let fsp = match vals.first() {
        None | Some(Datum::Null) => 0,
        Some(Datum::Int(value)) if (0..=i64::from(MAX_FSP)).contains(value) => *value as u32,
        Some(Datum::UInt(value)) if *value <= MAX_FSP as u64 => *value as u32,
        Some(value) => {
            let converted = value
                .to_i64()
                .map_err(|_| EvalError::Unsupported("bad fractional-seconds-precision argument"))?;
            if !(0..=i64::from(MAX_FSP)).contains(&converted.value) {
                return Err(EvalError::Unsupported(
                    "bad fractional-seconds-precision argument",
                ));
            }
            converted.value as u32
        }
    };
    // Go `time.Now().In(ctx.Location())`: the instant is the host's, the
    // zone the evaluation context's -- the session's in TiDB, the DAG
    // request's in the coprocessor.
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| EvalError::Unsupported("the host clock is before the Unix epoch"))?;
    let instant = chrono::DateTime::from_timestamp(elapsed.as_secs() as i64, elapsed.subsec_nanos())
        .ok_or(EvalError::Unsupported("the host clock is out of range"))?
        .naive_utc();
    let tz_offset = {
        use chrono::{Offset, TimeZone};
        cols.time_zone().offset_from_utc_datetime(&instant).fix().local_minus_utc()
    };
    let secs = elapsed.as_secs() as i64 + i64::from(tz_offset);
    Ok(Datum::new_string_datum(super::format_datetime(
        secs,
        elapsed.subsec_nanos(),
        fsp,
        true,
    )))
}

#[cfg(test)]
mod sysdate_source_tests {
    use super::sysdate;
    use crate::{Columns, Datum, EvalError};

    struct StatementClock(i64);

    impl Columns for StatementClock {
        fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
            None
        }

        fn time_zone(&self) -> tidb_datatype::SessionTimeZone {
            tidb_datatype::SessionTimeZone::utc()
        }

        fn now(&self) -> Option<(i64, u32, i32)> {
            Some((self.0, 0, 0))
        }
    }

    fn host_now(fsp: u32) -> String {
        let elapsed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap();
        super::super::format_datetime(elapsed.as_secs() as i64, elapsed.subsec_nanos(), fsp, true)
    }

    /// Go `TestSysDate`: the function reads the host clock rather than the
    /// statement `timestamp`, accepts FSP 0 through 6, and rejects a negative
    /// constant. Rust has one evaluator, so the source's row/vector loops
    /// converge on this same boundary.
    #[test]
    fn test_sys_date() {
        for statement_timestamp in [1_234, 0] {
            let before = host_now(0);
            let result = sysdate(&[], &StatementClock(statement_timestamp)).unwrap();
            let after = host_now(0);
            let Datum::String(result) = result else {
                panic!("SYSDATE must return its datetime string");
            };
            let result = result.as_utf8().unwrap();
            assert!(before.as_str() <= result && result <= after.as_str());
        }

        for fsp in 0..=6 {
            let before = host_now(fsp);
            let result = sysdate(&[Datum::Int(i64::from(fsp))], &StatementClock(0)).unwrap();
            let after = host_now(fsp);
            let Datum::String(result) = result else {
                panic!("SYSDATE({fsp}) must return its datetime string");
            };
            let result = result.as_utf8().unwrap();
            assert!(
                before.as_str() <= result && result <= after.as_str(),
                "fsp={fsp}"
            );
        }

        assert_eq!(
            sysdate(&[Datum::Int(-2)], &StatementClock(0)),
            Err(EvalError::Unsupported(
                "bad fractional-seconds-precision argument"
            ))
        );
    }
}

#[cfg(test)]
mod duration_pattern_tests {
    use super::is_duration;

    /// Exact Go `TestIsDuration` table. This predicate chooses ADDTIME's
    /// duration-vs-datetime signature before either parser is invoked.
    #[test]
    fn test_is_duration() {
        for (input, expected) in [
            ("110:00:00", true),
            ("aa:bb:cc", false),
            ("1 01:00:00", true),
            ("01:00:00.999999", true),
            ("071231235959.999999", false),
            ("20171231235959.999999", false),
            ("2017-01-01 01:01:01.11", false),
            ("07-12-31 23:59:59.999999", false),
            ("2007-12-31 23:59:59.999999", false),
        ] {
            assert_eq!(is_duration(input.as_bytes()), expected, "{input}");
        }
    }
}
