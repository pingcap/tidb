// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::any::Any;
use std::backtrace::Backtrace;
use std::panic::{catch_unwind, AssertUnwindSafe};

use chrono::{DateTime, FixedOffset};
use thiserror::Error;

use crate::trace::TraceContext;

pub const GC_TIME_FORMAT: &str = "20060102-15:04:05.000 -0700";
const BYTE_SIZE_GB: i64 = 1 << 30;
const BYTE_SIZE_MB: i64 = 1 << 20;
const BYTE_SIZE_KB: i64 = 1 << 10;

struct SessionIdKey;

#[derive(Clone, Debug, Eq, Error, PartialEq)]
#[error("string \"{value}\" doesn't has a prefix that matches format \"{GC_TIME_FORMAT}\"")]
pub struct GcTimeParseError {
    value: String,
}

/// Go `Time.Format(time.RFC3339Nano)`: trailing fractional zeros are trimmed
/// and a zero offset is written as `Z`.
pub(crate) fn format_rfc3339_nano(time: &DateTime<FixedOffset>) -> String {
    let mut out = time.format("%Y-%m-%dT%H:%M:%S").to_string();
    let nanos = time.timestamp_subsec_nanos() % 1_000_000_000;
    if nanos != 0 {
        out.push('.');
        out.push_str(format!("{nanos:09}").trim_end_matches('0'));
    }
    let offset = time.offset().local_minus_utc();
    if offset == 0 {
        out.push('Z');
    } else {
        let sign = if offset < 0 { '-' } else { '+' };
        let minutes = offset.abs() / 60;
        out.push_str(&format!("{sign}{:02}:{:02}", minutes / 60, minutes % 60));
    }
    out
}

/// Parse the persisted GC timestamp, accepting one legacy trailing zone token.
pub fn compatible_parse_gc_time(value: &str) -> Result<DateTime<FixedOffset>, GcTimeParseError> {
    fn parse(value: &str) -> Option<DateTime<FixedOffset>> {
        DateTime::parse_from_str(value, "%Y%m%d-%H:%M:%S%.f %z")
            .or_else(|_| DateTime::parse_from_str(value, "%Y%m%d-%H:%M:%S %z"))
            .ok()
    }

    parse(value)
        .or_else(|| value.rsplit_once(' ').and_then(|(prefix, _)| parse(prefix)))
        .ok_or_else(|| GcTimeParseError {
            value: value.to_owned(),
        })
}

/// Execute a recoverable task, invoke its recovery hook in both outcomes, and
/// swallow/log an unwinding panic like client-go's goroutine helper.
pub fn with_recovery<E, R>(exec: E, recover_fn: Option<R>)
where
    E: FnOnce(),
    R: FnOnce(Option<&(dyn Any + Send)>),
{
    let outcome = catch_unwind(AssertUnwindSafe(exec));
    if let Some(recover_fn) = recover_fn {
        recover_fn(outcome.as_ref().err().map(|panic| panic.as_ref()));
    }
    if let Err(panic) = outcome {
        let panic = panic
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
            .unwrap_or("non-string panic");
        log::error!(
            r:% = panic,
            "stack trace":% = Backtrace::force_capture();
            "panic in the recoverable goroutine"
        );
    }
}

pub fn with_session_id(context: &TraceContext, session_id: u64) -> TraceContext {
    context.with_value::<SessionIdKey, _>(session_id)
}

pub fn session_id(context: &TraceContext) -> Option<u64> {
    context.value::<SessionIdKey, u64>().copied()
}

pub fn format_bytes(num_bytes: i64) -> String {
    if num_bytes <= BYTE_SIZE_KB {
        return bytes_to_string(num_bytes);
    }
    let (unit, unit_name) = byte_unit(num_bytes);
    if unit == 1 {
        return bytes_to_string(num_bytes);
    }
    let value = num_bytes as f64 / unit as f64;
    let decimals = if num_bytes % unit == 0 {
        0
    } else if value < 10.0 {
        2
    } else {
        1
    };
    format!("{value:.decimals$} {unit_name}")
}

fn byte_unit(bytes: i64) -> (i64, &'static str) {
    if bytes > BYTE_SIZE_GB {
        (BYTE_SIZE_GB, "GB")
    } else if bytes > BYTE_SIZE_MB {
        (BYTE_SIZE_MB, "MB")
    } else if bytes > BYTE_SIZE_KB {
        (BYTE_SIZE_KB, "KB")
    } else {
        (1, "Bytes")
    }
}

pub fn bytes_to_string(num_bytes: i64) -> String {
    let gb = num_bytes as f64 / BYTE_SIZE_GB as f64;
    if gb > 1.0 {
        return format!("{} GB", go_general_float(gb));
    }
    let mb = num_bytes as f64 / BYTE_SIZE_MB as f64;
    if mb > 1.0 {
        return format!("{} MB", go_general_float(mb));
    }
    let kb = num_bytes as f64 / BYTE_SIZE_KB as f64;
    if kb > 1.0 {
        return format!("{} KB", go_general_float(kb));
    }
    format!("{num_bytes} Bytes")
}

fn go_general_float(value: f64) -> String {
    if value.is_nan() {
        return "NaN".to_owned();
    }
    if value == f64::INFINITY {
        return "+Inf".to_owned();
    }
    if value == f64::NEG_INFINITY {
        return "-Inf".to_owned();
    }
    let magnitude = value.abs();
    if magnitude != 0.0 && !(1e-4..1e6).contains(&magnitude) {
        let scientific = format!("{value:e}");
        let (mantissa, exponent) = scientific.split_once('e').unwrap();
        let exponent = exponent.parse::<i32>().unwrap();
        format!("{mantissa}e{exponent:+03}")
    } else {
        value.to_string()
    }
}

pub fn get_max_start_key<'a>(left: &'a [u8], right: &'a [u8]) -> &'a [u8] {
    if left > right {
        left
    } else {
        right
    }
}

pub fn get_min_end_key<'a>(left: &'a [u8], right: &'a [u8]) -> &'a [u8] {
    if right.is_empty() {
        left
    } else if left.is_empty() || left >= right {
        right
    } else {
        left
    }
}

#[cfg(test)]
mod tests {
    #![allow(non_snake_case)]

    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use chrono::{FixedOffset, TimeZone, Utc};

    use super::*;

    #[test]
    fn source_go_util_misc_test_TestCompatibleParseGCTime() {
        let valid = [
            "20181218-19:53:37 +0800 CST",
            "20181218-19:53:37 +0800 MST",
            "20181218-19:53:37 +0800 FOO",
            "20181218-19:53:37 +0800 +08",
            "20181218-19:53:37 +0800",
            "20181218-19:53:37 +0800 ",
            "20181218-11:53:37 +0000",
            "20181218-11:53:37.000 +0000",
            "20181218-19:53:37.000 +0800 +08",
        ];
        let expected = Utc.with_ymd_and_hms(2018, 12, 18, 11, 53, 37).unwrap();
        for value in valid {
            let parsed = compatible_parse_gc_time(value).unwrap();
            assert_eq!(parsed.to_utc(), expected);
            assert_eq!(
                parsed
                    .with_timezone(&FixedOffset::east_opt(8 * 60 * 60).unwrap())
                    .format("%Y%m%d-%H:%M:%S%.3f %z")
                    .to_string(),
                "20181218-19:53:37.000 +0800"
            );
        }
        for value in [
            "",
            " ",
            "foo",
            "20181218-11:53:37",
            "20181218-19:53:37 +0800CST",
            "20181218-19:53:37 +0800 FOO BAR",
            "20181218-19:53:37 +0800FOOOOOOO BAR",
            "20181218-19:53:37 ",
        ] {
            assert!(compatible_parse_gc_time(value).is_err(), "{value}");
        }
    }

    #[test]
    fn source_uncovered_byte_helpers() {
        assert_eq!(format_bytes(1_024), "1024 Bytes");
        assert_eq!(format_bytes(1_025), "1.00 KB");
        assert_eq!(format_bytes(10_752), "10.5 KB");
        assert_eq!(format_bytes(1 << 20), "1024 KB");
        assert_eq!(format_bytes((1 << 20) + 1), "1.00 MB");
        assert_eq!(bytes_to_string(2 << 20), "2 MB");
        assert_eq!(bytes_to_string(i64::MAX), "8.589934592e+09 GB");
    }

    #[test]
    fn source_go_util_misc_test_TestGetMaxStartKey() {
        for (left, right, expected) in [
            (b"".as_slice(), b"".as_slice(), b"".as_slice()),
            (b"".as_slice(), b"a".as_slice(), b"a".as_slice()),
            (b"a".as_slice(), b"a".as_slice(), b"a".as_slice()),
        ] {
            assert_eq!(get_max_start_key(left, right), expected);
            assert_eq!(get_max_start_key(right, left), expected);
        }
    }

    #[test]
    fn source_go_util_misc_test_TestGetMinEndKey() {
        for (left, right, expected) in [
            (b"".as_slice(), b"".as_slice(), b"".as_slice()),
            (b"a".as_slice(), b"".as_slice(), b"a".as_slice()),
            (b"a".as_slice(), b"a".as_slice(), b"a".as_slice()),
            (b"a".as_slice(), b"b".as_slice(), b"a".as_slice()),
        ] {
            assert_eq!(get_min_end_key(left, right), expected);
            assert_eq!(get_min_end_key(right, left), expected);
        }
    }

    #[test]
    fn recovery_hook_runs_for_success_and_panic() {
        let calls = Arc::new(AtomicUsize::new(0));
        let success = calls.clone();
        with_recovery(
            || {},
            Some(move |panic: Option<&(dyn Any + Send)>| {
                assert!(panic.is_none());
                success.fetch_add(1, Ordering::Relaxed);
            }),
        );
        let failure = calls.clone();
        with_recovery(
            || panic!("boom"),
            Some(move |panic: Option<&(dyn Any + Send)>| {
                assert!(panic.is_some());
                failure.fetch_add(1, Ordering::Relaxed);
            }),
        );
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn session_id_is_typed_and_context_local() {
        let base = TraceContext::new();
        let derived = with_session_id(&base, 42);
        assert_eq!(session_id(&base), None);
        assert_eq!(session_id(&derived), Some(42));
    }
}
