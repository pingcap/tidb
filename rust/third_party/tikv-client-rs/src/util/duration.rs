// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Go's text forms of a duration: `time.Duration.String`,
//! `time.ParseDuration` and client-go's `util.FormatDuration`.

use std::time::Duration;

use gostd::time::format_go_duration;

/// Go `util.FormatDuration` (`util/execdetails.go`): the duration with less
/// precision, for the runtime statistics of EXPLAIN ANALYZE.
pub fn format_duration(duration: Duration) -> String {
    format_go_duration(prune_precision(go_duration(duration)))
}

/// The duration as Go's `time.Duration`, whose arithmetic wraps: a counter
/// that TiKV sent below zero, as a `u64`, is a negative duration.
pub(crate) fn go_duration(duration: Duration) -> i64 {
    duration.as_nanos() as i64
}

fn prune_precision(d: i64) -> i64 {
    if d <= 1_000 {
        return d;
    }
    let unit = if d >= 1_000_000_000 {
        1_000_000_000
    } else if d >= 1_000_000 {
        1_000_000
    } else {
        1_000
    };
    let integer = d / unit * unit;
    let decimal = (d % unit) as f64 / unit as f64;
    let scale = if d < 10 * unit { 100.0 } else { 10.0 };
    // Go rounds the float, so 1.145ms (0.145*100 is 14.499...) is 1.14ms.
    let decimal = (decimal * scale).round() / scale;
    integer.wrapping_add((decimal * unit as f64) as i64)
}

/// Go's `time.Duration` is a signed int64 nanosecond count.
pub(crate) fn duration_nanos(duration: Duration) -> i64 {
    duration.as_nanos().min(i64::MAX as u128) as i64
}

/// Parses a Go duration into a native, non-negative duration.
pub(crate) fn parse_duration(text: &str) -> Result<Duration, String> {
    let nanos = gostd::time::parse_duration(text)?;
    if nanos < 0 {
        return Err(format!("negative duration {:?} is not representable", text));
    }
    Ok(Duration::from_nanos(nanos as u64))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_client_go_precision_boundaries() {
        for (duration, expected) in [
            (Duration::ZERO, "0s"),
            (Duration::from_nanos(999), "999ns"),
            (Duration::from_nanos(1_000), "1µs"),
            (Duration::from_nanos(100_450), "100.5µs"),
            (Duration::from_nanos(9_412_345), "9.41ms"),
            (Duration::from_nanos(10_412_345), "10.4ms"),
            (Duration::from_millis(1_001), "1s"),
            (Duration::from_millis(2_200), "2.2s"),
            // The float rounding of Go: .145 and .285 are below the half.
            (Duration::from_micros(1_145), "1.14ms"),
            (Duration::from_micros(1_285), "1.28ms"),
            (Duration::from_micros(1_155), "1.16ms"),
        ] {
            assert_eq!(format_duration(duration), expected);
        }
    }

    /// client-go prints a wrapped counter as a negative duration.
    #[test]
    fn formats_wrapped_durations_as_client_go() {
        for (nanos, expected) in [
            (i64::MAX, "-2562047h47m16.809551616s"),
            (i64::MAX - 1_000_000_000, "2562047h47m15.9s"),
            (-125, "-125ns"),
            (-5_000_000, "-5ms"),
        ] {
            assert_eq!(format_duration(Duration::from_nanos(nanos as u64)), expected);
        }
    }

    #[test]
    fn source_uncovered_preserves_go_composite_minute_and_hour_units() {
        for (duration, expected) in [
            (Duration::from_secs(60), "1m0s"),
            (Duration::from_millis(61_234), "1m1.2s"),
            (Duration::from_secs(3_600), "1h0m0s"),
            (Duration::from_millis(3_661_234), "1h1m1.2s"),
        ] {
            assert_eq!(format_duration(duration), expected);
        }
    }
}
