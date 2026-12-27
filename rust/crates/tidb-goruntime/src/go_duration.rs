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

//! Go's `time.Duration.String()`, reproduced for the `SHOW`-style rendering
//! of durations in model metadata (e.g. resource-group runaway settings).
//!
//! `d` is a duration in nanoseconds.

pub use gostd::time::{append_go_duration, format_go_duration};

/// Formats `ms` milliseconds as Go does for `time.Duration(ms)*time.Millisecond`.
#[must_use]
pub fn format_go_duration_ms(ms: i64) -> String {
    format_go_duration(ms * 1_000_000)
}

/// Go `execdetails.FormatDuration`: prune elapsed-time precision for EXPLAIN.
/// Shared by the physical executor and the detailed runtime-stat collector.
#[must_use]
pub fn format_explain_duration(ns: i64) -> String {
    format_go_duration(prune_explain_duration(ns))
}

/// Appends the same pruned duration as [`format_explain_duration`].
pub fn append_explain_duration(output: &mut String, ns: i64) {
    append_go_duration(output, prune_explain_duration(ns));
}

#[expect(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    reason = "Go FormatDuration converts time.Duration through float64"
)]
fn prune_explain_duration(ns: i64) -> i64 {
    if ns <= 1_000 {
        return ns;
    }
    let unit = if ns >= 1_000_000_000 {
        1_000_000_000
    } else if ns >= 1_000_000 {
        1_000_000
    } else {
        1_000
    };
    let integer = (ns / unit) * unit;
    let mut decimal = (ns % unit) as f64 / unit as f64;
    if ns < 10 * unit {
        decimal = (decimal * 100.0).round() / 100.0;
    } else {
        decimal = (decimal * 10.0).round() / 10.0;
    }
    integer.wrapping_add((decimal * unit as f64) as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Known outputs from Go's time.Duration.String().
    #[test]
    fn go_known_outputs() {
        assert_eq!(format_go_duration(0), "0s");
        assert_eq!(format_go_duration(1_000_000_000), "1s");
        assert_eq!(format_go_duration(1_500_000_000), "1.5s");
        assert_eq!(format_go_duration(90_000_000_000), "1m30s");
        assert_eq!(format_go_duration(3_661_000_000_000), "1h1m1s");
        assert_eq!(format_go_duration(500), "500ns");
        assert_eq!(format_go_duration(1_500), "1.5µs");
        assert_eq!(format_go_duration(1_500_000), "1.5ms");
        assert_eq!(format_go_duration(-2_000_000_000), "-2s");
        // A minute with no hour omits the hour segment.
        assert_eq!(format_go_duration(60_000_000_000), "1m0s");
    }

    #[test]
    fn ms_helper() {
        assert_eq!(format_go_duration_ms(5000), "5s");
        assert_eq!(format_go_duration_ms(1500), "1.5s");
        assert_eq!(format_go_duration_ms(0), "0s");
    }

    #[test]
    fn pruned_duration_wraps_like_go_at_the_signed_limit() {
        assert_eq!(
            format_go_duration(i64::MIN),
            "-2562047h47m16.854775808s"
        );
        let mut output = String::from("time:");
        append_explain_duration(&mut output, i64::MAX);
        assert_eq!(output, "time:-2562047h47m16.809551616s");
    }
}
