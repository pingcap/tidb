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

use super::*;

/// Go 1.26's `time.Parse` for texts written by twenty-one layouts and then
/// damaged at random: `layout`, `value`, and `unix nanosecond offset` or the
/// error text.
#[test]
fn every_layout_answers_as_go() {
    let recorded = std::env::var("TIME_PARSE_GO").map_or_else(
        |_| include_str!("../../testdata/time_parse_go.txt").to_owned(),
        |path| std::fs::read_to_string(path).unwrap(),
    );
    for line in recorded.lines() {
        let [layout, value, want] = line.split('\t').collect::<Vec<_>>()[..] else {
            panic!("three fields: {line:?}");
        };
        let got = match parse(layout, value) {
            Ok(time) => {
                let time = time.to_datetime();
                format!("{} {} {}", time.timestamp(), time.timestamp_subsec_nanos(), time.offset().local_minus_utc())
            }
            Err(error) => format!("ERR {error}"),
        };
        assert_eq!(got, want, "{layout:?} {value:?}");
    }
}

/// Errors captured from Go through
/// `SET GLOBAL tidb_auto_analyze_start_time = ...`, plus Go's own rules.
#[test]
fn clock_layouts_parse_and_fail_like_go() {
    assert_eq!(
        parse_clock("15:04", "abc").unwrap_err(),
        r#"parsing time "abc" as "15:04": cannot parse "abc" as "15""#
    );
    assert_eq!(
        parse_clock("15:04", "1:5").unwrap_err(),
        r#"parsing time "1:5" as "15:04": cannot parse "5" as "04""#
    );
    assert_eq!(
        parse_clock("15:04", "1:05").unwrap(),
        ParsedClock {
            hour: 1,
            minute: 5,
            ..ParsedClock::default()
        }
    );
    assert_eq!(
        parse_clock("15:04", "24:00").unwrap_err(),
        r#"parsing time "24:00": hour out of range"#
    );
    assert_eq!(
        parse_clock("15:04", "1:05x").unwrap_err(),
        r#"parsing time "1:05x": extra text: "x""#
    );
    assert_eq!(
        parse_clock("15:04 -0700", "16:11 +0800").unwrap(),
        ParsedClock {
            hour: 16,
            minute: 11,
            second: 0,
            zone_offset: Some(8 * 3600),
        }
    );
    assert_eq!(
        parse_clock("15:04 -0700", "16:11 0800").unwrap_err(),
        r#"parsing time "16:11 0800" as "15:04 -0700": cannot parse "0800" as "-0700""#
    );
}

#[test]
fn clock_layouts_handle_non_ascii_like_go() {
    assert_eq!(
        parse_clock("時15:04", "時1:05").unwrap(),
        ParsedClock {
            hour: 1,
            minute: 5,
            ..ParsedClock::default()
        }
    );
    assert_eq!(
        parse_clock("é15:04", "ê1:05").unwrap_err(),
        r#"parsing time "\xc3\xaa1:05" as "\xc3\xa915:04": cannot parse "\xaa1:05" as "\xc3\xa9""#,
    );
    assert_eq!(
        parse_clock("15:04 -0700", "12:30 é123").unwrap_err(),
        r#"parsing time "12:30 \xc3\xa9123" as "15:04 -0700": cannot parse "\xc3\xa9123" as "-0700""#,
    );
}

#[test]
fn clock_consumes_implicit_fractional_seconds() {
    assert_eq!(
        parse_clock("15:04:05 -0700", "1:05:09,123456789012 +0800").unwrap(),
        ParsedClock {
            hour: 1,
            minute: 5,
            second: 9,
            zone_offset: Some(8 * 3600),
        }
    );
    assert_eq!(
        parse_clock("15h04m05s", "12h34m56.009s").unwrap().second,
        56
    );
    assert_eq!(
        parse_clock("15:04:05", "12:34:56.").unwrap_err(),
        r#"parsing time "12:34:56.": extra text: ".""#,
    );
}

#[test]
fn clock_zone_ranges_take_precedence_over_syntax_errors() {
    assert_eq!(
        parse_clock("15:04 -0700", "12:34 +25\t61").unwrap_err(),
        r#"parsing time "12:34 +25\x0961": time zone offset hour out of range"#,
    );
    assert_eq!(
        parse_clock("15:04 -0700", "12:34 ?2561").unwrap_err(),
        r#"parsing time "12:34 ?2561": time zone offset minute out of range"#,
    );
}
