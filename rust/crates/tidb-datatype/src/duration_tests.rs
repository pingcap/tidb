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

use super::{truncate_overflow_mysql_time, DurationOverflow, MAX_TIME_NANOS, MIN_TIME_NANOS};

use super::{
    can_fallback_to_datetime, can_fallback_to_date_time, parse_duration,
    parse_mysql_duration, round_duration_fsp, DurationDateTimeFallbackKind, DurationParseError,
    DurationParseEvent, DurationRoundError, FieldTypeCode, MySqlDuration, ScalarConversionError,
    ScalarConversionEvent, TimeType,
};

#[test]
fn can_fallback_to_datetime_matches_source_shape_rows() {
    // Source: pkg/types/time.go::canFallbackToDateTime, exercised by the
    // datetime-shaped rows in pkg/types/time_test.go::TestTime.
    assert_eq!(
        can_fallback_to_date_time(b"201111111212"),
        Some(DurationDateTimeFallbackKind::Compact12)
    );
    assert!(can_fallback_to_datetime(b"201111111212"));
    assert_eq!(
        can_fallback_to_date_time(b"20111111121212.123"),
        Some(DurationDateTimeFallbackKind::Compact14)
    );
    assert_eq!(
        can_fallback_to_date_time(b"2011-11-11 00:00:01"),
        Some(DurationDateTimeFallbackKind::Separated)
    );
    assert_eq!(
        can_fallback_to_date_time(b"2011-11-11T12:12:12"),
        Some(DurationDateTimeFallbackKind::Separated)
    );
    assert_eq!(
        can_fallback_to_date_time(b"2011@12@13 T"),
        Some(DurationDateTimeFallbackKind::Separated)
    );

    // A date without a trailing time separator is not eligible for the
    // source fallback, and symbols are not Unicode punctuation in Go.
    for input in [
        b"2011-11-11".as_slice(),
        b"2011+12+13 00".as_slice(),
        b" 201111111212".as_slice(),
        b"2011-11-11\n".as_slice(),
    ] {
        assert_eq!(can_fallback_to_date_time(input), None);
        assert!(!can_fallback_to_datetime(input));
    }
}

#[test]
fn duration_methods_match_source_rows() {
    for (left, left_fsp, right, right_fsp, sum, difference) in [
        (100_000_000, 1, 100_000_000, 1, "00:00:00.2", "00:00:00.0"),
        (0, 0, 100_000_000, 1, "00:00:00.1", "-00:00:00.1"),
        (90_000_000, 2, 10_000_000, 2, "00:00:00.10", "00:00:00.08"),
    ] {
        let left = MySqlDuration::from_nanoseconds(left, left_fsp).unwrap();
        let right = MySqlDuration::from_nanoseconds(right, right_fsp).unwrap();
        assert_eq!(left.checked_add(right).unwrap().to_string(), sum);
        assert_eq!(left.checked_sub(right).unwrap().to_string(), difference);
    }
    assert!(MySqlDuration::from_nanoseconds(i64::MAX, 0)
        .unwrap()
        .checked_add(MySqlDuration::from_nanoseconds(60_000_000_000, 0).unwrap())
        .is_err());

    let duration = MySqlDuration::new(23, 12, 34, 123_456, 6).unwrap();
    assert_eq!(
        duration.duration_format("%H %k %h %I %l %i %p %r %T %s %S %f %%"),
        "23 23 11 11 11 12 PM 11:12:34 PM 23:12:34 34 34 123456 %"
    );
    assert_eq!(duration.to_number().to_string(), "231234.123456");
    assert_eq!(
        MySqlDuration::new(-11, -30, -45, -923_345, 6)
            .unwrap()
            .to_number()
            .to_string(),
        "-113045.923345"
    );
    assert_eq!(
        MySqlDuration::new(10, 10, 10, 888_888, 6)
            .unwrap()
            .round_frac(0)
            .unwrap()
            .to_string(),
        "10:10:11"
    );
    assert_eq!(
        duration.compare_string("23:12:34.123456").unwrap(),
        std::cmp::Ordering::Equal
    );
}

/// Exact source rows from `pkg/types/time_test.go::TestDurationAdd`.
#[test]
fn test_duration_add() {
    for (left, left_fsp, right, right_fsp, output) in [
        ("00:00:00.1", 1, "00:00:00.1", 1, "00:00:00.2"),
        ("00:00:00", 0, "00:00:00.1", 1, "00:00:00.1"),
        ("00:00:00.09", 2, "00:00:00.01", 2, "00:00:00.10"),
        ("00:00:00.099", 3, "00:00:00.001", 3, "00:00:00.100"),
    ] {
        let left = parse_mysql_duration(left, left_fsp, &tidb_go_zoneinfo::Location::UTC, true, false).unwrap();
        let right = parse_mysql_duration(right, right_fsp, &tidb_go_zoneinfo::Location::UTC, true, false).unwrap();
        let left = MySqlDuration::from_nanoseconds(left.nanoseconds(), left.fsp()).unwrap();
        let right = MySqlDuration::from_nanoseconds(right.nanoseconds(), right.fsp()).unwrap();
        assert_eq!(left.checked_add(right).unwrap().to_string(), output);
    }

    assert_eq!(
        MySqlDuration::from_nanoseconds(0, 0)
            .unwrap()
            .checked_add(MySqlDuration::default())
            .unwrap()
            .to_string(),
        "00:00:00"
    );

    let maximum = MySqlDuration::from_nanoseconds(i64::MAX, 0).unwrap();
    let minute = MySqlDuration::from_nanoseconds(60_000_000_000, 0).unwrap();
    assert_eq!(
        maximum.checked_add(minute),
        Err(DurationRoundError::Overflow)
    );
}

/// Exact source rows from `pkg/types/time_test.go::TestDurationSub`.
#[test]
fn test_duration_sub() {
    for (left, left_fsp, right, right_fsp, output) in [
        ("00:00:00.1", 1, "00:00:00.1", 1, "00:00:00.0"),
        ("00:00:00", 0, "00:00:00.1", 1, "-00:00:00.1"),
    ] {
        let left = parse_mysql_duration(left, left_fsp, &tidb_go_zoneinfo::Location::UTC, true, false).unwrap();
        let right = parse_mysql_duration(right, right_fsp, &tidb_go_zoneinfo::Location::UTC, true, false).unwrap();
        let left = MySqlDuration::from_nanoseconds(left.nanoseconds(), left.fsp()).unwrap();
        let right = MySqlDuration::from_nanoseconds(right.nanoseconds(), right.fsp()).unwrap();
        assert_eq!(left.checked_sub(right).unwrap().to_string(), output);
    }
}

#[test]
fn duration_convert_to_time_matches_source_row() {
    use chrono::{TimeZone, Utc};

    let now = Utc.with_ymd_and_hms(2023, 11, 13, 3, 9, 0).unwrap();
    let converted = MySqlDuration::new(1, 0, 0, 0, 0)
        .unwrap()
        .convert_to_time(now, TimeType::DateTime, false, false)
        .unwrap();
    assert_eq!(converted.to_string(), "2023-11-13 01:00:00");
}

/// Exact source rows from `pkg/types/time_test.go::TestDurationConvertToYearFromNow`.
#[test]
fn test_duration_convert_to_year_from_now() {
    use chrono::{DateTime, Utc};

    for (duration, now_lit, through_concat, expected) in [
        (
            MySqlDuration::new(1, 0, 0, 0, 0).unwrap(),
            "2023-11-13T03:09:00Z",
            false,
            2023,
        ),
        (
            MySqlDuration::new(40, 0, 0, 0, 0).unwrap(),
            "2023-12-31T11:00:00Z",
            false,
            2024,
        ),
        (
            MySqlDuration::new(40, 0, 0, 0, 0).unwrap(),
            "2023-12-31T11:00:00+12:00",
            false,
            2023,
        ),
        (
            MySqlDuration::new(-20, 0, 0, 0, 0).unwrap(),
            "2024-01-01T13:00:00Z",
            false,
            2023,
        ),
        (
            MySqlDuration::new(-20, 0, 0, 0, 0).unwrap(),
            "2024-01-01T13:00:00-12:00",
            false,
            2024,
        ),
        (
            MySqlDuration::new(0, 20, 12, 0, 0).unwrap(),
            "2023-11-13T03:09:00Z",
            true,
            2012,
        ),
        (
            MySqlDuration::new(0, 0, 12, 0, 0).unwrap(),
            "2023-11-13T03:09:00Z",
            true,
            2012,
        ),
        (
            MySqlDuration::new(0, 0, 0, 0, 0).unwrap(),
            "2023-11-13T03:09:00Z",
            true,
            0,
        ),
    ] {
        let now = DateTime::parse_from_rfc3339(now_lit)
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(
            duration.convert_to_year(now, through_concat).unwrap(),
            expected,
            "duration={duration}, now={now_lit}"
        );
    }

    let now = DateTime::parse_from_rfc3339("2023-11-13T03:09:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let duration = MySqlDuration::new(200, 0, 0, 0, 0).unwrap();
    // Go returns the clamped value beside ErrWarnDataOutOfRange. Keep both
    // halves so the statement layer can choose error, warning, or ignore.
    let converted = duration.convert_to_year_with_event(now, true).unwrap();
    assert_eq!(converted.value, 2155);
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
fn complete_duration_parser_handles_source_datetime_fallback_rows() {
    for (input, expected) in [
        ("2011-11-11 00:00:01", "00:00:01.000000"),
        ("20111111121212.123", "12:12:12.123000"),
        ("2011-11-11T12:12:12", "12:12:12.000000"),
    ] {
        let parsed = parse_mysql_duration(input, 6, &tidb_go_zoneinfo::Location::UTC, true, false).unwrap();
        let duration = MySqlDuration::from_nanoseconds(parsed.nanoseconds(), parsed.fsp()).unwrap();
        assert_eq!(duration.to_string(), expected, "{input}");
    }
}

#[test]
fn test_time() {
    for (input, expected) in [
        ("10:11:12", "10:11:12"),
        ("101112", "10:11:12"),
        ("020005", "02:00:05"),
        ("112", "00:01:12"),
        ("10:11", "10:11:00"),
        ("101112.123456", "10:11:12"),
        ("1112", "00:11:12"),
        ("1", "00:00:01"),
        ("12", "00:00:12"),
        ("1 12", "36:00:00"),
        ("1 10:11:12", "34:11:12"),
        ("1 10:11:12.123456", "34:11:12"),
        ("10:11:12.123456", "10:11:12"),
        ("1 10:11", "34:11:00"),
        ("1 10", "34:00:00"),
        ("24 10", "586:00:00"),
        ("-24 10", "-586:00:00"),
        ("0 10", "10:00:00"),
        ("-10:10:10", "-10:10:10"),
        ("-838:59:59", "-838:59:59"),
        ("838:59:59", "838:59:59"),
        ("2011-11-11 00:00:01", "00:00:01"),
        ("20111111121212.123", "12:12:12"),
        ("2011-11-11T12:12:12", "12:12:12"),
    ] {
        let parsed = parse_mysql_duration(input, 0, &tidb_go_zoneinfo::Location::UTC, true, false).unwrap();
        let duration = MySqlDuration::from_nanoseconds(parsed.nanoseconds(), parsed.fsp()).unwrap();
        assert_eq!(duration.to_string(), expected, "{input}");
        assert_eq!(parsed.event(), None, "{input}");
    }

    for (input, expected) in [
        ("101112.123456", "10:11:12.123456"),
        ("1 10:11:12.123456", "34:11:12.123456"),
        ("10:11:12.123456", "10:11:12.123456"),
    ] {
        let parsed = parse_mysql_duration(input, 6, &tidb_go_zoneinfo::Location::UTC, true, false).unwrap();
        let duration = MySqlDuration::from_nanoseconds(parsed.nanoseconds(), parsed.fsp()).unwrap();
        assert_eq!(duration.to_string(), expected, "{input}");
    }

    for (input, expected) in [
        ("0x", "00:00:00.000000"),
        ("1x", "00:00:01.000000"),
        ("0000-00-00", "00:00:00.000000"),
    ] {
        let parsed = parse_mysql_duration(input, 6, &tidb_go_zoneinfo::Location::UTC, true, false).unwrap();
        let duration = MySqlDuration::from_nanoseconds(parsed.nanoseconds(), parsed.fsp()).unwrap();
        assert_eq!(duration.to_string(), expected, "{input}");
        assert_eq!(
            parsed.event(),
            Some(DurationParseEvent::Truncated),
            "{input}"
        );
    }

    for input in ["2011-11-11", "232 10", "-232 10"] {
        let parsed = parse_mysql_duration(input, 0, &tidb_go_zoneinfo::Location::UTC, true, false).unwrap();
        assert!(parsed.event().is_some(), "{input}");
    }
    let overflow =
        parse_mysql_duration("4294967295 0:59:59", 0, &tidb_go_zoneinfo::Location::UTC, true, false).unwrap();
    assert_eq!(overflow.nanoseconds(), MAX_TIME_NANOS);
    assert_eq!(
        overflow.event(),
        Some(DurationParseEvent::Overflow(DurationOverflow::Positive))
    );

    assert!(parse_duration(b"00:00:00.1", -2).is_err());
    for (left, right, expected) in [
        (1, 0, std::cmp::Ordering::Greater),
        (0, 1, std::cmp::Ordering::Less),
        (0, 0, std::cmp::Ordering::Equal),
    ] {
        let left = MySqlDuration::from_nanoseconds(left, 0).unwrap();
        let right = MySqlDuration::from_nanoseconds(right, 0).unwrap();
        assert_eq!(left.compare(right), expected);
    }
}

#[test]
fn test_duration_clock() {
    for (input, hour, minute, second, microsecond) in [
        ("11:11:11.11", 11, 11, 11, 110_000),
        ("1 11:11:11.000011", 35, 11, 11, 11),
        ("2010-10-10 11:11:11.000011", 11, 11, 11, 11),
    ] {
        let parsed = parse_mysql_duration(input, 6, &tidb_go_zoneinfo::Location::UTC, true, false).unwrap();
        let duration = MySqlDuration::from_nanoseconds(parsed.nanoseconds(), parsed.fsp()).unwrap();
        assert_eq!(duration.hour(), hour, "{input}");
        assert_eq!(duration.minute(), minute, "{input}");
        assert_eq!(duration.second(), second, "{input}");
        assert_eq!(duration.microsecond(), microsecond, "{input}");
    }
}

#[test]
fn raw_duration_parts_keep_source_metadata_without_weakening_validation() {
    assert_eq!(
        MySqlDuration::from_nanoseconds(1, -1).unwrap().fsp(),
        0,
        "the ordinary SQL constructor still normalizes UnspecifiedFsp"
    );
    assert_eq!(MySqlDuration::from_raw_parts(1, -1).fsp(), -1);
    assert_eq!(MySqlDuration::from_raw_parts(1, 7).fsp(), 7);
}

/// Complete translation of `pkg/types/time_test.go::TestTimeFsp`.
#[test]
fn test_time_fsp() {
    for (input, fsp, expected) in [
        ("00:00:00.1", 0, "00:00:00"),
        ("00:00:00.1", 1, "00:00:00.1"),
        ("00:00:00.777777", 2, "00:00:00.78"),
        ("00:00:00.777777", 6, "00:00:00.777777"),
        ("00:00:00.777777", -1, "00:00:01"),
        ("00:00:00.001", 3, "00:00:00.001"),
        ("08:29:59.537368", 0, "08:30:00"),
        ("08:59:59.537368", 0, "09:00:00"),
    ] {
        let parsed = parse_mysql_duration(input, fsp, &tidb_go_zoneinfo::Location::UTC, true, false).unwrap();
        let duration = MySqlDuration::from_nanoseconds(parsed.nanoseconds(), parsed.fsp()).unwrap();
        assert_eq!(duration.to_string(), expected, "{input} fsp={fsp}");
    }

    assert!(parse_mysql_duration("00:00:00.1", -2, &tidb_go_zoneinfo::Location::UTC, true, false).is_err());
}

/// Complete translation of
/// `pkg/types/time_test.go::TestTruncateOverflowMySQLTime`.
#[test]
fn test_truncate_overflow_mysql_time() {
    // Source: pkg/types/time.go::TruncateOverflowMySQLTime and
    // pkg/types/time_test.go::TestTruncateOverflowMySQLTime.
    let positive = truncate_overflow_mysql_time(MAX_TIME_NANOS + 1);
    assert_eq!(positive.value(), MAX_TIME_NANOS);
    assert_eq!(positive.overflow(), Some(DurationOverflow::Positive));
    assert_eq!(
        positive.event(),
        Some(DurationParseEvent::Overflow(DurationOverflow::Positive))
    );

    let negative = truncate_overflow_mysql_time(MIN_TIME_NANOS - 1);
    assert_eq!(negative.value(), MIN_TIME_NANOS);
    assert_eq!(negative.overflow(), Some(DurationOverflow::Negative));
    assert_eq!(
        negative.event(),
        Some(DurationParseEvent::Overflow(DurationOverflow::Negative))
    );

    for value in [
        MAX_TIME_NANOS,
        MIN_TIME_NANOS,
        MAX_TIME_NANOS - 1,
        MIN_TIME_NANOS + 1,
    ] {
        let result = truncate_overflow_mysql_time(value);
        assert_eq!(result.value(), value);
        assert_eq!(result.overflow(), None);
        assert_eq!(result.event(), None);
    }
}

#[test]
fn duration_parse_events_classify_source_warning_branches() {
    // Source: pkg/types/time.go::{matchDuration, ParseDuration,
    // TruncateOverflowMySQLTime}; the owner decides warning/error policy.
    let in_range = parse_duration(b"10:11:12", 0).unwrap();
    assert_eq!(in_range.event(), None);

    let positive = parse_duration(b"232 10", 0).unwrap();
    assert_eq!(
        positive.event(),
        Some(DurationParseEvent::Overflow(DurationOverflow::Positive))
    );
    let negative = parse_duration(b"-232 10", 0).unwrap();
    assert_eq!(
        negative.event(),
        Some(DurationParseEvent::Overflow(DurationOverflow::Negative))
    );

    let fallback = parse_duration(b"2011-11-11 00:00:01", 0).unwrap_err();
    assert_eq!(
        fallback.event(),
        Some(DurationParseEvent::DateTimeFallback(
            DurationDateTimeFallbackKind::Separated
        ))
    );

    let truncated = parse_duration(b"0x", 0).unwrap();
    assert_eq!(truncated.event(), Some(DurationParseEvent::Truncated));
    let rejected = parse_duration(b"10:70:00", 0).unwrap_err();
    assert_eq!(rejected.event(), Some(DurationParseEvent::Truncated));
    let invalid_fsp = parse_duration(b"10:11:12", -2).unwrap_err();
    assert_eq!(invalid_fsp.event(), None);
}

#[test]
fn round_duration_fsp_matches_source_round_rows() {
    // Source: pkg/types/time.go::Duration.RoundFrac and
    // pkg/types/time_test.go::TestRoundFrac duration rows.
    let second = 1_000_000_000_i64;
    let value = 10 * 60 * 60 * second + 10 * 60 * second + 10 * second + 123_456_000;
    let rounded = round_duration_fsp(value, 6, 4).unwrap();
    assert_eq!(rounded.nanoseconds(), value + 44_000);
    assert_eq!(rounded.fsp(), 4);

    let rounded = round_duration_fsp(value, 6, 0).unwrap();
    assert_eq!(
        rounded.nanoseconds(),
        10 * 60 * 60 * second + 10 * 60 * second + 10 * second
    );
    assert_eq!(rounded.fsp(), 0);

    let carry = round_duration_fsp(999_999_000, 6, 4).unwrap();
    assert_eq!(carry.nanoseconds(), second);
    assert_eq!(carry.fsp(), 4);

    let negative = round_duration_fsp(-999_999_000, 6, 0).unwrap();
    assert_eq!(negative.nanoseconds(), -second);
    assert_eq!(negative.fsp(), 0);

    // Go's time.Time.Round resolves an exact negative tie toward positive
    // infinity (`-1.5ms` -> `-1ms`), while a value past the tie still rounds
    // away from zero (`-1.501ms` -> `-2ms`).
    assert_eq!(
        round_duration_fsp(-1_500_000, 6, 3).unwrap().nanoseconds(),
        -1_000_000
    );
    assert_eq!(
        round_duration_fsp(-1_501_000, 6, 3).unwrap().nanoseconds(),
        -2_000_000
    );

    let unchanged = round_duration_fsp(123, 4, 4).unwrap();
    assert_eq!(unchanged.nanoseconds(), 123);
    assert_eq!(unchanged.fsp(), 4);

    let clamped_unchanged = round_duration_fsp(123, 6, 7).unwrap();
    assert_eq!(clamped_unchanged.nanoseconds(), 123);
    assert_eq!(clamped_unchanged.fsp(), 6);

    assert_eq!(
        round_duration_fsp(1, 6, -2),
        Err(DurationRoundError::InvalidFsp(super::FspError::InvalidFsp(
            -2
        )))
    );
}

#[test]
fn parse_duration_matches_source_colon_and_day_forms() {
    // Source: pkg/types/time.go::{matchDuration, ParseDuration} and the
    // valid rows in pkg/types/time_test.go::TestTime.
    let parsed = parse_duration(b"10:11:12.123456", 6).unwrap();
    assert_eq!(
        parsed.nanoseconds(),
        10 * 3_600_000_000_000 + 11 * 60_000_000_000 + 12_123_456_000
    );
    let spaced = parse_duration(b"101112 .123456", 6).unwrap();
    assert_eq!(spaced.nanoseconds(), parsed.nanoseconds());
    assert_eq!(parsed.fsp(), 6);
    assert_eq!(parsed.overflow(), None);

    let parsed = parse_duration(b"1 10:11:12.123456", 6).unwrap();
    assert_eq!(
        parsed.nanoseconds(),
        34 * 3_600_000_000_000 + 11 * 60_000_000_000 + 12_123_456_000
    );

    let parsed = parse_duration(b"-10:10:10", 0).unwrap();
    assert_eq!(
        parsed.nanoseconds(),
        -(10 * 3_600_000_000_000 + 10 * 60_000_000_000 + 10_000_000_000)
    );
    assert_eq!(parsed.fsp(), 0);

    let parsed = parse_duration(b"10:11", 0).unwrap();
    assert_eq!(
        parsed.nanoseconds(),
        10 * 3_600_000_000_000 + 11 * 60_000_000_000
    );

    let parsed = parse_duration(b"101112.123456", 6).unwrap();
    assert_eq!(
        parsed.nanoseconds(),
        10 * 3_600_000_000_000 + 11 * 60_000_000_000 + 12_123_456_000
    );
    assert_eq!(
        parse_duration(b"020005", 0).unwrap().nanoseconds(),
        2 * 3_600_000_000_000 + 5_000_000_000
    );
    assert_eq!(
        parse_duration(b"112", 0).unwrap().nanoseconds(),
        72_000_000_000
    );
    assert_eq!(
        parse_duration(b"1112", 0).unwrap().nanoseconds(),
        11 * 60_000_000_000 + 12_000_000_000
    );
    assert_eq!(
        parse_duration(b"1", 0).unwrap().nanoseconds(),
        1_000_000_000
    );
    assert_eq!(
        parse_duration(b"12", 0).unwrap().nanoseconds(),
        12_000_000_000
    );

    for (input, expected_nanos) in [
        (b"1 12".as_slice(), 36_i64 * 3_600_000_000_000),
        (
            b"1 10:11".as_slice(),
            34 * 3_600_000_000_000 + 11 * 60_000_000_000,
        ),
        (b"1 10".as_slice(), 34 * 3_600_000_000_000),
        (b"24 10".as_slice(), 586 * 3_600_000_000_000),
    ] {
        assert_eq!(
            parse_duration(input, 0).unwrap().nanoseconds(),
            expected_nanos
        );
    }
    assert_eq!(
        parse_duration(b"-24 10", 0).unwrap().nanoseconds(),
        -586 * 3_600_000_000_000
    );

    let overflow = parse_duration(b"4294967295 0:59:59", 0).unwrap();
    assert_eq!(overflow.nanoseconds(), MAX_TIME_NANOS);
    assert_eq!(overflow.overflow(), Some(DurationOverflow::Positive));
    for input in [b"232 10".as_slice(), b"4294967295 0:59:59"] {
        let parsed = parse_duration(input, 0).unwrap();
        assert_eq!(parsed.nanoseconds(), MAX_TIME_NANOS);
        assert_eq!(parsed.overflow(), Some(DurationOverflow::Positive));
    }
    let negative_overflow = parse_duration(b"-232 10", 0).unwrap();
    assert_eq!(negative_overflow.nanoseconds(), MIN_TIME_NANOS);
    assert_eq!(
        negative_overflow.overflow(),
        Some(DurationOverflow::Negative)
    );

    let parsed = parse_duration(b"10:11:12.999", 2).unwrap();
    assert_eq!(
        parsed.nanoseconds(),
        10 * 3_600_000_000_000 + 11 * 60_000_000_000 + 13_000_000_000
    );

    let parsed = parse_duration(b"838:59:59", 0).unwrap();
    assert_eq!(parsed.nanoseconds(), MAX_TIME_NANOS);

    assert_eq!(
        parse_duration(b"10:61:12", 0),
        Err(DurationParseError::InvalidFormat)
    );
    // Not datetime-shaped for `canFallbackToDateTime` (no ' ' or 'T' tail), so
    // the source reads `2011` as compact HHMMSS and warns on the leftover.
    let date_shaped = parse_duration(b"2011-11-11", 0).unwrap();
    assert_eq!(
        date_shaped.nanoseconds(),
        20 * 60_000_000_000 + 11_000_000_000
    );
    assert_eq!(date_shaped.event(), Some(DurationParseEvent::Truncated));
    assert_eq!(
        parse_duration(b"2011-11-11 00:00:01", 0),
        Err(DurationParseError::DateTimeFallback(
            DurationDateTimeFallbackKind::Separated
        ))
    );
    assert_eq!(
        parse_duration(b"20111111121212.123", 6),
        Err(DurationParseError::DateTimeFallback(
            DurationDateTimeFallbackKind::Compact14
        ))
    );
    assert_eq!(
        parse_duration(b"1234567", 0),
        Err(DurationParseError::InvalidFormat)
    );
    // Source `matchDuration` keeps the parsed value for trailing garbage on a
    // short literal, so `0x` is a warning, not a rejection.
    let trailing = parse_duration(b"0x", 0).unwrap();
    assert_eq!(trailing.nanoseconds(), 0);
    assert_eq!(trailing.event(), Some(DurationParseEvent::Truncated));
}

/// Go oracle (`types.ParseDuration(DefaultStmtNoWarningContext, s, 6)`), run
/// against `pkg/types` on this tree:
///
/// ```text
/// "11:22:33abc"          -> 11:22:33.000000  null=false err=1292
/// "10:70:00"             -> 00:00:00         null=true  err=1292
/// "1 11:22:33x"          -> 35:22:33.000000  null=false err=1292
/// "123"                  -> 00:01:23.000000  null=false err=<nil>
/// "839:00:00"            -> 838:59:59.000000 null=false err=1292
/// "-839:00:00"           -> -838:59:59.000000 null=false err=1292
/// "11:22:33."            -> 11:22:33.000000  null=false err=<nil>
/// "11:22 33"             -> 11:22:00.000000  null=false err=1292
/// "11:22:33 abc"         -> 00:00:00         null=true  err=1292
/// "11:22:33.abc"         -> 00:00:00         null=true  err=1292
/// "111111111111abc"      -> 00:00:00         null=true  err=1292
/// "11:22:33xxxxxxxxxxxx" -> 00:00:00         null=true  err=1292
/// ```
///
/// `null=true` is the source's NULL outcome, which surfaces here as `Err`;
/// `null=false err=1292` is the value-plus-warning outcome, which surfaces as
/// `Ok` with a non-`None` [`DurationParseEvent`].
#[test]
fn malformed_duration_input_has_only_the_two_source_outcomes() {
    for (input, expected, event) in [
        (
            "11:22:33abc",
            "11:22:33.000000",
            Some(DurationParseEvent::Truncated),
        ),
        (
            "1 11:22:33x",
            "35:22:33.000000",
            Some(DurationParseEvent::Truncated),
        ),
        ("123", "00:01:23.000000", None),
        ("11:22:33.", "11:22:33.000000", None),
        (
            "11:22 33",
            "11:22:00.000000",
            Some(DurationParseEvent::Truncated),
        ),
        (
            "839:00:00",
            "838:59:59.000000",
            Some(DurationParseEvent::Overflow(DurationOverflow::Positive)),
        ),
        (
            "-839:00:00",
            "-838:59:59.000000",
            Some(DurationParseEvent::Overflow(DurationOverflow::Negative)),
        ),
    ] {
        let parsed = parse_mysql_duration(input, 6, &tidb_go_zoneinfo::Location::UTC, true, false).unwrap();
        let duration = MySqlDuration::from_nanoseconds(parsed.nanoseconds(), parsed.fsp()).unwrap();
        assert_eq!(duration.to_string(), expected, "{input}");
        assert_eq!(parsed.event(), event, "{input}");
    }

    // The source's other outcome is NULL: an invalid minute/second field, or
    // leftover bytes on a literal whose `charsLen` reaches 12. Neither one
    // re-parses the leading digit run.
    for input in [
        "10:70:00",
        "11:22:33 abc",
        "11:22:33.abc",
        "111111111111abc",
        "11:22:33xxxxxxxxxxxx",
        "abc",
        "",
    ] {
        assert!(
            parse_mysql_duration(input, 6, &tidb_go_zoneinfo::Location::UTC, true, false).is_err(),
            "{input}"
        );
    }
}

#[test]
fn duration_batch_calendar_fallback_rounds_after_extracting_the_clock() {
    for input in ["2024-01-01 23:59:59.999999", "20240101235959.999999"] {
        let parsed = parse_mysql_duration(input, 0, &chrono::Utc, true, false).unwrap();
        assert_eq!(
            MySqlDuration::from_nanoseconds(parsed.nanoseconds(), parsed.fsp())
                .unwrap()
                .to_string(),
            "24:00:00",
            "{input}"
        );
    }
}
