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

//! Go `PlanBuilder.timeRangeForSummaryTable` (`logical_plan_builder.go`):
//! the window the summary memory tables (`INSPECTION_RESULT`,
//! `INSPECTION_SUMMARY`, `METRICS_SUMMARY[_BY_LABEL]`) query, from the
//! `TIME_RANGE` hint or the last 30 minutes.
//!
//! The window's bounds are kept as Go's `util.MetricTableTimeFormat` text in
//! the process's local zone, which is what Go's `QueryTimeRange.Condition`
//! renders them as.

use chrono::{DateTime, Duration, Local, TimeZone, Timelike};

use tidb_exprctx::Columns;

use tidb_infoschema::table_source::TableSource;
use super::PlanBuilder;
use tidb_planner_core_operator_logicalop::mem_table::QueryTimeRange;

/// Go `util.MetricTableTimeFormat`.
const METRIC_TABLE_TIME_FORMAT: &str = "2006-01-02 15:04:05.999";

/// Go's `defaultSummaryDuration`.
const DEFAULT_SUMMARY_DURATION_MINUTES: i64 = 30;

impl<S: TableSource> PlanBuilder<'_, S> {
    /// Go `timeRangeForSummaryTable`.
    pub(crate) fn time_range_for_summary_table(&mut self) -> QueryTimeRange {
        let default_duration = Duration::minutes(DEFAULT_SUMMARY_DURATION_MINUTES);
        let hint = self
            .table_hints
            .plan_hints
            .read()
            .unwrap()
            .time_range
            .clone()
            .filter(|(from, to)| !from.is_empty() || !to.is_empty());
        let Some((from_hint, to_hint)) = hint else {
            let to = Local::now();
            return query_time_range(to - default_duration, to);
        };
        let parse = |text: &str| match parse_in_local(text) {
            Ok(time) => Some(time),
            Err(message) => {
                self.ctx.append_warning(1105, &message);
                None
            }
        };
        let from = parse(&from_hint);
        let to = parse(&to_hint);
        let (from, to) = match (from, to) {
            (Some(from), Some(to)) => (from, to),
            (Some(from), None) => (from, from + default_duration),
            (None, Some(to)) => (to - default_duration, to),
            (None, None) => {
                let to = Local::now();
                (to - default_duration, to)
            }
        };
        query_time_range(from, to)
    }
}

fn query_time_range(from: DateTime<Local>, to: DateTime<Local>) -> QueryTimeRange {
    QueryTimeRange {
        from: format_metric_table_time(from),
        to: format_metric_table_time(to),
    }
}

/// Go `t.Format(util.MetricTableTimeFormat)`: up to three fractional digits,
/// truncated, with trailing zeros and a bare dot dropped.
fn format_metric_table_time(time: DateTime<Local>) -> String {
    let mut text = time.format("%Y-%m-%d %H:%M:%S").to_string();
    let millis = time.nanosecond() / 1_000_000 % 1000;
    if millis > 0 {
        text.push('.');
        text.push_str(format!("{millis:03}").trim_end_matches('0'));
    }
    text
}

/// Go `time.ParseInLocation(util.MetricTableTimeFormat, text, time.Local)`.
/// An error is Go's `*time.ParseError` text.
fn parse_in_local(text: &str) -> Result<DateTime<Local>, String> {
    let naive = tidb_go_time_layout::parse(METRIC_TABLE_TIME_FORMAT, text)?.wall;
    Ok(Local
        .from_local_datetime(&naive)
        .earliest()
        .unwrap_or_else(|| Local.from_utc_datetime(&naive)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_wall(text: &str) -> Result<chrono::NaiveDateTime, String> {
        tidb_go_time_layout::parse(METRIC_TABLE_TIME_FORMAT, text).map(|time| time.wall)
    }

    /// Go's answers for `time.ParseInLocation("2006-01-02 15:04:05.999", s,
    /// time.Local)`, captured from Go.
    #[test]
    fn parses_and_refuses_as_go_time_parse() {
        let cases: &[(&str, Result<&str, &str>)] = &[
            ("2020-02-29 08:09:10.1234", Ok("2020-02-29 08:09:10.123")),
            ("2020-02-29 8:09:10", Ok("2020-02-29 08:09:10")),
            (
                "2020-1-01 00:00:00",
                Err(
                    "parsing time \"2020-1-01 00:00:00\" as \"2006-01-02 15:04:05.999\": \
                     cannot parse \"1-01 00:00:00\" as \"01\"",
                ),
            ),
            (
                "2020-13-01 00:00:00",
                Err("parsing time \"2020-13-01 00:00:00\": month out of range"),
            ),
            (
                "2019-02-29 00:00:00",
                Err("parsing time \"2019-02-29 00:00:00\": day out of range"),
            ),
            (
                "2020-01-01",
                Err(
                    "parsing time \"2020-01-01\" as \"2006-01-02 15:04:05.999\": \
                     cannot parse \"\" as \"15\"",
                ),
            ),
            (
                "2020-01-01 00:00:00x",
                Err("parsing time \"2020-01-01 00:00:00x\": extra text: \"x\""),
            ),
            ("2020-01-01  00:00:00", Ok("2020-01-01 00:00:00")),
            (
                "20a0-01-01 00:00:00",
                Err(
                    "parsing time \"20a0-01-01 00:00:00\" as \"2006-01-02 15:04:05.999\": \
                     cannot parse \"20a0-01-01 00:00:00\" as \"2006\"",
                ),
            ),
            (
                "2020-01-01 24:00:00",
                Err("parsing time \"2020-01-01 24:00:00\": hour out of range"),
            ),
            (
                "2020-01-01 00:00:00.",
                Err("parsing time \"2020-01-01 00:00:00.\": extra text: \".\""),
            ),
            (
                "2020-01-01 00:00:00.1234567891234",
                Ok("2020-01-01 00:00:00.123"),
            ),
            (
                "x\"y",
                Err("parsing time \"x\\\"y\" as \"2006-01-02 15:04:05.999\": \
                     cannot parse \"x\\\"y\" as \"2006\""),
            ),
            (
                "2020-01-00 00:00:00",
                Err("parsing time \"2020-01-00 00:00:00\": day out of range"),
            ),
        ];
        for (input, expected) in cases {
            let answer = parse_in_local(input).map(format_metric_table_time);
            assert_eq!(
                answer.as_deref(),
                expected.map_err(str::to_owned).as_deref(),
                "{input}"
            );
        }
        assert_eq!(
            parse_wall("2020-01-01 00:00:00.1234567891234")
                .unwrap()
                .nanosecond(),
            123_456_789
        );
    }
}
