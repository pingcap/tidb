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

//! Go `pkg/statistics/handle/autoanalyze`: the `mysql.analyze_jobs` rows an
//! ANALYZE inserts, starts, advances, finishes, deletes and cleans up.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod analyze_jobs;

use chrono::{DateTime, Utc};
use tidb_stats_handle_autoanalyze_exec as exec;

/// Go `CheckAutoAnalyzeWindow`: the configured window's start and end, and
/// whether `now` falls into it.
pub fn check_auto_analyze_window(
    sctx: &(impl exec::AutoAnalyzeSessionContext + ?Sized),
    now: DateTime<Utc>,
) -> (String, String, bool) {
    let parameters = exec::get_auto_analyze_parameters(sctx);
    let get = |name| parameters.get(name).map_or("", String::as_str);
    match exec::parse_auto_analysis_window(
        get(tidb_vardef::tidb_vars::TIDB_AUTO_ANALYZE_START_TIME),
        get(tidb_vardef::tidb_vars::TIDB_AUTO_ANALYZE_END_TIME),
    ) {
        Ok((start, end)) => {
            let within = tidb_timeutil::within_day_time_period(start.to_utc(), end.to_utc(), now);
            (start.format("%H:%M").to_string(), end.format("%H:%M").to_string(), within)
        }
        Err(error) => {
            tidb_stats_handle_logutil::stats_logger()
                .error("parse auto analyze period failed", &[tidb_logutil::zap_error(error)]);
            // Go formats its zero times.
            ("00:00".to_owned(), "00:00".to_owned(), false)
        }
    }
}
