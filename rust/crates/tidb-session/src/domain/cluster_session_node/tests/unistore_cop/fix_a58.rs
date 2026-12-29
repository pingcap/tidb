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

//! AVG in materialized views, against the answers a Go TiDB recorded in
//! `testdata/fix_a58_go.txt` (`tests/integrationtest/t/executor/mview_avg.test`).

use super::sql_kit::*;

go_answers! {
    "fix_a58_go.txt":
    mview_avg_refresh,
    mview_avg_of_real,
    mview_avg_of_not_null_real,
    mview_avg_spelling,
    mview_avg_zero_increment,
    mview_avg_truncation,
    mview_avg_scale_cap,
    mview_ordinary_avg_precision,
    mview_avg_wide,
    mview_avg_range,
    mview_avg_round,
    mview_avg_strict_mode,
}
