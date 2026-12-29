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

//! The statistics of a common table expression against the answers a Go
//! TiDB recorded in `testdata/fix_a50_go.txt`.

use super::sql_kit::*;

go_answers! {
    "fix_a50_go.txt":
    a_recursive_cte_blends_its_distinct_rows_by_the_group_ndv_ratio,
}
