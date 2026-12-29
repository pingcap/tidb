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
//! A filter reads the column a USING/NATURAL join merged away as the join's
//! output column, recorded from Go into `testdata/fix_a66_go.txt` (Go
//! `48fa8aabab`'s tests among them).

use super::sql_kit::*;

go_answers! {
    "fix_a66_go.txt":
    a_filter_reads_a_merged_join_column_as_the_output_column,
    a_filter_on_a_merged_column_keeps_its_type,
}
