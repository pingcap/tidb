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

//! Point plans of statements with several unique indexes, clustered keys,
//! partitions and hints (`testdata/fix_a29_go.txt`, each section run on Go
//! master).

use super::sql_kit::*;
use super::*;

go_answers! { "fix_a29_go.txt":
    /// Go `checkTblIndexForPointPlan` and `newBatchPointGetPlan` pass over an
    /// index the hints refuse and try the next one.
    point_plans_take_the_first_unique_index_the_hints_leave,
    a_clustered_key_is_one_of_the_unique_indexes,
    a_window_clause_takes_no_batch_point_get,
    batch_point_gets_need_a_bare_partition_column,
    static_pruning_reads_a_global_index_only_through_a_point_plan,
    batch_conversions_warn_in_written_order,
}

/// Rows that Go's point plans miss: they read a `_tidb_rowid` constant's
/// integer field whatever its type is, and take one column named twice for
/// both columns of an index.
#[test]
fn point_plans_find_the_rows_go_misses() {
    let (stack, _cop) = cop_backed_stack();
    let mut tk = session(&stack, 911);
    exec_all(
        &mut tk,
        &["create table n (a int, b int, unique key ab(a, b))", "insert into n values (1, 1), (2, 2)"],
    );
    for query in [
        "select * from n where _tidb_rowid = 1",
        "select * from n where _tidb_rowid = 1.0",
        "select * from n where _tidb_rowid = '1'",
        "select * from n where (a, a) in ((1, 1))",
    ] {
        assert_eq!(answer(&mut tk, query), "1|1", "{query}");
    }
}
