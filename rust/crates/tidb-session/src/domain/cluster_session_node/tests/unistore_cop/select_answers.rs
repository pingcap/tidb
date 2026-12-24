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

//! What SELECT returns, against Go's answers (`testdata/select_answers_go.txt`,
//! each section run on Go master).

use super::sql_kit::*;

go_answers! { "select_answers_go.txt":
    a_filter_above_a_scalar_aggregate,
    /// A partition holding rows of other partitions' keys (EXCHANGE PARTITION
    /// WITHOUT VALIDATION) returns only the keys that route to it.
    batch_point_get_of_one_partition,
    batch_point_get_order,
    cached_merge_sort_ranges,
    cached_multi_valued_index,
    cached_shard_index,
    equal_constants_are_cast,
    equal_constants_by_collation,
    group_concat_order_by_enum,
    grouping_calls_differ,
    in_subquery_matches_once,
    index_merge_of_one_partition,
    index_merge_virtual_column,
    json_join_keys,
    lateral_aggregates_keep_outer_rows,
    like_keeps_its_column,
    /// An order hint refuses scans, never a point get.
    order_hint_on_a_point_get,
    outer_join_filter_uses_the_session,
    static_partition_index_merge,
    trim_of_null,
    vector_join_keys,
    window_alias_in_having,
    window_columns_of_two_tables,
    year_against_a_date,
}

/// Go preloads the masking policies of a schema version, through that version,
/// before sessions see it. Without them `tryPointGetPlan` gives way to normal
/// planning (`masking policy cache requires normal planning`), so a plan could
/// change right after any DDL.
#[test]
fn a_ddl_leaves_the_fast_plan_available() {
    let (stack, _users) = super::cop_backed_stack();
    let mut tk = session(&stack, 911);
    let catalog = &stack.factory.catalog;
    for i in 0..3 {
        let started = std::time::Instant::now();
        exec_all(&mut tk, &[&format!("create table t{i}(a int primary key)")]);
        assert!(catalog.get_latest().masking_policies_loaded(), "t{i}");
        assert!(started.elapsed() < std::time::Duration::from_secs(1), "the preload ran out of its budget");
    }
}
