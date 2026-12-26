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

//! The access paths the planner picks, the row order they give and the rows they
//! read, against Go's answers (`testdata/access_path_answers_go.txt`, each
//! section run on Go master).

use super::sql_kit::*;

go_answers! { "access_path_answers_go.txt":
    nulls_high_order,
    nulls_high_correlated,
    nulls_high_collation,
    nulls_high_plan_cache,
    large_in_lists_on_a_unique_key,
    correlated_index_merge_orders,
    backoff_estimates_have_a_floor,
    partitioned_point_plans,
    planner_leftovers,
    batch_point_get_orders,
    batch_point_get_orders_when_prepared,
    leading_over_static_partitions,
    warnings_of_a_statement_that_fails_to_plan,
    exists_without_decorrelation,
    aggregates_over_a_unique_key,
    collated_order_by_limit,
    filters_on_a_virtual_column_run_in_tidb,
    cost_model_version_1_of_merges_and_batch_point_reads,
    is_null_on_an_index_prefix,
    an_outer_join_becomes_an_anti_join_by_dependencies,
    access_paths_with_leftover_filters,
    access_paths_of_a_partitioned_table,
    an_outer_using_join_keeps_both_columns,
    handle_ranges_from_ors_of_points_and_ranges,
    handle_ranges_from_ors_with_statistics,
    partition_lists_of_pruning_by_points,
}
