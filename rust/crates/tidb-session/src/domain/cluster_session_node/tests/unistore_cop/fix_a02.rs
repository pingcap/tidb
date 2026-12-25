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

//! Statements about physical planning and the rewrite rules whose answers differed from Go's
//! (`testdata/fix_a02_go.txt`, each section run on Go master).

use super::sql_kit::*;

go_answers! { "fix_a02_go.txt":
    using_join_hidden_columns,
    using_join_under_a_subquery,
    group_by_ambiguous_name,
    collation_mix_of_built_equalities,
    cte_used_twice_over_a_decorrelated_subquery,
    cartesian_join_order_threshold,
    encode_key_conversions,
    statements_summary_time_range,
    max_count_beside_a_distinct_aggregate,
    cached_batch_point_get_with_equal_handles,
    index_join_inner_selectivity,
    stream_aggregate_over_an_index_order,
    vectorized_null_argument,
    null_parameter_beside_an_in_list,
    index_orders_with_the_handle,
    index_merge_keeps_the_order_of_prefix_partials,
    semi_join_rewrite_after_predicate_push_down,
}
