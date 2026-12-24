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

//! Subqueries, set operations, window functions, names and restored text,
//! against Go's answers (`testdata/query_answers_go.txt`, each section run on
//! Go master).

use super::sql_kit::*;

go_answers! { "query_answers_go.txt":
    a_computed_column_is_coercible,
    a_computed_column_keeps_its_repertoire,
    a_null_subquery_column,
    a_rollup_of_one_row,
    a_view_names_its_sequence,
    admin_show_slow_columns,
    admin_statements_on_a_view,
    aggregates_of_correlated_aggregates,
    clauses_of_nested_set_operations,
    default_of_a_merged_column,
    digests_of_names_that_begin_with_a_digit,
    do_refuses_window_functions,
    full_group_by_names_the_database,
    generated_char_using,
    group_by_an_in_subquery,
    hidden_columns_of_using_joins,
    in_below_a_quantified_operand_keeps_null,
    insert_refusals,
    integers_too_large_for_a_position,
    lateral_on_clause_subqueries,
    names_in_errors,
    order_by_a_correlated_subquery,
    outer_aggregates_in_inner_order_by_and_having,
    parenthesised_in_lists,
    parenthesised_queries_and_their_tails,
    partition_by_a_position,
    partition_clause_on_a_view,
    quantified_operands_with_aggregates,
    range_frames_with_a_computed_interval,
    split_values_with_a_subquery,
    subqueries_beside_window_functions,
    columns_that_order_by_reports,
    names_of_correlated_columns,
    quantified_operands_beside_windows,
    operators_after_a_predicate,
    delete_reads_its_source_first,
    merged_columns_beside_windows,
    text_of_bindings,
    text_of_views,
    errors_of_names_and_operators,
    merged_columns_in_subqueries,
    a_varchar_longer_than_its_charset_allows,
    order_by_subquery_of_a_dropped_sort,
    a_clock_in_a_daylight_saving_gap,
    a_gap_after_the_last_timestamp,
    a_timestamp_out_of_its_range,
    time_values_compare_with_their_fraction,
    convert_tz_of_the_last_days,
    str_to_date_with_trailing_blanks,
    timediff_of_a_zero_timestamp,
    a_product_keeps_its_digits,
    date_joined_with_year,
    bytes_that_are_not_utf8_as_values,
    modify_bytes_that_are_not_utf8,
    casts_of_bytes_that_are_not_utf8,
    bytes_that_are_not_utf8_as_a_condition,
    json_schema_valid_keywords,
    group_concat_orders_as_datums_compare,
    arguments_that_are_not_needed,
    composite_intervals_of_the_smallest_integer,
    a_warning_names_the_member,
    text_cut_while_it_is_read,
    conditions_and_defaults_in_the_store,
    origin_default_of_year_and_char,
    year_defaults,
    zero_date_defaults_are_stored_as_they_are,
    conversions_that_no_sql_mode_allows,
    create_database_collation,
    tables_that_could_not_be_loaded,
    default_of_a_column_in_generated_columns,
    qualified_names_in_change_column,
    alter_set_default_checks_the_default,
    unnamed_indexes_in_another_letter_case,
    expression_defaults_and_their_arguments,
    temporal_literal_defaults,
    names_in_added_generated_columns,
    functions_in_generated_columns_and_checks,
    check_constraint_expression_errors,
    long_varchar_columns_and_comments,
    refused_modifications_of_binary_values,
    comments_cut_inside_a_character,
}
