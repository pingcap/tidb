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

//! Go `util.AccessPath`'s helpers that need the operator's scan metadata:
//! `SplitCorColAccessCondFromFilters` and the resolved TiKV table-scan descriptor a table reader is explained by.

/// Go AccessPath.SplitCorColAccessCondFromFilters. Extends an equality
/// prefix through correlated equalities, optionally ending in a range.
/// The caller marks the statement as Go's `SetSkipPlanCache` does.
pub fn split_correlated_access_conditions(
    filters: &[tidb_expr::expression::Expression],
    columns: &[tidb_expr::column::Column],
    lengths: &[i64],
    eq_or_in_count: usize,
) -> (
    Vec<tidb_expr::expression::Expression>,
    Vec<tidb_expr::expression::Expression>,
    Vec<usize>,
) {
    use tidb_expr::expression::Expression;
    fn matches(
        expr: &Expression,
        col: &tidb_expr::column::Column,
        constant: bool,
        range: bool,
    ) -> bool {
        let Expression::ScalarFunction(fun) = expr else {
            return false;
        };
        if if range {
            !["lt", "le", "gt", "ge"].contains(&fun.func_name.lowercase())
        } else {
            fun.func_name.lowercase() != "eq"
        } {
            return false;
        }
        let [left, right] = fun.args.as_slice() else {
            return false;
        };
        for (column, value) in [(left, right), (right, left)] {
            let Expression::Column(column) = column else {
                continue;
            };
            if column.ret_type.as_deref().is_some_and(|tp| {
                tp.eval_type() == tidb_datatype::EvalType::String
                    && !tidb_datatype::compatible_collate(
                        fun.collation.charset_and_collation().1,
                        tp.collation_name(),
                    )
            }) {
                return false;
            }
            if column.unique_id == col.unique_id
                && if constant {
                    matches!(value, Expression::Constant(_))
                } else {
                    matches!(value, Expression::CorrelatedColumn(_))
                }
            {
                return true;
            }
        }
        false
    }
    let mut access = Vec::new();
    let mut used = vec![false; filters.len()];
    let mut reserved = vec![false; filters.len()];
    let mut reserve_suffix = false;
    // Go `markConstCol`'s positions.
    let mut const_cols = Vec::new();
    for i in eq_or_in_count..columns.len() {
        let mut matched = false;
        for (j, filter) in filters.iter().enumerate() {
            if used[j] {
                continue;
            }
            let constant = matches(filter, &columns[i], true, false);
            if i == eq_or_in_count && constant {
                return (Vec::new(), filters.to_vec(), Vec::new());
            }
            if constant || matches(filter, &columns[i], false, false) {
                access.push(filter.clone());
                // A runtime TIMESTAMP bound may be calendar-invalid. Range
                // fallback can discard this column and the remaining suffix,
                // so keep their predicates.
                reserve_suffix = reserve_suffix
                    || columns[i].ret_type.as_deref().is_some_and(|tp| {
                        tp.code() == tidb_datatype::FieldTypeCode::Timestamp
                    });
                reserved[j] = reserve_suffix;
                if lengths[i] == -1 {
                    used[j] = true;
                    const_cols.push(i);
                }
                matched = true;
                break;
            }
        }
        if !matched {
            if let Some((_, filter)) = filters
                .iter()
                .enumerate()
                .find(|(j, filter)| !used[*j] && matches(filter, &columns[i], false, true))
            {
                access.push(filter.clone());
            }
            break;
        }
    }
    let remained = filters
        .iter()
        .zip(used.into_iter().zip(reserved))
        .filter_map(|(expr, (used, reserved))| (!used || reserved).then(|| expr.clone()))
        .collect();
    (access, remained, const_cols)
}

// ---------------------------------------------------------------------------
// Go `getPossibleAccessPaths` (`planbuilder.go:1320`): the ENUMERATION step.
// ---------------------------------------------------------------------------
