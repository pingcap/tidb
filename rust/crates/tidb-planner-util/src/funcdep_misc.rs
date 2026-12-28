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

//! Go `pkg/planner/util/funcdep_misc.go`: what a list of conditions proves
//! about functional dependencies.

use tidb_exprctx::Columns;
use tidb_expr::expr_util::{extract_constant_eq_columns_or_scalar, extract_equivalence_columns};
use tidb_expr::expression::Expression;
use tidb_expr::simple_expr::column_refs;
use tidb_funcdep::FdSet;
use tidb_intset::FastIntSet;
use tidb_planner_core_base::ColumnIdAllocator;

use crate::null_misc::is_null_rejected;

/// Go `util.ExtractNotNullFromConds`: the columns the conjuncts prove NOT
/// NULL.
#[must_use]
pub fn extract_not_null_from_conds(conditions: &[Expression], ctx: &dyn Columns) -> FastIntSet {
    let mut not_null = FastIntSet::default();
    for condition in conditions {
        for column in column_refs(condition) {
            if !not_null.has(column.unique_id) && is_null_rejected(ctx, condition, column.unique_id) {
                not_null.insert(column.unique_id);
            }
        }
    }
    not_null
}

/// Go `util.ExtractConstantCols`: the columns, and the registered ids of the
/// expressions, that the conjuncts hold constant.
pub fn extract_constant_cols(conditions: &[Expression], column_ids: &ColumnIdAllocator, fds: &mut FdSet) -> FastIntSet {
    FastIntSet::new(
        extract_constant_eq_columns_or_scalar(Vec::new(), conditions)
            .iter()
            .filter_map(|expression| fd_object_id(expression, column_ids, fds)),
    )
}

/// Go `util.ExtractEquivalenceCols`: the pairs the conjuncts hold equal.
pub fn extract_equivalence_cols(
    conditions: &[Expression],
    column_ids: &ColumnIdAllocator,
    fds: &mut FdSet,
) -> Vec<[FastIntSet; 2]> {
    let mut equivalences = Vec::new();
    for [left, right] in extract_equivalence_columns(Vec::new(), conditions) {
        let left = fd_object_id(&left, column_ids, fds);
        let right = fd_object_id(&right, column_ids, fds);
        if let (Some(left), Some(right)) = (left, right) {
            equivalences.push([FastIntSet::new([left]), FastIntSet::new([right])]);
        }
    }
    equivalences
}

/// The id a dependency names a column or a scalar expression by; a new
/// expression is registered under a fresh column id.
pub fn fd_object_id(expression: &Expression, column_ids: &ColumnIdAllocator, fds: &mut FdSet) -> Option<i64> {
    match expression {
        Expression::Column(column) => Some(column.unique_id),
        Expression::ScalarFunction(_) => {
            let hash = expression.clone().hash_code().to_vec();
            Some(fds.is_hash_code_registered(&hash).unwrap_or_else(|| {
                let id = column_ids.alloc();
                fds.register_unique_id(hash, id);
                id
            }))
        }
        _ => None,
    }
}
