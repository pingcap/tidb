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

//! Go `pkg/planner/core/physical_utils_test.go` (36e8a30ec4).

use crate::match_items;
use tidb_datatype::{FieldType, FieldTypeCode};
use tidb_expr::{column::Column, constant::Constant, expression::Expression, new_function_internal};
use tidb_expression_aggregation::ByItems;
use tidb_planner_property::{PhysicalProperty, SortItem};

/// Go `TestMatchItems`.
#[test]
fn match_items_as_go() {
    let longlong = || FieldType::new(FieldTypeCode::LongLong);
    let col = |id| Column::new(id, longlong());
    let (a, b) = (col(1), col(2));
    let expr = |column: &Column| Expression::Column(column.clone());
    let function = |name, ret_type, args| new_function_internal(&tidb_exprctx::NoColumns, name, ret_type, args).unwrap();
    let is_null_a = function("isnull", FieldType::new(FieldTypeCode::Tiny), vec![expr(&a)]);
    let one = Expression::Constant(Constant::new(tidb_datatype::Datum::Int(1), longlong()));
    let a_plus_1 = function("plus", longlong(), vec![expr(&a), one]);
    let high = |column: &Column, desc| SortItem { col: column.clone(), desc, nulls_high: true };
    let low = |column: &Column| SortItem::new(column.clone(), false);
    let by = |expr: &Expression, desc| ByItems::new(expr.clone(), desc);
    let (a_expr, b_expr) = (expr(&a), expr(&b));

    let cases = [
        // An empty property matches anything, even non-column items.
        (vec![], vec![by(&a_plus_1, false)], true),
        (vec![low(&a)], vec![by(&a_expr, false), by(&a_plus_1, false)], true),
        (vec![low(&a)], vec![by(&a_expr, true)], false),
        (vec![low(&a), low(&b)], vec![by(&a_expr, false)], false),
        (vec![low(&a)], vec![by(&a_plus_1, false)], false),
        // `ISNULL(a), a` with the same direction is a NULLs-high order on a.
        (vec![high(&a, false)], vec![by(&is_null_a, false), by(&a_expr, false)], true),
        (
            vec![high(&a, true), low(&b)],
            vec![by(&is_null_a, true), by(&a_expr, true), by(&b_expr, false)],
            true,
        ),
        // `ISNULL(a) DESC, a` keeps NULLs low, which is the plain order on a.
        (vec![low(&a)], vec![by(&is_null_a, true), by(&a_expr, false)], true),
        (vec![high(&a, false)], vec![by(&is_null_a, true), by(&a_expr, false)], false),
        // A NULLs-high item must not match a plain column item.
        (vec![high(&a, false)], vec![by(&a_expr, false)], false),
        (vec![low(&a)], vec![by(&is_null_a, false), by(&a_expr, false)], false),
    ];
    for (case, (sort_items, items, matches)) in cases.into_iter().enumerate() {
        let prop = PhysicalProperty { sort_items, ..Default::default() };
        assert_eq!(match_items(&prop, &items), matches, "case {case}");
    }
}
