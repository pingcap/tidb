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

//! Go `statement_ru_expr_test.go`.

use super::*;
use tidb_datatype::{Datum, FieldType, FieldTypeCode};
use tidb_expr::column::{Column, CorrelatedColumn};
use tidb_expr::constant::{Constant, ParamMarker};
use tidb_expression_aggregation::{AggFunctionMode, BaseFuncDesc, WindowFuncDesc};

fn int_type() -> FieldType {
    FieldType::new(FieldTypeCode::LongLong)
}

fn text_type() -> FieldType {
    FieldType::new(FieldTypeCode::VarString)
}

fn col(tp: FieldType) -> Expression {
    Expression::Column(Column::new(1, tp))
}

fn call(name: &str, tp: FieldType, args: Vec<Expression>) -> Expression {
    tidb_expr::new_function_base(&tidb_exprctx::NoColumns, name, tp, args).unwrap()
}

fn text(value: &str) -> Constant {
    Constant::new(Datum::new_string_datum(value), text_type())
}

fn work_of(expr: &Expression, evaluate_deferred: bool) -> StatementRuExprWork {
    let mut work = StatementRuExprWork { evaluate_deferred, ..StatementRuExprWork::default() };
    assert!(work.add_expr(expr, true));
    work
}

fn func_desc(name: &str, args: Vec<Expression>) -> BaseFuncDesc {
    BaseFuncDesc { name: name.into(), args: args.into(), ret_type: int_type() }
}

// Go TestStatementRUExprWork.
#[test]
fn test_statement_ru_expr_work() {
    let int = || col(int_type());
    let base = |expr: &Expression| work_of(expr, false).base;
    assert_eq!(base(&int()), 1.0);
    assert_eq!(base(&call("gt", int_type(), vec![int(), int()])), 1.0);
    let plus = call("plus", int_type(), vec![int(), int()]);
    assert_eq!(base(&call("gt", int_type(), vec![plus, int()])), 2.0);
    let and = call("and", int_type(), vec![int(), int()]);
    assert_eq!(base(&call("not", int_type(), vec![and])), 2.0);
    let mut in_args = vec![int()];
    in_args.extend((0..1000).map(|i| Expression::Constant(Constant::new(Datum::Int(i), int_type()))));
    let in_list = call("in", int_type(), in_args);
    let Expression::ScalarFunction(function) = &in_list else { panic!("{in_list:?}") };
    assert!(function.has_leaf_only_in_list());
    assert_eq!(base(&in_list), 1.0);

    let text_col = || col(text_type());
    let md5 = || call("md5", text_type(), vec![text_col()]);
    let const_hash = || call("md5", text_type(), vec![Expression::Constant(text("abc"))]);
    let mut deferred = text("");
    deferred.deferred_expr = Some(Box::new(const_hash()));
    let correlated = Expression::CorrelatedColumn(CorrelatedColumn::new(Column::new(2, text_type())));
    for (name, rhs, leaf_only, hashes) in [
        ("literal", Expression::Constant(text("abc")), true, 1.0),
        ("column", text_col(), true, 1.0),
        ("correlated column", correlated, true, 1.0),
        ("function", md5(), false, 2.0),
        ("function of a constant", const_hash(), false, 2.0),
        ("deferred constant", Expression::Constant(deferred), false, 2.0),
    ] {
        let in_list = call("in", int_type(), vec![md5(), Expression::Constant(text("abc")), rhs]);
        let Expression::ScalarFunction(function) = &in_list else { panic!("{in_list:?}") };
        assert_eq!(function.has_leaf_only_in_list(), leaf_only, "{name}");
        let work = work_of(&in_list, true);
        assert_eq!((work.units.hash, work.base), (hashes, 1.0 + hashes), "{name}");
    }

    for (name, want) in [
        ("ilike", ExprUnits { like: 1.0, ..ExprUnits::default() }),
        ("json_sum_crc32", ExprUnits { json: 1.0, ..ExprUnits::default() }),
        ("regexp_like", ExprUnits { regexp: 1.0, ..ExprUnits::default() }),
        ("sm3", ExprUnits { hash: 1.0, ..ExprUnits::default() }),
    ] {
        let mut work = StatementRuExprWork::default();
        work.add_function(name);
        assert_eq!(work, StatementRuExprWork { base: 1.0, units: want, ..StatementRuExprWork::default() }, "{name}");
    }

    for (by, base, hash) in [(text_col(), 1.0, 0.0), (md5(), 2.0, 1.0)] {
        let desc = AggFuncDesc {
            base: func_desc("group_concat", vec![text_col()]),
            mode: AggFunctionMode::Complete,
            has_distinct: false,
            order_by_items: vec![ByItems { expr: by, desc: false, nulls_high: false }],
            grouping_id: 0,
        };
        let mut work = StatementRuExprWork::default();
        assert!(work.add_agg(&[desc], &[]));
        assert_eq!((work.base, work.units.hash), (base, hash));
    }
    let window = PhysicalWindow {
        window_func_descs: vec![WindowFuncDesc { base: func_desc("row_number", Vec::new()) }],
        ..PhysicalWindow::default()
    };
    let mut work = StatementRuExprWork::default();
    assert!(work.add_window(&window));
    assert_eq!(work.base, 1.0);
}

// Go TestStatementRUJSONCast.
#[test]
fn test_statement_ru_json_cast() {
    let binary = || {
        let mut tp = text_type();
        tp.set_charset_name("binary");
        tp.set_collation_name("binary");
        tp
    };
    for (name, tp, param, disable_parse, want) in [
        ("text", text_type(), false, false, 1.0),
        ("binary", binary(), false, false, 1.0),
        ("integer", int_type(), false, false, 0.0),
        ("bound parameter", text_type(), true, false, 1.0),
        ("wrap text", text_type(), false, true, 0.0),
    ] {
        let value = if name == "integer" { Datum::Int(1) } else { Datum::new_string_datum("1") };
        // A parameter keeps the cast from being folded, as the column does.
        let arg = if param {
            let mut constant = Constant::new(value, tp);
            constant.param_marker = Some(ParamMarker { order: 0 });
            Expression::Constant(constant)
        } else {
            col(tp)
        };
        let mut target = FieldType::new(FieldTypeCode::Json);
        target.add_flags(FieldTypeFlags::PARSE_TO_JSON);
        let mut cast = tidb_expr::builtin_cast::build_cast_function(&tidb_expr::wrap_cast::ColumnsBuildContext(&tidb_exprctx::NoColumns), arg, target).unwrap();
        if disable_parse {
            tidb_expr::expr_util::disable_parse_json_flag_4_expr(&mut cast);
        }
        let work = work_of(&cast, false);
        assert_eq!((work.base, work.units.json), (1.0, want), "{name}");
    }
}
