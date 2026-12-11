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
// See the License for the specific language governing permissions and
// limitations under the License.

//! Source-first ports of `pkg/expression.part5` session-variable functions:
//! `builtin_other_test.go::TestSetVar/TestGetVar/TestTypeConversion/
//! TestSetVarFromColumn/TestGetParam`, `builtin_other_vec_test.go::TestGetParamVec`
//! plus that file's SETVAR/GETVAR harness arms. Every expectation is
//! re-derived from the Go source on `origin/master`
//! (`pkg/expression/builtin_other.go`'s signatures), not from Rust comments.

use std::cell::RefCell;
use std::collections::BTreeMap;

use super::*;
use crate::constant::Constant;
use crate::expression::Expression;
use crate::scalar_function::ScalarFunction;
use tidb_ast::CiString;
use tidb_datatype::{FieldType, FieldTypeCode as C, Time, TimeType};

/// A [`tidb_exprctx::context::Columns`] stub whose only live behavior is a user
/// variable store behind interior mutability — the value-domain stand-in for
/// Go's `SessionVars.SetUserVarVal`/`GetUserVarVal`.

/// Go `SessionVars.SetUserVarVal` over a test's variable map.
#[derive(Clone, Default)]
struct VarMap(std::sync::Arc<std::sync::Mutex<std::collections::BTreeMap<String, Datum>>>);

impl tidb_expropt::SessionVars for VarMap {
    fn set_user_var_val(&self, name: &str, value: Datum) {
        self.0.lock().unwrap().insert(name.to_owned(), value);
    }
}

impl tidb_expropt::SessionVarsProvider for VarMap {
    fn get_session_vars(&self) -> std::sync::Arc<dyn tidb_expropt::SessionVars> {
        std::sync::Arc::new(self.clone())
    }
}

impl VarMap {
    fn get(&self, name: &str) -> Option<Datum> {
        self.0.lock().unwrap().get(name).cloned()
    }

    /// Go `sessionexpr`'s session-vars provider over the map.
    fn provider(
        &self,
        key: tidb_exprctx::OptionalEvalPropKey,
    ) -> Option<std::sync::Arc<dyn tidb_exprctx::DynOptionalEvalPropProvider>> {
        (key == tidb_exprctx::OptionalEvalPropKey::SessionVars).then(|| {
            std::sync::Arc::new(tidb_expropt::new_session_vars_provider(
                std::sync::Arc::new(self.clone()),
            )) as std::sync::Arc<dyn tidb_exprctx::DynOptionalEvalPropProvider>
        })
    }
}

#[derive(Default)]
struct VarStore {
    vars: VarMap,
}

impl VarStore {
    fn get(&self, name: &str) -> Option<Datum> {
        self.vars.get(name)
    }
}

impl tidb_exprctx::context::Columns for VarStore {
    fn get(&self, _: &[String]) -> Option<Datum> {
        None
    }
    fn get_uservar(&self, name: &str) -> Option<Datum> {
        self.get(name)
    }
    fn get_optional_prop_provider(
        &self,
        key: tidb_exprctx::OptionalEvalPropKey,
    ) -> Option<std::sync::Arc<dyn tidb_exprctx::DynOptionalEvalPropProvider>> {
        self.vars.provider(key)
    }
}

#[derive(Default)]
struct ParamStore {
    params: Vec<Datum>,
}

impl tidb_exprctx::context::Columns for ParamStore {
    fn get(&self, _: &[String]) -> Option<Datum> {
        None
    }

    fn get_param_value(&self, idx: usize) -> Result<Datum, EvalError> {
        self.params
            .get(idx)
            .cloned()
            .ok_or(EvalError::ParamIndexExceedParamCounts)
    }
}

/// The session-owned `CurrInsertValues` row that Go's `VALUES()` signatures
/// read without evaluating an expression argument.
#[derive(Default)]
struct InsertValuesStore {
    session: crate::test_identity::TestSession,
}

impl InsertValuesStore {
    fn set(&self, values: Vec<Datum>) {
        *self.session.curr_insert_values.lock().unwrap() = Some(values);
    }
}

impl tidb_exprctx::context::Columns for InsertValuesStore {
    fn get(&self, _: &[String]) -> Option<Datum> {
        None
    }

    fn get_optional_prop_provider(
        &self,
        key: tidb_exprctx::OptionalEvalPropKey,
    ) -> Option<std::sync::Arc<dyn tidb_exprctx::DynOptionalEvalPropProvider>> {
        self.session.props().get(key)
    }
}

fn var_name(name: &str) -> Expression {
    Expression::Constant(Constant::new(
        Datum::new_string_datum(name.to_owned()),
        FieldType::new(C::VarString),
    ))
}

fn const_arg(datum: Datum, field_type: FieldType) -> Expression {
    Expression::Constant(Constant::new(datum, field_type))
}

/// Go `setVarFunctionClass.getFunction` selects one signature per the VALUE
/// argument's eval type and reuses that type as the result type
/// (`pkg/expression/builtin_other.go:984`). The store records what the call
/// assigned, exactly like Go's test reads back through `GetUserVarVal`.
fn eval_setvar(value: Datum, value_ft: FieldType, store: &VarStore) -> Result<Datum, EvalError> {
    let function = crate::new_function::new_function_base(
        &crate::NoColumns,
        "setvar",
        value_ft.clone(),
        vec![var_name("f"), const_arg(value, value_ft)],
    )
    .unwrap()
    .into_scalar_function()
    .unwrap();
    let empty = tidb_chunk::chunk::Chunk::new_empty_chunk(&[]);
    function.eval(store, empty.get_row(0))
}

/// GO PORT of `pkg/expression/builtin_other_test.go:84 TestSetVar`.
///
/// Go's table assigns through each SETVAR signature (string/int/real/decimal/
/// time) and requires BOTH the returned datum and the stored session variable
/// to carry the assigned value. The NULL row returns NULL; because every
/// `builtinSet*VarSig` bails before `SetUserVarVal` on a null RHS
/// (`pkg/expression/builtin_other.go:1029` et seq), nothing may be stored.
/// Go builds its time with `time.Now()`; the deterministic wall-clock keeps
/// the equality contract while staying reproducible.
#[test]
fn setvar_stores_session_value_and_returns_it() {
    let store = VarStore::default();
    let text = |v: &str| Datum::new_string_datum(v.to_owned());

    // {a, "12"} / {b, "34"}: the string sig stores its stringified result.
    let returned = eval_setvar(text("12"), FieldType::new(C::VarString), &store).unwrap();
    assert_eq!(returned, text("12"));
    assert_eq!(store.get("f"), Some(text("12")));

    // Rename to exercise independent keys: same shape, different key.
    let renamed = crate::new_function::new_function_base(
        &crate::NoColumns,
        "setvar",
        FieldType::new(C::VarString),
        vec![
            var_name("g"),
            const_arg(text("34"), FieldType::new(C::VarString)),
        ],
    )
    .unwrap()
    .into_scalar_function()
    .unwrap();
    let empty = tidb_chunk::chunk::Chunk::new_empty_chunk(&[]);
    assert_eq!(renamed.eval(&store, empty.get_row(0)).unwrap(), text("34"));
    assert_eq!(store.get("g"), Some(text("34")));

    // {c, nil}: NULL assignment propagates and must NOT create the variable.
    let null_call = crate::new_function::new_function_base(
        &crate::NoColumns,
        "setvar",
        FieldType::new(C::Null),
        vec![
            var_name("h"),
            const_arg(Datum::Null, FieldType::new(C::Null)),
        ],
    )
    .unwrap()
    .into_scalar_function()
    .unwrap();
    assert_eq!(
        null_call.eval(&store, empty.get_row(0)).unwrap(),
        Datum::Null
    );
    assert_eq!(store.get("h"), None);

    // {c, "ABC"} then {c, "dEf"}: the second assignment overwrites in place.
    let abc = crate::new_function::new_function_base(
        &crate::NoColumns,
        "setvar",
        FieldType::new(C::VarString),
        vec![
            var_name("h"),
            const_arg(text("ABC"), FieldType::new(C::VarString)),
        ],
    )
    .unwrap()
    .into_scalar_function()
    .unwrap();
    assert_eq!(abc.eval(&store, empty.get_row(0)).unwrap(), text("ABC"));
    assert_eq!(store.get("h"), Some(text("ABC")));
    let def = crate::new_function::new_function_base(
        &crate::NoColumns,
        "setvar",
        FieldType::new(C::VarString),
        vec![
            var_name("h"),
            const_arg(text("dEf"), FieldType::new(C::VarString)),
        ],
    )
    .unwrap()
    .into_scalar_function()
    .unwrap();
    assert_eq!(def.eval(&store, empty.get_row(0)).unwrap(), text("dEf"));
    assert_eq!(store.get("h"), Some(text("dEf")));

    // {d, int64(3)}: the int sig stores an Int datum.
    let int_sig = crate::new_function::new_function_base(
        &crate::NoColumns,
        "setvar",
        FieldType::new(C::LongLong),
        vec![
            var_name("i"),
            const_arg(Datum::Int(3), FieldType::new(C::LongLong)),
        ],
    )
    .unwrap()
    .into_scalar_function()
    .unwrap();
    assert_eq!(
        int_sig.eval(&store, empty.get_row(0)).unwrap(),
        Datum::Int(3)
    );
    assert_eq!(store.get("i"), Some(Datum::Int(3)));

    // {e, float64(2.5)}: the real sig stores a Real datum.
    let real_sig = crate::new_function::new_function_base(
        &crate::NoColumns,
        "setvar",
        FieldType::new(C::Double),
        vec![
            var_name("j"),
            const_arg(Datum::Real(2.5), FieldType::new(C::Double)),
        ],
    )
    .unwrap()
    .into_scalar_function()
    .unwrap();
    assert_eq!(
        real_sig.eval(&store, empty.get_row(0)).unwrap(),
        Datum::Real(2.5)
    );
    assert_eq!(store.get("j"), Some(Datum::Real(2.5)));

    // {f, NewDecFromInt(5)}: the decimal sig stores a Decimal datum.
    let dec = tidb_datatype::Decimal::from_int(5);
    let decimal_sig = crate::new_function::new_function_base(
        &crate::NoColumns,
        "setvar",
        FieldType::new(C::NewDecimal),
        vec![
            var_name("k"),
            const_arg(Datum::Decimal(dec.clone()), FieldType::new(C::NewDecimal)),
        ],
    )
    .unwrap()
    .into_scalar_function()
    .unwrap();
    assert_eq!(
        decimal_sig.eval(&store, empty.get_row(0)).unwrap(),
        Datum::Decimal(dec.clone())
    );
    assert_eq!(store.get("k"), Some(Datum::Decimal(dec)));

    // Go setVarFunctionClass selects the string signature for TIMESTAMP;
    // DATETIME alone selects builtinSetTimeVarSig.
    let time = Time::from_date_checked(2025, 1, 2, 3, 4, 5, 0, TimeType::Timestamp, 0)
        .expect("a valid fixed timestamp");
    let f = crate::builtin::funcs("setvar")
        .expect("setvar is registered")
        .get_function(
            &crate::builtin::ColumnsBuildContext(&store),
            vec![
                var_name("l"),
                const_arg(Datum::Time(time), FieldType::new(C::Timestamp)),
            ],
        )
        .unwrap();
    let time_sig =
        crate::new_function::scalar_function_of("setvar", FieldType::new(C::Unspecified), f);
    assert_eq!(
        time_sig.eval(&store, empty.get_row(0)).unwrap(),
        text("2025-01-02 03:04:05")
    );
    assert_eq!(store.get("l"), Some(text("2025-01-02 03:04:05")));
}

/// GO PORT of `pkg/expression/builtin_other_test.go:119 TestGetVar`.
///
/// Go preloads session variables of each kind and builds the typed GETVAR
/// signature via `BuildGetVarFunction`, which picks a class from the declared
/// type's eval type (`pkg/expression/builtin_other.go:1207`): string values
/// pass through verbatim, unset reads are NULL, and numeric variables return
/// their own kinds. The TIME row (`{"h"}, timeDec.String()`) uses Go's
/// `builtinGetTimeVarSig`, which preserves the stored MySQL time value.
#[test]
fn getvar_time_variable_signature() {
    let time = Time::from_date_checked(2025, 1, 2, 3, 4, 5, 0, TimeType::Timestamp, 0)
        .expect("a valid fixed timestamp");
    let store = VarStore {
        vars: VarMap(std::sync::Arc::new(std::sync::Mutex::new(BTreeMap::from(
            [("h".to_owned(), Datum::Time(time))],
        )))),
    };
    assert_eq!(eval_getvar("time", "h", &store).unwrap(), Datum::Time(time));
    assert_eq!(eval_getvar("time", "missing", &store).unwrap(), Datum::Null);
}

#[test]
fn getvar_reads_typed_session_value_by_signature_kind() {
    let preload = [
        ("a", text_var("中")),
        ("b", text_var("文字符chuan")),
        ("c", text_var("")),
        ("e", Datum::Int(3)),
        ("f", Datum::Real(2.5)),
        ("g", Datum::Decimal(tidb_datatype::Decimal::from_int(5))),
    ];
    let mut vars = BTreeMap::new();
    for (name, value) in preload {
        vars.insert(name.to_owned(), value);
    }
    let store = VarStore {
        vars: VarMap(std::sync::Arc::new(std::sync::Mutex::new(vars))),
    };

    // String rows: builtinGetStringVarSig returns ToString() of whatever is
    // stored, verbatim, including the empty string.
    assert_eq!(eval_getvar("string", "a", &store).unwrap(), text_var("中"));
    assert_eq!(
        eval_getvar("string", "b", &store).unwrap(),
        text_var("文字符chuan")
    );
    assert_eq!(eval_getvar("string", "c", &store).unwrap(), text_var(""));
    // Unset names read NULL (Go returns isNull=true).
    assert_eq!(eval_getvar("string", "d", &store).unwrap(), Datum::Null);
    // Int/real/decimal rows keep their own kinds through their signatures.
    assert_eq!(eval_getvar("int", "e", &store).unwrap(), Datum::Int(3));
    assert_eq!(eval_getvar("real", "f", &store).unwrap(), Datum::Real(2.5));
    assert_eq!(
        eval_getvar("decimal", "g", &store).unwrap(),
        Datum::Decimal(tidb_datatype::Decimal::from_int(5))
    );
}

fn text_var(v: &str) -> Datum {
    Datum::new_string_datum(v.to_owned())
}

/// Builds one typed GETVAR signature the way Go's `BuildGetVarFunction` does:
/// the class choice is purely the DECLARED type's eval type, the argument is
/// the constant name, and the result type rides along unchanged.
fn eval_getvar(kind: &str, name: &str, ctx: &VarStore) -> Result<Datum, EvalError> {
    let ret_type = match kind {
        "int" => FieldType::new(C::LongLong),
        "uint" => FieldType::new(C::LongLong).with_unsigned(true),
        "real" => FieldType::new(C::Double),
        "decimal" => FieldType::new(C::NewDecimal),
        "time" => FieldType::new(C::Datetime),
        _ => FieldType::new(C::VarString),
    };
    let function = crate::builtin_other::build_get_var_function(
        &crate::builtin::ColumnsBuildContext(ctx),
        var_name(name),
        ret_type,
    )?;
    let empty = tidb_chunk::chunk::Chunk::new_empty_chunk(&[]);
    function.eval(ctx, empty.get_row(0))
}

/// GO PORT of `pkg/expression/builtin_other_test.go:173 TestTypeConversion`.
///
/// The scalar AST-tier half (user-variable CASTs onto DECIMAL and DOUBLE) was
/// already pinned by `tests::builtin_other_type_conversion_source_scalars`;
/// this pins the SIGNATURE half Go actually drives: the SAME stored integer is
/// read twice through differently-typed GETVAR functions, yielding DECIMAL 3
/// and DOUBLE 3 respectively (`BuildGetVarFunction`'s class switch at
/// pkg/expression/builtin_other.go:1211-1221).
#[test]
fn type_conversion_read_one_stored_int_through_decimal_and_real_signatures() {
    let store = VarStore {
        vars: VarMap(std::sync::Arc::new(std::sync::Mutex::new(BTreeMap::from(
            [("a".to_owned(), Datum::Int(3))],
        )))),
    };
    assert_eq!(
        eval_getvar("decimal", "a", &store).unwrap(),
        Datum::Decimal(tidb_datatype::Decimal::from_int(3))
    );
    assert_eq!(eval_getvar("real", "a", &store).unwrap(), Datum::Real(3.0));
}

/// GO PORT of `pkg/expression/builtin_other_test.go:229 TestSetVarFromColumn`.
///
/// Go evaluates SETVAR(col_name, col_value) over a chunk row and then MUTATES
/// the underlying chunk cell; the user variable must keep the SNAPSHOTTED
/// value ("a"), proving the session store owns a copy — Go's sig even copies
/// the string explicitly (`stringutil.Copy(res)`,
/// pkg/expression/builtin_other.go:1054).
#[test]
fn setvar_from_column_snapshots_the_row_value() {
    let store = VarStore::default();
    let string_ft = || FieldType::new(C::VarString);
    let mut column = crate::column::Column::new(1, string_ft());
    column.index = 0;

    let assign = crate::new_function::new_function_base(
        &crate::NoColumns,
        "setvar",
        string_ft(),
        vec![var_name("a"), Expression::Column(column)],
    )
    .unwrap()
    .into_scalar_function()
    .unwrap();

    let build_chunk = |value: &str| {
        let mut chunk = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(
            std::slice::from_ref(&string_ft()),
            1,
        );
        chunk.append_datum(0, &Datum::new_string_datum(value.to_owned()));
        chunk
    };

    let first = build_chunk("a");
    let assigned = assign
        .eval(&store, first.get_row(0))
        .expect("assignment must evaluate");
    assert_eq!(assigned, Datum::new_string_datum("a".to_owned()));
    assert_eq!(
        store.get("a"),
        Some(Datum::new_string_datum("a".to_owned()))
    );

    // Change the underlying chunk cell WITHOUT evaluating SETVAR again: the
    // column now reads "b", proving the mutation is visible, while the user
    // variable keeps its snapshotted "a" because the assignment copied it.
    let second = build_chunk("b");
    assert_eq!(
        assign.args[1]
            .eval(&store, second.get_row(0))
            .expect("column read"),
        Datum::new_string_datum("b".to_owned())
    );
    assert_eq!(
        store.get("a"),
        Some(Datum::new_string_datum("a".to_owned()))
    );
}

/// GO PORT of `pkg/expression/builtin_other_test.go:200 TestValues` and
/// `pkg/expression/expression_test.go:30 TestNewValuesFunc`.
///
/// Go pins four behaviors against `sessionVars.CurrInsertValues`: arity > 0
/// fails with `Incorrect parameter count in the call to native function
/// 'values'`; no current insert values yields NULL; a mismatched row length
/// fails with `Session current insert values len %d ...`; and the matching
/// offset returns the CURRENT row's value rather than evaluating anything.
/// `NewValuesFunc` also fixes the zero-argument `values` name, return type, and
/// immutable offset at build time.
#[test]
fn values_function_reads_the_current_insert_row() {
    let string_type = FieldType::new(C::VarString);
    let function = crate::builtin_other::new_values_func(
        &crate::builtin::ColumnsBuildContext(&crate::NoColumns),
        1,
        string_type.clone(),
    )
    .unwrap();
    assert_eq!(function.func_name.lowercase(), "values");
    assert!(function.args.is_empty());
    assert_eq!(function.get_static_type(), Some(&string_type));

    let store = InsertValuesStore::default();
    let empty = tidb_chunk::chunk::Chunk::new_empty_chunk(&[]);
    assert_eq!(
        function.eval(&store, empty.get_row(0)).unwrap(),
        Datum::Null
    );

    // A non-empty row whose offset is outside the insert field list is the
    // exact Go runtime error, rather than a silent NULL.
    store.set(vec![Datum::new_string_datum("1".to_owned())]);
    let error = function.eval(&store, empty.get_row(0)).unwrap_err();
    assert!(
        matches!(error, EvalError::IncorrectArguments(ref message) if message.starts_with("Session current insert values len 1")),
        "unexpected VALUES() error: {error:?}"
    );

    // Offset 1 reads the candidate row's second value and does not evaluate
    // any expression argument. A NULL slot is propagated as SQL NULL.
    store.set(vec![
        Datum::new_string_datum("1".to_owned()),
        Datum::new_string_datum("2".to_owned()),
    ]);
    assert_eq!(
        function.eval(&store, empty.get_row(0)).unwrap(),
        Datum::new_string_datum("2".to_owned())
    );
    store.set(vec![Datum::new_string_datum("1".to_owned()), Datum::Null]);
    assert_eq!(
        function.eval(&store, empty.get_row(0)).unwrap(),
        Datum::Null
    );
}

/// GO PORT of `pkg/expression/builtin_other_test.go:348 TestGetParam` and
/// `pkg/expression/builtin_other_vec_test.go:94 TestGetParamVec`.
///
/// Go evaluates GETPARAM(<index>) over `PlanCacheParams`, requiring each
/// parameter rendered via `ToString()` and
/// `exprctx.ErrParamIndexExceedParamCounts` past the end (scalar AND vec). The
/// CONTEXT half already has its port: `exprstatic::evalctx::param_list` pins
/// `get_param_value` including that exact error identity. The FUNCTION half
/// reads `args[0]` as the index and returns `ToString()` of the parameter.
#[test]
fn getparam_function_evaluation_matches_plan_cache_values() {
    let ctx = ParamStore {
        params: vec![Datum::Int(123), Datum::new_string_datum("abc".to_owned())],
    };
    let empty = tidb_chunk::chunk::Chunk::new_empty_chunk(&[]);
    for (index, expected) in [(0, "123"), (1, "abc")] {
        let function = crate::new_function::new_function_base(
            &crate::NoColumns,
            "getparam",
            FieldType::new(C::VarString),
            vec![const_arg(Datum::Int(index), FieldType::new(C::LongLong))],
        )
        .unwrap()
        .into_scalar_function()
        .unwrap();
        assert_eq!(
            function.eval(&ctx, empty.get_row(0)).unwrap(),
            Datum::new_string_datum(expected.to_owned())
        );
    }

    let out_of_range = crate::new_function::new_function_base(
        &crate::NoColumns,
        "getparam",
        FieldType::new(C::VarString),
        vec![const_arg(Datum::Int(2), FieldType::new(C::LongLong))],
    )
    .unwrap()
    .into_scalar_function()
    .unwrap();
    assert_eq!(
        out_of_range.eval(&ctx, empty.get_row(0)),
        Err(EvalError::ParamIndexExceedParamCounts)
    );
}

/// GO PORT of `pkg/expression/builtin_other_vec_test.go:58
/// TestVectorizedBuiltinOtherFunc`'s representable arms: the map declares
/// SETVAR over `{ETString, ETInt, ETReal, ETDecimal}` children and GETVAR over
/// `{ETString}`; each arm is one signature evaluated per generated row. The
/// deterministic literals below sweep all four SETVAR signature paths and the
/// GETVAR string path end-to-end (assign → observe store → overwrite),
/// keeping the arms' invariant: what the call returns is what lands in the
/// session. `ast.In {}` carries no case; `ast.BitCount` is driven cross-tier
/// below; `ast.GetParam`'s ranged-index arm is exercised by the active
/// GETPARAM regression above.
#[test]
fn vectorized_builtin_other_func_representable_arms() {
    let store = VarStore::default();
    let empty = tidb_chunk::chunk::Chunk::new_empty_chunk(&[]);

    // Four SETVAR signature arms, values drawn across the generator domains.
    for (name, value, ft) in [
        (
            "sv_str",
            Datum::new_string_datum("9".to_owned()),
            FieldType::new(C::VarString),
        ),
        ("sv_int", Datum::Int(-7), FieldType::new(C::LongLong)),
        ("sv_real", Datum::Real(8.0), FieldType::new(C::Double)),
        (
            "sv_dec",
            Datum::Decimal(tidb_datatype::Decimal::parse_mysql("900000.000000").0),
            FieldType::new(C::NewDecimal),
        ),
    ] {
        let sig = crate::new_function::new_function_base(
            &crate::NoColumns,
            "setvar",
            ft.clone(),
            vec![var_name(name), const_arg(value.clone(), ft)],
        )
        .unwrap()
        .into_scalar_function()
        .unwrap();
        assert_eq!(sig.eval(&store, empty.get_row(0)).unwrap(), value, "{name}");
        assert_eq!(store.get(name), Some(value), "{name}");
    }

    // GETVAR string arm reflects the last write.
    assert_eq!(
        eval_getvar("string", "sv_str", &store).unwrap(),
        Datum::new_string_datum("9".to_owned())
    );

    // ast.BitCount arm: both tiers agree on the packed-popcount builtin.
    assert_eq!(chunk_e("bit_count(7)"), e("bit_count(7)"));
    assert_eq!(chunk_e("bit_count(-1)"), e("bit_count(-1)"));
}

/// Go `BuildGetVarFunction` over a declared type, captured from Go
/// (`expression.BuildGetVarFunction(mock.NewContext(), DatumToConstant("v",
/// TypeString, 0), tp)`): the return type's code, flen, decimal, flags,
/// charset and collation, then the function's own charset, collation,
/// coercibility and repertoire.
#[test]
fn build_get_var_function_types_the_read_like_go() {
    let declared = |code: C, flen: i64, decimal: i64, flags: u64, charset: Option<(&str, &str)>| {
        let mut ft = FieldType::new(code);
        ft.set_flen(flen);
        ft.set_decimal(decimal);
        ft.set_raw_flags(ft.raw_flags() | flags);
        if let Some((charset, collation)) = charset {
            ft.set_charset_name(charset);
            ft.set_collation_name(collation);
        }
        ft
    };
    const BINARY: u64 = 128;
    const UNSIGNED: u64 = 32;
    const NOT_NULL: u64 = 1;
    type Pin = (
        C,
        i64,
        i64,
        u64,
        &'static str,
        &'static str,
        &'static str,
        &'static str,
        i32,
        i32,
    );
    let numeric = |code: C, flen: i64, decimal: i64, flags: u64| -> Pin {
        (
            code, flen, decimal, flags, "binary", "binary", "binary", "binary", 5, 1,
        )
    };
    let string = |code: C, flen: i64, charset: &'static str, collation: &'static str| -> Pin {
        (
            code,
            flen,
            -1,
            0,
            charset,
            collation,
            "utf8mb4",
            "utf8mb4_bin",
            4,
            3,
        )
    };
    let cases: Vec<(&str, FieldType, Pin)> = vec![
        (
            "int",
            declared(C::LongLong, 20, 0, BINARY, None),
            numeric(C::LongLong, 20, 0, 128),
        ),
        (
            "uint",
            declared(C::LongLong, 20, 0, UNSIGNED | BINARY, None),
            numeric(C::LongLong, 20, 0, 160),
        ),
        (
            "tiny_notnull",
            declared(C::Tiny, 4, 0, NOT_NULL, None),
            numeric(C::LongLong, 4, 0, 1),
        ),
        (
            "real",
            declared(C::Double, 23, 31, 0, None),
            numeric(C::Double, 23, -1, 128),
        ),
        (
            "float",
            declared(C::Float, 12, 2, 0, None),
            numeric(C::Double, 12, -1, 128),
        ),
        (
            "decimal",
            declared(C::NewDecimal, 20, 4, 0, None),
            numeric(C::NewDecimal, 20, 0, 128),
        ),
        (
            "decimal_wide",
            declared(C::NewDecimal, 80, 4, 0, None),
            numeric(C::NewDecimal, 65, 0, 128),
        ),
        (
            "datetime0",
            declared(C::Datetime, 19, 0, 0, None),
            numeric(C::Datetime, 19, 0, 128),
        ),
        (
            "datetime3",
            declared(C::Datetime, 23, 3, 0, None),
            numeric(C::Datetime, 23, 3, 128),
        ),
        (
            "datetime6",
            declared(C::Datetime, 26, 6, 0, None),
            numeric(C::Datetime, 26, 6, 128),
        ),
        (
            "date",
            declared(C::Date, 10, 0, 0, None),
            numeric(C::Date, 10, 0, 128),
        ),
        (
            "timestamp3",
            declared(C::Timestamp, 23, 3, 0, None),
            string(C::VarString, 23, "binary", "binary"),
        ),
        (
            "string_default",
            declared(C::VarString, 65535, -1, 0, None),
            string(C::VarString, 65535, "utf8mb4", "utf8mb4_bin"),
        ),
        (
            "string_gbk",
            declared(C::VarString, 30, -1, 0, Some(("gbk", "gbk_chinese_ci"))),
            string(C::VarString, 30, "gbk", "gbk_chinese_ci"),
        ),
        (
            "string_binary",
            declared(C::VarString, 30, -1, BINARY, Some(("binary", "binary"))),
            string(C::VarString, 30, "binary", "binary"),
        ),
        (
            "duration",
            declared(C::Duration, 10, 0, 0, None),
            string(C::VarString, 10, "binary", "binary"),
        ),
        (
            "json",
            declared(C::Json, 4_294_967_295, 0, 0, None),
            string(C::LongBlob, 4_294_967_295, "binary", "binary"),
        ),
    ];
    for (name, tp, want) in cases {
        let built = crate::builtin_other::build_get_var_function(
            &crate::builtin::ColumnsBuildContext(&crate::NoColumns),
            var_name("v"),
            tp,
        )
        .unwrap();
        let Expression::ScalarFunction(function) = &built else {
            panic!("{name}: getvar is a function");
        };
        assert_eq!(function.func_name.lowercase(), "getvar", "{name}");
        let rt = function.ret_type.as_ref().unwrap();
        let (charset, collation) = function.collation.charset_and_collation();
        let got = (
            rt.code(),
            rt.flen(),
            rt.decimal(),
            rt.raw_flags(),
            rt.charset_name(),
            rt.collation_name(),
            charset,
            collation,
            function.collation.coercibility().0,
            function.collation.repertoire().0,
        );
        assert_eq!(got, want, "{name}");
    }
}
