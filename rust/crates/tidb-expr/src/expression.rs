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

//! The `pkg/expression` node hierarchy spine (from `expression.go`).
//!
//! DESIGN DECISION: Go's `Expression` is an interface implemented by a *closed*
//! set of node types (`Column`, `Constant`, `ScalarFunction`,
//! `CorrelatedColumn`), and callers pervasively type-switch (`expr.(*Column)`).
//! The faithful, idiomatic Rust model is therefore an **enum**, not a
//! `Box<dyn Expression>`: matching replaces the type-switches, and `Clone`/`Eq`
//! are cheap and structural.
//!
//! SEED SCOPE (grown incrementally, like `meta/model` was): the [`Column`]
//! variant plus [`Schema`] are ported here (the type every plan node exposes).
//! DEFERRED behavior: the ~30 `Eval*`/`GetType(ctx)`/`ResolveIndices`/
//! `ExplainInfo` methods of the interface (they need `EvalContext`,
//! `chunk.Row`, and the `builtinFunc` dispatch). Structural, context-free
//! methods (identity, decorrelation, type propagation, hash code, canonical
//! semantic hash, const-level) are ported now for all four node variants.

pub use crate::column::{Column, CorrelatedColumn};
pub use crate::constant::{Constant, ParamMarker};
pub use crate::scalar_function::ScalarFunction;
pub use crate::scalar_subquery::{ScalarSubQueryExpr, ScalarSubqueryEval};
pub use crate::schema::{KeyInfo, Schema};
use tidb_datatype::{Datum, EvalType, FieldType, FieldTypeCode};
use tidb_exprctx::{Columns, EvalError};
use tidb_mysql::consts::{MaxDecimalWidth, MaxRealWidth, NotFixedDec};

// Type tags written as the first byte of an expression `HashCode`
// (`pkg/expression/expression.go`).
pub(crate) const CONSTANT_FLAG: u8 = 0;
pub(crate) const COLUMN_FLAG: u8 = 1;
pub(crate) const SCALAR_FUNCTION_FLAG: u8 = 3;
pub(crate) const PARAMETER_FLAG: u8 = 4;
pub(crate) const SCALAR_SUB_Q_FLAG: u8 = 5;


/// Go `ConstLevel` (a `uint`): how constant an expression is.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct ConstLevel(pub u32);

impl ConstLevel {
    /// Not a constant; may differ per input row (Go `ConstNone`, the zero value).
    pub const NONE: ConstLevel = ConstLevel(0);
    /// Constant only within one context/execution, e.g. a plan-cache `?`
    /// placeholder (Go `ConstOnlyInContext`).
    pub const ONLY_IN_CONTEXT: ConstLevel = ConstLevel(1);
    /// Always the same regardless of context or row (Go `ConstStrict`).
    pub const STRICT: ConstLevel = ConstLevel(2);
}

/// Go `Expression`: a scalar expression node.
///
/// A closed enum over the concrete node types: [`Column`](Expression::Column),
/// [`Constant`](Expression::Constant),
/// [`CorrelatedColumn`](Expression::CorrelatedColumn), and
/// [`ScalarFunction`](Expression::ScalarFunction) and the planner's
/// [`ScalarSubQuery`](Expression::ScalarSubQuery) -- the full Go variant set.
#[derive(Clone, Debug)]
pub enum Expression {
    /// A column reference (Go `*Column`).
    Column(Column),
    /// A literal / deferred / parameter constant (Go `*Constant`).
    Constant(Constant),
    /// A column bound to an outer query's value (Go `*CorrelatedColumn`).
    CorrelatedColumn(CorrelatedColumn),
    /// A built-in function applied to arguments (Go `*ScalarFunction`).
    ScalarFunction(SharedScalarFunction),
    /// Plain EXPLAIN's unevaluated subquery output (Go
    /// `*core.ScalarSubQueryExpr`).
    ScalarSubQuery(Box<ScalarSubQueryExpr>),
}

/// Go `*ScalarFunction`: a clone copies the pointer, and a writer gets its own
/// copy of a function that another expression holds too.
pub type SharedScalarFunction = tidb_hack::shared::Shared<ScalarFunction>;

impl From<ScalarFunction> for Expression {
    fn from(function: ScalarFunction) -> Self {
        Self::ScalarFunction(function.into())
    }
}

impl From<SharedScalarFunction> for Expression {
    fn from(function: SharedScalarFunction) -> Self {
        Self::ScalarFunction(function)
    }
}

/// A CNF condition list as the planner hands it on: Go passes the same slice
/// from the data source to its access paths, scans and Selections, so a clone
/// copies a pointer and a writer gets its own copy on its first write.
pub type SharedConditions = tidb_hack::shared::SharedList<Expression>;

/// Go `ExpressionsSemanticEqual`: compare expression trees using their
/// canonicalized hash bytes, so commutative operators and equivalent directed
/// comparisons share one semantic identity.
#[must_use]
pub fn expressions_semantic_equal(left: &Expression, right: &Expression) -> bool {
    left.canonical_hash_code() == right.canonical_hash_code()
}

/// The two facts needed to prove that a predicate rejects an outer-join row
/// after its inner-side columns have been replaced by SQL `NULL`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct NullRejectProof {
    non_true: bool,
    must_null: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum NullRejectTestMode {
    ReturnsFalse,
    KeepsNull,
}

// `pkg/planner/util/null_misc_builtins.go`. These functions return NULL when
// any argument is NULL. Keep the complete source table here: an omitted entry
// loses a valid outer-join simplification, while a spurious entry can make the
// optimizer return wrong rows.
const NULL_REJECT_NULL_PRESERVING_FUNCTIONS: &[&str] = &[
    "cast",
    "not",
    "unaryminus",
    "bitneg",
    "greatest",
    "least",
    "bit_count",
    "ge",
    "le",
    "eq",
    "ne",
    "lt",
    "gt",
    "xor",
    "plus",
    "minus",
    "mod",
    "div",
    "mul",
    "intdiv",
    "bitand",
    "leftshift",
    "rightshift",
    "bitor",
    "bitxor",
    "like",
    "ilike",
    "regexp",
    "regexp_like",
    "regexp_substr",
    "regexp_instr",
    "regexp_replace",
    "strcmp",
    "abs",
    "acos",
    "asin",
    "atan",
    "atan2",
    "ceil",
    "ceiling",
    "conv",
    "cos",
    "cot",
    "crc32",
    "degrees",
    "exp",
    "floor",
    "ln",
    "log",
    "log2",
    "log10",
    "pow",
    "power",
    "radians",
    "round",
    "sign",
    "sin",
    "sqrt",
    "tan",
    "ascii",
    "bin",
    "bit_length",
    "char_length",
    "character_length",
    "concat",
    "find_in_set",
    "from_base64",
    "hex",
    "insert_func",
    "instr",
    "lcase",
    "left",
    "length",
    "locate",
    "lower",
    "lpad",
    "ltrim",
    "mid",
    "oct",
    "octet_length",
    "ord",
    "position",
    "repeat",
    "replace",
    "reverse",
    "right",
    "rpad",
    "rtrim",
    "soundex",
    "space",
    "substr",
    "substring",
    "substring_index",
    "to_base64",
    "translate",
    "trim",
    "ucase",
    "unhex",
    "upper",
    "weight_string",
    "adddate",
    "date_add",
    "subdate",
    "date_sub",
    "addtime",
    "convert_tz",
    "date",
    "date_format",
    "datediff",
    "day",
    "dayname",
    "dayofmonth",
    "dayofweek",
    "dayofyear",
    "extract",
    "from_days",
    "from_unixtime",
    "hour",
    "last_day",
    "makedate",
    "maketime",
    "microsecond",
    "minute",
    "month",
    "monthname",
    "period_add",
    "period_diff",
    "quarter",
    "sec_to_time",
    "second",
    "str_to_date",
    "subtime",
    "time",
    "timediff",
    "time_format",
    "time_to_sec",
    "timestamp",
    "timestampadd",
    "timestampdiff",
    "to_days",
    "to_seconds",
    "unix_timestamp",
    "weekday",
    "weekofyear",
    "year",
    "compress",
    "md5",
    "sha1",
    "sha",
    "sha2",
    "sm3",
    "uncompress",
    "uncompressed_length",
    "json_type",
    "json_extract",
    "json_unquote",
    "json_remove",
    "json_merge",
    "json_merge_preserve",
    "json_contains",
    "json_contains_path",
    "json_overlaps",
    "json_memberof",
    "json_valid",
    "json_pretty",
    "json_quote",
    "json_storage_free",
    "json_storage_size",
    "json_depth",
    "json_keys",
    "json_length",
    "inet_aton",
    "inet_ntoa",
    "inet6_aton",
    "inet6_ntoa",
];

const NULL_REJECT_REJECT_NULL_TESTS: &[(&str, NullRejectTestMode)] = &[
    ("istrue", NullRejectTestMode::ReturnsFalse),
    ("istrue_with_null", NullRejectTestMode::KeepsNull),
    ("isfalse", NullRejectTestMode::ReturnsFalse),
];

/// Go `IsEQCondFromIn`: an `eq` with a column of an `IN` operand among its
/// arguments, at any depth.
#[must_use]
pub fn is_eq_cond_from_in(expr: &Expression) -> bool {
    matches!(expr, Expression::ScalarFunction(function) if function.func_name.lowercase() == "eq")
        && crate::expr_util::predicates::has_column_with_condition(expr, &|column| column.in_operand)
}

/// Proves whether a predicate can be true after every listed inner-side
/// column is replaced by SQL `NULL`.
///
/// This is Go `pkg/planner/util.IsNullRejected`. It tracks both "cannot be
/// true" and the stronger "must be NULL" fact, because SQL three-valued
/// logic needs both for `NOT`, `AND`, and `OR`. Before symbolic reasoning it
/// also tries Go's nullify-then-fold bridge for constant subtrees, which
/// evaluates under `ctx` (Go `GetNullRejectCheckExprCtx`: the session's time
/// zone, clock and database) and publishes no warning. Go ignores truncation
/// there; a statement that refuses it proves nothing here, which only keeps
/// the outer join.
#[must_use]
pub fn is_null_rejected(
    ctx: &dyn tidb_exprctx::context::Columns,
    inner_column_ids: &[i64],
    predicate: &Expression,
) -> bool {
    let warnings = ctx.warning_count();
    let proof = prove_null_rejected(ctx, inner_column_ids, predicate, true);
    ctx.truncate_warnings(warnings);
    proof.non_true
}

fn prove_null_rejected(
    ctx: &dyn tidb_exprctx::context::Columns,
    inner_column_ids: &[i64],
    expression: &Expression,
    allow_nullified_fold: bool,
) -> NullRejectProof {
    if allow_nullified_fold {
        if let Some(constant) = try_fold_nullified_constant(ctx, inner_column_ids, expression) {
            return proof_from_constant(&constant);
        }
    }

    match expression {
        Expression::Column(column) if inner_column_ids.contains(&column.unique_id) => {
            NullRejectProof {
                non_true: true,
                must_null: true,
            }
        }
        Expression::Constant(constant) => {
            if constant.param_marker.is_none() {
                if let Some(deferred) = constant.deferred_expr.as_deref() {
                    return prove_null_rejected(ctx, inner_column_ids, deferred, false);
                }
            }
            proof_from_constant(constant)
        }
        Expression::ScalarFunction(function) => {
            prove_null_rejected_function(ctx, inner_column_ids, function, allow_nullified_fold)
        }
        Expression::Column(_) | Expression::CorrelatedColumn(_) | Expression::ScalarSubQuery(_) => {
            NullRejectProof::default()
        }
    }
}

fn prove_null_rejected_function(
    ctx: &dyn tidb_exprctx::context::Columns,
    inner_column_ids: &[i64],
    function: &ScalarFunction,
    allow_nullified_fold: bool,
) -> NullRejectProof {
    let name = function.func_name.lowercase();
    let prove = |argument: &Expression| {
        prove_null_rejected(ctx, inner_column_ids, argument, allow_nullified_fold)
    };
    match (name, function.args.as_slice()) {
        ("and", [left, right]) => {
            let left = prove(left);
            let right = prove(right);
            return NullRejectProof {
                non_true: left.non_true || right.non_true,
                must_null: left.must_null && right.must_null,
            };
        }
        ("or", [left, right]) => {
            let left = prove(left);
            let right = prove(right);
            return NullRejectProof {
                non_true: left.non_true && right.non_true,
                must_null: left.must_null && right.must_null,
            };
        }
        ("not", [Expression::ScalarFunction(child)])
            if child.func_name.lowercase() == "isnull" && child.args.len() == 1 =>
        {
            return NullRejectProof {
                non_true: prove(&child.args[0]).must_null,
                must_null: false,
            };
        }
        ("not", [child]) => {
            let child = prove(child);
            return NullRejectProof {
                non_true: child.must_null,
                must_null: child.must_null,
            };
        }
        ("in", arguments) => {
            let Some((value, list)) = arguments.split_first() else {
                return NullRejectProof::default();
            };
            if prove(value).must_null || list.iter().all(|item| prove(item).must_null) {
                return NullRejectProof {
                    non_true: true,
                    must_null: true,
                };
            }
            return NullRejectProof::default();
        }
        ("isnull", _) => return NullRejectProof::default(),
        ("week" | "yearweek", [date, ..]) => {
            if prove(date).must_null {
                return NullRejectProof {
                    non_true: true,
                    must_null: true,
                };
            }
            return NullRejectProof::default();
        }
        _ => {}
    }

    if let Some((_, mode)) = NULL_REJECT_REJECT_NULL_TESTS
        .iter()
        .find(|(candidate, _)| *candidate == name)
    {
        let child = function
            .args
            .first()
            .map_or_else(NullRejectProof::default, prove);
        return NullRejectProof {
            non_true: child.must_null,
            must_null: child.must_null && *mode == NullRejectTestMode::KeepsNull,
        };
    }

    if NULL_REJECT_NULL_PRESERVING_FUNCTIONS.contains(&name)
        && function
            .args
            .iter()
            .any(|argument| prove(argument).must_null)
    {
        return NullRejectProof {
            non_true: true,
            must_null: true,
        };
    }
    NullRejectProof::default()
}

fn try_fold_nullified_constant(
    ctx: &dyn tidb_exprctx::context::Columns,
    inner_column_ids: &[i64],
    expression: &Expression,
) -> Option<Constant> {
    match expression {
        Expression::Column(column) if inner_column_ids.contains(&column.unique_id) => Some(
            Constant::new(Datum::Null, column.get_static_type()?.clone()),
        ),
        Expression::Constant(constant)
            if constant.param_marker.is_none() && constant.deferred_expr.is_none() =>
        {
            Some(constant.clone())
        }
        Expression::ScalarFunction(function) => {
            try_fold_nullified_function(ctx, inner_column_ids, function)
        }
        Expression::Column(_)
        | Expression::Constant(_)
        | Expression::CorrelatedColumn(_)
        | Expression::ScalarSubQuery(_) => None,
    }
}

fn try_fold_nullified_function(
    ctx: &dyn tidb_exprctx::context::Columns,
    inner_column_ids: &[i64],
    function: &ScalarFunction,
) -> Option<Constant> {
    let name = function.func_name.lowercase();
    let result_type = function.get_static_type()?.clone();
    if matches!(name, "coalesce" | "ifnull") {
        for argument in &function.args {
            let constant = try_fold_nullified_constant(ctx, inner_column_ids, argument)?;
            if !constant.value.is_null() {
                return Some(constant);
            }
        }
        return Some(Constant::new(Datum::Null, result_type));
    }
    if name == "if" {
        let [condition, when_true, when_false] = function.args.as_slice() else {
            return None;
        };
        let condition = try_fold_nullified_constant(ctx, inner_column_ids, condition)?;
        let take_true = crate::truthy_of(&condition.value).ok()? == Some(true);
        return try_fold_nullified_constant(
            ctx,
            inner_column_ids,
            if take_true { when_true } else { when_false },
        );
    }
    // One NULL argument decides a NULL-preserving function, whatever the
    // arguments that do not fold are.
    let arguments: Vec<Option<Constant>> = function
        .args
        .iter()
        .map(|argument| try_fold_nullified_constant(ctx, inner_column_ids, argument))
        .collect();
    if NULL_REJECT_NULL_PRESERVING_FUNCTIONS.contains(&name)
        && arguments.iter().flatten().any(|argument| argument.value.is_null())
    {
        return Some(Constant::new(Datum::Null, result_type));
    }
    let mut arguments = arguments.into_iter().collect::<Option<Vec<_>>>()?;
    let is_unsigned = |argument: &Constant| {
        argument
            .ret_type
            .as_ref()
            .is_some_and(|field_type| field_type.eval_type() == tidb_datatype::EvalType::Int && field_type.is_unsigned())
    };
    if name == "truncate" && arguments.iter().all(is_unsigned) {
        // Go `builtinTruncateUintSig.evalInt`, which folds a constant, returns
        // X for an unsigned scale before it looks at the scale's NULL.
        return Some(arguments.swap_remove(0));
    }
    // Go `foldNullifiedFunction`: only what `FoldConstant` folds, so
    // `rand()` and its like prove nothing.
    let mut folded = crate::new_function(
        ctx,
        name,
        result_type,
        arguments.into_iter().map(Expression::Constant).collect(),
    )
    .ok()?;
    crate::fold_constant_in_mode(&mut folded, ctx, crate::ConstantFoldMode::Normal);
    match folded {
        Expression::Constant(constant)
            if constant.param_marker.is_none() && constant.deferred_expr.is_none() =>
        {
            Some(constant)
        }
        _ => None,
    }
}

fn proof_from_constant(constant: &Constant) -> NullRejectProof {
    if constant.param_marker.is_some() || constant.deferred_expr.is_some() {
        return NullRejectProof::default();
    }
    if constant.value.is_null() {
        return NullRejectProof {
            non_true: true,
            must_null: true,
        };
    }
    NullRejectProof {
        non_true: crate::truthy_of(&constant.value).ok() == Some(Some(false)),
        must_null: false,
    }
}

/// The rows [`eval_expr`] gives through the vector kernels, which `expr` must
/// have.
#[cfg(test)]
pub(crate) fn vec_eval_rows(
    expr: &Expression,
    ctx: &dyn Columns,
    input: &tidb_chunk::chunk::Chunk,
) -> Result<Vec<Datum>, EvalError> {
    assert!(crate::chunk_executor::vectorized(expr), "no vector kernel for {expr:?}");
    let field = expr.static_type().expect("typed expression");
    let eval_type = field.eval_type();
    eval_expr(ctx, true, expr, eval_type, input, |column, selection| {
        (0..input.num_rows())
            .map(|row| selection.map_or(row, |rows| rows[row]))
            .map(|row| crate::scalar_function::vec_eval::value(column, row, eval_type, Some(field)))
            .collect()
    })
}

/// Go `EvalExpr`: evaluates `expr` over every row of `input`, by its vector
/// kernels when it has them and `vec_enabled` allows them, else row by row.
/// `consume` reads the result column through its row mapping, so the cells
/// of a plain column are not copied.
pub fn eval_expr<T>(
    ctx: &dyn Columns,
    vec_enabled: bool,
    expr: &Expression,
    eval_type: EvalType,
    input: &tidb_chunk::chunk::Chunk,
    consume: impl FnOnce(&tidb_chunk::column::Column, Option<&[usize]>) -> T,
) -> Result<T, EvalError> {
    use crate::scalar_function::vec_eval;
    vec_eval::with_evaluated_column(
        expr,
        eval_type,
        input,
        |result| {
            if vec_enabled && crate::chunk_executor::vectorized(expr) {
                vec_eval::eval_into(expr, eval_type, ctx, input, result)
            } else {
                vec_eval::eval_rows(expr, eval_type, ctx, input, result)
            }
        },
        consume,
    )
}

impl Expression {
    /// A string literal's bytes, `Some(None)` for a NULL literal; `None` for
    /// everything whose value has to be evaluated.
    pub(crate) fn literal_string(&self) -> Option<Option<&[u8]>> {
        let Self::Constant(constant) = self else {
            return None;
        };
        match constant.literal_value()? {
            Datum::String(value) => Some(Some(value.bytes())),
            Datum::Bytes(value) => Some(Some(value)),
            Datum::Null => Some(None),
            _ => None,
        }
    }

    /// The expression's own result type, for the places where Go changes it
    /// in place (`expr.GetType(ctx).AddFlag(...)`).
    pub fn ret_type_mut(&mut self) -> Option<&mut FieldType> {
        match self {
            Self::Column(column) => column.ret_type.as_deref_mut(),
            Self::Constant(constant) => constant.ret_type.as_deref_mut(),
            Self::CorrelatedColumn(column) => column.column.ret_type.as_deref_mut(),
            Self::ScalarFunction(function) => function.ret_type.as_deref_mut(),
            Self::ScalarSubQuery(subquery) => subquery.constant.ret_type.as_deref_mut(),
        }
    }
}

/// Replaces an expression's result metadata with the type propagated by an
/// enclosing cast. This is the context-free portion of Go's
/// `Expression.PropagateType` (`pkg/expression/expression.go:1238-1308`).
///
/// Go currently has only one caller, `builtinCastDecimalAsRealSig`, and only
/// implements `ETReal`. Taking the expression by mutable reference keeps the
/// same observable metadata update while Rust ownership makes Go's defensive
/// leaf clones unnecessary.
pub(crate) fn propagate_type(expr: &mut Expression, eval_type: EvalType) {
    if eval_type != EvalType::Real {
        return;
    }
    let Some(source) = expr.static_type().cloned() else {
        return;
    };
    let old_flen = source.flen();
    let old_decimal = source.decimal();
    let mut new_decimal = NotFixedDec;
    let mut new_flen = if old_decimal != NotFixedDec {
        15 + 2 + new_decimal
    } else {
        MaxRealWidth
    };
    // For float(M,D), double(M,D), or decimal(M,D), M must be >= D.
    if new_flen < new_decimal {
        new_flen = old_flen - old_decimal + new_decimal;
    }
    if old_flen != new_flen || old_decimal != new_decimal {
        if source.code() == FieldTypeCode::NewDecimal {
            if new_decimal > tidb_mysql::consts::MaxDecimalScale {
                new_decimal = tidb_mysql::consts::MaxDecimalScale;
            }
            // The input data must not overflow under the new type. Extend the
            // fractional part only as far as the DECIMAL precision limit
            // allows while preserving the original integer width.
            if old_flen - old_decimal > new_flen - new_decimal {
                if new_decimal > old_decimal {
                    let increment = (new_decimal - old_decimal).min(MaxDecimalWidth - old_flen);
                    new_flen = old_flen + increment;
                    new_decimal = old_decimal + increment;
                } else {
                    new_flen = old_flen;
                    new_decimal = old_decimal;
                }
            }
        }
        if let Some(target) = expr.ret_type_mut() {
            target.set_flen_under_limit(new_flen);
            target.set_decimal_under_limit(new_decimal);
        }
    }
}

impl Expression {
    /// Go `Expression.Hash64(h)`: the structural plan-key hash of each kind
    /// (`Column.Hash64`, `Constant.Hash64`, `ScalarFunction.Hash64`, ...), as
    /// the 64-bit digest a caller's hasher absorbs.
    #[must_use]
    pub fn hash64(&self) -> u64 {
        crate::column::expression_hash64(self)
    }

    /// Go's `expr.(*ScalarFunction)` assertion.
    #[must_use]
    pub fn into_scalar_function(self) -> Option<ScalarFunction> {
        match self {
            Expression::ScalarFunction(function) => Some(function.into_inner()),
            _ => None,
        }
    }

    /// Go `Expression.HashCode`: the type-tagged canonical byte encoding used as
    /// a map/dedup key. Structural and context-free.
    pub fn hash_code(&mut self) -> &[u8] {
        match self {
            Expression::Column(c) => c.hash_code(),
            Expression::Constant(c) => c.hash_code(),
            Expression::CorrelatedColumn(c) => c.hash_code(),
            Expression::ScalarFunction(c) => c.hash_code(),
            Expression::ScalarSubQuery(c) => c.hash_code(),
        }
    }

    /// Appends the exact same bytes as [`Self::hash_code`] into `out` without
    /// mutating or cloning `self`.
    pub fn write_hash_code(&self, out: &mut Vec<u8>) {
        match self {
            Expression::Column(c) => c.write_hash_code(out),
            Expression::Constant(c) => c.write_hash_code(out),
            Expression::CorrelatedColumn(c) => c.column.write_hash_code(out),
            Expression::ScalarFunction(c) => c.write_hash_code(out),
            Expression::ScalarSubQuery(c) => c.write_hash_code(out),
        }
    }

    /// Returns the exact same bytes as [`Self::hash_code`] without cloning `self`.
    #[must_use]
    pub fn hash_code_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(24);
        self.write_hash_code(&mut out);
        out
    }

    /// Go `Expression.CanonicalHashCode`: leaves retain their ordinary
    /// type-tagged bytes while scalar functions normalize commutative and
    /// directed-comparison forms recursively.
    #[must_use]
    pub fn canonical_hash_code(&self) -> Vec<u8> {
        match self {
            Expression::Column(column) => column.hash_code_bytes(),
            Expression::Constant(constant) => constant.canonical_hash_code(),
            Expression::CorrelatedColumn(column) => column.column.hash_code_bytes(),
            Expression::ScalarFunction(function) => function.canonical_hash_code(),
            // Go `ScalarSubQueryExpr.CanonicalHashCode` is its `HashCode`.
            Expression::ScalarSubQuery(subquery) => {
                let mut subquery = subquery.clone();
                subquery.hash_code().to_vec()
            }
        }
    }

    /// Go `Expression.IsCorrelated`.
    #[must_use]
    pub fn is_correlated(&self) -> bool {
        match self {
            Expression::Column(c) => c.is_correlated(),
            Expression::Constant(c) => c.is_correlated(),
            Expression::CorrelatedColumn(c) => c.is_correlated(),
            Expression::ScalarFunction(c) => c.is_correlated(),
            Expression::ScalarSubQuery(_) => false,
        }
    }

    /// Go `Expression.ConstLevel`.
    #[must_use]
    pub fn const_level(&self) -> ConstLevel {
        match self {
            Expression::Column(c) => c.const_level(),
            Expression::Constant(c) => c.const_level(),
            Expression::CorrelatedColumn(c) => c.const_level(),
            Expression::ScalarFunction(c) => c.const_level(),
            Expression::ScalarSubQuery(_) => ConstLevel::NONE,
        }
    }

    /// Go `Expression.Decorrelate`: recursively remove correlated references
    /// that belong to the supplied outer schema.
    ///
    /// Rust returns a rebuilt expression tree because nodes are owned values;
    /// this is equivalent to Go's in-place mutation for scalar functions and
    /// preserves the input expression for callers that still need it. `None`
    /// models Go's nil schema pointer: it is valid for constants and plain
    /// columns, while a correlated node panics on the same invalid
    /// dereference as Go.
    #[must_use]
    pub fn decorrelate(&self, schema: Option<&Schema>) -> Expression {
        match self {
            Expression::Column(column) => column.decorrelate(),
            Expression::Constant(constant) => Expression::Constant(constant.clone()),
            Expression::CorrelatedColumn(column) => {
                let schema = schema.expect("CorrelatedColumn::decorrelate requires a schema");
                column.decorrelate(schema)
            }
            Expression::ScalarFunction(function) => {
                Expression::ScalarFunction(function.decorrelate(schema).into())
            }
            Expression::ScalarSubQuery(subquery) => Expression::ScalarSubQuery(subquery.clone()),
        }
    }

    /// The context-free subset of Go `Expression.Equal(ctx, e)`.
    ///
    /// Columns compare by `UniqueID`. Constants compare their retained typed
    /// value, and scalar functions compare their normalized name, return type,
    /// and arguments recursively. The latter is the contract optimizer rules
    /// such as `InjectProjBelowAgg` use to share one projected expression
    /// between an aggregate argument and an identical group item.
    #[must_use]
    pub fn equal(&self, other: &Expression) -> bool {
        match self {
            Expression::Column(c) => c.equal_column(other),
            Expression::CorrelatedColumn(c) => c.equal_column(other),
            // Go `Constant.Equal` (`constant.go:508`): both constants,
            // values binary-compare equal. The deferred-expression Eval
            // legs are this port's materialized values.
            Expression::Constant(c) => {
                let Expression::Constant(y) = other else {
                    return false;
                };
                c.value
                    .compare(&y.value, tidb_charset::Collation::Binary)
                    .map(|order| order == std::cmp::Ordering::Equal)
                    .unwrap_or(false)
            }
            // Go `ScalarFunction.Equal` (`scalar_function.go:377`): same
            // lowercased name, equal return types, pairwise-equal
            // arguments.
            Expression::ScalarFunction(sf) => {
                let Expression::ScalarFunction(fun) = other else {
                    return false;
                };
                if sf.func_name.lowercase() != fun.func_name.lowercase() {
                    return false;
                }
                match (&sf.ret_type, &fun.ret_type) {
                    (Some(left), Some(right)) if left.equal(right) => {}
                    (None, None) => {}
                    _ => return false,
                }
                // Go `BuiltinGroupingImplSig.equal`: `grouping(a)` and
                // `grouping(b)` share their argument (the gid column) and
                // differ in their marks.
                sf.grouping_metadata().ok() == fun.grouping_metadata().ok()
                    && sf.args.len() == fun.args.len()
                    && sf
                        .args
                        .iter()
                        .zip(&fun.args)
                        .all(|(left, right)| left.equal(right))
            }
            // Go `ScalarSubQueryExpr.Equal`: the same output column id.
            Expression::ScalarSubQuery(subquery) => {
                matches!(other, Expression::ScalarSubQuery(other) if subquery.equal(other))
            }
        }
    }

    /// Go `Expression.Eval(ctx, row)`: evaluate this expression against one row.
    ///
    /// The context supplies current statement state, including prepared
    /// parameters. The expression tree itself stays immutable across calls.
    pub fn eval(
        &self,
        ctx: &dyn tidb_exprctx::context::Columns,
        row: tidb_chunk::row::Row<'_>,
    ) -> Result<tidb_datatype::Datum, tidb_exprctx::context::EvalError> {
        let value = self.eval_string(ctx, row)?;
        Ok(self.apply_enum_set_as_int(value))
    }

    /// Go's generic `Expression.Eval` as a statement takes a value from it
    /// (SET, INSERT, UPDATE): a constant answers the datum it holds.
    /// [`Self::eval`] also stands for the typed `EvalDecimal`, which pads a
    /// decimal constant to the scale of its type.
    pub fn eval_datum(
        &self,
        ctx: &dyn tidb_exprctx::context::Columns,
        row: tidb_chunk::row::Row<'_>,
    ) -> Result<tidb_datatype::Datum, tidb_exprctx::context::EvalError> {
        match self {
            Expression::Constant(constant) if constant.param_marker.is_none() && constant.deferred_expr.is_none() => {
                Ok(self.apply_enum_set_as_int(constant.value.clone()))
            }
            _ => self.eval(ctx, row),
        }
    }

    /// The value a function reads of this argument (Go's typed `Eval*`
    /// methods, not the generic `Eval`): see [`Constant::eval_arg`].
    #[inline]
    pub(crate) fn eval_arg(
        &self,
        ctx: &dyn tidb_exprctx::context::Columns,
        row: tidb_chunk::row::Row<'_>,
    ) -> Result<tidb_datatype::Datum, tidb_exprctx::context::EvalError> {
        match self {
            Expression::Constant(constant) => constant.eval_arg(ctx, row).map(|value| self.apply_enum_set_as_int(value)),
            _ => self.eval(ctx, row),
        }
    }

    /// Go `Expression.EvalString` of an ENUM or SET: its name, which
    /// `EnumSetAsIntFlag` does not change. `builtinCastStringAsStringSig`
    /// reads a hybrid argument this way.
    pub(crate) fn eval_string(
        &self,
        ctx: &dyn tidb_exprctx::context::Columns,
        row: tidb_chunk::row::Row<'_>,
    ) -> Result<tidb_datatype::Datum, tidb_exprctx::context::EvalError> {
        match self {
            Expression::Column(c) => c.eval(row),
            Expression::Constant(c) => c
                .eval_on_row_with_error_value(ctx, row)
                .map_err(|(_, error)| error),
            Expression::CorrelatedColumn(c) => Ok(c.eval()),
            Expression::ScalarFunction(c) => c.eval(ctx, row),
            Expression::ScalarSubQuery(c) => c.eval(),
        }
    }

    /// Preserve Go's Datum/error pair for rewrites that assign the Datum even
    /// when evaluation fails. Ordinary callers continue to use `eval`.
    pub(crate) fn eval_with_error_value(
        &self,
        ctx: &dyn tidb_exprctx::context::Columns,
        row: tidb_chunk::row::Row<'_>,
    ) -> Result<tidb_datatype::Datum, (tidb_datatype::Datum, tidb_exprctx::context::EvalError)> {
        if let Expression::Constant(constant) = self {
            return constant
                .eval_on_row_with_error_value(ctx, row)
                .map(|value| self.apply_enum_set_as_int(value));
        }
        self.eval(ctx, row)
            .map_err(|error| (tidb_datatype::Datum::Null, error))
    }

    fn apply_enum_set_as_int(&self, value: tidb_datatype::Datum) -> tidb_datatype::Datum {
        if !matches!(value, tidb_datatype::Datum::Enum(..) | tidb_datatype::Datum::Set(..)) {
            return value;
        }
        // `WrapWithCastAsInt` follows Go's hybrid ENUM path by setting
        // `EnumSetAsIntFlag` on the source expression and returning it without
        // building another cast node. The row/constant seam still materializes
        // the native ENUM/SET datum, so honor that flag here just as Go's
        // `EvalInt` does.
        if let Some(field_type) = self.static_type() {
            if field_type.has_flag(tidb_datatype::FieldTypeFlags::ENUM_SET_AS_INT) {
                return match (field_type.code(), value) {
                    (tidb_datatype::FieldTypeCode::Enum, tidb_datatype::Datum::Enum(value, _)) => {
                        tidb_datatype::Datum::UInt(value.value())
                    }
                    (tidb_datatype::FieldTypeCode::Set, tidb_datatype::Datum::Set(value, _)) => {
                        tidb_datatype::Datum::UInt(value.value())
                    }
                    (_, value) => value,
                };
            }
        }
        value
    }

    /// The type of a column this expression becomes; bigint for an expression
    /// that names none (Go's `GetType` never returns nil).
    pub fn static_type_or_bigint(&self) -> tidb_datatype::FieldType {
        self.static_type()
            .cloned()
            .unwrap_or_else(|| tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong))
    }

    /// Go `Expression.GetType` without an `EvalContext`: the expression's static
    /// result type. `None` mirrors a nil `RetType`.
    ///
    /// For a [`ScalarFunction`] this is the placeholder result type set at
    /// construction (faithful type inference is not yet ported).
    #[must_use]
    pub fn static_type(&self) -> Option<&tidb_datatype::FieldType> {
        match self {
            Expression::Column(c) => c.get_static_type(),
            Expression::Constant(c) => c.get_static_type(),
            Expression::CorrelatedColumn(c) => c.get_static_type(),
            Expression::ScalarFunction(c) => c.get_static_type(),
            Expression::ScalarSubQuery(c) => c.ret_type(),
        }
    }

    /// Borrows the inner [`Column`] when this expression is a column reference.
    #[must_use]
    pub fn as_column(&self) -> Option<&Column> {
        match self {
            Expression::Column(c) => Some(c),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constant::Constant;
    use tidb_exprctx::context::NoColumns;
    use sha2::{Digest, Sha256};
    use std::collections::{BTreeMap, BTreeSet};
    use tidb_chunk::chunk::Chunk;
    use tidb_datatype::{BinaryJSON, Datum, FieldType, FieldTypeCode, VectorFloat32};

    fn null_reject_column(id: i64, field_type: FieldType) -> Expression {
        Expression::Column(Column::new(id, field_type))
    }

    fn null_reject_constant(value: Datum, field_type: FieldType) -> Expression {
        Expression::Constant(Constant::new(value, field_type))
    }

    fn null_reject_int(value: i64) -> Expression {
        null_reject_constant(Datum::Int(value), FieldType::new(FieldTypeCode::LongLong))
    }

    fn null_reject_uint(value: u64) -> Expression {
        null_reject_constant(
            Datum::UInt(value),
            FieldType::new(FieldTypeCode::LongLong).with_unsigned(true),
        )
    }

    fn null_reject_string(value: &str) -> Expression {
        null_reject_constant(
            Datum::new_string_datum(value),
            FieldType::new(FieldTypeCode::VarString),
        )
    }

    fn null_reject_json(value: &str) -> Expression {
        null_reject_constant(
            Datum::Json(BinaryJSON::parse(value).unwrap()),
            FieldType::new(FieldTypeCode::Json),
        )
    }

    fn null_reject_function(
        name: &str,
        result_type: FieldType,
        arguments: Vec<Expression>,
    ) -> Expression {
        crate::new_function::new_function_base(
            &crate::NoColumns,
            name,
            result_type,
            arguments,
        ).unwrap()
    }

    fn null_reject_predicate(name: &str, arguments: Vec<Expression>) -> Expression {
        null_reject_function(name, FieldType::new(FieldTypeCode::Tiny), arguments)
    }

    fn null_reject_not_null(argument: Expression) -> Expression {
        null_reject_predicate("not", vec![null_reject_predicate("isnull", vec![argument])])
    }

    fn null_reject_deferred(expression: Expression) -> Expression {
        let result_type = expression.static_type().unwrap().clone();
        let mut constant = Constant::new(Datum::Null, result_type);
        constant.deferred_expr = Some(Box::new(expression));
        Expression::Constant(constant)
    }

    #[test]
    fn test_null_reject_builtin_registry_snapshot() {
        // Parse the same two Go source authorities used by
        // TestNullRejectBuiltinRegistrySnapshot. This keeps the Rust proof
        // table pinned to the actual Go registry without copying 309 names
        // into a second, unauditable fixture.
        let functions = include_str!("../../../../pkg/parser/ast/functions.go");
        let registry = include_str!("../../../../pkg/expression/builtin.go");
        let mut literals = BTreeMap::<String, String>::new();
        let mut aliases = Vec::<(String, String)>::new();
        for line in functions.lines() {
            let Some((left, right)) = line.split_once('=') else {
                continue;
            };
            let identifier = left.trim();
            if identifier.is_empty()
                || !identifier
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            {
                continue;
            }
            let value = right.split("//").next().unwrap_or_default().trim();
            if let Some(value) = value
                .strip_prefix('"')
                .and_then(|value| value.split('"').next())
            {
                literals.insert(identifier.to_owned(), value.to_owned());
            } else if value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                && !value.is_empty()
            {
                aliases.push((identifier.to_owned(), value.to_owned()));
            }
        }
        for _ in 0..aliases.len() {
            let mut changed = false;
            for (alias, target) in &aliases {
                if !literals.contains_key(alias) {
                    if let Some(value) = literals.get(target).cloned() {
                        literals.insert(alias.clone(), value);
                        changed = true;
                    }
                }
            }
            if !changed {
                break;
            }
        }

        let mut in_registry = false;
        let mut names = BTreeSet::new();
        for line in registry.lines() {
            if line.contains("var funcs = map[string]functionClass{") {
                in_registry = true;
                continue;
            }
            if in_registry && line.trim() == "}" {
                break;
            }
            let Some(rest) = in_registry
                .then_some(line.trim())
                .and_then(|line| line.strip_prefix("ast."))
            else {
                continue;
            };
            let Some((identifier, _)) = rest.split_once(':') else {
                continue;
            };
            names.insert(
                literals
                    .get(identifier.trim())
                    .unwrap_or_else(|| panic!("unresolved Go builtin constant {identifier}"))
                    .clone(),
            );
        }

        assert!(!names.is_empty());
        let joined = names.iter().cloned().collect::<Vec<_>>().join("\n");
        assert_eq!(
            tidb_goruntime::go_hex::encode_to_string(&Sha256::digest(joined.as_bytes())),
            "729f5252bcd91efe1a4bbf0c383a36c5a2e52ed2d90d7aab0a3e0b450322294c"
        );
        // Builtins Go master registers after this branch's Go source was
        // cut, each ported with its Go master commit: SOUNDEX (7844a33138d).
        names.extend(["soundex".to_owned()]);
        for name in NULL_REJECT_NULL_PRESERVING_FUNCTIONS {
            assert!(
                *name == "cast" || names.contains(*name),
                "NULL-preserving function {name} is absent from the Go registry"
            );
        }
        for (name, _) in NULL_REJECT_REJECT_NULL_TESTS {
            assert!(
                names.contains(*name),
                "NULL test {name} is absent from the Go registry"
            );
        }
    }

    #[test]
    fn test_is_null_rejected_proof_modes() {
        // This table is a direct port of
        // pkg/planner/util/null_misc_test.go::TestIsNullRejectedProofModes.
        let int_type = FieldType::new(FieldTypeCode::LongLong);
        let string_type = FieldType::new(FieldTypeCode::VarString);
        let json_type = FieldType::new(FieldTypeCode::Json);
        let inner_a = null_reject_column(1, int_type.clone());
        let inner_b = null_reject_column(2, int_type.clone());
        let outer_c = null_reject_column(3, int_type.clone());
        let inner_s = null_reject_column(4, string_type.clone());
        let inner_unsigned_d = null_reject_column(5, int_type.clone().with_unsigned(true));
        let inner_date = null_reject_column(6, FieldType::new(FieldTypeCode::Datetime));
        let inner_schema = [1, 2, 4, 5, 6];

        let gt_inner_a_zero =
            null_reject_predicate("gt", vec![inner_a.clone(), null_reject_int(0)]);
        let eq_inner_a_zero =
            null_reject_predicate("eq", vec![inner_a.clone(), null_reject_int(0)]);
        let gt_outer_c_zero =
            null_reject_predicate("gt", vec![outer_c.clone(), null_reject_int(0)]);
        let like_wrapped_inner_a = null_reject_predicate(
            "like",
            vec![
                null_reject_function(
                    "trim",
                    string_type.clone(),
                    vec![null_reject_function(
                        "cast",
                        string_type.clone(),
                        vec![inner_a.clone()],
                    )],
                ),
                null_reject_string("1%"),
                null_reject_int(92),
            ],
        );
        let coalesce_inner_a = null_reject_function(
            "coalesce",
            int_type.clone(),
            vec![inner_a.clone(), null_reject_int(1)],
        );
        let coalesce_inner_a_two = null_reject_function(
            "coalesce",
            int_type.clone(),
            vec![inner_a.clone(), null_reject_int(2)],
        );
        let null_safe_eq_inner_a =
            null_reject_predicate("nulleq", vec![inner_a.clone(), null_reject_int(1)]);
        let field_inner_a = null_reject_function(
            "field",
            int_type.clone(),
            vec![inner_a.clone(), null_reject_int(1)],
        );
        let format_null_locale_eq = null_reject_predicate(
            "eq",
            vec![
                null_reject_function(
                    "format",
                    string_type.clone(),
                    vec![null_reject_int(12345), null_reject_int(0), inner_s.clone()],
                ),
                null_reject_string("12,345"),
            ],
        );
        let quote_inner_s_like_a = null_reject_predicate(
            "like",
            vec![
                null_reject_function("quote", string_type.clone(), vec![inner_s.clone()]),
                null_reject_string("A%"),
                null_reject_int(92),
            ],
        );
        let issue_66824_like_predicate = null_reject_predicate(
            "ge",
            vec![
                null_reject_int(1),
                null_reject_predicate(
                    "and",
                    vec![
                        null_reject_predicate(
                            "or",
                            vec![
                                inner_a.clone(),
                                null_reject_constant(Datum::Null, int_type.clone()),
                            ],
                        ),
                        null_reject_predicate("ne", vec![outer_c.clone(), outer_c.clone()]),
                    ],
                ),
            ],
        );
        let if_inner_a_null_then_zero_else_outer_c = null_reject_function(
            "if",
            int_type.clone(),
            vec![
                null_reject_predicate("isnull", vec![inner_a.clone()]),
                null_reject_int(0),
                outer_c.clone(),
            ],
        );
        let truncate_unsigned_by_nullable_scale = null_reject_function(
            "truncate",
            int_type.clone().with_unsigned(true),
            vec![null_reject_uint(123), inner_unsigned_d],
        );
        let aes_encrypt_ignoring_nullable_iv = null_reject_function(
            "aes_encrypt",
            string_type.clone(),
            vec![
                null_reject_string("pingcap"),
                null_reject_string("123"),
                inner_s.clone(),
            ],
        );
        let aes_decrypt_ignoring_nullable_iv = null_reject_function(
            "aes_decrypt",
            string_type.clone(),
            vec![
                null_reject_function(
                    "unhex",
                    string_type.clone(),
                    vec![null_reject_string("996E0CA8688D7AD20819B90B273E01C6")],
                ),
                null_reject_string("123"),
                inner_s.clone(),
            ],
        );
        let json_set_nullable_value = null_reject_function(
            "json_set",
            json_type.clone(),
            vec![
                null_reject_json("{}"),
                null_reject_string("$.a"),
                inner_s.clone(),
            ],
        );
        let json_insert_nullable_value = null_reject_function(
            "json_insert",
            json_type.clone(),
            vec![
                null_reject_json("{}"),
                null_reject_string("$.a"),
                inner_s.clone(),
            ],
        );
        let json_replace_nullable_value = null_reject_function(
            "json_replace",
            json_type.clone(),
            vec![
                null_reject_json("{\"a\": 1}"),
                null_reject_string("$.a"),
                inner_s.clone(),
            ],
        );
        let json_array_append_nullable_value = null_reject_function(
            "json_array_append",
            json_type.clone(),
            vec![
                null_reject_json("[]"),
                null_reject_string("$"),
                inner_s.clone(),
            ],
        );
        let json_array_insert_nullable_value = null_reject_function(
            "json_array_insert",
            json_type.clone(),
            vec![
                null_reject_json("[]"),
                null_reject_string("$[0]"),
                inner_s.clone(),
            ],
        );
        let json_merge_patch_nullable_doc = null_reject_function(
            "json_merge_patch",
            json_type.clone(),
            vec![
                null_reject_function("cast", json_type.clone(), vec![inner_s.clone()]),
                null_reject_json("null"),
                null_reject_json("{\"a\": 1}"),
                null_reject_json("[1, 2, 3]"),
            ],
        );
        let json_search_nullable_escape = null_reject_function(
            "json_search",
            json_type,
            vec![
                null_reject_json("[\"abc\"]"),
                null_reject_string("one"),
                null_reject_string("abc"),
                inner_s.clone(),
            ],
        );
        let week_with_nullable_mode = null_reject_function(
            "week",
            int_type.clone(),
            vec![null_reject_string("2024-01-08"), inner_a.clone()],
        );
        let yearweek_with_nullable_mode = null_reject_function(
            "yearweek",
            int_type.clone(),
            vec![null_reject_string("2024-01-08"), inner_a.clone()],
        );
        let week_with_nullable_date_and_outer_mode = null_reject_function(
            "week",
            int_type.clone(),
            vec![inner_date.clone(), outer_c.clone()],
        );
        let yearweek_with_nullable_date_and_outer_mode =
            null_reject_function("yearweek", int_type, vec![inner_date, outer_c]);
        let deferred_inner_gt_zero = null_reject_deferred(gt_inner_a_zero.clone());
        let deferred_coalesce_inner_a_two_gt_two = null_reject_deferred(null_reject_predicate(
            "gt",
            vec![coalesce_inner_a_two.clone(), null_reject_int(2)],
        ));
        let deferred_one_with_null_placeholder = null_reject_deferred(null_reject_int(1));

        let cases = vec![
            (
                "or_needs_both_sides_non_true",
                null_reject_predicate(
                    "or",
                    vec![
                        gt_inner_a_zero.clone(),
                        null_reject_predicate("and", vec![eq_inner_a_zero, gt_outer_c_zero]),
                    ],
                ),
                true,
            ),
            (
                "not_uses_must_null",
                null_reject_predicate("not", vec![gt_inner_a_zero]),
                true,
            ),
            (
                "is_null_accepts_null",
                null_reject_predicate("isnull", vec![inner_a.clone()]),
                false,
            ),
            (
                "is_true_rejects_null",
                null_reject_predicate("istrue_with_null", vec![inner_a.clone()]),
                true,
            ),
            (
                "not_is_null_rejects_null",
                null_reject_predicate(
                    "not",
                    vec![null_reject_predicate("isnull", vec![inner_a.clone()])],
                ),
                true,
            ),
            (
                "null_preserving_wrapper_propagates_must_null",
                like_wrapped_inner_a,
                true,
            ),
            (
                "coalesce_constant_fallback_can_still_be_non_true",
                null_reject_predicate("gt", vec![coalesce_inner_a_two, null_reject_int(2)]),
                true,
            ),
            (
                "null_hiding_wrapper_stays_conservative",
                null_reject_predicate("gt", vec![coalesce_inner_a, null_reject_int(0)]),
                false,
            ),
            (
                "in_with_all_list_items_null_rejected",
                null_reject_predicate("in", vec![null_reject_int(1), inner_a.clone(), inner_b]),
                true,
            ),
            (
                "in_with_non_null_candidate_is_not_proven",
                null_reject_predicate(
                    "in",
                    vec![null_reject_int(1), inner_a.clone(), null_reject_int(1)],
                ),
                false,
            ),
            (
                "null_safe_eq_with_non_null_constant_rejects_null",
                null_safe_eq_inner_a,
                true,
            ),
            (
                "format_with_null_locale_is_not_null_rejected",
                format_null_locale_eq,
                false,
            ),
            (
                "field_with_null_input_can_make_not_predicate_true",
                null_reject_predicate(
                    "not",
                    vec![null_reject_predicate(
                        "gt",
                        vec![field_inner_a, null_reject_int(0)],
                    )],
                ),
                false,
            ),
            (
                "quote_with_null_input_can_make_not_predicate_true",
                null_reject_predicate("not", vec![quote_inner_s_like_a]),
                false,
            ),
            (
                "comparison_over_non_true_and_is_not_null_rejected",
                issue_66824_like_predicate,
                false,
            ),
            (
                "if_condition_folded_after_nullification_stays_provable",
                null_reject_predicate(
                    "gt",
                    vec![if_inner_a_null_then_zero_else_outer_c, null_reject_int(0)],
                ),
                true,
            ),
            (
                "truncate_with_unsigned_nullable_scale_is_not_null_preserving",
                null_reject_predicate(
                    "gt",
                    vec![truncate_unsigned_by_nullable_scale, null_reject_int(0)],
                ),
                false,
            ),
            (
                "aes_encrypt_ignores_nullable_iv_in_ecb_mode",
                null_reject_not_null(aes_encrypt_ignoring_nullable_iv),
                false,
            ),
            (
                "aes_decrypt_ignores_nullable_iv_in_ecb_mode",
                null_reject_not_null(aes_decrypt_ignoring_nullable_iv),
                false,
            ),
            (
                "json_set_nullable_value_becomes_json_null",
                null_reject_not_null(json_set_nullable_value),
                false,
            ),
            (
                "json_insert_nullable_value_becomes_json_null",
                null_reject_not_null(json_insert_nullable_value),
                false,
            ),
            (
                "json_replace_nullable_value_becomes_json_null",
                null_reject_not_null(json_replace_nullable_value),
                false,
            ),
            (
                "json_array_append_nullable_value_becomes_json_null",
                null_reject_not_null(json_array_append_nullable_value),
                false,
            ),
            (
                "json_array_insert_nullable_value_becomes_json_null",
                null_reject_not_null(json_array_insert_nullable_value),
                false,
            ),
            (
                "json_merge_patch_nullable_argument_can_still_return_document",
                null_reject_not_null(json_merge_patch_nullable_doc),
                false,
            ),
            (
                "json_search_nullable_escape_falls_back_to_default_escape",
                null_reject_not_null(json_search_nullable_escape),
                false,
            ),
            (
                "week_nullable_mode_uses_default_mode_zero",
                null_reject_predicate("ge", vec![week_with_nullable_mode, null_reject_int(0)]),
                false,
            ),
            (
                "yearweek_nullable_mode_uses_default_mode_zero",
                null_reject_predicate("ge", vec![yearweek_with_nullable_mode, null_reject_int(0)]),
                false,
            ),
            (
                "week_nullable_date_rejects_null_even_with_outer_mode",
                null_reject_predicate(
                    "ge",
                    vec![week_with_nullable_date_and_outer_mode, null_reject_int(0)],
                ),
                true,
            ),
            (
                "yearweek_nullable_date_rejects_null_even_with_outer_mode",
                null_reject_predicate(
                    "ge",
                    vec![
                        yearweek_with_nullable_date_and_outer_mode,
                        null_reject_int(0),
                    ],
                ),
                true,
            ),
            (
                "deferred_expr_uses_symbolic_null_reject_proof",
                deferred_inner_gt_zero,
                true,
            ),
            (
                "deferred_expr_skips_nullified_fold",
                deferred_coalesce_inner_a_two_gt_two,
                false,
            ),
            (
                "deferred_expr_does_not_classify_placeholder_null",
                deferred_one_with_null_placeholder,
                false,
            ),
        ];

        for (name, expression, expected) in cases {
            assert_eq!(
                is_null_rejected(&crate::NoColumns, &inner_schema, &expression),
                expected,
                "{name}"
            );
        }
    }

    #[test]
    fn prepared_deferred_expression_receives_the_current_row() {
        let field_type = FieldType::new(FieldTypeCode::LongLong);
        let mut column = Column::new(1, field_type.clone());
        column.index = 0;
        let mut constant = Constant::new(Datum::Int(99), field_type.clone());
        constant.deferred_expr = Some(Box::new(Expression::Column(column)));
        let expression = Expression::Constant(constant);
        let mut input = Chunk::new_chunk_with_capacity(&[field_type], 2);
        input.append_int64(0, 7);
        input.append_int64(0, -3);
        for (row, expected) in [7, -3].into_iter().enumerate() {
            assert_eq!(
                expression.eval(&NoColumns, input.get_row(row)).unwrap(),
                Datum::Int(expected),
            );
        }
    }

    #[test]
    fn eval_constant_column_and_unsupported() {
        let ft = FieldType::new(FieldTypeCode::Long);
        let mut chk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&ft), 1);
        chk.append_int64(0, 99);
        let row = chk.get_row(0);

        // A literal constant evaluates to its value, ignoring the row.
        let konst = Expression::Constant(Constant::new(Datum::Int(7), ft.clone()));
        assert_eq!(konst.eval(&NoColumns, row).unwrap(), Datum::Int(7));

        // A column reads its cell from the row at its Index.
        let mut col = Column::new(1, ft.clone());
        col.index = 0;
        let col_expr = Expression::Column(col);
        assert_eq!(col_expr.eval(&NoColumns, row).unwrap(), Datum::Int(99));

        // A binary-operator scalar function evaluates its arguments: 1 + 1 = 2.
        let one = || Expression::Constant(Constant::new(Datum::Int(1), ft.clone()));
        let plus = crate::new_function::new_function_base(
            &crate::NoColumns,
            "plus",
            ft.clone(),
            vec![one(), one()],
        ).unwrap();
        assert_eq!(plus.eval(&NoColumns, row).unwrap(), Datum::Int(2));

        // The vector arithmetic signatures are regular scalar functions too:
        // their declared return type and their value stay in the vector
        // domain all the way through ScalarFunction::eval.
        let vector_type = FieldType::new(FieldTypeCode::VectorFloat32);
        let vector = |values| {
            Expression::Constant(Constant::new(
                Datum::new_vector_float32(VectorFloat32::must_create(values)),
                vector_type.clone(),
            ))
        };
        let vector_plus = crate::new_function::new_function_base(
            &crate::NoColumns,
            "plus",
            vector_type.clone(),
            vec![vector(vec![1.0, 2.0]), vector(vec![3.0, 4.0])],
        ).unwrap();
        assert_eq!(
            vector_plus.eval(&NoColumns, row).unwrap(),
            Datum::new_vector_float32(VectorFloat32::must_create(vec![4.0, 6.0]))
        );

        // Nested: (1 + 1) + 1 = 3.
        let nested = crate::new_function::new_function_base(
            &crate::NoColumns,
            "plus",
            ft.clone(),
            vec![plus, one()],
        ).unwrap();
        assert_eq!(nested.eval(&NoColumns, row).unwrap(), Datum::Int(3));

        // A unary operator: -(1 + 1) = -2.
        let plus2 = crate::new_function::new_function_base(
            &crate::NoColumns,
            "plus",
            ft.clone(),
            vec![one(), one()],
        ).unwrap();
        let neg = crate::new_function::new_function_base(
            &crate::NoColumns,
            "unaryminus",
            ft.clone(),
            vec![plus2],
        ).unwrap();
        assert_eq!(neg.eval(&NoColumns, row).unwrap(), Datum::Int(-2));
    }

    #[test]
    fn scalar_expression_equality_is_recursive() {
        let ft = FieldType::new(FieldTypeCode::LongLong);
        let scalar = |name: &str, value: i64| {
            crate::new_function::new_function_base(
                &crate::NoColumns,
                name,
                ft.clone(),
                vec![Expression::Constant(Constant::new(
                    Datum::Int(value),
                    ft.clone(),
                ))],
            ).unwrap()
        };

        assert!(!scalar("abs", 1).equal(&scalar("unaryminus", 1)));
        assert!(!scalar("abs", 1).equal(&scalar("abs", 2)));
    }
}
