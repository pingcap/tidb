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

//! Go `pkg/table`'s generated columns: the expression a stored or virtual
//! column is computed from (`buildGeneratedExpr`, which `TableFromMeta` runs),
//! and its evaluation over a row being read or written
//! (`FillVirtualColumnValue`). Building and checking one from a DDL statement
//! is the DDL package's.

use std::cell::{Cell, RefCell};

use tidb_datatype::{Datum, FieldType};
use tidb_expr::expression::Expression;
use tidb_expr::column_resolver::ColumnResolver;
use tidb_hack::GoCaseCompare;

/// What makes a column generated: Go `ColumnInfo.GeneratedExprString` /
/// `GeneratedStored`, plus the built expression Go keeps as `GeneratedExpr`.
/// Ordinary runtime columns carry only the optional pointer.
#[derive(Clone, Debug)]
pub struct GeneratedColumn(Box<GeneratedColumnDefinition>);

/// The stored definition and statement-context rewrite cache for one column.
#[derive(Clone, Debug)]
pub struct GeneratedColumnDefinition {
    /// Go `ColumnInfo.GeneratedExprString`: the expression as `SHOW CREATE
    /// TABLE` prints it back, in Go's own restored spelling (`` `a` + 1 ``).
    pub expr_text: String,
    /// Go `ColumnInfo.GeneratedStored`: false for `VIRTUAL`, which is also
    /// what an omitted keyword means.
    pub stored: bool,
    /// The expression, built.
    pub expression: StoredExpression,
}

/// An expression of the table's metadata -- of a generated column, a CHECK
/// constraint or a partial index -- built over the table's columns, with what a
/// session under other settings needs to build it again.
#[derive(Clone, Debug)]
pub struct StoredExpression {
    /// The evaluable form, whose `Column` nodes index [`Self::dependencies`]
    /// -- NOT the table's columns.
    ///
    /// This namespace is what makes an `ALTER TABLE` that moves columns
    /// harmless: the dependency list is fixed at DDL time and never
    /// reorders, so there is no offset here for a mutator to forget to
    /// remap. The table offsets are derived from the NAMES at evaluation
    /// time ([`dependency_offsets`]), which is also Go's shape -- its
    /// `Dependences` is a name set and its evaluator binds by schema lookup.
    pub expr: Expression,
    /// Go `ColumnInfo.Dependences`: the NAMES of the columns the expression
    /// reads, in first-seen order -- which is also the namespace
    /// [`Self::expr`]'s `Column` nodes index. A projected scan must decode
    /// these even when the query never named them, or the expression would
    /// evaluate over holes.
    pub dependencies: Vec<String>,
    /// The AST Go keeps beside the text (`ColumnInfo.GeneratedExpr`, `ConstraintInfo.ExprString`).
    ///
    /// Go does NOT keep a compiled expression on the table: every statement
    /// that touches the column REWRITES this AST in its OWN context
    /// (`logical_plan_builder.go`'s `b.rewrite(ctx,
    /// columns[i].GeneratedExpr.Clone(), ds, nil, true)`), so a fold that
    /// reads the session `time_zone` follows the READING session rather than
    /// the session that ran the `CREATE TABLE`. [`Self::expr`] is a CACHE of
    /// that rewrite for one zone; this is what the cache is rebuilt from when
    /// another zone asks.
    pub source: tidb_ast::Expr,
    /// The session `time_zone` [`Self::expr`] was built in -- the one zone
    /// the cache is valid for.
    pub build_zone: tidb_datatype::SessionTimeZone,
    /// The implicit `LIKE` escape that built the cached expression.
    pub build_like_default_escape: u8,
    /// Whether building [`Self::expr`] CONSULTED the zone -- reported by the
    /// resolver that was asked rather than guessed from the expression's
    /// shape, so a new zone-reading fold in the rewriter is covered the day
    /// it lands without anything here changing.
    ///
    /// It is what keeps `b INT AS (a + 1)` on the fast path: an expression
    /// that never asked for a zone builds identically in every session, so
    /// its cache is valid everywhere.
    pub zone_sensitive: bool,
    /// Whether the cached rewrite consulted the omitted-escape policy.
    pub like_default_escape_sensitive: bool,
}

impl StoredExpression {
    /// `expr`, which `resolver` built from `source` in `zone`.
    pub fn new(
        expr: Expression,
        source: &tidb_ast::Expr,
        resolver: &TableColumnResolver<'_>,
        zone: &tidb_datatype::SessionTimeZone,
        like_default_escape: u8,
    ) -> Self {
        Self {
            expr,
            dependencies: resolver.dependency_names(),
            source: source.clone(),
            build_zone: zone.clone(),
            build_like_default_escape: like_default_escape,
            zone_sensitive: resolver.zone_was_read(),
            like_default_escape_sensitive: resolver.like_default_escape_was_read(),
        }
    }

    /// Whether a session with these settings builds the same expression.
    pub fn is_built_for(&self, zone: &tidb_datatype::SessionTimeZone, like_default_escape: u8) -> bool {
        (!self.zone_sensitive || *zone == self.build_zone)
            && (!self.like_default_escape_sensitive || like_default_escape == self.build_like_default_escape)
    }

    /// The memory it holds outside itself.
    pub(crate) fn heap_bytes(&self) -> usize {
        self.dependencies.capacity() * std::mem::size_of::<String>()
            + self.dependencies.iter().map(String::capacity).sum::<usize>()
            + (self.expr.memory_usage() as usize).saturating_sub(std::mem::size_of_val(&self.expr))
    }
}

impl From<GeneratedColumnDefinition> for GeneratedColumn {
    fn from(definition: GeneratedColumnDefinition) -> Self {
        Self(Box::new(definition))
    }
}

impl std::ops::Deref for GeneratedColumn {
    type Target = GeneratedColumnDefinition;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for GeneratedColumn {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl GeneratedColumn {
    /// Takes ownership of the stored definition.
    pub fn into_definition(self) -> GeneratedColumnDefinition {
        *self.0
    }

    /// The evaluable expression for a statement running in `zone`.
    ///
    /// Borrows the cached build when it is the right one, which is every
    /// zone-independent expression and every statement whose zone matches the
    /// DDL's, and otherwise re-runs the rewrite Go re-runs per statement.
    fn expression_in<S: GeneratedColumnSlot>(
        &self,
        columns: &[S],
        zone: &tidb_datatype::SessionTimeZone,
        like_default_escape: u8,
    ) -> Result<std::borrow::Cow<'_, Expression>, ()> {
        if self.expression.is_built_for(zone, like_default_escape) {
            return Ok(std::borrow::Cow::Borrowed(&self.expression.expr));
        }
        self.resolve_in(columns, zone, like_default_escape, None)
            .map(std::borrow::Cow::Owned)
    }

    /// The expression rewritten for `zone`, its columns named
    /// `qualifier.column` when there is a qualifier.
    fn resolve_in<S: GeneratedColumnSlot>(
        &self,
        columns: &[S],
        zone: &tidb_datatype::SessionTimeZone,
        like_default_escape: u8,
        qualifier: Option<String>,
    ) -> Result<Expression, ()> {
        let names: Vec<String> = columns
            .iter()
            .map(|column| column.column_name())
            .collect();
        let types: Vec<FieldType> = columns
            .iter()
            .map(|column| column.column_type())
            .collect();
        let resolver = TableColumnResolver::with_like_default_escape(
            &names,
            &types,
            zone.clone(),
            like_default_escape,
        );
        let defaults = |offset: usize, zone: &tidb_datatype::SessionTimeZone| {
            columns[offset].column_default(zone)
        };
        let mut resolver = resolver.with_defaults(&defaults);
        if let Some(qualifier) = qualifier {
            resolver = resolver.with_qualifier(qualifier);
        }
        // The dependency namespace is derived from the EXPRESSION's first-seen
        // order, so re-resolving the same AST reproduces the same one and the
        // rebuilt `Column` indexes stay the ones `dependencies` names.
        tidb_expr::column_resolver::rewrite_expr_resolved(&self.expression.source, &resolver)
            .map_err(|_| ())
    }
}

/// A column description reduced to what generation needs: the two facts
/// [`materialize`] reads per column.
///
/// This exists so the write/read paths can hand over `crate::column::Column`s without
/// `generated_column` depending on the table module, and so the unit tests
/// here can drive the same code the table drives.
pub trait GeneratedColumnSlot {
    /// The column's generation, if it has one.
    fn generation(&self) -> Option<&GeneratedColumn>;
    /// The column's own type, which the computed value is cast into.
    fn column_type(&self) -> FieldType;
    /// The column's name, which is what a dependency names it by.
    fn column_name(&self) -> String;
    /// Go `table.GetColDefaultValue`, for `DEFAULT(col)`.
    ///
    /// # Errors
    /// 1364 for a column without a default, or the default's own error.
    fn column_default(&self, zone: &tidb_datatype::SessionTimeZone) -> Result<Datum, tidb_exprctx::EvalError>;
}

/// The offset of `name` in `columns`, matched as MySQL matches column names.
pub fn offset_of<S: GeneratedColumnSlot>(columns: &[S], name: &str) -> Option<usize> {
    columns
        .iter()
        .position(|column| column.column_name().go_lower_eq(name))
}

/// The offsets `dependencies` name in `columns`, or the first name that is
/// not there.
///
/// This is the ONLY place a name-keyed dependency becomes an offset, and it
/// reads the CURRENT column list every time, so an `ALTER TABLE` that
/// reorders columns has nothing to invalidate.
///
/// # Errors
///
/// The first dependency name `columns` does not define.
pub fn dependency_offsets<S: GeneratedColumnSlot>(
    columns: &[S],
    dependencies: &[String],
) -> Result<Vec<usize>, String> {
    dependencies
        .iter()
        .map(|name| offset_of(columns, name).ok_or_else(|| name.clone()))
        .collect()
}

/// Whether a column's value is NOT written into the row bytes: a generated
/// column that is not `STORED`.
///
/// Go's row encoder builds its column list from `tbl.Cols()` filtered by
/// `!col.IsVirtualGenerated()`; this is that predicate.
pub fn is_virtual(slot: &impl GeneratedColumnSlot) -> bool {
    slot.generation().is_some_and(|g| !g.stored)
}

/// A failure while computing a generated column's value.
#[derive(Clone, Debug)]
pub struct GenerationError {
    /// The column whose expression failed.
    pub column: String,
    /// The evaluation failure, rendered.
    pub detail: String,
    /// The evaluation failure itself, when the EXPRESSION is what failed
    /// rather than the cast into the column's declared type. It carries the
    /// MySQL code the statement has to report -- 1365 for a zero divisor
    /// under `ERROR_FOR_DIVISION_BY_ZERO` -- which a rendered string does not.
    pub eval: Option<tidb_exprctx::EvalError>,
}

/// The error of computing `column` with its operands named
/// `qualifier.column`, as Go's `TableInfo2SchemaAndNames` names them. A stored
/// expression has unnamed columns, so it is built and evaluated again, only
/// once it has failed over `row`.
pub fn qualify_error<S: GeneratedColumnSlot>(
    error: GenerationError,
    columns: &[S],
    row: &[Datum],
    ctx: &dyn tidb_exprctx::Columns,
    qualifier: String,
) -> GenerationError {
    let warnings = ctx.warning_count();
    let named = columns
        .iter()
        .find(|column| column.column_name() == error.column)
        .and_then(GeneratedColumnSlot::generation)
        .and_then(|generated| {
            let expr = generated
                .resolve_in(columns, &ctx.time_zone(), ctx.like_default_escape(), Some(qualifier))
                .ok()?;
            eval_over_dependencies(&expr, &generated.expression.dependencies, columns, row, ctx).err()
        });
    ctx.truncate_warnings(warnings);
    match named {
        Some(eval) => GenerationError { eval: Some(eval), ..error },
        None => error,
    }
}

/// Go `FillVirtualColumnValue`: each virtual column of `req` computed from its
/// generating expression and cast to the column's type. `column_info` is Go's
/// `colInfos[idx]`.
///
/// # Errors
/// A generating expression or the cast of its value fails.
pub fn fill_virtual_column_value<'c>(
    virtual_ret_types: &[FieldType],
    virtual_column_index: &[usize],
    expr_columns: &[tidb_expr::column::Column],
    column_info: impl Fn(usize) -> &'c tidb_model::GoShared<tidb_model::ColumnInfo>,
    ctx: &dyn tidb_tblctx::MutateContext,
    req: &mut tidb_chunk::chunk::Chunk,
) -> Result<(), crate::column::CastError> {
    if virtual_column_index.is_empty() {
        return Ok(());
    }
    let mut virtual_columns = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(virtual_ret_types, req.capacity());
    let flags = tidb_exprctx::Columns::type_flags(ctx);
    for (i, &idx) in virtual_column_index.iter().enumerate() {
        let virtual_expr = expr_columns[idx]
            .virtual_expr
            .as_ref()
            .expect("a virtual column has its generating expression");
        let column = column_info(idx).read();
        for row_idx in 0..req.num_rows() {
            let datum = virtual_expr
                .eval(ctx, req.get_row(row_idx))
                .map_err(crate::column::CastError::Eval)?;
            // Because the expression might return different type from
            // the generated column, we should wrap a CAST on the result.
            let cast = cast_virtual_column_value(datum, &column.field_type, column.name.original(), ctx, flags)?;
            virtual_columns.append_datum(i, &cast);
        }
        req.set_col(idx, virtual_columns.column_handle(i));
    }
    Ok(())
}

/// Go FillVirtualColumnValue: cast with the caller's context, then apply
/// the virtual reader's unsigned clipping and NULL substitution rules.
pub fn fill_virtual_column_values<S: GeneratedColumnSlot>(
    columns: &[S],
    row: &mut [Datum],
    ctx: &dyn tidb_tblctx::MutateContext,
) -> Result<(), crate::column::ColumnError> {
    let flags = tidb_exprctx::Columns::type_flags(ctx);
    materialize_with(columns, row, true, ctx, |column, value| {
        cast_virtual_column_value(
            value,
            &column.column_type(),
            &column.column_name(),
            ctx,
            flags,
        )
        .map_err(crate::column::ColumnError::from)
    })
}

/// Go `FillVirtualColumnValue`'s per-value body: cast the evaluated
/// value, clip a negative one to zero for an unsigned column, and take the
/// zero value for a NULL in a NOT NULL column.
pub fn cast_virtual_column_value(
    value: Datum,
    field_type: &FieldType,
    name: &str,
    ctx: &dyn tidb_tblctx::MutateContext,
    flags: tidb_datatype::ConversionFlags,
) -> Result<Datum, crate::column::CastError> {
    let negative = match &value {
        Datum::Int(value) => *value < 0,
        Datum::Real(value) | Datum::Float32(value) => tidb_datatype::round_float(*value) < 0.0,
        Datum::Decimal(value) => value.is_negative(),
        _ => false,
    };
    let mut cast =
        crate::column::cast_table_value_with_flags(value, field_type, name, ctx, flags, true)?;
    let column_flags = field_type.flags();
    if (!cast.is_null()
        && column_flags & tidb_datatype::FieldTypeFlags::UNSIGNED != 0
        && flags.allow_negative_to_unsigned()
        && negative)
        || (cast.is_null()
            && column_flags
                & (tidb_datatype::FieldTypeFlags::NOT_NULL
                    | tidb_datatype::FieldTypeFlags::PREVENT_NULL_INSERT)
                != 0)
    {
        cast = crate::bad_null::get_zero_value(field_type);
    }
    Ok(cast)
}

/// Evaluates each expression, then applies its caller's conversion/NULL policy
/// before later generated dependencies can read that column. Mutation and row
/// decoding share dependency evaluation without sharing their error levels.
pub fn materialize_with<S: GeneratedColumnSlot, E: From<GenerationError>>(
    columns: &[S],
    row: &mut [Datum],
    only_virtual: bool,
    ctx: &dyn tidb_exprctx::Columns,
    mut convert: impl FnMut(&S, Datum) -> Result<Datum, E>,
) -> Result<(), E> {
    materialize_selected(
        columns,
        row,
        |_, generated| !(only_virtual && generated.stored),
        ctx,
        |column, value| convert(column, value?),
    )
}

/// [`materialize_with`] over the generated columns `selected` (offset,
/// generation) admits, in column order -- Go `updateRecord`'s step 4, which
/// evaluates only the generated assignments `buildUpdateLists` appended.
/// `convert` also decides what a failed evaluation means.
pub fn materialize_selected<S: GeneratedColumnSlot, E: From<GenerationError>>(
    columns: &[S],
    row: &mut [Datum],
    selected: impl Fn(usize, &GeneratedColumn) -> bool,
    ctx: &dyn tidb_exprctx::Columns,
    mut convert: impl FnMut(&S, Result<Datum, GenerationError>) -> Result<Datum, E>,
) -> Result<(), E> {
    if !columns.iter().any(|c| c.generation().is_some()) {
        return Ok(());
    }
    for (offset, column) in columns.iter().enumerate() {
        let Some(generated) = column.generation() else {
            continue;
        };
        if !selected(offset, generated) {
            continue;
        }
        // Go rewrites the stored AST in the CURRENT statement's context, so a
        // `TIMESTAMP 'lit'` inside the expression folds in the reading
        // session's zone. Captured from real TiDB, one table created under
        // `+05:00` and read from three sessions:
        //
        // ```text
        // v datetime as (timestamp '2020-01-01 10:00:00+00:00') virtual
        //   read at +05:00 -> 2020-01-01 15:00:00
        //   read at +00:00 -> 2020-01-01 10:00:00
        //   read at -08:00 -> 2020-01-01 02:00:00
        // ```
        //
        // The STORED twin of that column answers 15:00:00 from all three,
        // because a stored value is computed once by the WRITING session --
        // which is this same rule, applied at the moment the write's own
        // context is the current one, not a second rule.
        let expr = generated
            .expression_in(columns, &ctx.time_zone(), ctx.like_default_escape())
            .map_err(|()| GenerationError {
                column: columns[offset].column_name(),
                detail: "the generated expression does not build in this session".to_owned(),
                eval: None,
            })?;
        let value = eval_over_dependencies(&expr, &generated.expression.dependencies, columns, row, ctx)
            .map_err(|error| GenerationError {
                column: columns[offset].column_name(),
                detail: format!("{error:?}"),
                eval: Some(error),
            });
        let value = convert(column, value)?;
        row[offset] = value;
    }
    Ok(())
}

/// [`materialize_with`] over expressions the planner already built
/// (Go `Insert.GenCols`, `resolveGeneratedColumns`): each `Column` of a
/// planned expression indexes the table's complete stored row, so the row is
/// evaluated whole instead of gathered by dependency name.
pub fn materialize_planned<S: GeneratedColumnSlot, E: From<GenerationError>>(
    columns: &[S],
    planned: &[Option<Expression>],
    row: &mut [Datum],
    ctx: &dyn tidb_exprctx::Columns,
    mut convert: impl FnMut(&S, Result<Datum, GenerationError>) -> Result<Datum, E>,
) -> Result<(), E> {
    if !columns.iter().any(|column| column.generation().is_some()) {
        return Ok(());
    }
    let types: Vec<FieldType> = columns
        .iter()
        .map(|column| column.column_type())
        .collect();
    for (offset, column) in columns.iter().enumerate() {
        if column.generation().is_none() {
            continue;
        }
        let Some(expr) = planned.get(offset).and_then(Option::as_ref) else {
            return Err(GenerationError {
                column: column.column_name(),
                detail: "the generated expression was not planned".to_owned(),
                eval: None,
            }
            .into());
        };
        let value = eval_over_row(expr, &types, row, ctx).map_err(|error| GenerationError {
            column: column.column_name(),
            detail: format!("{error:?}"),
            eval: Some(error),
        });
        let value = convert(column, value)?;
        row[offset] = value;
    }
    Ok(())
}

/// Evaluates an expression whose `Column` nodes index `dependencies` against
/// a row of the TABLE, gathering the named columns' values into the
/// expression's own namespace.
///
/// The gather is where a name becomes an offset, and it happens per
/// evaluation over the CURRENT column list. That is the whole of the
/// invalidation story: no offset survives an `ALTER TABLE` because none is
/// stored. It also picks up the current TYPES, so a `MODIFY COLUMN` that
/// rewrites a dependency's type is seen without a rebuild either.
///
/// The gathered row is `dependencies.len()` wide rather than the table's
/// width, so this is also strictly less work than evaluating over a full row
/// -- the cost of name-keying is the lookups, not the chunk.
///
/// # Errors
///
/// [`tidb_exprctx::EvalError`] from the expression, or `Unsupported` when a
/// dependency names a column the table no longer defines -- which DDL
/// refuses to create (3837 / 1054), so it is a corruption report, not a
/// user-reachable path.
pub fn eval_over_dependencies<S: GeneratedColumnSlot>(
    expr: &Expression,
    dependencies: &[String],
    columns: &[S],
    row: &[Datum],
    ctx: &dyn tidb_exprctx::Columns,
) -> Result<Datum, tidb_exprctx::EvalError> {
    let mut types = Vec::with_capacity(dependencies.len());
    let mut values = Vec::with_capacity(dependencies.len());
    for name in dependencies {
        let offset = offset_of(columns, name).ok_or(tidb_exprctx::EvalError::Unsupported(
            "a generated or partition expression names a column the table no longer defines",
        ))?;
        types.push(columns[offset].column_type());
        values.push(row.get(offset).cloned().unwrap_or(Datum::Null));
    }
    eval_over_row(expr, &types, &values, ctx)
}

/// Evaluates one expression against a row of datums by materializing the row
/// into the single-row chunk [`Expression::eval`] reads.
///
/// `ctx` is the STATEMENT's evaluation context, not a placeholder: a
/// generated expression is evaluated under the same SQL mode as any other
/// expression of the statement that writes the row, which is what decides
/// whether `100/0` is an error or a NULL.
pub fn eval_over_row(
    expr: &Expression,
    types: &[FieldType],
    row: &[Datum],
    ctx: &dyn tidb_exprctx::Columns,
) -> Result<Datum, tidb_exprctx::EvalError> {
    let mut chunk = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(types, 1);
    for (index, value) in row.iter().enumerate() {
        chunk.append_datum(index, value);
    }
    // A row shorter than the schema (a partially built INSERT row) still has
    // to present every column, or a reference to a trailing column would read
    // off the end.
    for index in row.len()..types.len() {
        chunk.append_datum(index, &Datum::Null);
    }
    expr.eval(ctx, chunk.get_row(0))
}

/// Why DDL refused a generated column.
#[derive(Clone, Debug)]
pub enum GeneratedDdlError {
    /// Go `ErrBadField` (1054): the expression names a column the table does
    /// not define. Reported as `Unknown column '<name>' in 'generated column
    /// function'`.
    UnknownDependency(String),
    /// An expression form this tier cannot build (Go accepts some of these
    /// and refuses others as 3102). Refused rather than mis-evaluated.
    Unbuildable(&'static str),
    /// An error the expression builder raised with its own MySQL identity,
    /// which Go's `buildColumnAndConstraint` returns as it is: 1582 for a
    /// wrong argument count, 3146 for a JSON argument of the wrong type.
    Eval(tidb_exprctx::EvalError),
}

/// The generated-column error for a failed rewrite: an unresolved NAME is
/// Go's 1054, an error carrying its own identity propagates, and only a form
/// this tier does not build is [`GeneratedDdlError::Unbuildable`].
pub fn rewrite_error(error: tidb_exprctx::EvalError, missing_name: Option<String>) -> GeneratedDdlError {
    match (missing_name, error) {
        (Some(name), _) => GeneratedDdlError::UnknownDependency(name),
        (None, tidb_exprctx::EvalError::Unsupported(_)) => {
            GeneratedDdlError::Unbuildable("this generated-column expression is not supported yet")
        }
        (None, error) => GeneratedDdlError::Eval(error),
    }
}


/// Go `GetColDefaultValue` by column offset, in a session time zone.
pub type ColumnDefaults<'a> =
    dyn Fn(usize, &tidb_datatype::SessionTimeZone) -> Result<Datum, tidb_exprctx::EvalError> + 'a;

/// Go `buildGeneratedExpr` (`pkg/table/tables/tables.go`), which
/// `TableFromMeta` runs over a stored column's `GeneratedExprString`. The
/// expression was admitted when its DDL ran, so it is only resolved against
/// the table's columns -- no `checkIllegalFn4Generated` -- and a
/// `CAST(... AS ... ARRAY)` builds (`WithAllowCastArray`), as the hidden
/// column of a multi-valued index needs.
pub fn build_generated_expr(
    expression: &tidb_ast::Expr,
    stored: bool,
    names: &[String],
    types: &[FieldType],
    zone: &tidb_datatype::SessionTimeZone,
    defaults: &ColumnDefaults<'_>,
) -> Result<GeneratedColumn, GeneratedDdlError> {
    resolve_generated_expr(expression, stored, names, types, zone, b'\\', Some(defaults))
}

/// Resolves a generated column's `expression` over the table's `names` and
/// `types`, as Go's `BuildSimpleExpr` does at DDL.
pub fn resolve_generated_expr(
    expression: &tidb_ast::Expr,
    stored: bool,
    names: &[String],
    types: &[FieldType],
    zone: &tidb_datatype::SessionTimeZone,
    like_default_escape: u8,
    defaults: Option<&ColumnDefaults<'_>>,
) -> Result<GeneratedColumn, GeneratedDdlError> {
    let mut resolver = TableColumnResolver::with_like_default_escape(
        names,
        types,
        zone.clone(),
        like_default_escape,
    );
    if let Some(defaults) = defaults {
        resolver = resolver.with_defaults(defaults);
    }
    let expr = tidb_expr::column_resolver::rewrite_expr_resolved(expression, &resolver)
        .map_err(|error| rewrite_error(error, resolver.missing_name()))?;
    if let Some(name) = resolver.missing_name() {
        return Err(GeneratedDdlError::UnknownDependency(name));
    }
    Ok(GeneratedColumnDefinition {
        expr_text: expression.restore_with_flags(generated_restore_flags()),
        stored,
        expression: StoredExpression::new(expr, expression, &resolver, zone, like_default_escape),
    }.into())
}

/// The flag set Go restores `GeneratedExprString` with
/// (`pkg/ddl/add_column.go`): single-quoted strings, lowercase keywords,
/// back-quoted names, spaces around binary operations, and no schema or table
/// qualifier -- which is why `SHOW CREATE TABLE` prints `` (`a` + 1) ``.
///
/// This is also the canonical form a generated-column substitution rule can
/// compare against once the wired planner implements `GcSubstituter`.
pub fn generated_restore_flags() -> tidb_parser_format::RestoreFlags {
    tidb_parser_format::RestoreFlags::STRING_SINGLE_QUOTES
        | tidb_parser_format::RestoreFlags::KEYWORD_LOWERCASE
        | tidb_parser_format::RestoreFlags::NAME_BACK_QUOTES
        | tidb_parser_format::RestoreFlags::SPACES_AROUND_BINARY_OPERATION
        | tidb_parser_format::RestoreFlags::WITHOUT_SCHEMA_NAME
        | tidb_parser_format::RestoreFlags::WITHOUT_TABLE_NAME
}

/// Resolves a generated expression's column references against the table's
/// own columns, recording what it saw.
///
/// Go finds a generated column's dependencies with a dedicated AST walk
/// (`FindColumnNamesInExpr`) and then builds the expression separately. Here
/// the ONE walk the rewriter already performs does both jobs: every name the
/// expression reads passes through [`ColumnResolver::resolve`], so the
/// recorded set cannot drift from the set the evaluator will actually read --
/// which is the failure mode a second, independent walk invites.
pub struct TableColumnResolver<'a> {
    names: &'a [String],
    types: &'a [FieldType],
    /// The DDL statement's session `time_zone` (Go threads its
    /// `BuildContext` down every expression-building DDL path), which the
    /// rewriter reads while folding temporal literals in the expression.
    zone: tidb_datatype::SessionTimeZone,
    like_default_escape: u8,
    /// Go `SessionVars.CurrentDB` of the session the expression builds in.
    current_database: Option<String>,
    /// Go `expression.WithAllowCastArray`.
    allow_cast_array: bool,
    /// Go `WithTableInfo`'s `sourceTable` name: the only table qualifier a
    /// column reference may carry.
    source_table: Option<String>,
    /// Go `FieldName.String()`'s part before the column: the table, with its
    /// database when the names have one. It is written in an error of the
    /// expression.
    qualifier: Option<String>,
    /// Go `GetColDefaultValue` of the column at an offset, for `DEFAULT(col)`.
    defaults: Option<&'a ColumnDefaults<'a>>,
    /// The columns successfully resolved, in first-seen order, as (offset,
    /// name). This order IS the namespace the built expression indexes: a
    /// `Column` node's `index` is a position in this list, never a position
    /// in the table.
    seen: RefCell<Vec<(usize, String)>>,
    /// The first name that resolved to nothing, which is Go's 1054 argument.
    missing: RefCell<Option<String>>,
    /// Whether the rewriter ASKED for the zone while building against this
    /// resolver, which is the only honest answer to "does this expression
    /// fold differently in another session". Recorded here rather than
    /// derived from the AST so it cannot fall behind the rewriter.
    zone_read: Cell<bool>,
    like_default_escape_read: Cell<bool>,
}

impl<'a> TableColumnResolver<'a> {
    /// A resolver over the table's columns, by name and declared type.
    pub fn new(
        names: &'a [String],
        types: &'a [FieldType],
        zone: tidb_datatype::SessionTimeZone,
    ) -> Self {
        Self {
            names,
            types,
            zone,
            like_default_escape: b'\\',
            current_database: None,
            allow_cast_array: true,
            source_table: None,
            qualifier: None,
            defaults: None,
            seen: RefCell::new(Vec::new()),
            missing: RefCell::new(None),
            zone_read: Cell::new(false),
            like_default_escape_read: Cell::new(false),
        }
    }

    /// A resolver over table columns using this statement's implicit `LIKE`
    /// escape for an omitted `ESCAPE` clause.
    pub fn with_like_default_escape(
        names: &'a [String],
        types: &'a [FieldType],
        zone: tidb_datatype::SessionTimeZone,
        like_default_escape: u8,
    ) -> Self {
        let mut resolver = Self::new(names, types, zone);
        resolver.like_default_escape = like_default_escape;
        resolver
    }

    /// The resolver building in a session whose current database is
    /// `database`, which names the schema an unknown function is missing from.
    #[must_use]
    pub fn with_current_database(mut self, database: &str) -> Self {
        self.current_database = (!database.is_empty()).then(|| database.to_owned());
        self
    }

    /// The resolver of an expression built without Go's
    /// `expression.WithAllowCastArray(true)`: a CHECK constraint.
    #[must_use]
    pub const fn without_cast_array(mut self) -> Self {
        self.allow_cast_array = false;
        self
    }

    /// The resolver of Go's `expression.WithTableInfo("", table)`: a column
    /// qualified by another table is unknown (`toColumn`'s
    /// `er.sourceTable.Name.L == v.Table.L`).
    #[must_use]
    pub fn with_source_table(mut self, table: &str) -> Self {
        self.source_table = Some(table.to_owned());
        self
    }

    /// The resolver reading a column's default from `defaults`. Without one,
    /// `DEFAULT(col)` is a NULL of the column's type: DDL looks at an
    /// expression before the table exists, and the default's own errors come
    /// from building the table.
    #[must_use]
    pub fn with_defaults(mut self, defaults: &'a ColumnDefaults<'a>) -> Self {
        self.defaults = Some(defaults);
        self
    }

    /// The built columns are named `qualifier.column`, as the ones of Go's
    /// `ColumnInfos2ColumnsAndNames` are.
    #[must_use]
    pub fn with_qualifier(mut self, qualifier: String) -> Self {
        self.qualifier = Some(qualifier);
        self
    }

    /// Whether Go's `toColumn` looks `path` up in the source table.
    fn names_source_table(&self, path: &[tidb_ast::Name]) -> bool {
        match (&self.source_table, path.len().checked_sub(2)) {
            (Some(table), Some(qualifier)) => path[qualifier].go_lower_eq(table),
            _ => true,
        }
    }

    /// The column offsets the expression referenced, in the table the
    /// expression was BUILT against. Only DDL-time checks may use these: they
    /// run while that table is still the current one. Anything stored has to
    /// keep [`Self::dependency_names`] instead.
    pub fn dependencies(&self) -> Vec<usize> {
        self.seen.borrow().iter().map(|(at, _)| *at).collect()
    }

    /// The column NAMES the expression referenced, in the order the built
    /// expression indexes them. This is what a `GeneratedColumn` or a
    /// `PartitionExpr` stores.
    pub fn dependency_names(&self) -> Vec<String> {
        self.seen
            .borrow()
            .iter()
            .map(|(_, name)| name.clone())
            .collect()
    }

    /// The first unresolvable name, if any.
    pub fn missing_name(&self) -> Option<String> {
        self.missing.borrow().clone()
    }

    /// Whether the build read the session zone, so the caller knows whether
    /// the expression it just built is valid in other sessions.
    pub fn zone_was_read(&self) -> bool {
        self.zone_read.get()
    }

    /// Whether the expression used the resolver's implicit `LIKE` escape.
    pub fn like_default_escape_was_read(&self) -> bool {
        self.like_default_escape_read.get()
    }
}

impl ColumnResolver for TableColumnResolver<'_> {
    fn has_plan_ctx(&self) -> bool {
        false
    }

    /// Go builds a functional index's hidden column and rebuilds every
    /// generated column for DML with `allowBuildCastArray`
    /// (`BuildHiddenColumnInfo`, `resolveGeneratedColumns`); an ordinary
    /// generated column's DDL refuses the cast first
    /// ([`crate::expression_index::check_illegal_fn_4_generated`]).
    fn allow_build_cast_array(&self) -> bool {
        self.allow_cast_array
    }

    fn current_database(&self) -> Option<String> {
        self.current_database.clone()
    }

    fn time_zone(&self) -> tidb_datatype::SessionTimeZone {
        self.zone_read.set(true);
        self.zone.clone()
    }

    fn like_default_escape(&self) -> u8 {
        self.like_default_escape_read.set(true);
        self.like_default_escape
    }

    /// Go `evalDefaultExprForTable`.
    fn resolve_default_in_query(
        &self,
        path: &[tidb_ast::Name],
    ) -> Option<Result<Expression, tidb_exprctx::EvalError>> {
        let name = path.last()?;
        let Some(offset) = self.names.iter().position(|candidate| candidate.go_lower_eq(name)) else {
            return Some(Err(tidb_exprctx::EvalError::UnknownColumnInClause(
                path.join("."),
                "field list",
            )));
        };
        let field_type = &self.types[offset];
        Some(match self.defaults {
            // A TIMESTAMP default is read in the session's zone.
            Some(defaults) if field_type.code() == tidb_datatype::FieldTypeCode::Timestamp => {
                defaults(offset, &self.time_zone())
            }
            Some(defaults) => defaults(offset, &self.zone),
            None => Ok(Datum::Null),
        }
        .map(|value| Expression::Constant(tidb_expr::constant::Constant::new(value, field_type.clone()))))
    }

    fn orig_name(&self, path: &[tidb_ast::Name]) -> Option<tidb_ast::Name> {
        let qualifier = self.qualifier.as_ref()?;
        let name = path.last()?;
        let name = self.names.iter().find(|candidate| candidate.go_lower_eq(name))?;
        Some(format!("{qualifier}.{name}").into())
    }

    /// Go `toColumn`: a column missing from the source table is quoted by
    /// its name alone as written, a reference to another table by
    /// `v.String()`.
    fn unknown_column_name(&self, path: &[tidb_ast::Name]) -> String {
        match path.last() {
            Some(name) if self.source_table.is_some() && self.names_source_table(path) => {
                name.to_string()
            }
            _ => tidb_ast::ColumnName::from_path(path).to_string(),
        }
    }

    fn resolve(&self, path: &[tidb_ast::Name]) -> Option<(usize, FieldType, i64)> {
        let name = path.last()?;
        let offset = self
            .names
            .iter()
            .position(|candidate| candidate.go_lower_eq(name))
            .filter(|_| self.names_source_table(path));
        match offset {
            Some(offset) => {
                let mut seen = self.seen.borrow_mut();
                let index = match seen.iter().position(|(at, _)| *at == offset) {
                    Some(index) => index,
                    None => {
                        // The TABLE's spelling, not the reference's, so the
                        // later lookup is stable whatever case was written.
                        seen.push((offset, self.names[offset].clone()));
                        seen.len() - 1
                    }
                };
                Some((index, self.types[offset].clone(), index as i64))
            }
            None => {
                let mut missing = self.missing.borrow_mut();
                if missing.is_none() {
                    *missing = Some(name.to_string());
                }
                None
            }
        }
    }
}


impl From<GenerationError> for crate::column::ColumnError {
    fn from(error: GenerationError) -> Self {
        match error.eval {
            Some(error) => Self::Eval(error),
            None => Self::Parse(format!(
                "generated column '{}': {}",
                error.column, error.detail
            )),
        }
    }
}

impl From<GenerationError> for crate::tables::KvTableError {
    fn from(error: GenerationError) -> Self {
        Self::Generation {
            column: error.column,
            detail: error.detail,
            eval: error.eval,
        }
    }
}
