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

//! SEED of Go `pkg/expression`, covering the "build one expression against a
//! table, with limited context" surface that DDL, partition pruning and the
//! DDL coprocessor reach for -- and nothing else. `pkg/expression` is far too
//! large to complete in one unit; this module is explicitly a SEED with the
//! boundaries named below.
//!
//! Ported symbol groups, each with its Go home:
//!
//! - **Simple-expression building** (`simple_rewriter.go`, `expression.go`):
//!   [`BuildOptions`] with its complete option surface --
//!   [`BuildOptions::with_table_info`] (Go `WithTableInfo`),
//!   [`BuildOptions::with_input_schema_and_names`] (`WithInputSchemaAndNames`),
//!   [`BuildOptions::with_allow_cast_array`] (`WithAllowCastArray`),
//!   [`BuildOptions::with_cast_expr_to`] (`WithCastExprTo`) and
//!   [`BuildOptions::with_use_new_collate`] (`WithUseNewCollate`) -- plus
//!   [`build_simple_expr`] (Go `BuildSimpleExpr`, whose body lives in
//!   `pkg/planner/core/expression_rewriter.go:108` `buildSimpleExpr`),
//!   [`parse_simple_expr`] (`simple_rewriter.go:37`) and
//!   [`parse_simple_expr_with_table_info`] (`simple_rewriter.go:31`).
//! - **Name resolution** (`simple_rewriter.go:63`, `:92`): ALREADY PORTED in
//!   this crate as [`crate::find_field_name`] /
//!   [`crate::find_field_name_index_by_column`]; this module adds only the
//!   [`SchemaNameResolver`] that binds an `Expr::Column` path through them.
//! - **Condition composition** (`expression.go:824-848`):
//!   [`compose_cnf_condition`], [`compose_dnf_condition`] and their shared
//!   `compose_condition_with_binary_op`.
//! - **Column extraction** (`util.go:127`, `:140`, `:164`):
//!   [`extract_columns`], [`extract_cor_columns`] and
//!   [`extract_columns_from_expressions`].
//! - **Column-info conversion** (`expression.go:1109`, `:1115`):
//!   [`column_infos_2_columns_and_names`] and
//!   [`column_infos_2_columns_and_names_with_collate`], over the
//!   [`ColumnInfoSource`] view described below, plus the `ResolveIndices`
//!   walk they finish a virtual generated column with,
//!   [`resolve_indices_in_place`].
//!
//! # Boundaries (this is a seed, not the package)
//!
//! - `// boundary:` Go `model.TableInfo`/`model.ColumnInfo`. `tidb-expr` sits
//!   BELOW `tidb-model` in the workspace and must not depend on it, so the
//!   column-info conversions take a [`ColumnInfoSource`] view: six accessors
//!   naming exactly the `ColumnInfo` fields Go reads here. Callers that hold
//!   real `tidb_model::ColumnInfo` values implement it in one place. No model
//!   type is duplicated.
//! - `// boundary:` Go `generatedexpr.SimpleResolveName`. Go resolves a stored
//!   generated-column string's names against the `TableInfo` BEFORE building,
//!   because its rewriter needs `ColumnNameExpr.Refer`. This port resolves
//!   names through [`SchemaNameResolver`] during the single rewrite walk, so
//!   the pre-pass has no counterpart.
//! - `// boundary:` Go `SourceTable`, which `DEFAULT(col)` reads. A stored
//!   default is evaluated above this crate, so [`SourceTable`] holds the
//!   evaluation instead of the table.
//! - `// boundary:` `WithUseNewCollate`. Stored and reported, but this crate
//!   derives collation from the process-wide
//!   `tidb_datatype::new_collation_enabled()` rather than a
//!   per-build flag, so the value does not yet steer derivation.
//! - `// boundary:` Go's `sqlexec.SQLParser` fast path in `ParseSimpleExpr`
//!   (reuse of the session's pooled parser). This port always calls
//!   [`tidb_parser::parse`]; the parse RESULT is identical, only the pooling
//!   is absent. Go's `AppendWarning(util.SyntaxWarn(..))` loop over parser
//!   warnings likewise has no warning sink here.
//! - `// boundary:` unknown-column diagnostics. Go raises
//!   `[planner:1054]Unknown column 'a' in 'expression'`; this crate's
//!   rewriter reports `EvalError::Unsupported("unresolved column
//!   reference")`, which is the shared spelling every existing resolver
//!   already produces. Changing it is an `EvalError` change, not a change
//!   here.
//! - `// boundary:` `NewFunctionInternal`'s constant folding. Go composes each
//!   CNF/DNF node through `NewFunctionInternal`, which folds. The composers
//!   here build the node and stop, because their callers compose predicates
//!   that were already folded when they were built.
//!
//! NOT ported from the extractor family (`util.go`), by name, so the omission
//! is greppable: `ExtractDependentColumns`, `ExtractColumnsMapFromExpressions`,
//! `ExtractColumnsMapFromExpressionsWithReusedMap`,
//! `ExtractAllColumnsFromExpressionsInUsedSlices`,
//! `ExtractAllColumnsFromExpressions`, `ExtractColumnsSetFromExpressions`,
//! `ExtractColumnsAndCorColumnsFromExpressions`, `ExtractColumnsFromColOpCol`,
//! `GetUniqueIDToColumnMap`/`PutUniqueIDToColumnMap`. Also not ported here:
//! `FlattenCNFConditions`/`FlattenDNFConditions` (the inverse of the
//! composers) and `TableInfo2SchemaAndNames` (needs `TableInfo.Indices`,
//! i.e. the model boundary above).

use tidb_ast::{CiString, Expr, SelectField, Stmt};
use tidb_datatype::{
    FieldName, FieldNameMetadata, FieldType, FieldTypeCode, IdentifierMetadata,
    QualifiedColumnName,
};

use crate::column::{Column, CorrelatedColumn};
use crate::constant_fold::ConstantFoldMode;
use tidb_exprctx::PlanColumnIdAllocator;
use crate::expression::Expression;
use crate::field_name::{find_field_name, NonUniqueFieldName};
use crate::column_resolver::{rewrite_expr_resolved, ColumnResolver};
use crate::schema::Schema;
use crate::EvalError;

/// Why a simple-expression build failed.
///
/// The four fixed messages are Go's own `errors.New` strings, byte for byte,
/// so a caller that surfaces them matches TiDB's text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SimpleExprError {
    /// Go `ParseSimpleExpr`: the expression string was empty.
    EmptyExpressionString,
    /// Go `buildSimpleExpr`: names were given without a schema.
    NamesWithoutSchema,
    /// Go `buildSimpleExpr`: schema and names disagree in length.
    SchemaNamesLengthMismatch,
    /// Go `errNonUniq` (1052), raised by the already-ported
    /// [`crate::find_field_name`]: the reference matches several visible
    /// fields.
    NonUniqueColumn(NonUniqueFieldName),
    /// Go `Column.ResolveIndices`: a bound column is absent from the schema.
    ColumnNotInSchema(i64),
    /// The parser rejected `select <expr>`.
    Parse(String),
    /// The rewrite could not build the expression in the ported domain.
    Build(EvalError),
}

impl std::fmt::Display for SimpleExprError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::EmptyExpressionString => {
                formatter.write_str("expression should not be an empty string")
            }
            Self::NamesWithoutSchema => formatter
                .write_str("InputSchema and InputNames should be specified at the same time"),
            Self::SchemaNamesLengthMismatch => {
                formatter.write_str("InputSchema and InputNames should be the same length")
            }
            Self::NonUniqueColumn(error) => write!(formatter, "{error}"),
            Self::ColumnNotInSchema(unique_id) => {
                write!(
                    formatter,
                    "Can't find column with UniqueID {unique_id} in schema"
                )
            }
            Self::Parse(message) => write!(formatter, "{message}"),
            Self::Build(error) => formatter.write_str(&crate::EvalErrorSql::to_mysql_error(error).message),
        }
    }
}

impl SimpleExprError {
    /// The code, SQLSTATE and message this failure reports.
    #[must_use]
    pub fn to_mysql_error(&self) -> tidb_terror::MysqlError {
        match self {
            Self::Build(error) => crate::EvalErrorSql::to_mysql_error(error),
            _ => tidb_terror::MysqlError::unknown(self.to_string()),
        }
    }
}

impl std::error::Error for SimpleExprError {}

impl From<NonUniqueFieldName> for SimpleExprError {
    fn from(error: NonUniqueFieldName) -> Self {
        Self::NonUniqueColumn(error)
    }
}

impl From<EvalError> for SimpleExprError {
    fn from(error: EvalError) -> Self {
        Self::Build(error)
    }
}

/// The `model.ColumnInfo` fields `ColumnInfos2ColumnsAndNamesWithCollate`
/// reads, as a view.
///
/// The catalog's [`tidb_model::ColumnInfo`] is one; a table without catalog
/// metadata describes its columns itself.
pub trait ColumnInfoSource {
    /// Go `ColumnInfo.Name`.
    fn column_name(&self) -> &CiString;
    /// Go `ColumnInfo.ID`.
    fn column_id(&self) -> i64;
    /// Go `ColumnInfo.Offset`: the column's position in the TABLE, which
    /// becomes `Column.Index` before `ResolveIndices` remaps it.
    fn column_offset(&self) -> i64;
    /// Go `ColumnInfo.FieldType`.
    fn column_field_type(&self) -> &FieldType;
    /// Go `ColumnInfo.Hidden`.
    fn column_hidden(&self) -> bool {
        false
    }
    /// Go `ColumnInfo.GeneratedExprString`, but only when
    /// `ColumnInfo.IsVirtualGenerated()` holds -- the exact condition under
    /// which Go builds the expression. A STORED generated column returns
    /// `None`: its value is read from the row, never recomputed.
    fn virtual_generated_expr(&self) -> Option<&str> {
        None
    }
}

impl ColumnInfoSource for tidb_model::ColumnInfo {
    fn column_name(&self) -> &CiString {
        &self.name
    }
    fn column_id(&self) -> i64 {
        self.id
    }
    fn column_offset(&self) -> i64 {
        self.offset
    }
    fn column_field_type(&self) -> &FieldType {
        &self.field_type
    }
    fn column_hidden(&self) -> bool {
        self.hidden
    }
    fn virtual_generated_expr(&self) -> Option<&str> {
        self.is_virtual_generated().then_some(self.generated_expr_string.as_str())
    }
}

/// Go `BuildOptions.SourceTable`: the default of the table's column of a
/// name, as `evalFieldDefaultValue` evaluates it.
#[derive(Clone, Copy)]
pub struct SourceTable<'a>(pub &'a dyn Fn(&str) -> Result<Expression, EvalError>);

impl std::fmt::Debug for SourceTable<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SourceTable")
    }
}

/// Go `BuildOptions` (`expression.go:55`): the optional settings a simple
/// build accepts.
///
/// Go applies variadic `BuildOption` closures; Rust uses consuming builder
/// methods, one per Go option, with the same names.
#[derive(Debug, Clone, Default)]
pub struct BuildOptions<'a> {
    /// Go `InputSchema`.
    pub input_schema: Option<Schema>,
    /// Go `InputNames`.
    pub input_names: Vec<FieldName>,
    /// Go `SourceTableDB`.
    pub source_table_db: IdentifierMetadata,
    /// Go `SourceTable`.
    pub source_table: Option<SourceTable<'a>>,
    /// Go `AllowCastArray`: whether `CAST(.. AS .. ARRAY)` builds.
    pub allow_cast_array: bool,
    /// Go `TargetFieldType`: when set, the built expression is wrapped in a
    /// cast to it.
    pub target_field_type: Option<FieldType>,
    /// Go `UseNewCollate`. See this module's boundary note.
    pub use_new_collate: bool,
    /// Go `DisableFold`: preserves the expression tree while a caller
    /// classifies its dependencies.
    pub disable_fold: bool,
    /// Go `DeferredFunctions`: functions kept as deferred constants, evaluated
    /// in the execution context rather than at build time.
    pub deferred_functions: Vec<&'static str>,
}

impl<'a> BuildOptions<'a> {
    /// Go's zero `BuildOptions` with `UseNewCollate` seeded from the process
    /// collation mode, which is what `buildSimpleExpr` does before applying
    /// any option.
    #[must_use]
    pub fn new() -> Self {
        Self {
            use_new_collate: tidb_datatype::new_collation_enabled(),
            ..Self::default()
        }
    }

    /// Go `WithInputSchemaAndNames(schema, names, table)`; `table` is
    /// [`Self::with_source_table`]'s.
    #[must_use]
    pub fn with_input_schema_and_names(mut self, schema: Schema, names: Vec<FieldName>) -> Self {
        self.input_schema = Some(schema);
        self.input_names = names;
        self
    }

    /// The `table` of Go `WithInputSchemaAndNames` and `WithTableInfo`; call
    /// it before [`Self::with_table_info`], whose generated columns read it.
    #[must_use]
    pub fn with_source_table(mut self, table: SourceTable<'a>) -> Self {
        self.source_table = Some(table);
        self
    }

    /// Go `WithTableInfo(db, tblInfo)`.
    ///
    /// Go stores the table and lets `buildSimpleExpr` call
    /// `ColumnInfos2ColumnsAndNames` if no schema was supplied. Because that
    /// conversion needs a column-id allocator and a build context, this port
    /// performs it here -- the observable result (a schema and names over the
    /// table's columns, qualified by `db`) is the same, and it fails at the
    /// point the caller can see why.
    pub fn with_table_info<C: ColumnInfoSource>(
        mut self,
        ctx: &dyn ColumnResolver,
        ids: &dyn PlanColumnIdAllocator,
        db: &str,
        table_name: &CiString,
        col_infos: &[C],
    ) -> Result<Self, SimpleExprError> {
        self.source_table_db = IdentifierMetadata::from_parts(db, CiString::new(db).lowercase());
        if self.input_schema.is_none() {
            let (columns, names) = column_infos_2_columns_and_names(
                ctx,
                ids,
                &self.source_table_db,
                table_name,
                col_infos,
                self.source_table,
            )?;
            self.input_schema = Some(Schema::new(columns));
            self.input_names = names;
        }
        Ok(self)
    }

    /// Go `WithAllowCastArray(allow)`.
    #[must_use]
    pub fn with_allow_cast_array(mut self, allow: bool) -> Self {
        self.allow_cast_array = allow;
        self
    }

    /// Go `WithCastExprTo(targetFt)`.
    #[must_use]
    pub fn with_cast_expr_to(mut self, target: FieldType) -> Self {
        self.target_field_type = Some(target);
        self
    }

    /// Go `WithUseNewCollate(useNewCollate)`.
    #[must_use]
    pub fn with_use_new_collate(mut self, use_new_collate: bool) -> Self {
        self.use_new_collate = use_new_collate;
        self
    }

    /// Go `WithDisableConstantFolding()`: preserves functions when building a
    /// simple expression.
    #[must_use]
    pub fn with_disable_constant_folding(mut self) -> Self {
        self.disable_fold = true;
        self
    }

    /// Go `WithDeferredFunctions(functions)`: keeps the named functions as
    /// deferred constants. Callers must ensure each function is constant
    /// within a statement and has no column arguments.
    #[must_use]
    pub fn with_deferred_functions(mut self, functions: &[&'static str]) -> Self {
        self.deferred_functions = functions.to_vec();
        self
    }
}

/// Go `expressionRewriter`'s schema/name scope, as a [`ColumnResolver`].
///
/// It resolves an `Expr::Column` path through [`find_field_name`] (Go
/// `FindFieldName`) into the position of a [`FieldName`], then hands back the
/// schema column at that position UNCHANGED -- Go's `toColumn` returns
/// `schema.Columns[idx]` itself, so `ID`, `OrigName`, `IsHidden` and
/// `VirtualExpr` must survive the binding.
///
/// Every non-column decision (session zone, connection charset, fold mode,
/// `DEFAULT` resolution, ...) is forwarded to the base context, which is Go's
/// `ctx BuildContext`.
pub struct SchemaNameResolver<'a> {
    base: &'a dyn ColumnResolver,
    schema: &'a Schema,
    names: &'a [FieldName],
    /// Go `rewriter.disableFoldCounter++` for `BuildOptions.DisableFold`.
    disable_fold: bool,
    /// Go `rewriter.allowBuildCastArray`, from `BuildOptions.AllowCastArray`.
    allow_cast_array: bool,
    /// Go `rewriter.sourceTable`.
    source_table: Option<SourceTable<'a>>,
}

impl<'a> SchemaNameResolver<'a> {
    /// Binds `schema`/`names` as the column scope over the `base` context.
    #[must_use]
    pub fn new(base: &'a dyn ColumnResolver, schema: &'a Schema, names: &'a [FieldName]) -> Self {
        Self {
            base,
            schema,
            names,
            disable_fold: false,
            allow_cast_array: false,
            source_table: None,
        }
    }
}

impl ColumnResolver for SchemaNameResolver<'_> {
    /// Go `buildSimpleExpr`'s rewriter has no `planCtx`.
    fn has_plan_ctx(&self) -> bool {
        false
    }

    fn allow_build_cast_array(&self) -> bool {
        self.allow_cast_array
    }

    /// The caller's session context: a function built here reads it as one
    /// built by the caller does (Go builds the expression with the caller's
    /// `BuildContext`; AES_ENCRYPT takes its `block_encryption_mode`).
    fn comparison_context(&self) -> Option<&dyn tidb_exprctx::context::Columns> {
        self.base.comparison_context()
    }
    fn get_default_collation_for_utf8mb4(&self) -> String {
        self.base.get_default_collation_for_utf8mb4()
    }
    fn masking_sources(&self) -> Option<&crate::substitute_source::SubstituteSources> {
        self.base.masking_sources()
    }

    fn user_vars(&self) -> Option<&tidb_variable::user_vars::UserVars> {
        self.base.user_vars()
    }

    fn get_param_value(&self, order: usize) -> Result<tidb_datatype::Datum, crate::EvalError> {
        self.base.get_param_value(order)
    }

    fn resolve(&self, path: &[tidb_ast::Name]) -> Option<(usize, FieldType, i64)> {
        let column = self.resolve_column(path)?;
        Some((
            usize::try_from(column.index).ok()?,
            column.ret_type.as_deref()?.clone(),
            column.unique_id,
        ))
    }

    /// narrowing: [`ColumnResolver::resolve_column`] answers `Option`, so an
    /// AMBIGUOUS reference (Go's 1052 from `FindFieldName`) collapses into the
    /// same "unresolved" answer as an unknown one. The distinction is
    /// preserved in [`SimpleExprError::NonUniqueColumn`] for callers that
    /// reach [`crate::find_field_name`] directly; carrying it through the
    /// rewrite would require an error channel the resolver trait does not
    /// have.
    fn resolve_column(&self, path: &[tidb_ast::Name]) -> Option<Column> {
        let index = find_field_name(self.names, &qualified_name_of(path)).ok()??;
        self.schema.columns.get(index).cloned()
    }

    fn resolve_default(&self, path: &[tidb_ast::Name]) -> Option<Expression> {
        self.base.resolve_default(path)
    }

    /// Go `evalDefaultExprForTable`, when there is a source table.
    fn resolve_default_in_query(
        &self,
        path: &[tidb_ast::Name],
    ) -> Option<Result<Expression, crate::EvalError>> {
        let Some(SourceTable(default)) = self.source_table else {
            return self.base.resolve_default_in_query(path);
        };
        Some(match find_field_name(self.names, &qualified_name_of(path)) {
            Ok(Some(index)) => {
                let name = &self.names[index].names;
                let column = if name.original_column.lower.is_empty() { &name.column } else { &name.original_column };
                default(&column.lower)
            }
            Ok(None) => Err(EvalError::UnknownColumnInClause(path.join("."), "field list")),
            Err(error) => Err(EvalError::Conversion(tidb_terror::TerrorError::registered(
                tidb_terror::TerrorClass::Expression,
                tidb_terror::TerrorCode::new(1052),
                error.to_string(),
            ))),
        })
    }

    fn time_zone(&self) -> tidb_datatype::SessionTimeZone {
        self.base.time_zone()
    }

    fn date_modes(&self) -> tidb_datatype::DateModes {
        self.base.date_modes()
    }

    fn connection_charset_info(&self) -> (&str, &str) {
        self.base.connection_charset_info()
    }

    fn tidb_info_len(&self) -> usize {
        self.base.tidb_info_len()
    }

    fn like_default_escape(&self) -> u8 {
        self.base.like_default_escape()
    }

    fn no_unsigned_subtraction(&self) -> bool {
        self.base.no_unsigned_subtraction()
    }

    fn div_precision_increment(&self) -> u32 {
        self.base.div_precision_increment()
    }

    fn current_database(&self) -> Option<String> {
        self.base.current_database()
    }

    fn fold_mode(&self) -> ConstantFoldMode {
        if self.disable_fold {
            return ConstantFoldMode::Disabled;
        }
        self.base.fold_mode()
    }

    fn fold_constant(&self, expression: &mut Expression, mode: ConstantFoldMode) {
        self.base.fold_constant(expression, mode);
    }

    fn eval_constant(
        &self,
        expression: &Expression,
    ) -> Result<tidb_datatype::Datum, crate::EvalError> {
        self.base.eval_constant(expression)
    }
}

/// The `ast.ColumnName` a rewriter path denotes: `["db","t","a"]`,
/// `["t","a"]` or `["a"]`.
fn qualified_name_of(path: &[tidb_ast::Name]) -> QualifiedColumnName {
    let part = |offset: usize| -> IdentifierMetadata {
        path.len()
            .checked_sub(offset)
            .and_then(|at| path.get(at))
            .map(|raw| IdentifierMetadata::from_parts(raw.as_str(), CiString::new(raw.as_str()).lowercase()))
            .unwrap_or_default()
    };
    QualifiedColumnName {
        database: part(3),
        table: part(2),
        column: part(1),
    }
}

/// Go `ParseSimpleExpr` (`simple_rewriter.go:37`): parses `expr_str` as the
/// sole select field of `select <expr_str>` and builds it.
pub fn parse_simple_expr(
    ctx: &dyn ColumnResolver,
    expr_str: &str,
    options: &BuildOptions,
) -> Result<Expression, SimpleExprError> {
    if expr_str.is_empty() {
        // Go asserts in intest builds and returns this exact message
        // otherwise, because reaching it means a caller bug.
        return Err(SimpleExprError::EmptyExpressionString);
    }
    let node = parse_select_field_expr(expr_str)?;
    build_simple_expr(ctx, &node, options)
}

/// Go `ParseSimpleExprWithTableInfo` (`simple_rewriter.go:31`), kept because
/// Go keeps it: a deprecated shorthand for `ParseSimpleExpr` with
/// `WithTableInfo("", tableInfo)`.
pub fn parse_simple_expr_with_table_info<C: ColumnInfoSource>(
    ctx: &dyn ColumnResolver,
    ids: &dyn PlanColumnIdAllocator,
    expr_str: &str,
    table_name: &CiString,
    col_infos: &[C],
) -> Result<Expression, SimpleExprError> {
    let options = BuildOptions::new().with_table_info(ctx, ids, "", table_name, col_infos)?;
    parse_simple_expr(ctx, expr_str, &options)
}

/// The `select <expr>` trick both `ParseSimpleExpr` and
/// `generatedexpr.ParseExpression` use to reach the expression grammar.
fn parse_select_field_expr(expr_str: &str) -> Result<Expr, SimpleExprError> {
    let stmt = tidb_parser::parse(&format!("select {expr_str}"))
        .map_err(|error| SimpleExprError::Parse(error.message))?;
    let Stmt::Query(query) = stmt else {
        return Err(SimpleExprError::Parse("expected a query".to_owned()));
    };
    let tidb_ast::QueryStmt::Select(select) = &*query else {
        return Err(SimpleExprError::Parse("expected a SELECT".to_owned()));
    };
    match select.fields.fields().first() {
        Some(SelectField::Expr { expr, .. }) => Ok(expr.clone()),
        _ => Err(SimpleExprError::Parse(
            "expected an expression field".to_owned(),
        )),
    }
}

/// Go `BuildSimpleExpr` (`expression.go:126`, implemented by
/// `pkg/planner/core/expression_rewriter.go:108` `buildSimpleExpr`): builds an
/// expression from one AST node with limited context.
///
/// Subqueries, window and aggregate functions and the other planner-only
/// constructs Go lists are outside this crate's rewriter as well, so they fail
/// as `EvalError::Unsupported` rather than being silently accepted.
pub fn build_simple_expr(
    ctx: &dyn ColumnResolver,
    node: &Expr,
    options: &BuildOptions,
) -> Result<Expression, SimpleExprError> {
    if options.input_schema.is_none() && !options.input_names.is_empty() {
        return Err(SimpleExprError::NamesWithoutSchema);
    }
    if let Some(schema) = &options.input_schema {
        if schema.columns.len() != options.input_names.len() {
            return Err(SimpleExprError::SchemaNamesLengthMismatch);
        }
    }

    // Go falls back to an EMPTY schema when no scope was supplied, so an
    // unqualified name is "unknown column" rather than a panic.
    let empty = Schema::default();
    let schema = options.input_schema.as_ref().unwrap_or(&empty);
    let mut resolver = SchemaNameResolver::new(ctx, schema, &options.input_names);
    resolver.disable_fold = options.disable_fold;
    resolver.allow_cast_array = options.allow_cast_array;
    resolver.source_table = options.source_table;

    let mut expr = rewrite_expr_resolved(node, &resolver)?;
    if !options.deferred_functions.is_empty() {
        defer_functions(&mut expr, &options.deferred_functions);
    }
    match &options.target_field_type {
        Some(target) => Ok(crate::builtin_cast::build_cast_function(
            &crate::builtin::ResolverBuildContext(&resolver),
            expr,
            target.clone(),
        )?),
        None => Ok(expr),
    }
}

/// Go `expressionRewriter.funcCallToExpression`'s `forceDeferred` arm: a call
/// of one of `functions` becomes a `Constant` whose `DeferredExpr` is the
/// function, so it is evaluated where the expression runs. Go wraps the call
/// as it builds it, under `DisableFold`; the tree is the same when the calls
/// are wrapped after the build.
fn defer_functions(expr: &mut Expression, functions: &[&'static str]) {
    let Expression::ScalarFunction(function) = expr else {
        return;
    };
    if let (true, Some(ret_type)) = (
        functions.contains(&function.func_name.lowercase()),
        function.ret_type.clone(),
    ) {
        let call = std::mem::replace(expr, Expression::Constant(crate::expression::Constant::new(tidb_datatype::Datum::Null, ret_type.into_inner())));
        if let Expression::Constant(constant) = expr {
            constant.deferred_expr = Some(Box::new(call));
        }
        return;
    }
    for arg in &mut function.args {
        defer_functions(arg, functions);
    }
    function.clean_hash_code();
}

/// Go `BuildCastCollationFunction` (`builtin_cast.go:2577`): a string
/// operand whose collation is not the derived one is cast to it, so a
/// comparison built over the operands afterwards compares under that one
/// collation. `None` is Go's `return expr`: a non-string operand, one already
/// in the collation, or an ENUM/SET compared as a number.
///
/// A character string cast to the binary charset becomes a VARSTRING, not a
/// fixed-length BINARY: zero padding would change what it compares equal to.
pub fn build_cast_collation_function(
    ctx: &dyn crate::builtin::BuildContext,
    expr: &Expression,
    ec: &crate::expr_collation::ExprCollation,
    enum_or_set_real_type_is_str: bool,
) -> Result<Option<Expression>, EvalError> {
    let Some(source) = expr.static_type() else {
        return Ok(None);
    };
    if source.eval_type() != tidb_datatype::EvalType::String
        || ec.collation == source.collation_name()
    {
        return Ok(None);
    }
    let mut target = source.clone();
    if source.is_hybrid() {
        if !enum_or_set_real_type_is_str {
            return Ok(None);
        }
        target = FieldType::new(FieldTypeCode::VarString);
    } else if ec.charset == "binary" {
        target.set_code(FieldTypeCode::VarString);
    }
    target.set_charset_name(ec.charset.clone());
    target.set_collation_name(ec.collation.clone());
    let cast = crate::builtin_cast::build_cast_function(ctx, expr.clone(), target)?;
    Ok(Some(cast))
}

/// Go `composeConditionWithBinaryOp` (`expression.go:825`): folds
/// `conditions` into a BALANCED binary tree, which is what keeps the
/// coprocessor's protobuf encoder/decoder shallow.
///
/// `None` is Go's nil for an empty slice; a single condition is returned
/// untouched. `join` is Go's `NewFunctionInternal(ctx, funcName, ...)` in the
/// caller's expression context.
pub fn compose_condition_with_binary_op(
    mut conditions: Vec<Expression>,
    join: &impl Fn(Expression, Expression) -> Expression,
) -> Option<Expression> {
    match conditions.len() {
        0 => None,
        1 => conditions.pop(),
        length => {
            let right = conditions.split_off(length / 2);
            let left = compose_condition_with_binary_op(conditions, join)?;
            let right = compose_condition_with_binary_op(right, join)?;
            Some(join(left, right))
        }
    }
}

/// `left func_name right` with no expression context.
fn join_without_context(func_name: &str, left: Expression, right: Expression) -> Expression {
    let ret_type = FieldType::new(FieldTypeCode::Tiny);
    crate::new_function_internal(&crate::NoColumns, func_name, ret_type, vec![left, right])
        .expect("AND and OR take any two values")
}

/// Go `ComposeCNFCondition` (`expression.go:842`): the conjunction of
/// `conditions` as a balanced `AND` tree.
#[must_use]
pub fn compose_cnf_condition(conditions: Vec<Expression>) -> Option<Expression> {
    compose_condition_with_binary_op(conditions, &|left, right| join_without_context("and", left, right))
}

/// Go `ComposeDNFCondition` (`expression.go:847`): the disjunction of
/// `conditions` as a balanced `OR` tree.
#[must_use]
pub fn compose_dnf_condition(conditions: Vec<Expression>) -> Option<Expression> {
    compose_condition_with_binary_op(conditions, &|left, right| join_without_context("or", left, right))
}

/// Go `extractColumns` (`util.go:263`): the private walk both public
/// extractors share.
fn extract_columns_into<'a>(
    result: &mut ColumnRefs<'a>,
    expr: &'a Expression,
    filter: Option<&dyn Fn(&Column) -> bool>,
) {
    match expr {
        Expression::Column(column) => {
            if filter.is_none_or(|keep| keep(column)) {
                result.push(column);
            }
        }
        Expression::ScalarFunction(function) => {
            for arg in function.get_args() {
                extract_columns_into(result, arg, filter);
            }
        }
        _ => {}
    }
}

/// Returns `true` if `expr` references at least one [`Column`].
///
/// Equivalent to `!extract_columns(expr).is_empty()` without allocating a
/// `BTreeMap` or cloning `Column`/`FieldType` values.
#[must_use]
pub fn has_any_column(expr: &Expression) -> bool {
    match expr {
        Expression::Column(_) => true,
        Expression::ScalarFunction(function) => function.get_args().iter().any(has_any_column),
        _ => false,
    }
}

/// Whether `pred` holds for a [`Column`] under `expr`: a question about the
/// columns, without collecting them.
#[must_use]
pub fn any_column(expr: &Expression, pred: &dyn Fn(&Column) -> bool) -> bool {
    match expr {
        Expression::Column(column) => pred(column),
        Expression::ScalarFunction(function) => function.get_args().iter().any(|arg| any_column(arg, pred)),
        _ => false,
    }
}

/// [`extract_columns_from_expressions`] borrowed: the same columns in the
/// same order, for a caller that only reads them.
#[must_use]
pub fn columns_of(exprs: &[Expression]) -> ColumnRefs<'_> {
    let mut result = ColumnRefs::new();
    for expr in exprs {
        extract_columns_into(&mut result, expr, None);
    }
    distinct_by_unique_id(&mut result);
    result
}

/// [`extract_columns`] borrowed: the same columns in the same order, for a
/// caller that only reads them.
#[must_use]
pub fn column_refs(expr: &Expression) -> ColumnRefs<'_> {
    columns_of(std::slice::from_ref(expr))
}

/// Go `ExtractColumns` (`util.go:127`): every distinct `*Column` under
/// `expr`, deduplicated by `UniqueID` and sorted by it.
///
/// Go deduplicates through a map and then sorts, precisely because a map's
/// iteration order is not stable; a `BTreeMap` gives the same set in the same
/// order without the sort.
#[must_use]
pub fn extract_columns(expr: &Expression) -> Vec<Column> {
    let mut result = ColumnRefs::new();
    extract_columns_into(&mut result, expr, None);
    clone_distinct(result)
}

/// The columns a walk found, borrowed; inline for an expression's few.
pub type ColumnRefs<'a> = smallvec::SmallVec<[&'a Column; 8]>;

/// Go's `map[UniqueID]*Column` then sort by `UniqueID`: one column per
/// unique ID -- the last one found, as the map's overwrite keeps -- in ID
/// order.
fn distinct_by_unique_id(found: &mut ColumnRefs<'_>) {
    // Stable: equal IDs stay in walk order, so the last of a run is the
    // last found.
    found.sort_by_key(|column| column.unique_id);
    found.dedup_by(|next, kept| {
        let same = next.unique_id == kept.unique_id;
        if same {
            *kept = *next;
        }
        same
    });
}

/// [`distinct_by_unique_id`], cloned once into an exactly sized result.
fn clone_distinct(mut found: ColumnRefs<'_>) -> Vec<Column> {
    distinct_by_unique_id(&mut found);
    let mut result = Vec::with_capacity(found.len());
    result.extend(found.into_iter().cloned());
    result
}

/// Go `ExtractColumnsFromExpressions` (`util.go:164`): [`extract_columns`]
/// over a batch, with an optional filter applied while walking so a caller
/// never allocates the columns it would discard.
#[must_use]
pub fn extract_columns_from_expressions(
    exprs: &[Expression],
    filter: Option<&dyn Fn(&Column) -> bool>,
) -> Vec<Column> {
    if exprs.is_empty() {
        return Vec::new();
    }
    let mut result = ColumnRefs::new();
    for expr in exprs {
        extract_columns_into(&mut result, expr, filter);
    }
    clone_distinct(result)
}

/// Go `ExtractCorColumns` (`util.go:140`): the correlated columns under
/// `expr`, in walk order and WITHOUT deduplication -- Go appends, so a column
/// referenced twice appears twice.
#[must_use]
pub fn extract_cor_columns(expr: &Expression) -> Vec<CorrelatedColumn> {
    let mut result = Vec::new();
    extract_cor_columns_into(&mut result, expr);
    result
}

fn extract_cor_columns_into(result: &mut Vec<CorrelatedColumn>, expr: &Expression) {
    match expr {
        Expression::CorrelatedColumn(column) => result.push(column.clone()),
        Expression::ScalarFunction(function) => {
            for arg in function.get_args() {
                extract_cor_columns_into(result, arg);
            }
        }
        _ => {}
    }
}

/// Go `Expression.ResolveIndices(schema)` restricted to the node kinds a
/// simple expression can contain: rebinds every `Column`'s `Index` to its
/// POSITION in `schema`.
///
/// `ColumnInfos2ColumnsAndNamesWithCollate` needs this because a column's
/// `Index` starts as its offset in the TABLE, which is not its position in a
/// schema built over a subset of the table's columns.
pub fn resolve_indices_in_place(
    expr: &mut Expression,
    schema: &Schema,
) -> Result<(), SimpleExprError> {
    match expr {
        Expression::Column(column) => {
            let at = schema.column_index(column);
            if at < 0 {
                return Err(SimpleExprError::ColumnNotInSchema(column.unique_id));
            }
            column.index = at as i64;
            Ok(())
        }
        Expression::ScalarFunction(function) => {
            for arg in &mut function.args {
                resolve_indices_in_place(arg, schema)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Go `ColumnInfos2ColumnsAndNames` (`expression.go:1109`):
/// [`column_infos_2_columns_and_names_with_collate`] under the process-wide
/// collation mode.
pub fn column_infos_2_columns_and_names<C: ColumnInfoSource>(
    ctx: &dyn ColumnResolver,
    ids: &dyn PlanColumnIdAllocator,
    db_name: &IdentifierMetadata,
    tbl_name: &CiString,
    col_infos: &[C],
    source_table: Option<SourceTable<'_>>,
) -> Result<(Vec<Column>, Vec<FieldName>), SimpleExprError> {
    column_infos_2_columns_and_names_with_collate(
        ctx,
        ids,
        db_name,
        tbl_name,
        col_infos,
        source_table,
        tidb_datatype::new_collation_enabled(),
    )
}

/// Go `ColumnInfos2ColumnsAndNamesWithCollate` (`expression.go:1115`): turns
/// column metadata into planner columns plus their field names, then resolves
/// each VIRTUAL generated column's expression against the columns just built.
///
/// The two-pass shape is Go's and is load-bearing: a generated column may name
/// a column that appears after it, so every column must exist before any
/// expression is built.
pub fn column_infos_2_columns_and_names_with_collate<C: ColumnInfoSource>(
    ctx: &dyn ColumnResolver,
    ids: &dyn PlanColumnIdAllocator,
    db_name: &IdentifierMetadata,
    tbl_name: &CiString,
    col_infos: &[C],
    source_table: Option<SourceTable<'_>>,
    use_new_collate: bool,
) -> Result<(Vec<Column>, Vec<FieldName>), SimpleExprError> {
    let table = IdentifierMetadata::from_parts(tbl_name.original(), tbl_name.lowercase());
    let mut columns = Vec::with_capacity(col_infos.len());
    let mut names = Vec::with_capacity(col_infos.len());
    for col in col_infos {
        let column_name = IdentifierMetadata::from_parts(
            col.column_name().original(),
            col.column_name().lowercase(),
        );
        let name = FieldName::new(FieldNameMetadata {
            original_table: table.clone(),
            original_column: column_name.clone(),
            database: db_name.clone(),
            table: table.clone(),
            column: column_name,
        });
        let mut column = Column::new(ids.alloc_plan_column_id(), col.column_field_type().clone());
        column.id = col.column_id();
        column.index = col.column_offset();
        // Go reads `names[i].String()` -- the name built just above, before
        // any hidden-column suppression is applied to it.
        column.orig_name = name.display_name();
        column.is_hidden = col.column_hidden();
        columns.push(column);
        names.push(name);
    }

    let mock_schema = Schema::new(columns.clone());
    for (at, col) in col_infos.iter().enumerate() {
        let Some(generated) = col.virtual_generated_expr() else {
            continue;
        };
        // boundary: Go wraps `ctx` with `CtxWithHandleTruncateErrLevel(
        // errctx.LevelIgnore)` on the first virtual column so a generated
        // expression's truncation does not warn twice. The static expression
        // context now carries that wrapper; this live `ColumnResolver` path
        // still has no truncate-level knob, so its warning suppression remains
        // a higher-layer boundary while the built expression is the same.
        let node = parse_select_field_expr(generated)?;
        let mut options = BuildOptions::new()
            .with_input_schema_and_names(mock_schema.clone(), names.clone())
            .with_allow_cast_array(true)
            .with_use_new_collate(use_new_collate);
        options.source_table = source_table;
        let mut virtual_expr = build_simple_expr(ctx, &node, &options)?;
        resolve_indices_in_place(&mut virtual_expr, &mock_schema)?;
        columns[at].virtual_expr = Some(Box::new(virtual_expr));
    }
    Ok((columns, names))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_exprctx::context::NoColumns;
    use tidb_exprctx::SimplePlanColumnIdAllocator;
    use crate::expression::Constant;
    use crate::column_resolver::NoResolver;
    use tidb_chunk::chunk::Chunk;
    use tidb_datatype::{Datum, FieldTypeFlags};

    /// The `model.ColumnInfo` slice shape the Go tests build inline.
    struct TestColumnInfo {
        name: CiString,
        id: i64,
        offset: i64,
        field_type: FieldType,
        hidden: bool,
        virtual_generated: Option<String>,
    }

    impl TestColumnInfo {
        fn new(name: &str, offset: i64, code: FieldTypeCode) -> Self {
            Self {
                name: CiString::new(name),
                id: offset + 1,
                offset,
                field_type: FieldType::new(code),
                hidden: false,
                virtual_generated: None,
            }
        }

        fn generated(mut self, expr: &str) -> Self {
            self.virtual_generated = Some(expr.to_owned());
            self
        }
    }

    impl ColumnInfoSource for TestColumnInfo {
        fn column_name(&self) -> &CiString {
            &self.name
        }
        fn column_id(&self) -> i64 {
            self.id
        }
        fn column_offset(&self) -> i64 {
            self.offset
        }
        fn column_field_type(&self) -> &FieldType {
            &self.field_type
        }
        fn column_hidden(&self) -> bool {
            self.hidden
        }
        fn virtual_generated_expr(&self) -> Option<&str> {
            self.virtual_generated.as_deref()
        }
    }

    /// Go `TestBuildExpression`'s table: `id string`, `a bigint`, `b bigint`.
    fn test_table() -> Vec<TestColumnInfo> {
        vec![
            TestColumnInfo::new("id", 0, FieldTypeCode::String),
            TestColumnInfo::new("a", 1, FieldTypeCode::LongLong),
            TestColumnInfo::new("b", 2, FieldTypeCode::LongLong),
        ]
    }

    fn eval_row(expr: &Expression, types: &[FieldType], values: &[Datum]) -> Datum {
        let mut chunk = Chunk::new_chunk_with_capacity(types, 1);
        for (index, value) in values.iter().enumerate() {
            chunk.append_datum(index, value);
        }
        expr.eval(&NoColumns, chunk.get_row(0)).expect("eval")
    }

    fn row_types() -> Vec<FieldType> {
        vec![
            FieldType::new(FieldTypeCode::String),
            FieldType::new(FieldTypeCode::LongLong),
            FieldType::new(FieldTypeCode::LongLong),
        ]
    }

    /// Source: `pkg/planner/core/expression_test.go::TestBuildExpression`, the
    /// `WithTableInfo` / `ParseSimpleExpr` leg. Go builds `(1+a)*(3+b)` twice
    /// -- once from an AST node, once from the string -- asserts the two are
    /// `Equal`, and evaluates both on `("", 1, 2)` and `("", 3, 4)`.
    #[test]
    fn build_expression_with_table_info() {
        let table = test_table();
        let name = CiString::new("t");

        let ids = SimplePlanColumnIdAllocator::new(0);
        let options = BuildOptions::new()
            .with_table_info(&NoResolver, &ids, "", &name, &table)
            .expect("options");
        let node = parse_select_field_expr("(1+a)*(3+b)").expect("parses");
        let expr = build_simple_expr(&NoResolver, &node, &options).expect("builds");

        let ids2 = SimplePlanColumnIdAllocator::new(0);
        let options2 = BuildOptions::new()
            .with_table_info(&NoResolver, &ids2, "", &name, &table)
            .expect("options");
        let expr2 = parse_simple_expr(&NoResolver, "(1+a)*(3+b)", &options2).expect("builds");
        // Go asserts `expr.Equal(evalCtx, expr2)`. `Expression::equal` in this
        // crate is still the Go-`Column`-only spelling (a `ScalarFunction`
        // always answers false), so structural identity is pinned through the
        // hash code, which IS defined over function name plus argument codes.
        let (Expression::ScalarFunction(left), Expression::ScalarFunction(right)) =
            (expr.clone(), expr2.clone())
        else {
            panic!("`(1+a)*(3+b)` builds a scalar function")
        };
        assert_eq!(left.hash_code(), right.hash_code());

        let types = row_types();
        for (a, b, want) in [(1_i64, 2_i64, 10_i64), (3, 4, 28)] {
            let values = [Datum::Bytes(Vec::new()), Datum::Int(a), Datum::Int(b)];
            assert_eq!(eval_row(&expr, &types, &values), Datum::Int(want));
            assert_eq!(eval_row(&expr2, &types, &values), Datum::Int(want));
        }
    }

    /// Source: `TestBuildExpression`, the `WithInputSchemaAndNames` leg.
    #[test]
    fn build_expression_with_input_schema_and_names() {
        let table = test_table();
        let ids = SimplePlanColumnIdAllocator::new(0);
        let (columns, names) = column_infos_2_columns_and_names(
            &NoResolver,
            &ids,
            &IdentifierMetadata::default(),
            &CiString::new("t"),
            &table,
            None,
        )
        .expect("converts");

        let options = BuildOptions::new().with_input_schema_and_names(Schema::new(columns), names);
        let expr = parse_simple_expr(&NoResolver, "(1+a)*(3+b)", &options).expect("builds");
        let values = [Datum::Bytes(Vec::new()), Datum::Int(1), Datum::Int(2)];
        assert_eq!(eval_row(&expr, &row_types(), &values), Datum::Int(10));
    }

    /// Source: `TestBuildExpression`'s "build expression without enough
    /// columns" leg.
    ///
    /// Go reports `[planner:1054]Unknown column 'a' in 'expression'`. The
    /// rewriter carries both the unresolved name and Go's `expression` clause.
    #[test]
    fn build_expression_without_enough_columns() {
        let options = BuildOptions::new();
        assert_eq!(
            parse_simple_expr(&NoResolver, "1+a", &options).unwrap_err(),
            SimpleExprError::Build(EvalError::UnknownColumnInClause(
                "a".to_owned(),
                "expression"
            ))
        );

        let table = test_table();
        let ids = SimplePlanColumnIdAllocator::new(0);
        let options = BuildOptions::new()
            .with_table_info(&NoResolver, &ids, "", &CiString::new("t"), &table)
            .expect("options");
        assert_eq!(
            parse_simple_expr(&NoResolver, "(1+a)*(3+b+c)", &options).unwrap_err(),
            SimpleExprError::Build(EvalError::UnknownColumnInClause(
                "c".to_owned(),
                "expression"
            ))
        );
    }

    /// Source: `TestBuildExpression`'s `WithCastExprTo` leg: `1+2+3` is
    /// `bigint` on its own and `varchar` (evaluating to the string `6`) once
    /// the option is applied.
    #[test]
    fn build_expression_with_cast_expr_to() {
        let options = BuildOptions::new();
        let expr = parse_simple_expr(&NoResolver, "1+2+3", &options).expect("builds");
        assert_eq!(
            expr.static_type().expect("typed").code(),
            FieldTypeCode::LongLong
        );

        let mut target = FieldType::new(FieldTypeCode::Varchar);
        target.set_charset_name("utf8mb4");
        target.set_collation_name("utf8mb4_bin");
        let options = BuildOptions::new().with_cast_expr_to(target);
        let expr = parse_simple_expr(&NoResolver, "1+2+3", &options).expect("builds");
        assert_eq!(
            expr.static_type().expect("typed").code(),
            FieldTypeCode::Varchar
        );
        let chunk = Chunk::new_empty_chunk(&[]);
        assert_eq!(
            expr.eval(&NoColumns, chunk.get_row(0)).expect("eval"),
            Datum::new_string_datum(*b"6")
        );
    }

    #[test]
    fn cast_target_not_null_follows_source_nullability_without_mutating_target() {
        let nullable_source = TestColumnInfo::new("a", 0, FieldTypeCode::LongLong);
        let mut nonnull_source = TestColumnInfo::new("b", 1, FieldTypeCode::LongLong);
        nonnull_source
            .field_type
            .add_flags(FieldTypeFlags::NOT_NULL);
        let table = vec![nullable_source, nonnull_source];
        let ids = SimplePlanColumnIdAllocator::new(0);
        let mut target = FieldType::new(FieldTypeCode::LongLong);
        target.add_flags(FieldTypeFlags::NOT_NULL);

        let nullable_options = BuildOptions::new()
            .with_table_info(&NoResolver, &ids, "", &CiString::new("t"), &table)
            .expect("table options")
            .with_cast_expr_to(target.clone());
        let nullable =
            parse_simple_expr(&NoResolver, "a", &nullable_options).expect("nullable cast builds");
        let Expression::ScalarFunction(nullable_cast) = nullable else {
            panic!("nullable source should build a cast function")
        };
        let nullable_type = nullable_cast.ret_type.as_deref().expect("cast type");
        assert_eq!(nullable_type.code(), FieldTypeCode::LongLong);
        assert!(!nullable_type.has_flag(FieldTypeFlags::NOT_NULL));

        let nonnull_options = BuildOptions::new()
            .with_table_info(&NoResolver, &ids, "", &CiString::new("t"), &table)
            .expect("table options")
            .with_cast_expr_to(target.clone());
        let nonnull =
            parse_simple_expr(&NoResolver, "b", &nonnull_options).expect("non-null cast builds");
        let Expression::ScalarFunction(nonnull_cast) = nonnull else {
            panic!("non-null source should build a cast function")
        };
        let nonnull_type = nonnull_cast.ret_type.as_deref().expect("cast type");
        assert!(nonnull_type.has_flag(FieldTypeFlags::NOT_NULL));
        assert!(target.has_flag(FieldTypeFlags::NOT_NULL));
    }

    /// Go `adjustRetFtForCastString` (`builtin_cast.go`): an
    /// unspecified-width `CAST(... AS CHAR)` target takes the width of the
    /// value the cast produces, per the argument's family; a JSON source
    /// also widens the code to LongBlob.
    #[test]
    fn cast_as_char_estimates_unspecified_widths_like_go() {
        let cases: Vec<(&str, FieldType, i64, FieldTypeCode)> = vec![
            (
                "a_int",
                {
                    let mut ft = FieldType::new(FieldTypeCode::LongLong);
                    ft.add_flags(FieldTypeFlags::NOT_NULL);
                    ft
                },
                20,
                FieldTypeCode::VarString,
            ),
            (
                "a_uint24",
                {
                    let mut ft = FieldType::new(FieldTypeCode::Int24);
                    ft.add_flags(FieldTypeFlags::NOT_NULL | FieldTypeFlags::UNSIGNED);
                    ft
                },
                8,
                FieldTypeCode::VarString,
            ),
            (
                "a_short",
                {
                    let mut ft = FieldType::new(FieldTypeCode::Short);
                    ft.add_flags(FieldTypeFlags::NOT_NULL);
                    ft
                },
                6,
                FieldTypeCode::VarString,
            ),
            (
                "a_year",
                {
                    let mut ft = FieldType::new(FieldTypeCode::Year);
                    ft.add_flags(FieldTypeFlags::NOT_NULL);
                    ft
                },
                4,
                FieldTypeCode::VarString,
            ),
            (
                "a_double",
                {
                    let mut ft = FieldType::new(FieldTypeCode::Double);
                    ft.add_flags(FieldTypeFlags::NOT_NULL);
                    ft
                },
                370,
                FieldTypeCode::VarString,
            ),
            (
                "a_float",
                {
                    let mut ft = FieldType::new(FieldTypeCode::Float);
                    ft.add_flags(FieldTypeFlags::NOT_NULL);
                    ft
                },
                87,
                FieldTypeCode::VarString,
            ),
            (
                "a_decimal",
                {
                    let mut ft = FieldType::new(FieldTypeCode::NewDecimal);
                    ft.set_flen(10);
                    ft.set_decimal(2);
                    ft.add_flags(FieldTypeFlags::NOT_NULL);
                    ft
                },
                12,
                FieldTypeCode::VarString,
            ),
            (
                "a_datetime",
                {
                    let mut ft = FieldType::new(FieldTypeCode::Datetime);
                    ft.set_decimal(3);
                    ft.add_flags(FieldTypeFlags::NOT_NULL);
                    ft
                },
                23,
                FieldTypeCode::VarString,
            ),
            (
                "a_date",
                {
                    let mut ft = FieldType::new(FieldTypeCode::Date);
                    ft.add_flags(FieldTypeFlags::NOT_NULL);
                    ft
                },
                10,
                FieldTypeCode::VarString,
            ),
            (
                "a_duration",
                {
                    let mut ft = FieldType::new(FieldTypeCode::Duration);
                    ft.set_decimal(2);
                    ft.add_flags(FieldTypeFlags::NOT_NULL);
                    ft
                },
                13,
                FieldTypeCode::VarString,
            ),
            (
                "a_json",
                {
                    let mut ft = FieldType::new(FieldTypeCode::Json);
                    ft.add_flags(FieldTypeFlags::NOT_NULL);
                    ft
                },
                4_294_967_295,
                FieldTypeCode::LongBlob,
            ),
            (
                "a_varchar",
                {
                    let mut ft = FieldType::new(FieldTypeCode::VarString);
                    ft.set_flen(7);
                    ft.add_flags(FieldTypeFlags::NOT_NULL);
                    ft
                },
                7,
                FieldTypeCode::VarString,
            ),
            (
                "a_tinyblob",
                {
                    let mut ft = FieldType::new(FieldTypeCode::TinyBlob);
                    ft.add_flags(FieldTypeFlags::NOT_NULL);
                    ft
                },
                255,
                FieldTypeCode::VarString,
            ),
            (
                "a_blob",
                {
                    let mut ft = FieldType::new(FieldTypeCode::Blob);
                    ft.add_flags(FieldTypeFlags::NOT_NULL);
                    ft
                },
                262_140,
                FieldTypeCode::VarString,
            ),
        ];

        for (name, field_type, want_flen, want_code) in cases {
            let table = vec![TestColumnInfo {
                name: CiString::new(name),
                id: 1,
                offset: 0,
                field_type,
                hidden: false,
                virtual_generated: None,
            }];
            let ids = SimplePlanColumnIdAllocator::new(0);
            // `CAST(x AS CHAR)` with no length: TypeVarString, unspecified
            // flen — exactly what Go's CastType rule builds.
            let char_target = FieldType::new(FieldTypeCode::VarString);
            let options = BuildOptions::new()
                .with_table_info(&NoResolver, &ids, "", &CiString::new("t"), &table)
                .expect("table options")
                .with_cast_expr_to(char_target);
            let built = parse_simple_expr(&NoResolver, name, &options)
                .unwrap_or_else(|error| panic!("{name}: {error:?}"));
            let Expression::ScalarFunction(cast) = built else {
                panic!("{name}: expected a cast function")
            };
            let ret_type = cast.ret_type.as_deref().expect("cast type");
            assert_eq!(ret_type.flen(), want_flen, "{name}");
            assert_eq!(ret_type.code(), want_code, "{name}");
        }
    }

    /// Go `TryPushCastIntoControlFunctionForHybridType` over
    /// `e enum('x','y','z')`, as a real TiDB plans and answers it for the
    /// row `'y'`:
    ///
    /// - `CAST(IF(a, e, 'a') AS DOUBLE)` is
    ///   `cast(if(a, cast(e, double BINARY), 0), double BINARY)` and answers
    ///   the ordinal, 2.
    /// - `CAST(IF(a, e, 'a') AS SIGNED)` is
    ///   `cast(if(a, cast(e, var_string(20)), 0), bigint(22) BINARY)` and
    ///   answers 0: `WrapWithCastAsInt` only flags the ENUM as an integer,
    ///   and the rebuilt IF, still a string, casts that branch to a string.
    #[test]
    fn cast_over_if_pushes_into_hybrid_branches_like_go() {
        let enum_field = {
            let mut ft = FieldType::new(FieldTypeCode::Enum);
            ft.set_collation_name("utf8mb4_bin");
            ft
        };
        let table = vec![TestColumnInfo {
            name: CiString::new("e"),
            id: 1,
            offset: 0,
            field_type: enum_field.clone(),
            hidden: false,
            virtual_generated: None,
        }];
        let rows = [
            (
                FieldTypeCode::LongLong,
                "cast",
                "cast",
                FieldTypeCode::VarString,
                20,
                crate::Datum::Int(0),
            ),
            (
                FieldTypeCode::Double,
                "cast",
                "cast",
                FieldTypeCode::Double,
                23,
                crate::Datum::Real(2.0),
            ),
        ];
        for (target, outer_name, branch_name, branch_code, branch_flen, want) in rows {
            let ids = SimplePlanColumnIdAllocator::new(0);
            let options = BuildOptions::new()
                .with_table_info(&NoResolver, &ids, "", &CiString::new("t"), &table)
                .expect("table options")
                .with_cast_expr_to({
                    let mut target = FieldType::new(target);
                    target.add_flags(FieldTypeFlags::NOT_NULL);
                    target
                });
            let built = parse_simple_expr(&NoResolver, "if(1, e, 'a')", &options).expect("builds");

            let Expression::ScalarFunction(outer) = &built else {
                panic!("expected a cast function")
            };
            assert_eq!(outer.func_name.lowercase(), outer_name);
            let Expression::ScalarFunction(inner_if) = &outer.args[0] else {
                panic!("expected the IF inside the cast")
            };
            assert_eq!(inner_if.func_name.lowercase(), "if");
            let Expression::ScalarFunction(branch) = &inner_if.args[1] else {
                panic!("expected a cast branch, got {:?}", inner_if.args[1])
            };
            assert_eq!(branch.func_name.lowercase(), branch_name);
            let branch_type = branch.ret_type.as_deref().expect("cast type");
            assert_eq!(branch_type.code(), branch_code);
            assert_eq!(branch_type.flen(), branch_flen);

            // The chunk row carries the enum cell: the built column node
            // reads it from the row by offset.
            let mut chunk =
                tidb_chunk::chunk::Chunk::new(std::slice::from_ref(&enum_field), 1, 1);
            chunk.append_datum(
                0,
                &crate::Datum::Enum(
                    tidb_datatype::MysqlEnum::new("y", 2),
                    tidb_charset::Collation::Utf8Mb4Bin,
                ),
            );
            let value = built
                .eval(&NoColumns, chunk.get_row(0))
                .expect("the pushed shape evaluates");
            assert_eq!(value, want, "{target:?}");
        }
    }

    /// Go `builtinRowCountSig`/`builtinLastInsertIDSig`/
    /// `builtinLastInsertIDWithIDSig` (builtin_info.go:913/482/508):
    /// ROW_COUNT() answers the preceding statement's affected-row count and
    /// LAST_INSERT_ID() the previous statement's generated id, each 0 when
    /// none was published (Go reads `StmtCtx.PrevAffectedRows` /
    /// `PrevLastInsertID`, plain integers); LAST_INSERT_ID(expr) records the
    /// integer through `SessionVars.SetLastInsertID` and returns it.
    #[test]
    fn info_functions_read_and_record_session_counts() {
        use tidb_exprctx::context::Columns;
        use crate::expression::Constant;

        struct CountingContext(crate::test_identity::TestSession);
        impl Columns for CountingContext {
            fn get(&self, _path: &[tidb_ast::Name]) -> Option<crate::Datum> {
                None
            }
            fn get_optional_prop_provider(
                &self,
                key: tidb_exprctx::OptionalEvalPropKey,
            ) -> Option<std::sync::Arc<dyn tidb_exprctx::DynOptionalEvalPropProvider>> {
                self.0.props().get(key)
            }
        }
        let session = |prev_affected_rows, prev_last_insert_id| {
            CountingContext(crate::test_identity::TestSession {
                prev_affected_rows,
                prev_last_insert_id,
                ..Default::default()
            })
        };

        let row_count_type = FieldType::new(FieldTypeCode::LongLong);
        let empty_args: Vec<Expression> = Vec::new();
        let chunk = tidb_chunk::chunk::Chunk::new(&[], 1, 1);
        let row = chunk.get_row(0);

        // ROW_COUNT().
        let node = crate::new_function::new_function_base(
            &crate::NoColumns,
            "row_count",
            row_count_type.clone(),
            empty_args.clone(),
        ).unwrap();
        assert_eq!(node.eval(&session(7, 0), row).unwrap(), crate::Datum::Int(7));
        assert_eq!(node.eval(&session(0, 0), row).unwrap(), crate::Datum::Int(0));

        // LAST_INSERT_ID().
        let last_insert_id_type = FieldType::new(FieldTypeCode::LongLong);
        let node = crate::new_function::new_function_base(
            &crate::NoColumns,
            "last_insert_id",
            last_insert_id_type.clone(),
            empty_args,
        ).unwrap();
        assert_eq!(node.eval(&session(0, 5), row).unwrap(), crate::Datum::UInt(5));
        assert_eq!(node.eval(&session(0, 0), row).unwrap(), crate::Datum::UInt(0));

        // LAST_INSERT_ID(expr): records the integer for the next statement
        // boundary and returns it.
        let argument = Expression::Constant(Constant::new(
            crate::Datum::Int(42),
            FieldType::new(FieldTypeCode::LongLong),
        ));
        let node = crate::new_function::new_function_base(
            &crate::NoColumns,
            "last_insert_id",
            last_insert_id_type,
            vec![argument],
        ).unwrap();
        let context = session(0, 0);
        let value = node.eval(&context, row).unwrap();
        assert_eq!(value, crate::Datum::UInt(42));
        assert_eq!(context.0.last_insert_id_calls.lock().unwrap().as_slice(), &[42]);
    }

    /// Go `builtinFormatBytesSig`/`builtinFormatNanoTimeSig`
    /// (builtin_info.go:1743/1785) with `GetFormatBytes`
    /// (`pkg/expression/util.go:1804`) and `GetFormatNanoTime`
    /// (`:1843`): IEC byte units and the ns/d time ladder, 2-decimal
    /// rendering above the first unit, scientific form at 100000+.
    #[test]
    fn format_bytes_and_nano_time_follow_the_go_unit_tables() {
        // Go `pkg/expression/builtin_info_test.go` TestFormatBytes /
        // TestFormatNanoTime vectors, byte-for-byte.
        let cases: &[(&str, crate::Datum, &str)] = &[
            ("format_bytes", crate::Datum::Int(0), "0 bytes"),
            ("format_bytes", crate::Datum::Int(2048), "2.00 KiB"),
            ("format_bytes", crate::Datum::Int(75295729), "71.81 MiB"),
            ("format_bytes", crate::Datum::Int(5287242702), "4.92 GiB"),
            ("format_bytes", crate::Datum::Int(5039757204245), "4.58 TiB"),
            (
                "format_bytes",
                crate::Datum::Int(890250274520475525),
                "790.70 PiB",
            ),
            (
                "format_bytes",
                crate::Datum::Real(18446644073709551615.0),
                "16.00 EiB",
            ),
            (
                "format_bytes",
                crate::Datum::Real(-18446644073709551615.0),
                "-16.00 EiB",
            ),
            (
                "format_bytes",
                crate::Datum::Real(287952852482075252752429875.0),
                "2.50e+08 EiB",
            ),
            ("format_nano_time", crate::Datum::Int(0), "0 ns"),
            ("format_nano_time", crate::Datum::Int(2000), "2.00 us"),
            (
                "format_nano_time",
                crate::Datum::Int(898787877),
                "898.79 ms",
            ),
            ("format_nano_time", crate::Datum::Int(9999999991), "10.00 s"),
            (
                "format_nano_time",
                crate::Datum::Int(898787877424),
                "14.98 min",
            ),
            (
                "format_nano_time",
                crate::Datum::Int(5827527520021),
                "1.62 h",
            ),
            (
                "format_nano_time",
                crate::Datum::Int(42566623663736353),
                "492.67 d",
            ),
            (
                "format_nano_time",
                crate::Datum::Real(4827524825702572425242552.0),
                "5.59e+10 d",
            ),
            (
                "format_nano_time",
                crate::Datum::Int(-9999999991),
                "-10.00 s",
            ),
        ];
        let text_type = FieldType::new(FieldTypeCode::VarString);
        for (name, argument, expected) in cases {
            let node = crate::new_function::new_function_base(
                &crate::NoColumns,
                *name,
                text_type.clone(),
                vec![Expression::Constant(Constant::new(
                    argument.clone(),
                    FieldType::new(match argument {
                        crate::Datum::Real(_) => FieldTypeCode::Double,
                        _ => FieldTypeCode::LongLong,
                    }),
                ))],
            ).unwrap();
            let chunk = tidb_chunk::chunk::Chunk::new(&[], 1, 1);
            let row = chunk.get_row(0);
            let value = node
                .eval(&tidb_exprctx::context::NoColumns, row)
                .unwrap_or_else(|error| panic!("{name}({argument:?}): {error:?}"));
            let text = value.sql_string().expect("string result");
            assert_eq!(text, *expected, "{name}({argument:?})");
        }

        // NULL propagates.
        let node = crate::new_function::new_function_base(
            &crate::NoColumns,
            "format_bytes",
            text_type,
            vec![Expression::Constant(Constant::new(
                crate::Datum::Null,
                FieldType::new(FieldTypeCode::LongLong),
            ))],
        ).unwrap();
        let chunk = tidb_chunk::chunk::Chunk::new(&[], 1, 1);
        let row = chunk.get_row(0);
        assert!(node
            .eval(&tidb_exprctx::context::NoColumns, row)
            .unwrap()
            .is_null());
    }

    /// Go `ParseSimpleExpr`'s empty-string guard.
    #[test]
    fn parse_simple_expr_rejects_an_empty_string() {
        assert_eq!(
            parse_simple_expr(&NoResolver, "", &BuildOptions::new()).unwrap_err(),
            SimpleExprError::EmptyExpressionString
        );
        assert_eq!(
            SimpleExprError::EmptyExpressionString.to_string(),
            "expression should not be an empty string"
        );
    }

    /// Go `buildSimpleExpr`'s two option-consistency checks, with their exact
    /// messages.
    #[test]
    fn build_simple_expr_validates_schema_and_names() {
        let node = parse_select_field_expr("1").expect("parses");

        let mut options = BuildOptions::new();
        options.input_names = vec![FieldName::default()];
        assert_eq!(
            build_simple_expr(&NoResolver, &node, &options).unwrap_err(),
            SimpleExprError::NamesWithoutSchema
        );
        assert_eq!(
            SimpleExprError::NamesWithoutSchema.to_string(),
            "InputSchema and InputNames should be specified at the same time"
        );

        let options = BuildOptions::new().with_input_schema_and_names(
            Schema::new(vec![Column::new(
                1,
                FieldType::new(FieldTypeCode::LongLong),
            )]),
            Vec::new(),
        );
        assert_eq!(
            build_simple_expr(&NoResolver, &node, &options).unwrap_err(),
            SimpleExprError::SchemaNamesLengthMismatch
        );
        assert_eq!(
            SimpleExprError::SchemaNamesLengthMismatch.to_string(),
            "InputSchema and InputNames should be the same length"
        );
    }

    fn int_column(unique_id: i64) -> Expression {
        let mut column = Column::new(unique_id, FieldType::new(FieldTypeCode::LongLong));
        column.index = unique_id;
        Expression::Column(column)
    }

    fn eq(left: Expression, right: Expression) -> Expression {
        crate::new_function::new_function_base(
            &crate::NoColumns,
            "eq",
            FieldType::new(FieldTypeCode::LongLong),
            vec![left, right],
        ).unwrap()
    }

    /// Source: `pkg/expression/util_test.go::BenchmarkExtractColumns`'s
    /// fixture -- five conditions over columns 0..3 plus a constant -- run
    /// through `ComposeCNFCondition` and then `ExtractColumns`, which is
    /// exactly what the benchmark pins.
    #[test]
    fn compose_cnf_condition_and_extract_columns() {
        let long_long = || FieldType::new(FieldTypeCode::LongLong);
        let one = Expression::Constant(crate::constant::Constant::new(Datum::Int(1), long_long()));
        let conditions = vec![
            eq(int_column(0), int_column(1)),
            eq(int_column(1), int_column(2)),
            eq(int_column(2), int_column(3)),
            eq(int_column(3), one.clone()),
            crate::new_function::new_function_base(
                &crate::NoColumns,
                "or",
                long_long(),
                vec![one, int_column(0)],
            ).unwrap(),
        ];
        let expr = compose_cnf_condition(conditions).expect("five conditions compose");

        let columns = extract_columns(&expr);
        assert_eq!(
            columns.iter().map(|c| c.unique_id).collect::<Vec<_>>(),
            vec![0, 1, 2, 3]
        );

        // `ExtractColumnsFromExpressions` over the same leaves, with Go's
        // optional filter applied during the walk.
        let odd = |column: &Column| column.unique_id % 2 == 1;
        let filtered = extract_columns_from_expressions(std::slice::from_ref(&expr), Some(&odd));
        assert_eq!(
            filtered.iter().map(|c| c.unique_id).collect::<Vec<_>>(),
            vec![1, 3]
        );
        assert!(extract_columns_from_expressions(&[], None).is_empty());
    }

    /// `composeConditionWithBinaryOp` builds a BALANCED tree, not a right
    /// spine: four items become `and(and(1,2), and(3,4))`.
    #[test]
    fn compose_condition_is_balanced() {
        let items: Vec<Expression> = (0..4).map(int_column).collect();
        let expr = compose_cnf_condition(items).expect("composes");
        let Expression::ScalarFunction(root) = &expr else {
            panic!("expected a scalar function")
        };
        assert_eq!(root.func_name.lowercase(), "and");
        for (side, ids) in root.args.iter().zip([[0_i64, 1], [2, 3]]) {
            let Expression::ScalarFunction(branch) = side else {
                panic!("expected a balanced inner AND")
            };
            assert_eq!(branch.func_name.lowercase(), "and");
            assert_eq!(
                branch
                    .args
                    .iter()
                    .map(|arg| arg.as_column().expect("column").unique_id)
                    .collect::<Vec<_>>(),
                ids.to_vec()
            );
        }

        // Go returns nil for none and the item itself for one.
        assert!(compose_cnf_condition(Vec::new()).is_none());
        assert!(compose_dnf_condition(Vec::new()).is_none());
        let single = compose_dnf_condition(vec![int_column(7)]).expect("one item");
        assert_eq!(single.as_column().expect("column").unique_id, 7);

        let pair = compose_dnf_condition(vec![int_column(0), int_column(1)]).expect("composes");
        let Expression::ScalarFunction(root) = &pair else {
            panic!("expected a scalar function")
        };
        assert_eq!(root.func_name.lowercase(), "or");
    }

    /// Go `ExtractColumns` keys a map by `UniqueID` (a later column
    /// overwrites an earlier one) and sorts by it: one column per ID, the
    /// last found, in ID order.
    #[test]
    fn extract_columns_keeps_the_last_of_each_unique_id_in_id_order() {
        let with_index = |unique_id: i64, index: i64| {
            let mut column = Column::new(unique_id, FieldType::new(FieldTypeCode::LongLong));
            column.index = index;
            Expression::Column(column)
        };
        let expr = eq(
            eq(with_index(7, 1), with_index(3, 2)),
            eq(with_index(7, 3), with_index(5, 4)),
        );
        let found = extract_columns(&expr)
            .iter()
            .map(|column| (column.unique_id, column.index))
            .collect::<Vec<_>>();
        assert_eq!(found, [(3, 2), (5, 4), (7, 3)]);
        let batch = extract_columns_from_expressions(&[with_index(5, 9), expr], None)
            .iter()
            .map(|column| (column.unique_id, column.index))
            .collect::<Vec<_>>();
        assert_eq!(batch, [(3, 2), (5, 4), (7, 3)]);
    }

    /// Go `ExtractCorColumns` appends without deduplicating, so a correlated
    /// column named twice appears twice.
    #[test]
    fn extract_cor_columns_keeps_duplicates() {
        let correlated = CorrelatedColumn {
            column: Column::new(9, FieldType::new(FieldTypeCode::LongLong)),
            data: Default::default(),
        };
        let expr = eq(
            Expression::CorrelatedColumn(correlated.clone()),
            Expression::CorrelatedColumn(correlated),
        );
        let found = extract_cor_columns(&expr);
        assert_eq!(found.len(), 2);
        assert!(found.iter().all(|c| c.column.unique_id == 9));
        assert!(extract_columns(&expr).is_empty());
    }

    fn field(db: &str, table: &str, column: &str) -> FieldName {
        FieldName::new(FieldNameMetadata {
            original_table: IdentifierMetadata::new(table),
            original_column: IdentifierMetadata::new(column),
            database: IdentifierMetadata::new(db),
            table: IdentifierMetadata::new(table),
            column: IdentifierMetadata::new(column),
        })
    }

    /// [`qualified_name_of`] turns a rewriter path into the `ast.ColumnName`
    /// the already-ported [`crate::find_field_name`] expects, and
    /// [`SchemaNameResolver`] hands back the SCHEMA column itself so its
    /// `ID`/`OrigName` survive the binding.
    ///
    /// (`FindFieldName`'s own source cases live in
    /// `tests/field_name_resolution_source.rs`; they are not re-asserted here.)
    #[test]
    fn schema_name_resolver_binds_qualified_paths() {
        let names = vec![field("test", "t1", "a"), field("test", "t2", "a")];
        let mut schema = Schema::new(vec![
            Column::new(11, FieldType::new(FieldTypeCode::LongLong)),
            Column::new(12, FieldType::new(FieldTypeCode::LongLong)),
        ]);
        schema.columns[0].id = 101;
        schema.columns[0].orig_name = "test.t1.a".into();
        schema.columns[1].index = 5;
        let resolver = SchemaNameResolver::new(&NoResolver, &schema, &names);
        let path = |parts: &[&str]| -> tidb_ast::NamePath {
            parts.iter().map(|part| (*part).to_owned()).collect()
        };

        let bound = resolver
            .resolve_column(&path(&["test", "t1", "a"]))
            .expect("qualified path resolves");
        assert_eq!(bound.unique_id, 11);
        assert_eq!(bound.id, 101);
        assert_eq!(bound.orig_name, "test.t1.a");

        // The schema column's own `Index` is what Go's `toColumn` returns,
        // not the name-slice position.
        let bound = resolver
            .resolve_column(&path(&["t2", "a"]))
            .expect("table-qualified path resolves");
        assert_eq!(bound.unique_id, 12);
        assert_eq!(bound.index, 5);
        assert_eq!(resolver.resolve(&path(&["t2", "a"])).expect("triple").2, 12);

        assert!(resolver.resolve_column(&path(&["b"])).is_none());
        // Ambiguous (`a` matches both visible fields) reports as unresolved
        // through the resolver, whose Go 1052 spelling is
        // `NonUniqueFieldName`; the error itself is asserted at the
        // `find_field_name` level.
        assert!(resolver.resolve_column(&path(&["a"])).is_none());
        assert!(find_field_name(&names, &qualified_name_of(&path(&["a"]))).is_err());
    }

    /// `ColumnInfos2ColumnsAndNamesWithCollate`: ids come from the allocator,
    /// `OrigName` is the field name's `String()`, `Index` starts as the
    /// table offset, and a virtual generated column gets a resolved
    /// expression.
    #[test]
    fn column_infos_to_columns_and_names_builds_virtual_expressions() {
        let table = vec![
            TestColumnInfo::new("a", 0, FieldTypeCode::LongLong),
            TestColumnInfo::new("b", 1, FieldTypeCode::LongLong),
            TestColumnInfo::new("c", 2, FieldTypeCode::LongLong).generated("a + b"),
        ];
        let ids = SimplePlanColumnIdAllocator::new(0);
        let (columns, names) = column_infos_2_columns_and_names_with_collate(
            &NoResolver,
            &ids,
            &IdentifierMetadata::new("test"),
            &CiString::new("t"),
            &table,
            None,
            true,
        )
        .expect("converts");

        assert_eq!(
            columns.iter().map(|c| c.unique_id).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(
            columns.iter().map(|c| c.id).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(
            columns.iter().map(|c| c.index).collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
        assert_eq!(
            columns
                .iter()
                .map(|c| c.orig_name.as_str())
                .collect::<Vec<_>>(),
            vec!["test.t.a", "test.t.b", "test.t.c"]
        );
        assert_eq!(names[2].display_name(), "test.t.c");

        assert!(columns[0].virtual_expr.is_none());
        let generated = columns[2].virtual_expr.as_ref().expect("built");
        let referenced = extract_columns(generated);
        assert_eq!(
            referenced.iter().map(|c| c.unique_id).collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(
            referenced.iter().map(|c| c.index).collect::<Vec<_>>(),
            vec![0, 1]
        );

        let types = vec![
            FieldType::new(FieldTypeCode::LongLong),
            FieldType::new(FieldTypeCode::LongLong),
        ];
        assert_eq!(
            eval_row(generated, &types, &[Datum::Int(4), Datum::Int(5)]),
            Datum::Int(9)
        );
    }

    /// Regression: a column BENEATH a function keeps the schema column's
    /// identity, not just its `(index, type, unique id)`.
    ///
    /// The rewriter wraps its resolver in a fold-mode child scope before
    /// building a function's arguments; when that wrapper did not forward
    /// [`ColumnResolver::resolve_column`], every column argument came back
    /// with `ID`/`OrigName`/`VirtualExpr` cleared, which silently made a
    /// virtual generated column look like an ordinary one to
    /// `pkg/ddl/copr`'s `GetCondition`.
    #[test]
    fn a_column_under_a_function_keeps_its_identity() {
        let table = vec![
            TestColumnInfo::new("a", 0, FieldTypeCode::LongLong),
            TestColumnInfo::new("b", 1, FieldTypeCode::LongLong),
            TestColumnInfo::new("c", 2, FieldTypeCode::LongLong).generated("a + b"),
        ];
        let ids = SimplePlanColumnIdAllocator::new(0);
        let (columns, names) = column_infos_2_columns_and_names(
            &NoResolver,
            &ids,
            &IdentifierMetadata::new("test"),
            &CiString::new("t"),
            &table,
            None,
        )
        .expect("converts");

        let options = BuildOptions::new().with_input_schema_and_names(Schema::new(columns), names);
        let expr = parse_simple_expr(&NoResolver, "c > 1 and a > 0", &options).expect("builds");
        let referenced = extract_columns(&expr);
        assert_eq!(
            referenced.iter().map(|c| c.id).collect::<Vec<_>>(),
            vec![1, 3]
        );
        assert_eq!(
            referenced
                .iter()
                .map(|c| c.orig_name.as_str())
                .collect::<Vec<_>>(),
            vec!["test.t.a", "test.t.c"]
        );
        // `c` is generated, so its expression must survive the binding.
        assert!(referenced[0].virtual_expr.is_none());
        assert!(referenced[1].virtual_expr.is_some());
    }

    /// `resolve_indices_in_place` is what makes a SUBSET schema work: the
    /// column's `Index` is its table offset until the schema it will be
    /// evaluated against remaps it.
    #[test]
    fn resolve_indices_remaps_a_subset_schema() {
        let mut column = Column::new(42, FieldType::new(FieldTypeCode::LongLong));
        column.index = 7;
        let schema = Schema::new(vec![
            Column::new(41, FieldType::new(FieldTypeCode::LongLong)),
            column.clone(),
        ]);
        let mut expr = eq(Expression::Column(column), int_column(41));
        // `int_column(41)` shares the schema's first unique id.
        resolve_indices_in_place(&mut expr, &schema).expect("resolves");
        let Expression::ScalarFunction(function) = &expr else {
            panic!("expected a scalar function")
        };
        assert_eq!(function.args[0].as_column().expect("column").index, 1);
        assert_eq!(function.args[1].as_column().expect("column").index, 0);

        let mut missing = int_column(99);
        assert_eq!(
            resolve_indices_in_place(&mut missing, &schema),
            Err(SimpleExprError::ColumnNotInSchema(99))
        );
    }
}
