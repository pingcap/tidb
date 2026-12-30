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

use tidb_expr::column_resolver::ColumnResolver;
use tidb_expr::constant_fold::ConstantFoldMode;
use tidb_expr::expression::Expression;
use tidb_datatype::{FieldType, SessionTimeZone};

/// A child-scope resolver carrying Go's expression-rewriter fold counters.
pub(crate) struct FoldModeResolver<'a> {
    base: &'a dyn ColumnResolver,
    mode: ConstantFoldMode,
}

impl<'a> FoldModeResolver<'a> {
    pub(crate) fn new(base: &'a dyn ColumnResolver, requested: ConstantFoldMode) -> Self {
        let mode = match (base.fold_mode(), requested) {
            (ConstantFoldMode::Disabled, _) | (_, ConstantFoldMode::Disabled) => {
                ConstantFoldMode::Disabled
            }
            (ConstantFoldMode::Try, _) | (_, ConstantFoldMode::Try) => ConstantFoldMode::Try,
            _ => ConstantFoldMode::Normal,
        };
        Self { base: base.fold_mode_base().unwrap_or(base), mode }
    }

    pub(crate) fn for_function(base: &'a dyn ColumnResolver, name: &str) -> Self {
        let mode = match name {
            "benchmark" => ConstantFoldMode::Disabled,
            "if" | "ifnull" | "coalesce" | "interval" => ConstantFoldMode::Try,
            _ => ConstantFoldMode::Normal,
        };
        Self::new(base, mode)
    }
}

impl ColumnResolver for FoldModeResolver<'_> {
    fn has_plan_ctx(&self) -> bool {
        self.base.has_plan_ctx()
    }

    fn masking_sources(&self) -> Option<&tidb_expr::substitute_source::SubstituteSources> {
        self.base.masking_sources()
    }

    fn record_masking_state_write(&self, stored: &Expression, shape: &'static str) {
        self.base.record_masking_state_write(stored, shape);
    }

    fn match_against_plan_ctx(&self) -> Option<&dyn super::MatchAgainstPlanCtx> {
        self.base.match_against_plan_ctx()
    }

    fn user_vars(&self) -> Option<&tidb_variable::user_vars::UserVars> {
        self.base.user_vars()
    }

    fn builtin_function_usage_inc(&self, scalar_func_sig_name: &'static str) {
        self.base.builtin_function_usage_inc(scalar_func_sig_name);
    }

    fn roll_expand_grouping(
        &self,
        args: &[Expression],
    ) -> Result<super::RollExpandGrouping, tidb_exprctx::EvalError> {
        self.base.roll_expand_grouping(args)
    }

    fn get_param_value(&self, order: usize) -> Result<tidb_datatype::Datum, tidb_exprctx::EvalError> {
        self.base.get_param_value(order)
    }

    fn resolve(&self, path: &[tidb_ast::Name]) -> Option<(usize, FieldType, i64)> {
        self.base.resolve(path)
    }

    /// Forwarded, not inherited: the default rebuilds a `Column` from
    /// `resolve`'s three fields, which would drop the base resolver's `ID`,
    /// `OrigName`, `IsHidden` and `VirtualExpr` for every column that happens
    /// to sit under a function -- Go's `toColumn` hands back the schema column
    /// itself at every depth. Callers that read `VirtualExpr` off a built
    /// expression (`pkg/ddl/copr`'s `GetCondition`) depend on this.
    fn resolve_column(&self, path: &[tidb_ast::Name]) -> Option<tidb_expr::column::Column> {
        self.base.resolve_column(path)
    }

    fn resolve_expression(&self, path: &[tidb_ast::Name]) -> Result<Option<Expression>, tidb_exprctx::EvalError> {
        self.base.resolve_expression(path)
    }

    /// Forwarded: the clause an unknown-column error names belongs to the
    /// statement's rewriter, and this decorator wraps it for sub-expressions.
    fn clause_message(&self) -> &'static str {
        self.base.clause_message()
    }
    fn unknown_column_name(&self, path: &[tidb_ast::Name]) -> String {
        self.base.unknown_column_name(path)
    }

    fn orig_name(&self, path: &[tidb_ast::Name]) -> Option<tidb_ast::Name> {
        self.base.orig_name(path)
    }

    fn resolve_constant(&self, path: &[tidb_ast::Name]) -> Option<Expression> {
        self.base.resolve_constant(path)
    }

    fn has_resolved_constants(&self) -> bool {
        self.base.has_resolved_constants()
    }

    fn resolve_default(&self, path: &[tidb_ast::Name]) -> Option<Expression> {
        self.base.resolve_default(path)
    }

    fn resolve_default_in_query(
        &self,
        path: &[tidb_ast::Name],
    ) -> Option<Result<Expression, tidb_exprctx::EvalError>> {
        self.base.resolve_default_in_query(path)
    }

    fn resolve_values(
        &self,
        path: &[tidb_ast::Name],
    ) -> Result<Option<(usize, FieldType)>, tidb_exprctx::EvalError> {
        self.base.resolve_values(path)
    }

    fn time_zone(&self) -> SessionTimeZone {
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

    fn comparison_context(&self) -> Option<&dyn tidb_exprctx::context::Columns> {
        self.base.comparison_context()
    }

    fn div_precision_increment(&self) -> u32 {
        self.base.div_precision_increment()
    }

    fn current_database(&self) -> Option<String> {
        self.base.current_database()
    }

    fn fold_mode_base(&self) -> Option<&dyn ColumnResolver> {
        Some(self.base)
    }

    fn fold_mode(&self) -> ConstantFoldMode {
        self.mode
    }

    fn fold_constant(&self, expression: &mut Expression, mode: ConstantFoldMode) {
        self.base.fold_constant(expression, mode);
    }

    fn eval_constant(
        &self,
        expression: &Expression,
    ) -> Result<tidb_datatype::Datum, tidb_exprctx::EvalError> {
        self.base.eval_constant(expression)
    }
}
