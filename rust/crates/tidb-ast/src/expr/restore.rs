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

//! Expression restore and `Format`: the SQL text an [`Expr`] tree prints back
//! to, mirroring the `Restore`/`Format` methods Go hangs off its expression
//! nodes in `pkg/parser/ast/expressions.go`.

use crate::util::restore_list;
use super::cast::restore_typed_literal;
use super::*;
use crate::format::{RestoreParentOp, RestoreParentSide};
use tidb_mysql::to_lowercase as identifier_to_lower;

impl Expr {
    /// Formats this expression using Go AST's `ExprNode.Format` contract.
    ///
    /// This is intentionally separate from [`Self::restore`]: `Format`
    /// uses double-quoted strings, lowercase function names, and spaces
    /// around every binary operator. Go leaves several expression kinds
    /// unimplemented; the corresponding Rust variants panic as well.
    pub fn format(&self) -> String {
        let mut out = String::new();
        self.format_into(&mut out);
        out
    }

    pub(crate) fn format_into(&self, out: &mut String) {
        match self {
            Self::Column(path) => push_name_path(out, path),
            // Go `TableNameExpr.Format`: the lowercase names, quoted.
            Self::TableName(path) => {
                let lower: Vec<String> = path.iter().map(|part| identifier_to_lower(part.as_str())).collect();
                push_name_path(out, &lower);
            }
            Self::ParamMarker { .. } => panic!("Format is not implemented for parameter markers"),
            Self::Int(value) => out.push_str(&normalize_int(value)),
            Self::Decimal(value) => out.push_str(&normalize_decimal(value)),
            Self::Float(value) => out.push_str(&format_go_float(*value)),
            Self::Hex(value) => {
                out.push_str("x'");
                out.push_str(value);
                out.push('\'');
            }
            Self::Bit(value) => {
                out.push_str("b'");
                out.push_str(&value.restored_digits());
                out.push('\'');
            }
            Self::String(value) | Self::RawString(value) | Self::CharsetString { value, .. } => {
                format_double_quoted_string(value, out);
            }
            Self::CharsetBinary { value, .. } => value.format_into(out),
            Self::Null => out.push_str("NULL"),
            Self::Value(value) => out.push_str(&value.restored),
            Self::Bool(true) => out.push_str("TRUE"),
            Self::Bool(false) => out.push_str("FALSE"),
            Self::Default(None) => out.push_str("DEFAULT"),
            Self::Default(Some(_)) => panic!("Format is not implemented for DEFAULT(column)"),
            Self::UserVar(_) | Self::SysVar { .. } | Self::Assign { .. } => {
                panic!("Format is not implemented for variable expressions")
            }
            Self::Unary(op, expr) => {
                out.push_str(op.literal());
                expr.format_into(out);
            }
            Self::Binary(op, left, right) => {
                left.format_into(out);
                out.push(' ');
                out.push_str(op.literal());
                out.push(' ');
                right.format_into(out);
            }
            Self::Paren(expr) => {
                out.push('(');
                expr.format_into(out);
                out.push(')');
            }
            Self::Row(_) => panic!("Format is not implemented for row expressions"),
            Self::Func { name, args, .. } => {
                out.push_str(&identifier_to_lower(name));
                out.push('(');
                format_expr_list(args, out, ", ");
                out.push(')');
            }
            Self::GenericFuncCall { name, args, .. } => {
                out.push_str(&identifier_to_lower(name));
                out.push('(');
                format_expr_list(args, out, ", ");
                out.push(')');
            }
            Self::Aggregate { .. } | Self::GroupConcat { .. } | Self::Window { .. } => {
                panic!("Format is not implemented for aggregate or window expressions")
            }
            Self::Interval { value, unit } => {
                out.push_str("INTERVAL ");
                value.format_into(out);
                out.push(' ');
                out.push_str(unit.as_str());
            }
            Self::Extract { unit, value, .. } => {
                out.push_str("extract(");
                out.push_str(unit.as_str());
                out.push_str(" FROM ");
                value.format_into(out);
                out.push(')');
            }
            Self::Position { substr, str, .. } => {
                out.push_str("position(");
                substr.format_into(out);
                out.push_str(", ");
                str.format_into(out);
                out.push(')');
            }
            Self::WeightString { expr, as_type, .. } => format_weight_string(expr, *as_type, out),
            Self::Trim { expr, remstr, direction, .. } => format_trim(expr, remstr.as_deref(), *direction, out),
            Self::TimestampAdd {
                unit,
                interval,
                expr,
                ..
            } => {
                out.push_str("timestampadd(");
                out.push_str(unit.as_str());
                out.push_str(", ");
                interval.format_into(out);
                out.push_str(", ");
                expr.format_into(out);
                out.push(')');
            }
            Self::TimestampDiff { unit, expr1, expr2, .. } => {
                out.push_str("timestampdiff(");
                out.push_str(unit.as_str());
                out.push_str(", ");
                expr1.format_into(out);
                out.push_str(", ");
                expr2.format_into(out);
                out.push(')');
            }
            Self::GetFormat { selector, expr, .. } => {
                out.push_str("get_format(");
                out.push_str(match selector {
                    GetFormatSelector::Date => "DATE",
                    GetFormatSelector::Time => "TIME",
                    GetFormatSelector::Datetime => "DATETIME",
                });
                out.push_str(", ");
                expr.format_into(out);
                out.push(')');
            }
            Self::In { expr, list, not } => {
                expr.format_into(out);
                out.push_str(if *not { " NOT IN (" } else { " IN (" });
                format_expr_list(list, out, ",");
                out.push(')');
            }
            Self::Between {
                expr,
                low,
                high,
                not,
            } => {
                expr.format_into(out);
                out.push_str(if *not { " NOT BETWEEN " } else { " BETWEEN " });
                low.format_into(out);
                out.push_str(" AND ");
                high.format_into(out);
            }
            Self::Like { expr, pattern, not, ilike, escape } => {
                format_pattern_like_or_ilike_expr((expr, pattern), *not, *ilike, *escape, out);
            }
            Self::Regexp { expr, pattern, not } => {
                expr.format_into(out);
                out.push_str(if *not { " NOT REGEXP " } else { " REGEXP " });
                pattern.format_into(out);
            }
            Self::Is { expr, target, not } => {
                expr.format_into(out);
                out.push_str(if *not { " IS NOT " } else { " IS " });
                out.push_str(match target {
                    IsTarget::Null => "NULL",
                    IsTarget::True => "TRUE",
                    IsTarget::False => "FALSE",
                    IsTarget::Unknown => "UNKNOWN",
                });
            }
            Self::Subquery(_)
            | Self::Exists { .. }
            | Self::InSubquery { .. }
            | Self::CompareSubquery { .. } => {
                panic!("Format is not implemented for subquery expressions")
            }
            Self::Case { value, when_clauses, else_clause } => {
                format_case_expr(value.as_deref(), when_clauses, else_clause.as_deref(), out);
            }
            Self::Cast(cast) => format_cast(cast, out),
            Self::ConvertUsing { expr, charset, .. } => {
                // Go stores CONVERT(expr USING charset) as a generic
                // FuncCallExpr for Format, so it emits the lowercase function
                // name and the two formatted arguments rather than restoring
                // the USING syntax.
                out.push_str("convert(");
                expr.format_into(out);
                out.push_str(", ");
                format_double_quoted_string(charset, out);
                out.push(')');
            }
            Self::Collate { expr, collation } => {
                expr.format_into(out);
                out.push_str(" COLLATE ");
                out.push_str(collation);
            }
            Self::MatchAgainst { columns, against, modifier } => format_match_against(columns, against, *modifier, out),
            Self::MemberOf { expr, array } => {
                // Go's specialFormatArgs intentionally leaves two spaces
                // before the opening parenthesis (`" MEMBER OF "` followed
                // by `" ("`); preserve that observable Format output.
                expr.format_into(out);
                out.push_str(" MEMBER OF  (");
                array.format_into(out);
                out.push(')');
            }
        }
    }

    /// Restores this expression to canonical SQL.
    pub fn restore(&self) -> String {
        let mut out = String::new();
        self.restore_into(&mut out);
        out
    }

    /// Restores this expression with Go-compatible formatting flags.
    pub fn restore_with_flags(&self, flags: RestoreFlags) -> String {
        let mut out = String::new();
        self.restore_into_with_context(&mut out, &RestoreContext::new(flags));
        out
    }

    /// [`Expr::restore_with_flags`] for an expression the session parsed
    /// under `character_set_connection` `string_charset`, which its plain
    /// string literals carry (Go `ValueExpr`'s type charset).
    pub fn restore_with_flags_and_string_charset(
        &self,
        flags: RestoreFlags,
        string_charset: &str,
    ) -> String {
        let mut out = String::new();
        self.restore_into_with_context(
            &mut out,
            &RestoreContext::new(flags).with_string_charset(string_charset),
        );
        out
    }

    /// Fallible restore for source AST shapes whose validity is checked at
    /// restore time rather than parse time (Go `Restore`'s error).
    pub fn try_restore(&self) -> Result<String, String> {
        let (restored, error) = crate::format::capture_restore_error(|| self.restore());
        error.map_or(Ok(restored), |error| Err(error.to_owned()))
    }

    pub(crate) fn restore_into(&self, out: &mut String) {
        self.restore_into_with_context(out, &RestoreContext::default());
    }

    /// Restores an expression under the statement's source formatting
    /// context. DDL owns the caller today, but the context lives here because
    /// Go's column-name qualifier flags apply recursively inside expressions,
    /// not only to a statement's outer identifier slots.
    pub(crate) fn restore_into_with_context(&self, out: &mut String, context: &RestoreContext) {
        match self {
            Expr::Column(path) => restore_path_with_context(path, out, context),
            // Go `TableNameExpr.Restore` -> `TableName.Restore`.
            Expr::TableName(path) => crate::select::restore_table_name(path, out, context),
            Expr::ParamMarker { .. } => out.push('?'),
            // Integer literals restore as their decimal value, so leading
            // zeros are dropped (`0000` -> `0`, `01` -> `1`).
            Expr::Int(s) => out.push_str(&normalize_int(s)),
            Expr::Decimal(s) => out.push_str(&normalize_decimal(s)),
            Expr::Float(f) => out.push_str(&format_go_float(*f)),
            Expr::Hex(digits) => {
                out.push('x');
                restore_string(digits, out);
            }
            Expr::Bit(bits) => {
                out.push('b');
                restore_string(&bits.restored_digits(), out);
            }
            Expr::String(v) => restore_charset_string(context.string_charset(), v, out, context),
            Expr::RawString(v) => restore_string(v, out),
            Expr::CharsetString { charset, value } => restore_charset_string(charset, value, out, context),
            // Go `ValueExpr.Restore` writes a binary literal without its
            // introducer.
            Expr::CharsetBinary { value, .. } => value.restore_into_with_context(out, context),
            Expr::Null => restore_keyword(out, "NULL", context),
            Expr::Value(value) => out.push_str(&value.restored),
            Expr::Bool(true) => restore_keyword(out, "TRUE", context),
            Expr::Bool(false) => restore_keyword(out, "FALSE", context),
            // Go `DefaultExpr.Restore`.
            Expr::Default(column) => {
                restore_keyword(out, "DEFAULT", context);
                if let Some(path) = column {
                    out.push('(');
                    restore_path_with_context(path, out, context);
                    out.push(')');
                }
            }
            // Go `VariableExpr.Restore`.
            Expr::UserVar(name) => {
                out.push('@');
                out.push_str(&back_quote(name));
            }
            Expr::SysVar { scope, name } => {
                out.push_str("@@");
                match scope {
                    Some(SysVarScope::Global) => restore_keyword(out, "GLOBAL.", context),
                    Some(SysVarScope::Session) => restore_keyword(out, "SESSION.", context),
                    Some(SysVarScope::Instance) => restore_keyword(out, "INSTANCE.", context),
                    None => {}
                }
                out.push_str(&back_quote(name));
            }
            Expr::Assign { name, value } => {
                out.push('@');
                out.push_str(&back_quote(name));
                out.push_str(":=");
                value.restore_into_with_context(out, context);
            }
            // Go `UnaryOperationExpr.Restore`.
            Expr::Unary(op, e) => {
                restore_op(out, *op, context);
                e.restore_into_with_context(out, &context.restore_expr_with_unary_op_parent());
            }
            Expr::Binary(op, l, r) => restore_binary_operation_expr(*op, l, r, out, context),
            Expr::Paren(e) => restore_parentheses_expr(e, out, context),
            // Go `RowExpr.Restore`.
            Expr::Row(values) => {
                restore_keyword(out, "ROW", context);
                out.push('(');
                restore_expr_list(values, ",", out, context);
                out.push(')');
            }
            Expr::Func { name, args, .. } => restore_func_call_expr(name, args, out, context),
            Expr::GenericFuncCall { schema, name, args, .. } => {
                restore_generic_func_call(schema, name, args, out, context);
            }
            Expr::Interval { value, unit } => {
                restore_keyword(out, "INTERVAL ", context);
                value.restore_into_with_context(out, context);
                out.push(' ');
                restore_keyword(out, unit.as_str(), context);
            }
            Expr::Extract { name, unit, value } => restore_special_form(name, out, context, |out| {
                restore_keyword(out, unit.as_str(), context);
                restore_keyword(out, " FROM ", context);
                value.restore_into_with_context(out, context);
            }),
            Expr::Position { name, substr, str } => restore_special_form(name, out, context, |out| {
                substr.restore_into_with_context(out, context);
                restore_keyword(out, " IN ", context);
                str.restore_into_with_context(out, context);
            }),
            Expr::WeightString { name, expr, as_type } => restore_special_form(name, out, context, |out| {
                restore_weight_string_args(expr, *as_type, out, context);
            }),
            Expr::Trim { name, expr, remstr, direction } => restore_special_form(name, out, context, |out| {
                restore_trim_args(expr, remstr.as_deref(), *direction, out, context);
            }),
            Expr::TimestampAdd { name, unit, interval: first, expr: second }
            | Expr::TimestampDiff { name, unit, expr1: first, expr2: second } => {
                restore_special_form(name, out, context, |out| {
                    restore_keyword(out, unit.as_str(), context);
                    out.push_str(", ");
                    first.restore_into_with_context(out, context);
                    out.push_str(", ");
                    second.restore_into_with_context(out, context);
                });
            }
            Expr::GetFormat { name, selector, expr } => restore_special_form(name, out, context, |out| {
                let selector = match selector {
                    GetFormatSelector::Date => "DATE",
                    GetFormatSelector::Time => "TIME",
                    GetFormatSelector::Datetime => "DATETIME",
                };
                restore_keyword(out, selector, context);
                out.push_str(", ");
                expr.restore_into_with_context(out, context);
            }),
            Expr::ConvertUsing { name, expr, charset } => restore_special_form(name, out, context, |out| {
                expr.restore_into_with_context(out, context);
                restore_keyword(out, " USING ", context);
                restore_string(charset, out);
            }),
            Expr::MemberOf { expr, array } => restore_member_of(expr, array, out, context),
            Expr::Aggregate { name, written, distinct, args } => {
                // Go `AggregateFuncExpr.Restore` writes `F` with `WriteKeyWord`:
                // as written unless a keyword-case flag is set.
                if context.flags().has_keyword_uppercase() {
                    out.push_str(name);
                } else {
                    out.push_str(&write_key_word(context, written.as_deref().unwrap_or(name)));
                }
                out.push('(');
                restore_aggregate_args(*distinct, args, out, context);
                out.push(')');
            }
            Expr::GroupConcat { written, distinct, args, order_by, separator } => {
                out.push_str(&write_key_word(context, written.as_deref().unwrap_or("GROUP_CONCAT")));
                restore_group_concat_args(*distinct, args, order_by, separator, out, context);
            }
            Expr::Window { name, args, distinct, ignore_nulls, from_last, over } => {
                restore_window_func_expr(name, args, [*distinct, *from_last, *ignore_nulls], over, out, context);
            }
            // Go `PatternInExpr.Restore`.
            Expr::In { expr, list, not } => {
                restore_expr_with_binary_op_parent(expr, RestoreParentOp::Op(Op::In), RestoreParentSide::Left, out, context);
                restore_keyword(out, if *not { " NOT IN (" } else { " IN (" }, context);
                restore_expr_list(list, ",", out, context);
                out.push(')');
            }
            Expr::InSubquery { expr, subquery, not } => {
                restore_expr_with_binary_op_parent(expr, RestoreParentOp::Op(Op::In), RestoreParentSide::Left, out, context);
                restore_keyword(out, if *not { " NOT IN " } else { " IN " }, context);
                restore_subquery_expr(subquery, out, context);
            }
            // Go `BetweenExpr.Restore`.
            Expr::Between { expr, low, high, not } => {
                restore_expr_with_binary_op_parent(expr, RestoreParentOp::Between, RestoreParentSide::Left, out, context);
                restore_keyword(out, if *not { " NOT BETWEEN " } else { " BETWEEN " }, context);
                restore_expr_with_binary_op_parent(low, RestoreParentOp::Between, RestoreParentSide::Right, out, context);
                restore_keyword(out, " AND ", context);
                restore_expr_with_binary_op_parent(high, RestoreParentOp::Between, RestoreParentSide::Right, out, context);
            }
            Expr::Like { expr, pattern, not, ilike, escape } => {
                restore_pattern_like_or_ilike_expr((expr, pattern), *not, *ilike, *escape, out, context);
            }
            // Go `PatternRegexpExpr.Restore`.
            Expr::Regexp { expr, pattern, not } => {
                restore_expr_with_binary_op_parent(expr, RestoreParentOp::Op(Op::Regexp), RestoreParentSide::Left, out, context);
                restore_keyword(out, if *not { " NOT REGEXP " } else { " REGEXP " }, context);
                restore_expr_with_binary_op_parent(pattern, RestoreParentOp::Op(Op::Regexp), RestoreParentSide::Right, out, context);
            }
            Expr::Is { expr, target, not } => restore_is_expr(expr, *target, *not, out, context),
            Expr::Subquery(query) => restore_subquery_expr(query, out, context),
            // Go `ExistsSubqueryExpr.Restore`.
            Expr::Exists { subquery, not } => {
                restore_keyword(out, if *not { "NOT EXISTS " } else { "EXISTS " }, context);
                restore_subquery_expr(subquery, out, context);
            }
            // Go `CompareSubqueryExpr.Restore`.
            Expr::CompareSubquery { op, left, all, subquery } => {
                restore_expr_with_binary_op_parent(left, RestoreParentOp::Op(*op), RestoreParentSide::Left, out, context);
                restore_binary_op_with_spaces_around(out, *op, context);
                restore_keyword(out, if *all { "ALL " } else { "ANY " }, context);
                restore_subquery_expr(subquery, out, context);
            }
            Expr::Case { value, when_clauses, else_clause } => {
                restore_case_expr(value.as_deref(), when_clauses, else_clause.as_deref(), out, context);
            }
            Expr::Cast(cast) => restore_func_cast_expr(cast, out, context),
            // Go `SetCollationExpr.Restore`.
            Expr::Collate { expr, collation } => {
                restore_expr_with_binary_op_parent(expr, RestoreParentOp::Collate, RestoreParentSide::Left, out, context);
                restore_keyword(out, " COLLATE ", context);
                out.push_str(collation);
            }
            Expr::MatchAgainst { columns, against, modifier } => {
                restore_match_against(columns, against, *modifier, out, context);
            }
        }
    }
}

/// `text` as a string literal.
fn restore_string(text: &str, out: &mut String) {
    out.push('\'');
    out.push_str(&escape_string_literal(text));
    out.push('\'');
}

fn restore_expr_list(exprs: &[Expr], separator: &str, out: &mut String, context: &RestoreContext) {
    restore_list(out, exprs, separator, |out, expr| expr.restore_into_with_context(out, context));
}

/// Go `restoreExprWithBinaryOpParent`.
fn restore_expr_with_binary_op_parent(
    expr: &Expr,
    parent: RestoreParentOp,
    side: RestoreParentSide,
    out: &mut String,
    context: &RestoreContext,
) {
    expr.restore_into_with_context(out, &context.restore_expr_with_binary_op_parent(parent, side));
}

/// Go `ValueExpr.Restore` of a string: no introducer under
/// `RestoreStringWithoutCharset`, nor for the default charset under
/// `RestoreStringWithoutDefaultCharset`.
fn restore_charset_string(charset: &str, value: &str, out: &mut String, context: &RestoreContext) {
    let omit_charset = context.flags().has_string_without_charset()
        || (context.flags().has_string_without_default_charset() && charset.eq_ignore_ascii_case("utf8mb4"));
    if !omit_charset {
        // Go writes the introducer's charset name through `ctx.WriteKeyWord`,
        // so its case follows the keyword flag: `_UTF8MB4` under the default
        // uppercase flags, and `_utf8mb4` under the lowercase flags
        // `pkg/ddl/add_column.go` restores a generated column's expression
        // with -- which is the spelling `SHOW CREATE TABLE` prints.
        out.push('_');
        restore_charset_name(out, charset, context);
    }
    restore_string(value, out);
}

/// Go `BinaryOperationExpr.Restore`.
fn restore_binary_operation_expr(
    op: crate::Op,
    left: &Expr,
    right: &Expr,
    out: &mut String,
    context: &RestoreContext,
) {
    let bracket = context.flags().has_bracket_around_binary_operation();
    if bracket {
        out.push('(');
    }
    let parent = RestoreParentOp::Op(op);
    restore_binary_operand(out, left, context, bracket, parent, RestoreParentSide::Left);
    restore_binary_op_with_spaces_around(out, op, context);
    restore_binary_operand(out, right, context, bracket, parent, RestoreParentSide::Right);
    if bracket {
        out.push(')');
    }
}

/// Go `ParenthesesExpr.Restore`.
fn restore_parentheses_expr(expr: &Expr, out: &mut String, context: &RestoreContext) {
    if context.flags().has_skip_redundant_parentheses()
        && context.can_restore_without_parentheses(restore_parenthesized_expr_op(expr), matches!(expr, Expr::Unary(..)))
    {
        expr.restore_into_with_context(out, context);
        return;
    }
    out.push('(');
    expr.restore_into_with_context(out, &context.restore_with_reset_parent_context());
    out.push(')');
}

/// Go `SubqueryExpr.Restore`.
fn restore_subquery_expr(query: &QueryStmt, out: &mut String, context: &RestoreContext) {
    out.push('(');
    query.restore_into_with_context(out, &context.restore_with_reset_parent_context());
    out.push(')');
}

/// Go `FuncCallExpr.Restore` of a call without an arm of its own there:
/// `WriteKeyWord(FnName.O)`, which changes the case only under a keyword-case
/// flag.
fn restore_func_call_expr(name: &str, args: &[Expr], out: &mut String, context: &RestoreContext) {
    if name.eq_ignore_ascii_case("JSON_MEMBEROF") {
        if let [expr, array] = args {
            restore_member_of(expr, array, out, context);
            return;
        }
        crate::format::note_restore_error(JSON_MEMBEROF_PARAMETER_COUNT);
    }
    // "The keyword syntax [of SETVAL] requires a table name and a numeric
    // literal. Generic calls must stay quoted when restoring view
    // definitions."
    if name.eq_ignore_ascii_case("setval") && !matches!(args.first(), None | Some(Expr::TableName(_))) {
        out.push_str(&back_quote(name));
    } else {
        out.push_str(&write_key_word(context, name));
    }
    out.push('(');
    restore_expr_list(args, ", ", out, context);
    out.push(')');
}

/// Go `FuncCallExpr.Restore` of a `FuncCallExprTypeGeneric` call.
fn restore_generic_func_call(schema: &str, name: &str, args: &[Expr], out: &mut String, context: &RestoreContext) {
    if !schema.is_empty() {
        out.push_str(&back_quote(schema));
        out.push('.');
    }
    // Go `isInTokenMap`: a keyword in upper case is no name.
    if !name.contains(|c: char| c.is_ascii_lowercase()) && tidb_lexer::keyword_lookup(name).is_general() {
        restore_keyword(out, name, context);
    } else {
        out.push_str(&back_quote(name));
    }
    out.push('(');
    restore_expr_list(args, ", ", out, context);
    out.push(')');
}

/// Go `FuncCallExpr.Restore` of a call whose arguments `args` writes in a
/// syntax of their own.
fn restore_special_form(name: &str, out: &mut String, context: &RestoreContext, args: impl FnOnce(&mut String)) {
    restore_keyword(out, name, context);
    out.push('(');
    args(out);
    out.push(')');
}

fn restore_weight_string_args(
    expr: &Expr,
    as_type: Option<(WeightStringType, u64)>,
    out: &mut String,
    context: &RestoreContext,
) {
    expr.restore_into_with_context(out, context);
    if let Some((ty, len)) = as_type {
        let ty = match ty {
            WeightStringType::Char => " AS CHAR",
            WeightStringType::Binary => " AS BINARY",
        };
        restore_keyword(out, ty, context);
        // Go keeps the length as an `int`.
        out.push_str(&format!("({})", len as i64));
    }
}

fn restore_trim_args(
    expr: &Expr,
    remstr: Option<&Expr>,
    direction: Option<TrimDirection>,
    out: &mut String,
    context: &RestoreContext,
) {
    if let Some(direction) = direction {
        let direction = match direction {
            TrimDirection::Both => "BOTH ",
            TrimDirection::Leading => "LEADING ",
            TrimDirection::Trailing => "TRAILING ",
        };
        restore_keyword(out, direction, context);
    }
    if let Some(remstr) = remstr {
        remstr.restore_into_with_context(out, context);
        restore_keyword(out, " FROM ", context);
    }
    expr.restore_into_with_context(out, context);
}

/// Go `FuncCallExpr.customRestore`'s `x MEMBER OF (y)`.
fn restore_member_of(expr: &Expr, array: &Expr, out: &mut String, context: &RestoreContext) {
    restore_expr_with_binary_op_parent(expr, RestoreParentOp::MemberOf, RestoreParentSide::Left, out, context);
    restore_keyword(out, " MEMBER OF (", context);
    restore_expr_with_binary_op_parent(array, RestoreParentOp::MemberOf, RestoreParentSide::Right, out, context);
    out.push(')');
}

fn restore_aggregate_args(distinct: bool, args: &[Expr], out: &mut String, context: &RestoreContext) {
    if distinct {
        restore_keyword(out, "DISTINCT ", context);
    }
    restore_expr_list(args, ", ", out, context);
}

/// Go `CaseExpr.Restore`.
fn restore_case_expr(
    value: Option<&Expr>,
    when_clauses: &[(Expr, Expr)],
    else_clause: Option<&Expr>,
    out: &mut String,
    context: &RestoreContext,
) {
    restore_keyword(out, "CASE", context);
    if let Some(value) = value {
        out.push(' ');
        value.restore_into_with_context(out, context);
    }
    for (condition, result) in when_clauses {
        restore_keyword(out, " WHEN ", context);
        condition.restore_into_with_context(out, context);
        restore_keyword(out, " THEN ", context);
        result.restore_into_with_context(out, context);
    }
    if let Some(else_clause) = else_clause {
        restore_keyword(out, " ELSE ", context);
        else_clause.restore_into_with_context(out, context);
    }
    restore_keyword(out, " END", context);
}

/// Go `FuncCastExpr.Restore`, `JSONSumCrc32Expr.Restore` and
/// `FuncCallExpr.customRestore`'s typed literals.
fn restore_func_cast_expr(cast: &super::cast::CastExpr, out: &mut String, context: &RestoreContext) {
    let (open, separator) = match cast.style {
        CastStyle::Cast => ("CAST(", " AS "),
        CastStyle::Convert => ("CONVERT(", ", "),
        CastStyle::JsonSumCrc32 => ("JSON_SUM_CRC32(", " AS "),
        CastStyle::BinaryOperator => {
            restore_keyword(out, "BINARY ", context);
            cast.expr.restore_into_with_context(out, &context.restore_expr_with_unary_op_parent());
            return;
        }
        CastStyle::DateLiteral => return restore_typed_literal("DATE", &cast.expr, out),
        CastStyle::TimeLiteral => return restore_typed_literal("TIME", &cast.expr, out),
        CastStyle::TimestampLiteral => return restore_typed_literal("TIMESTAMP", &cast.expr, out),
    };
    restore_keyword(out, open, context);
    cast.expr.restore_into_with_context(out, context);
    restore_keyword(out, separator, context);
    // Go `RestoreKeyWordLowercase` (`pkg/ddl/add_column.go`'s
    // generated-column restore) prints the keywords lower case; every other
    // caller keeps the default upper case.
    super::cast::restore_as_cast_type(&cast.cast_type, cast.array, context.flags().has_keyword_lowercase(), out);
    out.push(')');
}

/// Go `MatchAgainst.Restore`.
fn restore_match_against(
    columns: &[crate::NamePath],
    against: &Expr,
    modifier: MatchModifier,
    out: &mut String,
    context: &RestoreContext,
) {
    restore_keyword(out, "MATCH (", context);
    restore_list(out, columns.iter(), ",", |out, path| restore_path_with_context(path, out, context));
    restore_keyword(out, ") AGAINST (", context);
    against.restore_into_with_context(out, context);
    out.push_str(match modifier {
        MatchModifier::None => ")",
        MatchModifier::BooleanMode => " IN BOOLEAN MODE)",
        MatchModifier::QueryExpansion => " WITH QUERY EXPANSION)",
    });
}

/// Go `WindowFuncExpr.Restore`.
fn restore_window_func_expr(
    name: &str,
    args: &[Expr],
    [distinct, from_last, ignore_nulls]: [bool; 3],
    over: &WindowOver,
    out: &mut String,
    context: &RestoreContext,
) {
    // Go `WindowFuncExpr.Restore` writes the name with
    // `WriteKeyWord`; the AST keeps it as written.
    out.push_str(&write_key_word(context, name));
    out.push('(');
    restore_aggregate_args(distinct && !args.is_empty(), args, out, context);
    out.push(')');
    if from_last {
        restore_keyword(out, " FROM LAST", context);
    }
    if ignore_nulls {
        restore_keyword(out, " IGNORE NULLS", context);
    }
    restore_keyword(out, " OVER ", context);
    match over {
        // Go restores a bare name without parentheses, so not as
        // `OVER (name)`.
        WindowOver::Name(name) => out.push_str(&back_quote(name)),
        WindowOver::Def(def) => {
            out.push('(');
            restore_window_def(def, out, context);
            out.push(')');
        }
    }
}

/// Go `AggregateFuncExpr.Restore`'s `group_concat` arm.
fn restore_group_concat_args(
    distinct: bool,
    args: &[Expr],
    order_by: &[OrderItem],
    separator: &str,
    out: &mut String,
    context: &RestoreContext,
) {
    out.push('(');
    restore_aggregate_args(distinct, args, out, context);
    for (i, item) in order_by.iter().enumerate() {
        restore_keyword(out, if i == 0 { " ORDER BY " } else { "," }, context);
        item.restore_into_with_context(out, context);
    }
    restore_keyword(out, " SEPARATOR ", context);
    restore_string(separator, out);
    out.push(')');
}

/// Go `PatternLikeOrIlikeExpr.Restore`.
fn restore_pattern_like_or_ilike_expr(
    (expr, pattern): (&Expr, &Expr),
    not: bool,
    ilike: bool,
    escape: Option<u8>,
    out: &mut String,
    context: &RestoreContext,
) {
    restore_expr_with_binary_op_parent(expr, RestoreParentOp::Op(Op::Like), RestoreParentSide::Left, out, context);
    restore_keyword(out, if not { " NOT" } else { "" }, context);
    restore_keyword(out, if ilike { " ILIKE " } else { " LIKE " }, context);
    restore_expr_with_binary_op_parent(pattern, RestoreParentOp::Op(Op::Like), RestoreParentSide::Right, out, context);
    // Go restores an explicit `ESCAPE '\'` as if it were
    // omitted -- see this variant's own doc.
    if let Some(esc) = escape.filter(|esc| *esc != b'\\') {
        restore_keyword(out, " ESCAPE ", context);
        let text = if esc == 0 { String::new() } else { (esc as char).to_string() };
        restore_string(&text, out);
    }
}

/// Go `IsNullExpr.Restore` and `IsTruthExpr.Restore`.
fn restore_is_expr(expr: &Expr, target: IsTarget, not: bool, out: &mut String, context: &RestoreContext) {
    restore_expr_with_binary_op_parent(expr, is_parent_op(target), RestoreParentSide::Left, out, context);
    restore_keyword(out, if not { " IS NOT " } else { " IS " }, context);
    let target = match target {
        IsTarget::Null => "NULL",
        IsTarget::True => "TRUE",
        IsTarget::False => "FALSE",
        IsTarget::Unknown => "UNKNOWN",
    };
    restore_keyword(out, target, context);
}

fn format_weight_string(expr: &Expr, as_type: Option<(WeightStringType, u64)>, out: &mut String) {
    out.push_str("weight_string(");
    expr.format_into(out);
    if let Some((ty, len)) = as_type {
        out.push_str(", ");
        format_double_quoted_string(
            match ty {
                WeightStringType::Char => "CHAR",
                WeightStringType::Binary => "BINARY",
            },
            out,
        );
        out.push_str(", ");
        out.push_str(&(len as i64).to_string());
    }
    out.push(')');
}

fn format_trim(expr: &Expr, remstr: Option<&Expr>, direction: Option<TrimDirection>, out: &mut String) {
    out.push_str("trim(");
    expr.format_into(out);
    if let Some(remstr) = remstr {
        out.push_str(", ");
        remstr.format_into(out);
    }
    if let Some(direction) = direction {
        out.push_str(", ");
        out.push_str(match direction {
            TrimDirection::Both => "BOTH",
            TrimDirection::Leading => "LEADING",
            TrimDirection::Trailing => "TRAILING",
        });
    }
    out.push(')');
}

/// Go `CaseExpr.Format`.
fn format_case_expr(
    value: Option<&Expr>,
    when_clauses: &[(Expr, Expr)],
    else_clause: Option<&Expr>,
    out: &mut String,
) {
    out.push_str("CASE");
    if let Some(value) = value {
        out.push(' ');
        value.format_into(out);
    }
    for (condition, result) in when_clauses {
        out.push_str(" WHEN ");
        condition.format_into(out);
        out.push_str(" THEN ");
        result.format_into(out);
    }
    if let Some(expr) = else_clause {
        out.push_str(" ELSE ");
        expr.format_into(out);
    }
    out.push_str(" END");
}

/// Go `MatchAgainst.Format`.
fn format_match_against(columns: &[crate::NamePath], against: &Expr, modifier: MatchModifier, out: &mut String) {
    out.push_str("MATCH(");
    restore_list(out, columns.iter(), ",", |out, column| {
        restore_list(out, column.iter(), ".", |out, part| out.push_str(&identifier_to_lower(part)));
    });
    out.push_str(") AGAINST(");
    against.format_into(out);
    match modifier {
        MatchModifier::None => {}
        MatchModifier::BooleanMode => out.push_str(" IN BOOLEAN MODE"),
        MatchModifier::QueryExpansion => out.push_str(" WITH QUERY EXPANSION"),
    }
    out.push(')');
}

/// Go `PatternLikeOrIlikeExpr.Format`.
fn format_pattern_like_or_ilike_expr(
    (expr, pattern): (&Expr, &Expr),
    not: bool,
    ilike: bool,
    escape: Option<u8>,
    out: &mut String,
) {
    expr.format_into(out);
    out.push_str(match (not, ilike) {
        (true, true) => " NOT ILIKE ",
        (true, false) => " NOT LIKE ",
        (false, true) => " ILIKE ",
        (false, false) => " LIKE ",
    });
    pattern.format_into(out);
    if let Some(escape) = escape {
        out.push_str(" ESCAPE '");
        if escape != 0 {
            out.push(escape as char);
        }
        out.push('\'');
    }
}

/// Go `RestoreCtx.WriteKeyWord`: the text in the flagged case, or as it is
/// when no keyword-case flag is set.
pub(crate) fn write_key_word(context: &RestoreContext, text: &str) -> String {
    if context.flags().has_keyword_uppercase() {
        text.to_ascii_uppercase()
    } else if context.flags().has_keyword_lowercase() {
        text.to_ascii_lowercase()
    } else {
        text.to_owned()
    }
}

/// Go `restoreBinaryOpWithSpacesAround`.
fn restore_binary_op_with_spaces_around(out: &mut String, op: Op, context: &RestoreContext) {
    let spaces = context.flags().has_spaces_around_binary_operation() || op.is_keyword();
    if spaces {
        out.push(' ');
    }
    restore_op(out, op, context);
    if spaces {
        out.push(' ');
    }
}

/// Go `opcode.Op.Restore`.
fn restore_op(out: &mut String, op: Op, context: &RestoreContext) {
    if op.is_keyword() {
        restore_keyword(out, op.literal(), context);
    } else {
        out.push_str(op.literal());
    }
}

fn restore_binary_operand(
    out: &mut String,
    expr: &Expr,
    context: &RestoreContext,
    bracket_binary: bool,
    parent: RestoreParentOp,
    side: RestoreParentSide,
) {
    let bracket = bracket_binary && matches!(expr, Expr::Between { .. });
    if bracket {
        out.push('(');
    }
    // Only redundant-parentheses restoration reads the parent operation.
    if context.flags().has_skip_redundant_parentheses() {
        expr.restore_into_with_context(out, &context.restore_expr_with_binary_op_parent(parent, side));
    } else {
        expr.restore_into_with_context(out, context);
    }
    if bracket {
        out.push(')');
    }
}

/// Go `restoreParenthesizedExprOp`: the operator a parenthesized expression
/// restores as, when it has one.
fn restore_parenthesized_expr_op(expr: &Expr) -> Option<RestoreParentOp> {
    match expr {
        Expr::Binary(op, ..) => Some(RestoreParentOp::Op(*op)),
        Expr::Between { .. } => Some(RestoreParentOp::Between),
        Expr::CompareSubquery { op, .. } => Some(RestoreParentOp::Op(*op)),
        Expr::Is { target, .. } => Some(is_parent_op(*target)),
        Expr::In { .. } | Expr::InSubquery { .. } => Some(RestoreParentOp::Op(Op::In)),
        Expr::Like { .. } => Some(RestoreParentOp::Op(Op::Like)),
        Expr::Regexp { .. } => Some(RestoreParentOp::Op(Op::Regexp)),
        Expr::Collate { .. } => Some(RestoreParentOp::Collate),
        Expr::MemberOf { .. } => Some(RestoreParentOp::MemberOf),
        Expr::Func { name, args, .. }
            if name.eq_ignore_ascii_case("JSON_MEMBEROF") && args.len() == 2 =>
        {
            Some(RestoreParentOp::MemberOf)
        }
        _ => None,
    }
}

/// The operator an `IS` test restores under: `IS NULL` and `IS UNKNOWN` are
/// Go's `IsNullExpr`, the others `IsTruthExpr`.
fn is_parent_op(target: IsTarget) -> RestoreParentOp {
    match target {
        IsTarget::Null | IsTarget::Unknown => RestoreParentOp::Op(Op::IsNull),
        IsTarget::True => RestoreParentOp::Op(Op::IsTruth),
        IsTarget::False => RestoreParentOp::Op(Op::IsFalsity),
    }
}

/// Go `FuncCallExpr.Restore`'s error for a `json_memberof` call that is not
/// `x MEMBER OF (y)`.
const JSON_MEMBEROF_PARAMETER_COUNT: &str =
    "Incorrect parameter count in the call to native function 'json_memberof'";
