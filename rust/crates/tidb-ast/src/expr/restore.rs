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
                out.push_str(op.restore());
                expr.format_into(out);
            }
            Self::Binary(op, left, right) => {
                left.format_into(out);
                out.push(' ');
                out.push_str(op.opcode().literal());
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
                out.push_str(unit);
            }
            Self::Extract { unit, value, .. } => {
                out.push_str("extract(");
                out.push_str(unit);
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
            Self::WeightString { expr, as_type, .. } => {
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
                    out.push_str(&(*len as i64).to_string());
                }
                out.push(')');
            }
            Self::Trim {
                expr,
                remstr,
                direction,
                ..
            } => {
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
            Self::TimestampAdd {
                unit,
                interval,
                expr,
                ..
            } => {
                out.push_str("timestampadd(");
                out.push_str(unit);
                out.push_str(", ");
                interval.format_into(out);
                out.push_str(", ");
                expr.format_into(out);
                out.push(')');
            }
            Self::TimestampDiff { unit, expr1, expr2, .. } => {
                out.push_str("timestampdiff(");
                out.push_str(unit);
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
            Self::Like {
                expr,
                pattern,
                not,
                ilike,
                escape,
            } => {
                expr.format_into(out);
                out.push_str(match (*not, *ilike) {
                    (true, true) => " NOT ILIKE ",
                    (true, false) => " NOT LIKE ",
                    (false, true) => " ILIKE ",
                    (false, false) => " LIKE ",
                });
                pattern.format_into(out);
                if let Some(escape) = escape {
                    out.push_str(" ESCAPE '");
                    if *escape != 0 {
                        out.push(*escape as char);
                    }
                    out.push('\'');
                }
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
            Self::Case {
                value,
                when_clauses,
                else_clause,
            } => {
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
            Self::MatchAgainst {
                columns,
                against,
                modifier,
            } => {
                out.push_str("MATCH(");
                for (index, column) in columns.iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    for (part_index, part) in column.iter().enumerate() {
                        if part_index > 0 {
                            out.push('.');
                        }
                        out.push_str(&identifier_to_lower(part));
                    }
                }
                out.push_str(") AGAINST(");
                against.format_into(out);
                match modifier {
                    MatchModifier::None => {}
                    MatchModifier::BooleanMode => out.push_str(" IN BOOLEAN MODE"),
                    MatchModifier::QueryExpansion => out.push_str(" WITH QUERY EXPANSION"),
                }
                out.push(')');
            }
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
            Expr::Hex(h) => {
                out.push_str("x'");
                out.push_str(h);
                out.push('\'');
            }
            Expr::Bit(b) => {
                out.push_str("b'");
                out.push_str(&b.restored_digits());
                out.push('\'');
            }
            Expr::String(v) => {
                // Go `ValueExpr.Restore`: no introducer under
                // `RestoreStringWithoutCharset`, nor for the default charset
                // under `RestoreStringWithoutDefaultCharset`.
                if context.flags().has_string_without_charset()
                    || (context.flags().has_string_without_default_charset()
                        && context.string_charset() == "utf8mb4")
                {
                    out.push('\'');
                    out.push_str(&escape_string_literal(v));
                    out.push('\'');
                } else {
                    // Go writes the introducer's charset name through
                    // `ctx.WriteKeyWord` (`pkg/types/parser_driver/value_expr.go`),
                    // so its case follows the keyword flag: `_UTF8MB4` under the
                    // default uppercase flags, and `_utf8mb4` under the lowercase
                    // flags `pkg/ddl/add_column.go` restores a generated column's
                    // expression with -- which is the spelling `SHOW CREATE TABLE`
                    // prints.
                    out.push('_');
                    restore_charset_name(out, context.string_charset(), context);
                    out.push('\'');
                    out.push_str(&escape_string_literal(v));
                    out.push('\'');
                }
            }
            Expr::RawString(v) => {
                out.push('\'');
                out.push_str(&escape_string_literal(v));
                out.push('\'');
            }
            Expr::CharsetString { charset, value } => {
                let omit_charset = context.flags().has_string_without_charset()
                    || (context.flags().has_string_without_default_charset()
                        && charset.eq_ignore_ascii_case("utf8mb4"));
                if !omit_charset {
                    out.push('_');
                    restore_charset_name(out, charset, context);
                }
                out.push('\'');
                out.push_str(&escape_string_literal(value));
                out.push('\'');
            }
            // Go `ValueExpr.Restore` writes a binary literal without its
            // introducer.
            Expr::CharsetBinary { value, .. } => value.restore_into_with_context(out, context),
            Expr::Null => restore_keyword(out, "NULL", context),
            Expr::Value(value) => out.push_str(&value.restored),
            Expr::Bool(true) => restore_keyword(out, "TRUE", context),
            Expr::Bool(false) => restore_keyword(out, "FALSE", context),
            Expr::Default(column) => {
                restore_keyword(out, "DEFAULT", context);
                if let Some(path) = column {
                    out.push('(');
                    restore_path_with_context(path, out, context);
                    out.push(')');
                }
            }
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
            Expr::Unary(op, e) => {
                restore_keyword(out, op.restore(), context);
                e.restore_into_with_context(out, &context.restore_expr_with_unary_op_parent());
            }
            Expr::Binary(op, l, r) => {
                let bracket = context.flags().has_bracket_around_binary_operation();
                if bracket {
                    out.push('(');
                }
                let parent = RestoreParentOp::Binary(*op);
                restore_binary_operand(
                    out,
                    l,
                    context,
                    bracket,
                    parent,
                    RestoreParentSide::Left,
                );
                restore_binary_op(out, *op, context);
                restore_binary_operand(
                    out,
                    r,
                    context,
                    bracket,
                    parent,
                    RestoreParentSide::Right,
                );
                if bracket {
                    out.push(')');
                }
            }
            Expr::Paren(e) => {
                // Go `ParentheseExpr.Restore`.
                if context.flags().has_skip_redundant_parentheses()
                    && context.can_restore_without_parentheses(
                        restore_parent_op_of(e),
                        matches!(**e, Expr::Unary(..)),
                    )
                {
                    e.restore_into_with_context(out, context);
                    return;
                }
                out.push('(');
                e.restore_into_with_context(out, &context.restore_with_reset_parent_context());
                out.push(')');
            }
            Expr::Row(values) => {
                restore_keyword(out, "ROW", context);
                out.push('(');
                for (i, v) in values.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    v.restore_into_with_context(out, context);
                }
                out.push(')');
            }
            Expr::Func { name, args, .. } => {
                if name.eq_ignore_ascii_case("JSON_MEMBEROF") && args.len() != 2 {
                    crate::format::note_restore_error(JSON_MEMBEROF_PARAMETER_COUNT);
                }
                if name.eq_ignore_ascii_case("JSON_MEMBEROF") && args.len() == 2 {
                    args[0].restore_into_with_context(
                        out,
                        &context.restore_expr_with_binary_op_parent(RestoreParentOp::MemberOf, RestoreParentSide::Left),
                    );
                    restore_keyword(out, " MEMBER OF (", context);
                    args[1].restore_into_with_context(
                        out,
                        &context.restore_expr_with_binary_op_parent(RestoreParentOp::MemberOf, RestoreParentSide::Right),
                    );
                    out.push(')');
                    return;
                }
                // Go `FuncCallExpr.Restore`: `WriteKeyWord(FnName.O)`, which
                // changes the case only under a keyword-case flag. "The
                // keyword syntax [of SETVAL] requires a table name and a
                // numeric literal. Generic calls must stay quoted when
                // restoring view definitions."
                if name.eq_ignore_ascii_case("setval") && !matches!(args.first(), None | Some(Expr::TableName(_))) {
                    out.push_str(&back_quote(name));
                } else {
                    out.push_str(&write_key_word(context, name));
                }
                out.push('(');
                for (i, a) in args.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    a.restore_into_with_context(out, context);
                }
                out.push(')');
            }
            Expr::GenericFuncCall {
                schema, name, args, ..
            } => {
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
                for (i, a) in args.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    a.restore_into_with_context(out, context);
                }
                out.push(')');
            }
            Expr::Aggregate {
                name,
                written,
                distinct,
                args,
            } => {
                // Go `AggregateFuncExpr.Restore` writes \`F\` with \`WriteKeyWord\`:
                // as written unless a keyword-case flag is set.
                if context.flags().has_keyword_uppercase() {
                    out.push_str(name);
                } else {
                    out.push_str(&write_key_word(context, written.as_deref().unwrap_or(name)));
                }
                out.push('(');
                if *distinct {
                    restore_keyword(out, "DISTINCT ", context);
                }
                for (i, a) in args.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    a.restore_into_with_context(out, context);
                }
                out.push(')');
            }
            Expr::GroupConcat {
                written,
                distinct,
                args,
                order_by,
                separator,
            } => {
                out.push_str(&write_key_word(
                    context,
                    written.as_deref().unwrap_or("GROUP_CONCAT"),
                ));
                out.push('(');
                if *distinct {
                    restore_keyword(out, "DISTINCT ", context);
                }
                for (i, a) in args.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    a.restore_into_with_context(out, context);
                }
                if !order_by.is_empty() {
                    restore_keyword(out, " ORDER BY ", context);
                    for (i, item) in order_by.iter().enumerate() {
                        if i > 0 {
                            out.push(',');
                        }
                        item.restore_into_with_context(out, context);
                    }
                }
                restore_keyword(out, " SEPARATOR '", context);
                out.push_str(&escape_string_literal(separator));
                out.push_str("')");
            }
            Expr::Window {
                name,
                args,
                distinct,
                ignore_nulls,
                from_last,
                over,
            } => {
                // Go `WindowFuncExpr.Restore` writes the name with
                // `WriteKeyWord`; the AST keeps it as written.
                out.push_str(&write_key_word(context, name));
                out.push('(');
                for (i, a) in args.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    } else if *distinct {
                        restore_keyword(out, "DISTINCT ", context);
                    }
                    a.restore_into_with_context(out, context);
                }
                out.push(')');
                if *from_last {
                    restore_keyword(out, " FROM LAST", context);
                }
                if *ignore_nulls {
                    restore_keyword(out, " IGNORE NULLS", context);
                }
                restore_keyword(out, " OVER ", context);
                match over {
                    // A bare name has NO enclosing parentheses at all —
                    // confirmed via `godump restore` this restores
                    // DIFFERENTLY from `OVER (name)`, even though both are
                    // semantically identical.
                    WindowOver::Name(name) => out.push_str(&back_quote(name)),
                    WindowOver::Def(def) => {
                        out.push('(');
                        restore_window_def(def, out, context);
                        out.push(')');
                    }
                }
            }
            Expr::Interval { value, unit } => {
                restore_keyword(out, "INTERVAL ", context);
                value.restore_into_with_context(out, context);
                out.push(' ');
                restore_keyword(out, unit, context);
            }
            Expr::Extract { name, unit, value } => {
                restore_keyword(out, name, context);
                out.push('(');
                restore_keyword(out, unit, context);
                restore_keyword(out, " FROM ", context);
                value.restore_into_with_context(out, context);
                out.push(')');
            }
            Expr::Position { name, substr, str } => {
                restore_keyword(out, name, context);
                out.push('(');
                substr.restore_into_with_context(out, context);
                restore_keyword(out, " IN ", context);
                str.restore_into_with_context(out, context);
                out.push(')');
            }
            Expr::WeightString { name, expr, as_type } => {
                restore_keyword(out, name, context);
                out.push('(');
                expr.restore_into_with_context(out, context);
                if let Some((ty, len)) = as_type {
                    restore_keyword(out, " AS ", context);
                    restore_keyword(out, match ty {
                        WeightStringType::Char => "CHAR",
                        WeightStringType::Binary => "BINARY",
                    }, context);
                    out.push('(');
                    // Go keeps the length as an `int`.
                    out.push_str(&(*len as i64).to_string());
                    out.push(')');
                }
                out.push(')');
            }
            Expr::Trim {
                name,
                expr,
                remstr,
                direction,
            } => {
                restore_keyword(out, name, context);
                out.push('(');
                if let Some(d) = direction {
                    restore_keyword(out, match d {
                        TrimDirection::Both => "BOTH ",
                        TrimDirection::Leading => "LEADING ",
                        TrimDirection::Trailing => "TRAILING ",
                    }, context);
                }
                if let Some(r) = remstr {
                    r.restore_into_with_context(out, context);
                    out.push(' ');
                    restore_keyword(out, "FROM ", context);
                }
                expr.restore_into_with_context(out, context);
                out.push(')');
            }
            Expr::TimestampAdd {
                name,
                unit,
                interval,
                expr,
            } => {
                restore_keyword(out, name, context);
                out.push('(');
                restore_keyword(out, unit, context);
                out.push_str(", ");
                interval.restore_into_with_context(out, context);
                out.push_str(", ");
                expr.restore_into_with_context(out, context);
                out.push(')');
            }
            Expr::TimestampDiff { name, unit, expr1, expr2 } => {
                restore_keyword(out, name, context);
                out.push('(');
                restore_keyword(out, unit, context);
                out.push_str(", ");
                expr1.restore_into_with_context(out, context);
                out.push_str(", ");
                expr2.restore_into_with_context(out, context);
                out.push(')');
            }
            Expr::GetFormat { name, selector, expr } => {
                restore_keyword(out, name, context);
                out.push('(');
                restore_keyword(out, match selector {
                    GetFormatSelector::Date => "DATE",
                    GetFormatSelector::Time => "TIME",
                    GetFormatSelector::Datetime => "DATETIME",
                }, context);
                out.push_str(", ");
                expr.restore_into_with_context(out, context);
                out.push(')');
            }
            Expr::In { expr, list, not } => {
                expr.restore_into_with_context(
                    out,
                    &context.restore_expr_with_binary_op_parent(RestoreParentOp::In, RestoreParentSide::Left),
                );
                restore_keyword(out, if *not { " NOT IN (" } else { " IN (" }, context);
                for (i, e) in list.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    e.restore_into_with_context(out, context);
                }
                out.push(')');
            }
            Expr::Between {
                expr,
                low,
                high,
                not,
            } => {
                expr.restore_into_with_context(
                    out,
                    &context.restore_expr_with_binary_op_parent(RestoreParentOp::Between, RestoreParentSide::Left),
                );
                restore_keyword(out, if *not { " NOT BETWEEN " } else { " BETWEEN " }, context);
                let right = context.restore_expr_with_binary_op_parent(RestoreParentOp::Between, RestoreParentSide::Right);
                low.restore_into_with_context(out, &right);
                restore_keyword(out, " AND ", context);
                high.restore_into_with_context(out, &right);
            }
            Expr::Like {
                expr,
                pattern,
                not,
                ilike,
                escape,
            } => {
                expr.restore_into_with_context(
                    out,
                    &context.restore_expr_with_binary_op_parent(RestoreParentOp::Like, RestoreParentSide::Left),
                );
                restore_keyword(out, match (*not, *ilike) {
                    (true, true) => " NOT ILIKE ",
                    (true, false) => " NOT LIKE ",
                    (false, true) => " ILIKE ",
                    (false, false) => " LIKE ",
                }, context);
                pattern.restore_into_with_context(
                    out,
                    &context.restore_expr_with_binary_op_parent(RestoreParentOp::Like, RestoreParentSide::Right),
                );
                // Go restores an explicit `ESCAPE '\'` as if it were
                // omitted -- see this variant's own doc.
                if let Some(esc) = escape.filter(|esc| *esc != b'\\') {
                    restore_keyword(out, " ESCAPE '", context);
                    if esc != 0 {
                        out.push_str(&escape_string_literal(&(esc as char).to_string()));
                    }
                    out.push('\'');
                }
            }
            Expr::Regexp { expr, pattern, not } => {
                expr.restore_into_with_context(
                    out,
                    &context.restore_expr_with_binary_op_parent(RestoreParentOp::Regexp, RestoreParentSide::Left),
                );
                restore_keyword(out, if *not { " NOT REGEXP " } else { " REGEXP " }, context);
                pattern.restore_into_with_context(
                    out,
                    &context.restore_expr_with_binary_op_parent(RestoreParentOp::Regexp, RestoreParentSide::Right),
                );
            }
            Expr::Is { expr, target, not } => {
                expr.restore_into_with_context(
                    out,
                    &context.restore_expr_with_binary_op_parent(is_parent_op(*target), RestoreParentSide::Left),
                );
                restore_keyword(out, " IS ", context);
                if *not {
                    restore_keyword(out, "NOT ", context);
                }
                restore_keyword(out, match target {
                    IsTarget::Null => "NULL",
                    IsTarget::True => "TRUE",
                    IsTarget::False => "FALSE",
                    IsTarget::Unknown => "UNKNOWN",
                }, context);
            }
            Expr::Subquery(s) => {
                out.push('(');
                s.restore_into_with_context(out, &context.restore_with_reset_parent_context());
                out.push(')');
            }
            Expr::Exists { subquery, not } => {
                if *not {
                    restore_keyword(out, "NOT ", context);
                }
                restore_keyword(out, "EXISTS (", context);
                subquery.restore_into_with_context(out, &context.restore_with_reset_parent_context());
                out.push(')');
            }
            Expr::InSubquery {
                expr,
                subquery,
                not,
            } => {
                expr.restore_into_with_context(
                    out,
                    &context.restore_expr_with_binary_op_parent(RestoreParentOp::In, RestoreParentSide::Left),
                );
                restore_keyword(out, if *not { " NOT IN (" } else { " IN (" }, context);
                subquery.restore_into_with_context(out, &context.restore_with_reset_parent_context());
                out.push(')');
            }
            Expr::CompareSubquery {
                op,
                left,
                all,
                subquery,
            } => {
                left.restore_into_with_context(
                    out,
                    &context.restore_expr_with_binary_op_parent(RestoreParentOp::Binary(*op), RestoreParentSide::Left),
                );
                restore_binary_op(out, *op, context);
                restore_keyword(out, if *all { "ALL (" } else { "ANY (" }, context);
                subquery.restore_into_with_context(out, &context.restore_with_reset_parent_context());
                out.push(')');
            }
            Expr::Case {
                value,
                when_clauses,
                else_clause,
            } => {
                restore_keyword(out, "CASE", context);
                if let Some(v) = value {
                    out.push(' ');
                    v.restore_into_with_context(out, context);
                }
                for (cond, result) in when_clauses {
                    restore_keyword(out, " WHEN ", context);
                    cond.restore_into_with_context(out, context);
                    restore_keyword(out, " THEN ", context);
                    result.restore_into_with_context(out, context);
                }
                if let Some(e) = else_clause {
                    restore_keyword(out, " ELSE ", context);
                    e.restore_into_with_context(out, context);
                }
                restore_keyword(out, " END", context);
            }
            Expr::Cast(cast) => match cast.style {
                CastStyle::Cast => {
                    // Go `RestoreKeyWordLowercase` (`pkg/ddl/add_column.go`'s
                    // generated-column restore) prints the CAST keywords lower
                    // case; every other caller keeps the default upper case.
                    let lowercase = context.flags().has_keyword_lowercase();
                    restore_keyword(out, "CAST(", context);
                    cast.expr.restore_into_with_context(out, context);
                    restore_keyword(out, " AS ", context);
                    super::cast::restore_cast_type_kw(&cast.cast_type, cast.array, lowercase, out);
                    out.push(')');
                }
                CastStyle::Convert => {
                    let lowercase = context.flags().has_keyword_lowercase();
                    restore_keyword(out, "CONVERT(", context);
                    cast.expr.restore_into_with_context(out, context);
                    out.push_str(", ");
                    super::cast::restore_cast_type_kw(&cast.cast_type, cast.array, lowercase, out);
                    out.push(')');
                }
                CastStyle::BinaryOperator => {
                    restore_keyword(out, "BINARY ", context);
                    cast.expr
                        .restore_into_with_context(out, &context.restore_expr_with_unary_op_parent());
                }
                CastStyle::DateLiteral => restore_typed_literal("DATE", &cast.expr, out),
                CastStyle::TimeLiteral => restore_typed_literal("TIME", &cast.expr, out),
                CastStyle::TimestampLiteral => restore_typed_literal("TIMESTAMP", &cast.expr, out),
                CastStyle::JsonSumCrc32 => {
                    let lowercase = context.flags().has_keyword_lowercase();
                    restore_keyword(out, "JSON_SUM_CRC32(", context);
                    cast.expr.restore_into_with_context(out, context);
                    restore_keyword(out, " AS ", context);
                    super::cast::restore_cast_type_kw(&cast.cast_type, cast.array, lowercase, out);
                    out.push(')');
                }
            },
            Expr::ConvertUsing { name, expr, charset } => {
                restore_keyword(out, name, context);
                out.push('(');
                expr.restore_into_with_context(out, context);
                out.push(' ');
                restore_keyword(out, "USING", context);
                out.push_str(" '");
                out.push_str(&escape_string_literal(charset));
                out.push_str("')");
            }
            Expr::Collate { expr, collation } => {
                expr.restore_into_with_context(
                    out,
                    &context.restore_expr_with_binary_op_parent(RestoreParentOp::Collate, RestoreParentSide::Left),
                );
                restore_keyword(out, " COLLATE ", context);
                out.push_str(collation);
            }
            Expr::MatchAgainst {
                columns,
                against,
                modifier,
            } => {
                restore_keyword(out, "MATCH (", context);
                for (i, path) in columns.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    restore_path_with_context(path, out, context);
                }
                restore_keyword(out, ") AGAINST (", context);
                against.restore_into_with_context(out, context);
                match modifier {
                    MatchModifier::None => {}
                    MatchModifier::BooleanMode => out.push_str(" IN BOOLEAN MODE"),
                    MatchModifier::QueryExpansion => out.push_str(" WITH QUERY EXPANSION"),
                }
                out.push(')');
            }
            Expr::MemberOf { expr, array } => {
                expr.restore_into_with_context(
                    out,
                    &context.restore_expr_with_binary_op_parent(RestoreParentOp::MemberOf, RestoreParentSide::Left),
                );
                restore_keyword(out, " MEMBER OF (", context);
                array.restore_into_with_context(
                    out,
                    &context.restore_expr_with_binary_op_parent(RestoreParentOp::MemberOf, RestoreParentSide::Right),
                );
                out.push(')');
            }
        }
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
fn restore_binary_op(out: &mut String, op: crate::BinaryOp, context: &RestoreContext) {
    if context.flags().has_spaces_around_binary_operation() {
        out.push(' ');
        restore_keyword(out, op.restore().trim(), context);
        out.push(' ');
    } else {
        restore_keyword(out, op.restore(), context);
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
fn restore_parent_op_of(expr: &Expr) -> Option<RestoreParentOp> {
    match expr {
        Expr::Binary(op, ..) => Some(RestoreParentOp::Binary(*op)),
        Expr::Between { .. } => Some(RestoreParentOp::Between),
        Expr::CompareSubquery { op, .. } => Some(RestoreParentOp::Binary(*op)),
        Expr::Is { target, .. } => Some(is_parent_op(*target)),
        Expr::In { .. } | Expr::InSubquery { .. } => Some(RestoreParentOp::In),
        Expr::Like { .. } => Some(RestoreParentOp::Like),
        Expr::Regexp { .. } => Some(RestoreParentOp::Regexp),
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
        IsTarget::Null | IsTarget::Unknown => RestoreParentOp::IsNull,
        IsTarget::True => RestoreParentOp::IsTruth,
        IsTarget::False => RestoreParentOp::IsFalsity,
    }
}

/// Go `FuncCallExpr.Restore`'s error for a `json_memberof` call that is not
/// `x MEMBER OF (y)`.
const JSON_MEMBEROF_PARAMETER_COUNT: &str =
    "Incorrect parameter count in the call to native function 'json_memberof'";
