// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Texts Go keeps as written, the bytes its scanner refuses, and the labels it
//! gives statements.

use super::*;

/// Restores a selected expression with the flags of a binding's text
/// (Go `bindinfo.RestoreDBForBinding`): keywords as written.
fn restore_as_written(expr: &str) -> String {
    use tidb_parser_format::RestoreFlags as Flags;
    let sql = format!("SELECT {expr}");
    let restored = parse(&sql)
        .unwrap_or_else(|error| panic!("{sql}: {error:?}"))
        .restore_with_flags(
            Flags::STRING_SINGLE_QUOTES
                | Flags::SPACES_AROUND_BINARY_OPERATION
                | Flags::STRING_WITHOUT_CHARSET
                | Flags::NAME_BACK_QUOTES,
        );
    restored["SELECT ".len()..].to_owned()
}

/// Go `FuncCallExpr.Restore` writes `FnName.O` with `WriteKeyWord`, which
/// keeps the case without a keyword flag (`pkg/parser/ast/functions.go:624`).
#[test]
fn function_names_restore_as_written() {
    for (sql, expected) in [
        ("Trim(both 'a' from s)", "Trim(BOTH 'a' FROM `s`)"),
        ("ExTract(year from d)", "ExTract(YEAR FROM `d`)"),
        ("convert(s using utf8)", "convert(`s` USING 'utf8')"),
        ("position('a' in s)", "position('a' IN `s`)"),
        ("timestampdiff(day, d, d)", "timestampdiff(DAY, `d`, `d`)"),
        ("timestampadd(day, 1, d)", "timestampadd(DAY, 1, `d`)"),
        ("get_format(date, 'USA')", "get_format(DATE, 'USA')"),
        (
            "weight_string(s as char(3))",
            "weight_string(`s` AS CHAR(3))",
        ),
        ("CHAR(65)", "char_func(65, NULL)"),
        ("adddate(d, 1)", "adddate(`d`, INTERVAL 1 DAY)"),
        ("j->>'$.a'", "json_unquote(json_extract(`j`, '$.a'))"),
        ("NOT a", "not `a`"),
        ("`values`(a)", "`values`(`a`)"),
    ] {
        assert_eq!(restore_as_written(sql), expected, "{sql}");
    }
    assert_eq!(
        r("select Trim(both 'a' from s)"),
        "SELECT TRIM(BOTH _UTF8MB4'a' FROM `s`)"
    );
}

/// Go `ExpressionDeepEqual` compares function names in lower case.
#[test]
fn function_names_compare_without_case() {
    let expr = |sql: &str| {
        let Stmt::Query(query) = parse(sql).unwrap() else {
            panic!("{sql}")
        };
        let tidb_ast::QueryStmt::Select(select) = &*query else {
            panic!("{sql}")
        };
        let SelectField::Expr { expr, .. } = &select.fields[0] else {
            panic!("{sql}")
        };
        expr.clone()
    };
    let (upper, lower) = (
        expr("select EXTRACT(year from d)"),
        expr("select extract(year from d)"),
    );
    assert!(tidb_ast::expression_deep_equal(&upper, &lower));
}

/// Go `TestExpressionDeepEqualIgnoresSourceText`: how an expression is
/// written does not matter, only what it is.
#[test]
fn test_expression_deep_equal_ignores_source_text() {
    let Stmt::Query(query) =
        parse("select a+1, a + 1, Abs(a), a+2 from t group by (a+1), (abs(a))").unwrap()
    else {
        panic!()
    };
    let tidb_ast::QueryStmt::Select(select) = &*query else {
        panic!()
    };
    let field = |i: usize| match &select.fields[i] {
        SelectField::Expr { expr, .. } => expr,
        _ => panic!("field {i}"),
    };
    let group_by = |i: usize| match &select.group_by[i].expr {
        tidb_ast::Expr::Paren(inner) => &**inner,
        other => panic!("{other:?}"),
    };
    let equal = tidb_ast::expression_deep_equal;
    assert!(equal(field(0), group_by(0)));
    assert!(equal(field(1), group_by(0)));
    assert!(equal(field(2), group_by(1)));
    assert!(!equal(field(3), group_by(0)));
}

/// Go's scanner stays before a byte that starts no token (`Scanner.scan`), and
/// `startWithXx` returns `invalid` for a quoted text that is not all hex
/// digits, so `ParseHexStr` never sees it.
#[test]
fn refused_bytes_are_placed_as_in_go() {
    let near = "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use";
    for (sql, expected) in [
        ("select 1\0 from t", "line 1 column 8 near \"\0 from t\" "),
        ("\u{1}", "line 1 column 0 near \"\u{1}\" "),
        ("select X'4g'", "line 1 column 10 near \"X'4g'\" "),
        ("select x'4 '", "line 1 column 10 near \"x'4 '\" "),
        (
            "select x'4'",
            "line 1 column 11 near \"x'4'\"hex literal: invalid hexadecimal format, must even numbers, but 1 ",
        ),
    ] {
        let message = parse(sql).unwrap_err().compatibility_message(sql);
        assert_eq!(message.strip_prefix(near).unwrap_or(&message).trim_start(), expected, "{sql:?}");
    }
}

/// Go `SystemVariable` (`parser.y:12787`) tests the scope prefix after the
/// scanner removed the quotes.
#[test]
fn quoted_system_variables_keep_their_scope() {
    for (sql, expected) in [
        ("select @@`global.sql_mode`", "SELECT @@GLOBAL.`sql_mode`"),
        ("select @@`GLOBAL.SQL_MODE`", "SELECT @@GLOBAL.`sql_mode`"),
        ("select @@`local.x`", "SELECT @@SESSION.`x`"),
        ("select @@`instance.x`", "SELECT @@INSTANCE.`x`"),
        ("select @@`x.y`", "SELECT @@`x.y`"),
        ("select @@global.`x`", "SELECT @@GLOBAL.`x`"),
        ("set @@`global.sql_mode`=1", "SET @@GLOBAL.`sql_mode`=1"),
        ("set @@`session.x`=1", "SET @@SESSION.`x`=1"),
    ] {
        assert_eq!(r(sql), expected, "{sql}");
    }
}

/// Go tests `AsName.L != ""`, so an empty name is no alias.
#[test]
fn an_empty_alias_is_no_alias() {
    for sql in [
        "select a '' from t",
        "select a as '' from t",
        "select a as `` from t",
        "select a from t as ``",
    ] {
        assert_eq!(r(sql), "SELECT `a` FROM `t`", "{sql}");
    }
}

/// Go `ast.GetStmtLabel` (`pkg/parser/ast/ast.go:190`).
#[test]
fn statement_labels_match_go() {
    for (sql, expected) in [
        ("show tables", "Show"),
        ("admin show ddl", "other"),
        ("admin show ddl jobs", "other"),
        ("admin show slow recent 1", "other"),
        ("admin show t next_row_id", "other"),
        ("admin show bdr role", "other"),
        ("call p()", "other"),
        ("trace select 1", "Trace"),
        ("optimize table t", "Optimize"),
        ("shutdown", "Shutdown"),
        ("restart", "other"),
        ("desc t", "DescTable"),
    ] {
        assert_eq!(parse(sql).unwrap().label(), expected, "{sql}");
    }
}
