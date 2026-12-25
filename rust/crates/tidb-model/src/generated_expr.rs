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

//! Parsing and validating expressions persisted in table metadata.
//!
//! Go stores generated-column and partial-index expressions as text, then
//! reparses them as the first field of a synthetic `SELECT`. Name resolution
//! at this boundary validates column names without replacing the name-based
//! AST, which remains stable when a table's physical column offsets change.

use std::collections::HashMap;
use std::fmt;
use std::ops::ControlFlow;

use foldhash::fast::RandomState;
use tidb_ast::{CiString, Expr, QueryStmt, SelectField, Stmt, Visitable, Visitor};

use crate::TableInfo;

/// Parses a metadata expression as the first projection of a synthetic
/// `SELECT`.
///
/// This is Go `pkg/util/generatedexpr.ParseExpression`. In particular, a
/// comma in `expression` starts a second projection; only the first one is
/// returned, matching the source package rather than inventing a stricter
/// single-expression grammar.
pub fn parse_expression(expression: &str) -> Result<Expr, tidb_parser::ParseError> {
    parse_expression_in(expression, None)
}

/// Go master `generatedexpr.ParseExpressionWithSQLMode`: [`parse_expression`]
/// with the parser under `sql_mode`, which is part of the parsing semantics
/// of an expression restored from metadata (materialized view schedules).
pub fn parse_expression_with_sql_mode(
    expression: &str,
    sql_mode: tidb_lexer::SqlMode,
) -> Result<Expr, tidb_parser::ParseError> {
    parse_expression_in(expression, Some(sql_mode))
}

fn parse_expression_in(
    expression: &str,
    sql_mode: Option<tidb_lexer::SqlMode>,
) -> Result<Expr, tidb_parser::ParseError> {
    let sql = format!("select {expression}");
    let first = match sql_mode {
        Some(mode) => Some(tidb_parser::parse_with_sql_mode(&sql, mode)?),
        None => tidb_parser::parse_multi(&sql)?.into_iter().next(),
    };
    let Some(Stmt::Query(query)) = first else {
        return Err(expression_shape_error(&sql));
    };
    let QueryStmt::Select(select) = query.into_inner() else {
        return Err(expression_shape_error(&sql));
    };
    let Some(SelectField::Expr { expr, .. }) = select.fields.into_iter().next() else {
        return Err(expression_shape_error(&sql));
    };
    Ok(expr)
}

fn expression_shape_error(sql: &str) -> tidb_parser::ParseError {
    tidb_parser::ParseError {
        message: "metadata expression did not produce one SELECT expression".to_owned(),
        offset: sql.len(),
        near_offset: sql.len(),
        terror: None,
        text: tidb_parser::ErrorText::Near,
    }
}

/// The first column reference that a table cannot resolve.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolveNameError {
    /// Column spelling from the expression.
    pub column: String,
    /// Table spelling from the metadata.
    pub table: String,
}

impl fmt::Display for ResolveNameError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "can't find column {} in {}",
            self.column, self.table
        )
    }
}

impl std::error::Error for ResolveNameError {}

/// Validates every column reference against `table` and returns the unchanged
/// name-based expression.
///
/// This is Go `pkg/util/generatedexpr.SimpleResolveName`. Column matching is
/// case-insensitive and ignores optional schema/table qualifiers, exactly as
/// the source visitor checks only `ColumnName.Name`.
#[inline]
pub fn simple_resolve_name(
    mut expression: Expr,
    table: &TableInfo,
) -> Result<Expr, ResolveNameError> {
    validate_names(&mut expression, table)?;
    Ok(expression)
}

fn validate_names(expression: &mut Expr, table: &TableInfo) -> Result<(), ResolveNameError> {
    let missing = if let Expr::Column(path) = &*expression {
        let name = path.last().map_or("", |part| part.as_str());
        let key = tidb_mysql::to_lowercase_cow(name);
        (!contains_column(table, &key)).then(|| name.to_owned())
    } else {
        let mut names = ColumnNames::default();
        expression.accept(&mut names);
        names.first_missing(table)
    };
    match missing {
        Some(column) => Err(ResolveNameError {
            column,
            table: table.name.original().to_owned(),
        }),
        None => Ok(()),
    }
}

fn contains_column(table: &TableInfo, key: &str) -> bool {
    table
        .columns
        .visit_deref(|_, column| {
            if column.name.lowercase() == key {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        })
        .is_break()
}

// Keep the first two spellings inline. A third spelling promotes the
// requests to a map keyed by their Go lowercase forms.
#[derive(Default)]
struct ColumnNames {
    first: Option<CiString>,
    second: Option<CiString>,
    many: HashMap<CiString, usize, RandomState>,
}

impl Visitor for ColumnNames {
    fn enter(&mut self, _node: &mut dyn std::any::Any) -> bool {
        false
    }

    fn leave(&mut self, node: &mut dyn std::any::Any) -> bool {
        if let Some(Expr::Column(path)) = node.downcast_ref::<Expr>() {
            self.insert(path.last().map_or("", |part| part.as_str()));
        }
        true
    }
}

impl ColumnNames {
    fn insert(&mut self, name: &str) {
        if self.many.is_empty() {
            for slot in [&mut self.first, &mut self.second] {
                match slot {
                    Some(seen) if seen.original() == name => return,
                    None => {
                        *slot = Some(CiString::from(name));
                        return;
                    }
                    Some(_) => {}
                }
            }
            let first = self.first.take().unwrap();
            let second = self.second.take().unwrap();
            self.many.insert(first, 0);
            self.many.entry(second).or_insert(1);
        }
        let order = self.many.len();
        self.many.entry(CiString::from(name)).or_insert(order);
    }

    fn first_missing(mut self, table: &TableInfo) -> Option<String> {
        if self.many.is_empty() {
            let first = self.first?;
            let Some(second) = self.second else {
                return (!contains_column(table, first.lowercase()))
                    .then(|| first.original().to_owned());
            };
            let mut found_first = false;
            let mut found_second = false;
            let _ = table.columns.visit_deref(|_, column| {
                found_first |= first == column.name;
                found_second |= second == column.name;
                if found_first && found_second {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            });
            return if !found_first {
                Some(first.original().to_owned())
            } else if !found_second {
                Some(second.original().to_owned())
            } else {
                None
            };
        }
        // Stop before trailing nil slots. Retain first-occurrence order for
        // reporting a miss even if the table lists columns in another order.
        let _ = table.columns.visit_deref(|_, column| {
            self.many.remove(&column.name);
            if self.many.is_empty() {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        });
        self.many
            .into_iter()
            .min_by_key(|(_, order)| *order)
            .map(|(name, _)| name.original().to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Go TestParseExpression.
    #[test]
    fn parse_expression_matches_go_test() {
        let parsed = parse_expression("json_extract(a, '$.a')").unwrap();
        let Expr::Func { name, .. } = parsed else {
            panic!("JSON_EXTRACT parses as a function call")
        };
        assert_eq!(name, "json_extract");
    }

    #[test]
    fn resolver_matches_stored_keys_and_keeps_the_first_missing_spelling() {
        let mut name = CiString::new("Original");
        name.merge_spellings(None, Some("i".into()));
        let table = TableInfo {
            name: CiString::new("Source"),
            columns: vec![
                crate::ColumnInfo {
                    name,
                    ..Default::default()
                },
                crate::ColumnInfo {
                    name: CiString::new("Second"),
                    ..Default::default()
                },
            ]
            .into(),
            ..Default::default()
        };
        let parsed = parse_expression("concat(db.t.`İ`, second, I, SECOND) AS v, ignored").unwrap();
        assert_eq!(simple_resolve_name(parsed.clone(), &table).unwrap(), parsed);
        for (sql, first_missing) in [
            ("Original", "Original"),
            ("Second + (i + Missing) + MISSING + other", "Missing"),
            ("missing + I + Other", "missing"),
        ] {
            let error = simple_resolve_name(parse_expression(sql).unwrap(), &table).unwrap_err();
            assert_eq!(error.column, first_missing);
            assert_eq!(error.table, "Source");
        }
    }

    #[test]
    fn resolver_stops_before_a_trailing_nil_column() {
        let table = TableInfo {
            columns: crate::GoSharedPointerSlice::from_nullable(vec![
                Some(crate::ColumnInfo {
                    name: CiString::new("a"),
                    ..Default::default()
                }),
                Some(crate::ColumnInfo {
                    name: CiString::new("b"),
                    ..Default::default()
                }),
                None,
            ]),
            ..Default::default()
        };
        for sql in ["1", "b", "A + a", "B + a + b"] {
            assert!(simple_resolve_name(parse_expression(sql).unwrap(), &table).is_ok());
        }
        assert!(
            std::panic::catch_unwind(|| {
                simple_resolve_name(parse_expression("a + absent").unwrap(), &table)
            })
            .is_err()
        );
    }
}
