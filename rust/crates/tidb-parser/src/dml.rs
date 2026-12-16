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

//! `INSERT [IGNORE] ... VALUES [ON DUPLICATE KEY UPDATE ...]`, single-table
//! `UPDATE ... SET`, and single-table `DELETE FROM`. Called from
//! `crate::Parser::parse_statement`.

use tidb_ast::{
    Assignment, BatchDml, BatchDmlDryRun, BatchDmlStmt, ColumnOrUserVar, DeleteKind, DeleteStmt,
    DistributeTableStmt, Expr, Hint, ImportIntoStmt, ImportSource, InsertStmt, LoadDataOption,
    StatementPriority, UnaryOp, UpdateKind, UpdateStmt,
};

use crate::{prec, select::parse_hint_comment, PResult, Parser};
use tidb_lexer::kw;
use tidb_lexer::TokenKind;

impl<'sql> Parser<'sql> {
    pub(crate) fn parse_call(&mut self) -> PResult<tidb_ast::CallStmt> {
        self.expect_kw(kw::CALL)?;
        // Directly preserve `admin_query_parser.go::parseCallStmt` instead
        // of reusing the generic three-part column/table path parser. CALL
        // accepts at most `[schema.]procedure`; its first component is an
        // identifier-like token, while the source deliberately consumes the
        // token after `.` without validating its class.
        let first = self.bump();
        let first_name: tidb_ast::Name = match first.kind {
            TokenKind::Ident => tidb_ast::Name::new(&*first.text),
            TokenKind::Keyword if !crate::keyword_token_reserved(&first) => tidb_ast::Name::new(&*first.text),
            TokenKind::Str => self.decode_string(&first.text).into(),
            TokenKind::UserVar if first.text.starts_with("@@") => tidb_ast::Name::new(&*first.text),
            TokenKind::UserVar => self.decode_at_name(&first.text).into(),
            _ => return Err(self.err_here("expected procedure name after CALL")),
        };
        let mut name = tidb_ast::NamePath::new();
        name.push(first_name);
        if self.is_op(".") {
            self.advance();
            if self.at_eof() {
                return Err(self.err_here("expected procedure name after schema"));
            }
            let procedure = self.bump();
            name.push(match procedure.kind {
                TokenKind::Str => self.decode_string(&procedure.text).into(),
                TokenKind::UserVar if procedure.text.starts_with("@@") => {
                    tidb_ast::Name::new(&*procedure.text)
                }
                TokenKind::UserVar => self.decode_at_name(&procedure.text).into(),
                _ => tidb_ast::Name::new(&*procedure.text),
            });
        }
        let mut args = Vec::new();
        if self.is_op("(") {
            self.advance();
            if !self.is_op(")") {
                args.push(self.parse_expr(prec::NONE)?);
                while self.is_op(",") {
                    self.advance();
                    args.push(self.parse_expr(prec::NONE)?);
                }
            }
            self.expect_op(")")?;
        }
        Ok(tidb_ast::CallStmt { name, args })
    }

    pub(crate) fn parse_distribute_table(&mut self) -> PResult<DistributeTableStmt> {
        self.expect_kw(kw::DISTRIBUTE)?;
        self.expect_kw(kw::TABLE)?;
        let table = self.parse_name_path()?;
        let partitions = self.parse_partition_opt()?;
        let rule = self.parse_distribute_string_option("RULE")?;
        let engine = self.parse_distribute_string_option("ENGINE")?;
        let timeout = self.parse_distribute_string_option("TIMEOUT")?;
        if rule.is_none() && engine.is_none() && timeout.is_none() {
            return Err(self.err_here("DISTRIBUTE TABLE requires RULE, ENGINE, or TIMEOUT"));
        }
        Ok(DistributeTableStmt {
            table,
            partitions,
            rule,
            engine,
            timeout,
        })
    }

    fn parse_distribute_string_option(&mut self, name: &str) -> PResult<Option<String>> {
        if !self.is_kw(name) {
            return Ok(None);
        }
        self.advance();
        if self.is_op("=") {
            self.advance();
        }
        if self.peek().kind != TokenKind::Str {
            return Err(self.err_here("DISTRIBUTE TABLE option requires a string"));
        }
        Ok(Some(self.bumped_string()))
    }

    /// Direct Rust translation of Go's `parseImportIntoStmt` in
    /// `pkg/parser/import_brie_parser.go`:
    ///
    /// ```text
    /// IMPORT INTO table [(cols)] [SET ...] FROM 'path' [FORMAT 'fmt'] [WITH opts]
    /// IMPORT INTO table [(cols)] FROM SELECT ...
    /// IMPORT INTO table [(cols)] FROM (SELECT ...)
    /// ```
    ///
    /// The parser owns syntax/restore only. Option semantics and every file
    /// or query import action stay at the executor's explicit Unsupported
    /// boundary; parsing a valid Go statement must not depend on an
    /// incomplete external-storage implementation.
    pub(crate) fn parse_import_into_stmt(&mut self) -> PResult<ImportIntoStmt> {
        self.expect_kw(kw::IMPORT)?;
        self.expect_kw(kw::INTO)?;
        let table = self.parse_name_path()?;

        let columns_and_user_vars = if self.is_op("(") {
            self.advance();
            let mut columns = Vec::new();
            // Go's hand parser accepts the same empty/trailing-comma shape
            // as its `for { item; if !comma { break } }` loop: neither
            // should be tightened incidentally while translating IMPORT.
            while !self.is_op(")") {
                if self.peek().kind == TokenKind::UserVar {
                    let token = self.bump();
                    let Some(name) = token.text.strip_prefix('@') else {
                        return Err(self.err_here("expected an IMPORT user variable"));
                    };
                    // `@@x` is a system variable in expression grammar, but
                    // Go's IMPORT column list accepts only single-@ vars.
                    if name.starts_with('@') {
                        return Err(self.err_here("expected a single-@ IMPORT user variable"));
                    }
                    columns.push(ColumnOrUserVar::UserVar(self.decode_at_name(&token.text)));
                } else {
                    columns.push(ColumnOrUserVar::Column(self.parse_name_or_keyword()?));
                }
                if self.is_op(",") {
                    self.advance();
                } else {
                    break;
                }
            }
            self.expect_op(")")?;
            columns
        } else {
            Vec::new()
        };

        let column_assignments = if self.is_kw(kw::SET) {
            self.advance();
            let mut assignments = vec![self.parse_assignment(false)?];
            while self.is_op(",") {
                self.advance();
                assignments.push(self.parse_assignment(false)?);
            }
            assignments
        } else {
            Vec::new()
        };

        self.expect_kw(kw::FROM)?;
        let source = if self.peek().kind == TokenKind::Str {
            let path = self.bumped_string();
            let format = if self.is_kw(kw::FORMAT) {
                self.advance();
                if self.peek().kind != TokenKind::Str {
                    return Err(self.err_here("expected IMPORT FORMAT string"));
                }
                Some(self.bumped_string())
            } else {
                None
            };
            ImportSource::File { path, format }
        } else {
            let parenthesized = self.is_op("(");
            let query = if parenthesized {
                self.advance();
                // Go's `FROM (SELECT ...)` branch invokes its select parser
                // directly; unlike the unparenthesized source branch it
                // does not admit a leading WITH clause inside these parens.
                if !self.is_kw(kw::SELECT) {
                    return Err(self.err_here("expected SELECT after IMPORT FROM ("));
                }
                let query = self.parse_select_or_setopr()?;
                self.expect_op(")")?;
                query
            } else if self.is_kw(kw::WITH) {
                self.parse_with_select()?
            } else if self.is_kw(kw::SELECT) {
                self.parse_select_or_setopr()?
            } else {
                return Err(self.err_here("expected IMPORT file path or SELECT source"));
            };

            // Go rejects these mappings only for a SELECT source. Keep the
            // test here, after the source is known, rather than making the
            // AST represent a semantically impossible combination.
            if columns_and_user_vars
                .iter()
                .any(|column| matches!(column, ColumnOrUserVar::UserVar(_)))
            {
                let message = format!(
                    "Cannot use user variable({}) in IMPORT INTO FROM SELECT statement",
                    columns_and_user_vars
                        .iter()
                        .find_map(|column| match column {
                            ColumnOrUserVar::UserVar(name) => Some(name.as_str()),
                            ColumnOrUserVar::Column(_) => None,
                        })
                        .expect("user variable was found")
                );
                return Err(self.err_here(&message));
            }
            if !column_assignments.is_empty() {
                return Err(
                    self.err_here("Cannot use SET clause in IMPORT INTO FROM SELECT statement.")
                );
            }
            ImportSource::Select {
                query: tidb_ast::NodeBox::new(query),
                parenthesized,
            }
        };

        let options = if self.is_kw(kw::WITH) {
            self.advance();
            let mut options = vec![self.parse_import_option()?];
            while self.is_op(",") {
                self.advance();
                options.push(self.parse_import_option()?);
            }
            options
        } else {
            Vec::new()
        };

        Ok(ImportIntoStmt {
            table,
            columns_and_user_vars,
            column_assignments,
            source,
            options,
        })
    }

    /// Go's `LoadDataOpt`: a raw lowercased option name plus an optional
    /// `SignedLiteral` payload. It intentionally does not validate known
    /// option names; that is import-job semantic validation, not grammar.
    fn parse_import_option(&mut self) -> PResult<LoadDataOption> {
        let token = self.peek().clone();
        if !matches!(token.kind, TokenKind::Ident | TokenKind::Keyword) {
            return Err(self.err_here("expected IMPORT option name"));
        }
        self.advance();
        let value = if self.is_op("=") || self.is_op(":=") {
            self.advance();
            Some(self.parse_import_signed_literal()?)
        } else {
            None
        };
        Ok(LoadDataOption {
            name: token.text.to_ascii_lowercase(),
            value,
        })
    }

    /// Go's `SignedLiteral` production used only by IMPORT options:
    /// literals, or `+`/`-` directly followed by a numeric literal. Parse at
    /// unary precedence after checking the first token, so a general binary
    /// expression cannot accidentally enter this literal-only grammar.
    pub(crate) fn parse_import_signed_literal(&mut self) -> PResult<Expr> {
        if self.is_op("+") || self.is_op("-") {
            let operator = if self.is_op("+") {
                UnaryOp::Plus
            } else {
                UnaryOp::Minus
            };
            self.advance();
            if !matches!(
                self.peek().kind,
                TokenKind::IntLit | TokenKind::FloatLit | TokenKind::DecLit
            ) {
                return Err(self.err_here("expected numeric IMPORT option literal"));
            }
            return Ok(Expr::Unary(
                operator,
                Box::new(self.parse_expr(prec::UNARY)?),
            ));
        }
        if !matches!(
            self.peek().kind,
            TokenKind::IntLit
                | TokenKind::FloatLit
                | TokenKind::DecLit
                | TokenKind::Str
                | TokenKind::CharsetIntroducer
                | TokenKind::HexLit
                | TokenKind::BitLit
        ) && !(self.is_kw(kw::NULL) || self.is_kw(kw::TRUE) || self.is_kw(kw::FALSE))
        {
            return Err(self.err_here("expected IMPORT option literal"));
        }
        self.parse_expr(prec::UNARY)
    }

    /// Parses TiDB's non-transactional DML wrapper directly from
    /// `pkg/parser/dml_parser.go`'s `parseNonTransactionalDMLStmt`:
    /// `BATCH [ON column] LIMIT N [DRY RUN [QUERY]] <DML>`.
    ///
    /// The inner grammar is deliberately restricted to the three
    /// `ShardableDMLStmt` families Go accepts, so nested BATCH and arbitrary
    /// statements never become accepted merely because the outer syntax did.
    pub(crate) fn parse_batch_dml(&mut self) -> PResult<BatchDmlStmt> {
        self.expect_kw(kw::BATCH)?;
        let shard_column = if self.is_kw(kw::ON) {
            self.advance();
            Some(self.parse_name_path()?)
        } else {
            None
        };
        self.expect_kw(kw::LIMIT)?;
        let limit_token = self.peek().clone();
        if limit_token.kind != tidb_lexer::TokenKind::IntLit {
            return Err(self.err_here("expected BATCH LIMIT integer"));
        }
        self.advance();
        let limit = limit_token
            .text
            .parse::<u64>()
            .map_err(|_| self.err_here("BATCH LIMIT integer is out of range"))?;

        let dry_run = if self.is_kw(kw::DRY) {
            self.advance();
            self.expect_kw(kw::RUN)?;
            if self.is_kw(kw::QUERY) {
                self.advance();
                BatchDmlDryRun::Query
            } else {
                BatchDmlDryRun::SplitDml
            }
        } else {
            BatchDmlDryRun::None
        };

        let dml = if self.is_kw(kw::INSERT) || self.is_kw(kw::REPLACE) {
            BatchDml::Insert(Box::new(self.parse_insert()?))
        } else if self.is_kw(kw::UPDATE) {
            BatchDml::Update(Box::new(self.parse_update()?))
        } else if self.is_kw(kw::DELETE) {
            BatchDml::Delete(Box::new(self.parse_delete()?))
        } else {
            return Err(self.err_here("expected INSERT, REPLACE, UPDATE, or DELETE after BATCH"));
        };

        Ok(BatchDmlStmt {
            shard_column,
            limit,
            dry_run,
            dml,
        })
    }

    pub(crate) fn parse_insert(&mut self) -> PResult<InsertStmt> {
        // `REPLACE` shares the entire `INSERT ... VALUES` grammar (real
        // TiDB uses the same `InsertStmt` node with `IsReplace`), so it's
        // parsed here rather than as a separate statement — it just never
        // carries `IGNORE` or `ON DUPLICATE KEY UPDATE`.
        let replace = self.is_kw(kw::REPLACE);
        if replace {
            self.advance();
        } else {
            self.expect_kw(kw::INSERT)?;
        }
        let hints = self.parse_dml_hints()?;
        let priority = self.parse_statement_priority();
        let ignore = if !replace && self.is_kw(kw::IGNORE) {
            self.advance();
            true
        } else {
            false
        };
        if self.is_kw(kw::INTO) {
            self.advance();
        }
        let table = self.parse_name_path()?;
        // `PARTITION (...)` comes right after the table name, before the
        // column list (confirmed via `godump restore`; the reverse order
        // is a genuine `ParseError`).
        let partitions = self.parse_partition_opt()?;
        // Optional explicit column list. The one ambiguity at this boundary
        // is real TiDB's parenthesized query source: `INSERT INTO t (SELECT
        // ...)` is NOT a column list. Keep that source in InsertStmt rather
        // than flattening its SQL so execution still uses the normal typed
        // INSERT ... SELECT path.
        let mut source = None;
        let mut source_parenthesized = false;
        let mut columns_specified = false;
        let columns = if self.is_parenthesized_insert_source() {
            source = Some(self.parse_parenthesized_insert_source()?);
            source_parenthesized = true;
            Vec::new()
        } else if self.is_op("(") {
            self.advance();
            columns_specified = true;
            let mut cols = Vec::new();
            if !self.is_op(")") {
                cols.push(self.parse_name_path()?);
                while self.is_op(",") {
                    self.advance();
                    cols.push(self.parse_name_path()?);
                }
            }
            self.expect_op(")")?;
            cols
        } else {
            Vec::new()
        };
        // The values come in one of three mutually-exclusive forms:
        //   - `SET col=val, ...` — assignment form, stored as typed
        //     `set_columns` paths + a single `rows` entry (the RHS values),
        //     with `set_syntax` marking it for restore. Cannot co-occur with
        //     an explicit `(col, ...)` list.
        //   - `[VALUE[S]] (...)`, ... — literal row list.
        //   - `SELECT`/`UNION`/`WITH` — a query source (task #140).
        let mut rows = Vec::new();
        let mut set_syntax = false;
        let mut set_columns = Vec::new();
        if source.is_some() {
            // The parenthesized source was consumed at the table/column-list
            // boundary above. Only the trailing ON DUPLICATE clause remains.
        } else if self.is_kw(kw::SET) {
            if columns_specified {
                return Err(self.err_here("INSERT column list cannot be followed by SET"));
            }
            self.advance();
            set_syntax = true;
            let (set_cols, set_vals) = self.parse_set_assignment_list()?;
            set_columns = set_cols;
            rows.push(set_vals);
        } else if self.is_kw(kw::WITH) {
            // Go's InsertStmt has no separate CTE field: `WITH` belongs to
            // its typed query source (`InsertStmt.Select`). Keep that same
            // ownership boundary by reusing the shared query parser rather
            // than making INSERT carry a text-only prefix.
            source = Some(tidb_ast::NodeBox::new(self.parse_with_select()?));
        } else if self.is_kw(kw::SELECT) {
            source = Some(tidb_ast::NodeBox::new(self.parse_select_or_setopr()?));
        } else if self.is_kw(kw::TABLE) {
            source = Some(tidb_ast::NodeBox::new(tidb_ast::QueryStmt::Select(
                Box::new(self.parse_table_statement()?),
            )));
        } else if self.is_parenthesized_insert_source() {
            source = Some(self.parse_parenthesized_insert_source()?);
            source_parenthesized = true;
        } else {
            // `VALUE` is an accepted synonym for `VALUES` (real MySQL/TiDB
            // grammar; both restore as `VALUES` — confirmed via `godump
            // restore`).
            if self.is_kw(kw::VALUE) {
                self.advance();
            } else {
                self.expect_kw(kw::VALUES)?;
            }
            rows.push(self.parse_value_row()?);
            while self.is_op(",") {
                self.advance();
                rows.push(self.parse_value_row()?);
            }
        }
        let (row_alias, column_aliases) =
            if self.is_kw(kw::AS) && (set_syntax || (source.is_none() && !rows.is_empty())) {
                self.advance();
                let alias = self.parse_name()?;
                let mut aliases = Vec::new();
                if self.is_op("(") {
                    self.advance();
                    aliases.push(self.parse_name()?);
                    while self.is_op(",") {
                        self.advance();
                        aliases.push(self.parse_name()?);
                    }
                    self.expect_op(")")?;
                }
                (Some(alias), aliases)
            } else {
                (None, Vec::new())
            };
        if replace && row_alias.is_some() {
            return Err(self.err_here("REPLACE does not support a row alias"));
        }
        // `REPLACE` never carries `ON DUPLICATE KEY UPDATE`.
        let on_duplicate = if !replace && self.is_kw(kw::ON) {
            self.advance();
            self.expect_kw(kw::DUPLICATE)?;
            self.expect_kw(kw::KEY)?;
            self.expect_kw(kw::UPDATE)?;
            // Go routes this through `parseAssignment`, whose RHS is
            // `parseExprOrDefault`: `col=DEFAULT` is legal here just as it
            // is in INSERT VALUES/SET and a single-table UPDATE.
            let mut assignments = vec![self.parse_assignment(true)?];
            while self.is_op(",") {
                self.advance();
                assignments.push(self.parse_assignment(true)?);
            }
            assignments
        } else {
            Vec::new()
        };
        let returning = if replace {
            tidb_ast::SelectFieldList::default()
        } else {
            self.parse_returning_fields()?
        };
        Ok(InsertStmt {
            hints: hints.into(),
            priority,
            ignore,
            table,
            partitions,
            columns,
            columns_specified,
            set_columns,
            rows,
            source,
            source_parenthesized,
            set_syntax,
            on_duplicate,
            row_alias,
            column_aliases,
            returning,
            replace,
        })
    }

    /// Go's `parseInsertStmt` accepts a result-set source inside one pair of
    /// INSERT-owned parentheses both immediately after the target table and
    /// after an explicit target-column list. Restrict this leaf to the
    /// already typed SELECT/WITH result-set family.
    fn is_parenthesized_insert_source(&self) -> bool {
        self.is_op("(") && (self.is_kw_at(1, kw::SELECT) || self.is_kw_at(1, kw::WITH))
    }

    fn parse_parenthesized_insert_source(
        &mut self,
    ) -> PResult<tidb_ast::NodeBox<tidb_ast::QueryStmt>> {
        self.expect_op("(")?;
        let start = self.peek().offset;
        let source = if self.is_kw(kw::WITH) {
            self.parse_with_select()?
        } else {
            self.parse_select_or_setopr()?
        };
        let end = self.peek().offset;
        let mut source = tidb_ast::NodeBox::new(source);
        if end > start {
            let (encoding, text) = self.source_text(&self.source[start..end]);
            source.set_text(encoding, text);
        }
        self.expect_op(")")?;
        Ok(source)
    }

    /// Parses `col=val, ...` for `INSERT ... SET`, retaining each LHS as a
    /// typed name path just like Go's `ast.ColumnName`. RHS values remain a
    /// parallel single row; each may be a bare `DEFAULT`.
    fn parse_set_assignment_list(&mut self) -> PResult<(Vec<tidb_ast::NamePath>, Vec<Expr>)> {
        let mut cols = Vec::new();
        let mut vals = Vec::new();
        loop {
            let assignment = self.parse_assignment(true)?;
            cols.push(assignment.col);
            vals.push(assignment.value);
            if self.is_op(",") {
                self.advance();
            } else {
                break;
            }
        }
        Ok((cols, vals))
    }

    fn parse_value_row(&mut self) -> PResult<Vec<Expr>> {
        self.expect_op("(")?;
        let mut row = Vec::new();
        if !self.is_op(")") {
            // Most INSERT rows are narrow. Reserve exactly the first slot so
            // a one-value row does not pay Vec's default four-Expr growth;
            // Expr is intentionally a rich AST enum, so that slack dominates
            // the source allocation regression's 1,001-row workload.
            row.reserve_exact(1);
            row.push(self.parse_insert_value()?);
            while self.is_op(",") {
                self.advance();
                row.push(self.parse_insert_value()?);
            }
        }
        self.expect_op(")")?;
        Ok(row)
    }

    /// Parses one `INSERT` value: either a bare `DEFAULT` keyword (meaning
    /// "this column's declared default", represented by the dedicated
    /// default node and restored as the bare keyword) or an arbitrary expression. A
    /// `DEFAULT(col)` with
    /// parens is a normal expression handled by `parse_expr`, NOT
    /// intercepted here.
    fn parse_insert_value(&mut self) -> PResult<Expr> {
        self.parse_expr_or_default()
    }

    /// Parses Go `parseExprOrDefault` positions that this parser models:
    /// INSERT value/SET items, ON DUPLICATE KEY UPDATE, and single-table
    /// UPDATE assignments.
    /// `DEFAULT(column)` remains a general expression and is delegated to the
    /// expression parser's dedicated default node.
    pub(crate) fn parse_expr_or_default(&mut self) -> PResult<Expr> {
        if self.is_kw(kw::DEFAULT) && !self.is_op_at(1, "(") {
            self.advance();
            return Ok(Expr::Default(None));
        }
        self.parse_expr(prec::NONE)
    }

    pub(crate) fn parse_update(&mut self) -> PResult<UpdateStmt> {
        self.expect_kw(kw::UPDATE)?;
        let hints = self.parse_dml_hints()?;
        let priority = self.parse_statement_priority();
        let ignore = if self.is_kw(kw::IGNORE) {
            self.advance();
            true
        } else {
            false
        };
        // Single-table `UPDATE tbl SET` vs multi-table `UPDATE join SET`.
        // Parse one table ref and peek: if `SET` follows it's single-table;
        // otherwise a `,`/`JOIN` continues a join source, so rewind and
        // parse the full `FROM`-style join.
        let kind = if self.is_op("(") {
            // A derived table begins with `(`, which cannot enter the
            // single-table `parse_table_ref` probe below. Go parses the full
            // table-reference grammar directly, so route this source-backed
            // shape through the existing typed join tree instead of rejecting
            // it before its `SET` clause can be reached.
            let (from, comma_join) = self.parse_from_with_comma()?;
            UpdateKind::Multi {
                from: Box::new(from),
                comma_join,
            }
        } else {
            let save = self.pos;
            let _ = self.parse_table_ref()?;
            if self.is_kw(kw::SET) {
                self.pos = save;
                UpdateKind::Single(self.parse_table_ref()?)
            } else {
                self.pos = save;
                let (from, comma_join) = self.parse_from_with_comma()?;
                UpdateKind::Multi {
                    from: Box::new(from),
                    comma_join,
                }
            }
        };
        self.expect_kw(kw::SET)?;
        // Go's `parseAssignment` always routes the RHS through
        // `parseExprOrDefault`, regardless of whether the table reference is
        // single-table, joined, or contains a derived input. Keep the grammar
        // uniform here too; executor support remains its own boundary (for
        // example, derived-table UPDATE is parsed/restored then rejected
        // before mutation).
        let mut assignments = vec![self.parse_assignment(true)?];
        while self.is_op(",") {
            self.advance();
            assignments.push(self.parse_assignment(true)?);
        }
        let where_clause = if self.is_kw(kw::WHERE) {
            self.advance();
            Some(self.parse_expr(prec::NONE)?)
        } else {
            None
        };
        let (order_by, limit) = self.parse_dml_order_limit()?;
        if matches!(
            &kind,
            UpdateKind::Multi {
                comma_join: true,
                ..
            }
        ) && (!order_by.is_empty() || limit.is_some())
        {
            return Err(self.err_here("UPDATE comma-join does not allow ORDER BY or LIMIT"));
        }
        let returning = self.parse_returning_fields()?;
        Ok(UpdateStmt {
            with: None,
            hints: hints.into(),
            priority,
            ignore,
            kind,
            assignments,
            where_clause,
            order_by,
            limit,
            returning,
        })
    }

    pub(crate) fn parse_assignment(&mut self, allow_bare_default: bool) -> PResult<Assignment> {
        let col = self.parse_name_path()?;
        if self.is_op("=") || self.is_op(":=") {
            self.advance();
        } else {
            return Err(self.err_here("expected '=' or ':='"));
        }
        let value = if allow_bare_default {
            self.parse_expr_or_default()?
        } else {
            self.parse_expr(prec::NONE)?
        };
        Ok(Assignment { col, value })
    }

    pub(crate) fn parse_delete(&mut self) -> PResult<DeleteStmt> {
        self.expect_kw(kw::DELETE)?;
        let hints = self.parse_dml_hints()?;
        let priority = self.parse_statement_priority();
        let quick = if self.is_kw(kw::QUICK) {
            self.advance();
            true
        } else {
            false
        };
        let ignore = if self.is_kw(kw::IGNORE) {
            self.advance();
            true
        } else {
            false
        };
        let kind = if self.is_kw(kw::FROM) {
            self.advance();
            // Either single-table `FROM tbl` or multi-table `FROM targets
            // USING join`. Parse a name path and peek: a following `,` or
            // `USING` means the multi-table `USING` spelling; otherwise it's
            // an ordinary single-table delete (re-parse the full `TableRef`
            // from the same position, since it may carry an alias/hints).
            let save = self.pos;
            let _ = self.parse_name_path()?;
            if self.is_op(",") || self.is_kw(kw::USING) || (self.is_op(".") && self.is_op_at(1, "*"))
            {
                self.pos = save;
                let targets = self.parse_delete_targets()?;
                self.expect_kw(kw::USING)?;
                let from = Box::new(self.parse_from()?);
                DeleteKind::Multi {
                    targets,
                    using: true,
                    from,
                }
            } else {
                self.pos = save;
                DeleteKind::Single(self.parse_delete_table_ref()?)
            }
        } else {
            // Multi-table `DELETE targets FROM join`.
            let targets = self.parse_delete_targets()?;
            self.expect_kw(kw::FROM)?;
            let from = Box::new(self.parse_from()?);
            DeleteKind::Multi {
                targets,
                using: false,
                from,
            }
        };
        let where_clause = if self.is_kw(kw::WHERE) {
            self.advance();
            Some(self.parse_expr(prec::NONE)?)
        } else {
            None
        };
        let (order_by, limit) = self.parse_dml_order_limit()?;
        if matches!(&kind, DeleteKind::Multi { .. }) && (!order_by.is_empty() || limit.is_some()) {
            return Err(self.err_here("multi-table DELETE does not allow ORDER BY or LIMIT"));
        }
        let returning = if matches!(&kind, DeleteKind::Multi { .. }) {
            tidb_ast::SelectFieldList::default()
        } else {
            self.parse_returning_fields()?
        };
        Ok(DeleteStmt {
            with: None,
            hints: hints.into(),
            priority,
            quick,
            ignore,
            kind,
            where_clause,
            order_by,
            limit,
            returning,
        })
    }

    fn parse_returning_fields(&mut self) -> PResult<tidb_ast::SelectFieldList> {
        if !self.is_kw(kw::RETURNING) {
            return Ok(tidb_ast::SelectFieldList::default());
        }
        self.advance();
        self.parse_select_list()
    }

    pub(crate) fn parse_statement_priority(&mut self) -> StatementPriority {
        if self.is_kw(kw::LOW_PRIORITY) {
            self.advance();
            StatementPriority::Low
        } else if self.is_kw(kw::HIGH_PRIORITY) {
            self.advance();
            StatementPriority::High
        } else if self.is_kw(kw::DELAYED) {
            self.advance();
            StatementPriority::Delayed
        } else {
            StatementPriority::None
        }
    }

    /// Parses the fixed-order `ORDER BY ... LIMIT ...` tail shared by TiDB's
    /// UPDATE and DELETE grammars (`pkg/parser/dml_parser.go`).
    fn parse_dml_order_limit(
        &mut self,
    ) -> PResult<(Vec<tidb_ast::OrderItem>, Option<tidb_ast::Limit>)> {
        let order_by = if self.is_kw(kw::ORDER) {
            self.advance();
            self.expect_kw(kw::BY)?;
            self.parse_order_list()?
        } else {
            Vec::new()
        };
        let limit = if self.is_kw(kw::LIMIT) {
            self.advance();
            Some(self.parse_dml_limit()?)
        } else {
            None
        };
        Ok((order_by, limit))
    }

    /// Parses UPDATE/DELETE's `LIMIT row_count`. Go's DML grammar uses
    /// `LimitClauseSimple`, unlike SELECT: offsets and `OFFSET` are not part
    /// of this production.
    fn parse_dml_limit(&mut self) -> PResult<tidb_ast::Limit> {
        let count = self.parse_expr(prec::NONE)?;
        if self.is_op(",") || self.is_kw(kw::OFFSET) {
            return Err(self.err_here("UPDATE/DELETE LIMIT accepts row_count only"));
        }
        Ok(tidb_ast::Limit {
            offset: None,
            count,
        })
    }

    /// Parses the optional optimizer-hint block immediately after a bindable
    /// DML verb. It reuses SELECT's typed hint parser rather than preserving
    /// raw comment text, matching Go's shared `parseOptHints` call.
    fn parse_dml_hints(&mut self) -> PResult<Vec<Hint>> {
        if self.peek().kind == TokenKind::HintComment {
            let token = self.bump();
            let result =
                parse_hint_comment(&token.text, self.source_line(token.offset), token.offset);
            self.warnings.extend(result.diagnostics);
            Ok(result.hints)
        } else {
            Ok(Vec::new())
        }
    }

    /// Parses a multi-table `DELETE`'s comma-separated target table list
    /// (bare name paths, no aliases). A trailing `.*` (`t1.*`) is accepted
    /// and dropped, matching real TiDB — the target names the table itself.
    fn parse_delete_targets(&mut self) -> PResult<Vec<tidb_ast::NamePath>> {
        let mut targets = vec![self.parse_delete_target()?];
        while self.is_op(",") {
            self.advance();
            targets.push(self.parse_delete_target()?);
        }
        Ok(targets)
    }

    fn parse_delete_target(&mut self) -> PResult<tidb_ast::NamePath> {
        let name = self.parse_name_path()?;
        // `t1.*` — the `.*` is a redundant wildcard on a delete target.
        if self.is_op(".") && self.is_op_at(1, "*") {
            self.advance();
            self.advance();
        }
        Ok(name)
    }
}
