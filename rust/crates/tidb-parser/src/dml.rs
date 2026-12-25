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
    DistributeTableStmt, Expr, ImportIntoStmt, ImportSource, InsertStmt,
    StatementPriority, UnaryOp, UpdateKind, UpdateStmt,
};

use crate::{prec, PResult, Parser};
use tidb_lexer::kw;
use tidb_lexer::TokenKind;

impl<'sql> Parser<'sql> {
    pub(crate) fn parse_call(&mut self) -> PResult<tidb_ast::CallStmt> {
        self.expect_kw(kw::CALL)?;
        // Go `ProcedureCall`: a bare name is a word that is no keyword, a
        // qualified one takes any identifier.
        let bare = self.is_plain_name() || self.is_kw(kw::FTS_MATCH_WORD);
        if !bare && !self.is_op_at(1, ".") {
            let named = crate::is_identifier(self.peek()) && !self.is_full_outer_join_at(0);
            return Err(self.err_at(usize::from(named), "expected procedure name after CALL"));
        }
        let mut name = tidb_ast::NamePath::new();
        if self.peek().kind == TokenKind::BuiltinFunc {
            name.push(tidb_ast::Name::new(&*self.bump().text));
        } else {
            name.push(self.parse_identifier_name()?);
        }
        if self.is_op(".") {
            self.advance();
            name.qualify(self.parse_identifier_name()?);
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
        let table = self.parse_table_name()?;
        let partitions = self.parse_partition_opt()?;
        self.expect_kw(kw::RULE)?;
        self.accept_eq();
        let rule = self.parse_string_lit()?;
        self.expect_kw(kw::ENGINE)?;
        self.accept_eq();
        let engine = self.parse_string_lit()?;
        let timeout = if self.is_kw(kw::TIMEOUT) {
            self.advance();
            self.accept_eq();
            self.parse_string_lit()?
        } else {
            String::new()
        };
        Ok(DistributeTableStmt {
            table,
            partitions,
            rule,
            engine,
            timeout,
        })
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
        let table = self.parse_table_name()?;

        let columns_and_user_vars = self.parse_columns_and_user_vars()?;

        let column_assignments = if self.is_kw(kw::SET) {
            self.advance();
            let mut assignments = vec![self.parse_load_data_set_item()?];
            while self.is_op(",") {
                self.advance();
                assignments.push(self.parse_load_data_set_item()?);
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
            if !(self.is_op("(")
                || [kw::SELECT, kw::TABLE, kw::VALUES, kw::WITH].into_iter().any(|word| self.is_kw(word)))
            {
                return Err(self.err_here("expected IMPORT file path or SELECT source"));
            }
            ImportSource::Select(tidb_ast::NodeBox::new(self.parse_query()?))
        };

        let options = self.parse_load_data_options()?;
        if matches!(source, ImportSource::Select(_)) {
            for column in &columns_and_user_vars {
                if let ColumnOrUserVar::UserVar(name) = column {
                    return Err(self.err_action(&format!(
                        "Cannot use user variable({name}) in IMPORT INTO FROM SELECT statement."
                    )));
                }
            }
            if !column_assignments.is_empty() {
                return Err(self.err_action("Cannot use SET clause in IMPORT INTO FROM SELECT statement."));
            }
        }

        Ok(ImportIntoStmt {
            table,
            columns_and_user_vars,
            column_assignments,
            source,
            options,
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
            Some(self.parse_column_name()?)
        } else {
            None
        };
        self.expect_kw(kw::LIMIT)?;
        let limit = self.parse_length_num()?;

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
        } else {
            let with = if self.is_kw(kw::WITH) {
                Some(self.parse_with_clause()?)
            } else {
                None
            };
            if self.is_kw(kw::UPDATE) {
                let mut update = self.parse_update()?;
                update.with = with;
                BatchDml::Update(Box::new(update))
            } else if self.is_kw(kw::DELETE) {
                let mut delete = self.parse_delete()?;
                delete.with = with;
                BatchDml::Delete(Box::new(delete))
            } else {
                return Err(self.err_here("expected INSERT, REPLACE, UPDATE, or DELETE after BATCH"));
            }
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
        let hints = self.parse_optimizer_hints()?;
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
        let table = self.parse_table_name()?;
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
        let mut columns_specified = false;
        let columns = if self.is_insert_source() {
            source = Some(tidb_ast::NodeBox::new(self.parse_query()?));
            Vec::new()
        } else if self.is_op("(") {
            if self.is_op_at(1, "(") {
                return Err(self.err_no_query());
            }
            self.advance();
            columns_specified = true;
            let mut cols = Vec::new();
            if !self.is_op(")") {
                cols.push(self.parse_column_name()?);
                while self.is_op(",") {
                    self.advance();
                    cols.push(self.parse_column_name()?);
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
        } else if self.is_insert_source() {
            source = Some(tidb_ast::NodeBox::new(self.parse_query()?));
        } else if self.is_op("(") {
            return Err(self.err_no_query());
        } else {
            // `VALUE` is an accepted synonym for `VALUES` (real MySQL/TiDB
            // grammar; both restore as `VALUES` — confirmed via `godump
            // restore`).
            if self.is_kw(kw::VALUE) {
                self.advance();
            } else {
                self.expect_kw(kw::VALUES)?;
            }
            rows.push(self.parse_value_row(0)?);
            while self.is_op(",") {
                self.advance();
                let width = rows.last().map_or(0, Vec::len);
                rows.push(self.parse_value_row(width)?);
            }
        }
        let mut aliased = false;
        let (row_alias, column_aliases) =
            if self.is_kw(kw::AS) && (set_syntax || (source.is_none() && !rows.is_empty())) {
                self.advance();
                let alias = self.parse_identifier()?;
                let mut aliases = Vec::new();
                if self.is_op("(") {
                    self.advance();
                    aliases.push(self.parse_identifier()?);
                    while self.is_op(",") {
                        self.advance();
                        aliases.push(self.parse_identifier()?);
                    }
                    self.expect_op(")")?;
                }
                aliased = !alias.is_empty() || !aliases.is_empty();
                // An empty name names no row.
                if alias.is_empty() {
                    (None, Vec::new())
                } else {
                    (Some(alias), aliases)
                }
            } else {
                (None, Vec::new())
            };
        if replace && aliased {
            return Err(if self.at_statement_end() {
                self.err_coded(&crate::parser_errors::ERR_SYNTAX, crate::ddl::SYNTAX_ERROR_TEXT)
            } else {
                self.err_here("REPLACE does not support a row alias")
            });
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
            let mut assignments = vec![self.parse_assignment()?];
            while self.is_op(",") {
                self.advance();
                assignments.push(self.parse_assignment()?);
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
            set_syntax,
            on_duplicate,
            row_alias,
            column_aliases,
            returning,
            replace,
        })
    }

    /// Whether an INSERT's query source starts here, rather than a column
    /// list or `VALUES`.
    pub(crate) fn is_insert_source(&self) -> bool {
        self.is_kw(kw::SELECT)
            || self.is_kw(kw::TABLE)
            || self.is_kw(kw::WITH)
            || (self.is_kw(kw::VALUES) && self.is_kw_at(1, kw::ROW))
            || self.starts_parenthesized_query()
            // No column has the name: a query with its ROW missing.
            || (self.is_op("(") && self.is_kw_at(self.open_parens_len(), kw::VALUES))
    }

    /// Parses `col=val, ...` for `INSERT ... SET`, retaining each LHS as a
    /// typed name path just like Go's `ast.ColumnName`. RHS values remain a
    /// parallel single row; each may be a bare `DEFAULT`.
    fn parse_set_assignment_list(&mut self) -> PResult<(Vec<tidb_ast::NamePath>, Vec<Expr>)> {
        let mut cols = Vec::new();
        let mut vals = Vec::new();
        loop {
            let assignment = self.parse_assignment()?;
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

    fn parse_value_row(&mut self, width: usize) -> PResult<Vec<Expr>> {
        self.expect_op("(")?;
        let mut row = Vec::new();
        if !self.is_op(")") {
            // The rows of a list have one width: the first row grows from one
            // slot, as most are narrow, and the later ones are sized by it.
            row.reserve_exact(width.max(1));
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
        let hints = self.parse_optimizer_hints()?;
        let priority = self.parse_statement_priority();
        let ignore = if self.is_kw(kw::IGNORE) {
            self.advance();
            true
        } else {
            false
        };
        // One plain table is the single-table form; everything else is a
        // join source.
        let (from, comma_join) = self.parse_from_with_comma()?;
        let kind = match from {
            tidb_ast::Join { left: tidb_ast::JoinNode::Table(table), right: None, explicit_parens: false, .. } => {
                UpdateKind::Single(table)
            }
            from => UpdateKind::Multi {
                from: Box::new(from),
                comma_join,
            },
        };
        self.expect_kw(kw::SET)?;
        // Go's `parseAssignment` always routes the RHS through
        // `parseExprOrDefault`, regardless of whether the table reference is
        // single-table, joined, or contains a derived input. Keep the grammar
        // uniform here too; executor support remains its own boundary (for
        // example, derived-table UPDATE is parsed/restored then rejected
        // before mutation).
        let mut assignments = vec![self.parse_assignment()?];
        while self.is_op(",") {
            self.advance();
            assignments.push(self.parse_assignment()?);
        }
        let where_clause = if self.is_kw(kw::WHERE) {
            self.advance();
            Some(self.parse_expr(prec::NONE)?)
        } else {
            None
        };
        // The comma-separated form ends with its WHERE clause.
        let (order_by, limit) = if matches!(&kind, UpdateKind::Multi { comma_join: true, .. }) {
            (Vec::new(), None)
        } else {
            self.parse_dml_order_limit()?
        };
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

    /// Go `LoadDataSetItem`, which takes no `:=`.
    pub(crate) fn parse_load_data_set_item(&mut self) -> PResult<Assignment> {
        let col = self.parse_column_name()?;
        self.expect_op("=")?;
        Ok(Assignment {
            col,
            value: self.parse_expr_or_default()?,
        })
    }

    pub(crate) fn parse_assignment(&mut self) -> PResult<Assignment> {
        let col = self.parse_column_name()?;
        if self.is_op("=") || self.is_op(":=") {
            self.advance();
        } else {
            return Err(self.err_here("expected '=' or ':='"));
        }
        Ok(Assignment {
            col,
            value: self.parse_expr_or_default()?,
        })
    }

    pub(crate) fn parse_delete(&mut self) -> PResult<DeleteStmt> {
        self.parse_delete_with(true)
    }

    /// Go `DeleteFromStmt`, or its `DeleteWithoutUsingStmt` alone when
    /// `using` is false.
    pub(crate) fn parse_delete_with(&mut self, using: bool) -> PResult<DeleteStmt> {
        self.expect_kw(kw::DELETE)?;
        let hints = self.parse_optimizer_hints()?;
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
            // `FROM targets USING join` goes on after its first name with a
            // comma, USING or `.*`; anything else is one table.
            let after_name = if self.is_op_at(1, ".") && !self.is_op_at(2, "*") { 3 } else { 1 };
            if using
                && !self.is_op("*")
                && (self.is_op_at(after_name, ",")
                    || self.is_op_at(after_name, ".")
                    || self.is_kw_at(after_name, kw::USING))
            {
                let targets = self.parse_delete_targets()?;
                self.expect_kw(kw::USING)?;
                let from = Box::new(self.parse_from()?);
                DeleteKind::Multi {
                    targets,
                    using: true,
                    from,
                }
            } else {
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
        // The multi-table forms end with their WHERE clause.
        let (order_by, limit, returning) = if matches!(&kind, DeleteKind::Multi { .. }) {
            (Vec::new(), None, tidb_ast::SelectFieldList::default())
        } else {
            let (order_by, limit) = self.parse_dml_order_limit()?;
            (order_by, limit, self.parse_returning_fields()?)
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
        let count = self.parse_limit_option()?;
        if self.is_op(",") || self.is_kw(kw::OFFSET) {
            return Err(self.err_here("UPDATE/DELETE LIMIT accepts row_count only"));
        }
        Ok(tidb_ast::Limit {
            offset: None,
            count,
        })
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

    /// Go `TableNameOptWild`: `[schema.]table[.*]`.
    fn parse_delete_target(&mut self) -> PResult<tidb_ast::NamePath> {
        let mut name = tidb_ast::name_path([self.parse_identifier_name()?]);
        let mut parts = 1;
        while self.is_op(".") {
            self.advance();
            if self.is_op("*") {
                self.advance();
                break;
            }
            if parts == 2 {
                return Err(self.err_here("expected `*` after the table name"));
            }
            parts += 1;
            name.qualify(self.parse_identifier_name()?);
        }
        Ok(name)
    }
}
