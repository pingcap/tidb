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

//! Top-level SQL statement dispatch, Go's `pkg/parser/stmt_parser.go`.

use tidb_ast::{
    AdminStmt, BeginStmt, CompletionType, DdlStmt, DmlStmt, DropStatsStmt, Expr, LoadStatsStmt,
    PrepareSource, SessionStmt, Stmt, TransactionMode,
};
use tidb_lexer::TokenKind;
use tidb_lexer::kw;

use crate::{prec, PResult, Parser};

impl<'sql> Parser<'sql> {
    // ---- statements ----

    pub(crate) fn is_query_start_at(&self, offset: usize) -> bool {
        self.is_kw_at(offset, kw::SELECT)
            || self.is_kw_at(offset, kw::WITH)
            || self.is_kw_at(offset, kw::TABLE)
            // `VALUES(a)` is the function.
            || (self.is_kw_at(offset, kw::VALUES) && self.is_kw_at(offset + 1, kw::ROW))
    }

    pub(crate) fn starts_parenthesized_query(&self) -> bool {
        let offset = self.open_parens_len();
        offset > 0 && self.is_query_start_at(offset)
    }

    /// The syntax error of parentheses that hold no query, where only a query
    /// can be.
    pub(crate) fn err_no_query(&self) -> crate::ParseError {
        let mut n = self.open_parens_len();
        if self.is_kw_at(n, kw::VALUES) {
            n += 1;
        }
        self.err_at(n, "expected a query")
    }

    /// Whether the parentheses that open here in an expression hold a query:
    /// from the innermost pair out, each inner pair must be followed by the
    /// tail or set operator of the query around it. `((SELECT 1) UNION
    /// SELECT 2)` does, `((SELECT 1) + 1)` does not, and `((SELECT 1))` is a
    /// parenthesized subquery.
    pub(crate) fn starts_subquery(&self) -> bool {
        let depth = self.open_parens_len();
        if depth == 0 || !self.is_query_start_at(depth) {
            return false;
        }
        (1..depth).rev().all(|level| {
            self.matching_paren_offset(level).is_some_and(|close| {
                [
                    kw::ORDER,
                    kw::LIMIT,
                    kw::OFFSET,
                    kw::FETCH,
                    kw::UNION,
                    kw::EXCEPT,
                    kw::INTERSECT,
                ]
                .into_iter()
                .any(|keyword| self.is_kw_at(close + 1, keyword))
            })
        })
    }

    /// Go `HandParser.parseStatement`: the leading word chooses the parser.
    pub(crate) fn parse_statement(&mut self) -> PResult<Stmt> {
        self.skip_semicolons();
        match self.peek().keyword {
            kw::SELECT | kw::TABLE | kw::VALUES => self.parse_query_stmt(),
            kw::INSERT | kw::REPLACE => Ok(dml(DmlStmt::Insert(Box::new(self.parse_insert_stmt()?)))),
            kw::UPDATE => Ok(dml(DmlStmt::Update(Box::new(self.parse_update_stmt()?)))),
            kw::DELETE => Ok(dml(DmlStmt::Delete(Box::new(self.parse_delete_stmt()?)))),
            kw::WITH => {
                let with = self.parse_with_clause()?;
                self.parse_statement_after_with(with)
            }
            kw::LOAD => self.parse_load_stmt(),
            kw::CALL => Ok(dml(DmlStmt::Call(Box::new(self.parse_call_stmt()?)))),
            kw::BATCH => Ok(dml(DmlStmt::Batch(Box::new(self.parse_batch_dml()?)))),
            kw::IMPORT if self.is_kw_at(1, kw::INTO) => {
                Ok(dml(DmlStmt::ImportInto(Box::new(self.parse_import_into_stmt()?))))
            }
            kw::DISTRIBUTE if self.is_kw_at(1, kw::TABLE) => {
                Ok(dml(DmlStmt::DistributeTable(Box::new(self.parse_distribute_table_stmt()?))))
            }
            kw::BEGIN => self.parse_begin_stmt(),
            kw::START if self.is_kw_at(1, kw::TRANSACTION) => self.parse_start_transaction_stmt(),
            kw::COMMIT => {
                self.advance();
                Ok(session(SessionStmt::Commit(self.parse_completion_type()?)))
            }
            kw::ROLLBACK => self.parse_rollback_stmt(),
            kw::SAVEPOINT => {
                self.advance();
                Ok(session(SessionStmt::Savepoint(Box::new(self.parse_identifier()?))))
            }
            kw::RELEASE => {
                self.advance();
                self.expect_kw(kw::SAVEPOINT)?;
                Ok(session(SessionStmt::ReleaseSavepoint(Box::new(self.parse_identifier()?))))
            }
            kw::USE => {
                self.advance();
                // Go's parseUseStmt uses isIdentLike: non-reserved keywords
                // such as PLAN_CACHE are valid bare database names, while
                // reserved grammar words such as SELECT remain errors. Keep
                // this broader slot local to USE rather than widening
                // parse_name globally.
                Ok(session(SessionStmt::Use(self.parse_identifier()?)))
            }
            kw::PREPARE => self.parse_prepare_stmt(),
            kw::EXECUTE => self.parse_execute_stmt(),
            kw::DEALLOCATE if self.is_kw_at(1, kw::PREPARE) => self.parse_deallocate_stmt(),
            kw::SET if !self.names_variable_at(1) && self.is_kw_at(1, kw::CONFIG) => {
                Ok(admin(AdminStmt::SetConfig(Box::new(self.parse_set_config()?))))
            }
            kw::SET if !self.names_variable_at(1) && self.is_kw_at(1, kw::BINDING) => {
                Ok(admin(AdminStmt::SetBinding(Box::new(self.parse_set_binding_stmt()?))))
            }
            kw::SET => Ok(session(self.parse_set_stmt()?)),
            kw::SHOW => Ok(admin(self.parse_show_stmt()?)),
            kw::EXPLAIN => self.parse_explain_stmt(),
            kw::DESCRIBE | kw::DESC => {
                self.advance();
                // Go gives all three leaders to `parseExplainStmt`. A bare
                // table target is its ShowColumns/`DESC` normal form, while a
                // query, DML, or ALTER target remains an EXPLAIN wrapper even
                // when the source spelling was DESC or DESCRIBE.
                self.parse_explain_tail()
            }
            kw::TRACE => Ok(admin(AdminStmt::Trace(Box::new(self.parse_trace_stmt()?)))),
            kw::DO => Ok(admin(AdminStmt::Do(self.parse_do_stmt()?))),
            kw::CREATE => self.parse_create_stmt(),
            kw::ALTER => self.parse_alter_stmt(),
            kw::DROP => self.parse_drop_stmt(),
            kw::TRUNCATE => {
                // `TRUNCATE [TABLE] name`, one table only; restored with
                // `TABLE` always.
                self.advance();
                if self.is_kw(kw::TABLE) {
                    self.advance();
                }
                Ok(ddl(DdlStmt::TruncateTable(Box::new(self.parse_table_name()?))))
            }
            kw::RENAME if self.is_kw_at(1, kw::TABLE) => {
                Ok(ddl(DdlStmt::RenameTable(Box::new(self.parse_rename_table_stmt()?))))
            }
            kw::RENAME if self.is_kw_at(1, kw::USER) => Ok(admin(self.parse_rename_user_stmt()?)),
            kw::OPTIMIZE => Ok(ddl(DdlStmt::OptimizeTable(Box::new(self.parse_optimize_table_stmt()?)))),
            kw::RECOVER if self.is_kw_at(1, kw::TABLE) => {
                Ok(ddl(DdlStmt::RecoverTable(Box::new(self.parse_recover_table_stmt()?))))
            }
            kw::FLASHBACK => Ok(ddl(self.parse_flashback_stmt()?)),
            kw::LOCK if self.is_kw_at(1, kw::TABLE) || self.is_kw_at(1, kw::TABLES) => {
                Ok(ddl(DdlStmt::LockTables(Box::new(self.parse_lock_tables_stmt()?))))
            }
            kw::LOCK if self.is_kw_at(1, kw::STATS) => {
                Ok(admin(AdminStmt::LockStats(Box::new(self.parse_stats_lock(true)?))))
            }
            kw::UNLOCK if self.is_kw_at(1, kw::TABLE) || self.is_kw_at(1, kw::TABLES) => {
                self.parse_unlock_tables_stmt()?;
                Ok(ddl(DdlStmt::UnlockTables))
            }
            kw::UNLOCK if self.is_kw_at(1, kw::STATS) => {
                Ok(admin(AdminStmt::UnlockStats(Box::new(self.parse_stats_lock(false)?))))
            }
            kw::ANALYZE => self.parse_analyze_stmt(),
            kw::GRANT => {
                if self.is_kw_at(1, kw::PROXY) && !self.is_account_host_at(2) && !self.is_op_at(2, "@") {
                    Ok(admin(AdminStmt::GrantProxy(Box::new(self.parse_grant_proxy_stmt()?))))
                } else {
                    Ok(admin(self.parse_grant_stmt()?))
                }
            }
            kw::REVOKE => Ok(admin(self.parse_revoke_stmt()?)),
            // Go's repair and lock-cleanup statements are DDL nodes.
            kw::ADMIN if self.is_kw_at(1, kw::REPAIR) && self.is_kw_at(2, kw::AFFINITY) => {
                Ok(admin(AdminStmt::RepairAffinityTableGroup(Box::new(
                    self.parse_repair_affinity_table_group_stmt()?,
                ))))
            }
            kw::ADMIN if self.is_kw_at(1, kw::REPAIR) => {
                Ok(ddl(DdlStmt::RepairTable(Box::new(self.parse_repair_table()?))))
            }
            kw::ADMIN
                if self.is_kw_at(1, kw::CLEANUP) && self.is_kw_at(2, kw::TABLE) && self.is_kw_at(3, kw::LOCK) =>
            {
                Ok(ddl(DdlStmt::CleanupTableLock(Box::new(self.parse_admin_cleanup_table_lock()?))))
            }
            kw::ADMIN => Ok(admin(self.parse_admin_stmt()?)),
            kw::SPLIT => Ok(admin(AdminStmt::SplitRegion(Box::new(self.parse_split_region_stmt()?)))),
            kw::FLUSH => Ok(admin(AdminStmt::Flush(Box::new(self.parse_flush_stmt()?)))),
            kw::KILL => Ok(admin(AdminStmt::Kill(Box::new(self.parse_kill_stmt()?)))),
            kw::BINLOG => Ok(admin(AdminStmt::Binlog(Box::new(self.parse_binlog_stmt()?)))),
            kw::RECOMMEND if self.is_kw_at(1, kw::INDEX) => {
                Ok(admin(AdminStmt::RecommendIndex(Box::new(self.parse_recommend_stmt()?))))
            }
            kw::SHUTDOWN | kw::RESTART | kw::HELP => {
                Ok(admin(AdminStmt::ServerControl(Box::new(self.parse_server_control()?))))
            }
            kw::CALIBRATE if self.is_kw_at(1, kw::RESOURCE) => {
                Ok(admin(AdminStmt::CalibrateResource(Box::new(self.parse_calibrate_resource_stmt()?))))
            }
            kw::QUERY if self.is_kw_at(1, kw::WATCH) => Ok(admin(self.parse_query_watch_stmt()?)),
            kw::PLAN if self.is_kw_at(1, kw::REPLAYER) => self.parse_plan_replayer_dump_explain(),
            kw::BACKUP | kw::RESTORE => Ok(admin(AdminStmt::Brie(Box::new(self.parse_brie_stmt()?)))),
            kw::PAUSE | kw::RESUME | kw::STOP if self.is_kw_at(1, kw::BACKUP) => {
                Ok(admin(AdminStmt::Brie(Box::new(self.parse_brie_control()?))))
            }
            kw::PURGE if self.is_kw_at(1, kw::BACKUP) => {
                Ok(admin(AdminStmt::Brie(Box::new(self.parse_purge_backup_logs_stmt()?))))
            }
            kw::TRAFFIC => Ok(admin(AdminStmt::Traffic(Box::new(self.parse_traffic_stmt()?)))),
            kw::CANCEL => self.parse_cancel_stmt(),
            kw::REFRESH if self.is_kw_at(1, kw::STATS) => {
                Ok(admin(AdminStmt::RefreshStats(Box::new(self.parse_refresh_stats()?))))
            }
            kw::PURGE | kw::REFRESH | kw::COMPARE if self.names_materialized_view() => {
                Ok(admin(self.parse_materialized_view_misc_statement()?))
            }
            _ if self.starts_parenthesized_query() => self.parse_query_stmt(),
            _ if self.is_op("(") => Err(self.err_no_query()),
            _ => Err(self.err_statement_head()),
        }
    }

    /// The error of a statement no parser takes, where its words stop leading
    /// one.
    fn err_statement_head(&self) -> crate::ParseError {
        self.err_in_phrases(STATEMENT_HEADS, "unsupported statement in this phase")
    }

    fn parse_query_stmt(&mut self) -> PResult<Stmt> {
        Ok(Stmt::Query(tidb_ast::NodeBox::new(self.parse_select_or_setopr()?)))
    }

    /// Whether `MATERIALIZED VIEW` follows the leading word.
    fn names_materialized_view(&self) -> bool {
        self.is_kw_at(1, kw::MATERIALIZED) && self.is_kw_at(2, kw::VIEW)
    }

    /// Whether `[GLOBAL | SESSION] BINDING` follows the leading word.
    fn names_binding(&self) -> bool {
        let scoped = self.is_kw_at(1, kw::GLOBAL) || self.is_kw_at(1, kw::SESSION);
        self.is_kw_at(1 + usize::from(scoped), kw::BINDING)
    }

    /// Go `parseCreateStmt`.
    fn parse_create_stmt(&mut self) -> PResult<Stmt> {
        match self.peek_n(1).keyword {
            kw::TABLE => {}
            kw::TEMPORARY if self.is_kw_at(2, kw::TABLE) => {}
            kw::GLOBAL if self.is_kw_at(2, kw::TEMPORARY) && self.is_kw_at(3, kw::TABLE) => {}
            kw::BINDING | kw::GLOBAL | kw::SESSION if self.names_binding() => {
                return Ok(admin(AdminStmt::CreateBinding(Box::new(self.parse_create_binding_stmt()?))));
            }
            kw::INDEX => return Ok(ddl(DdlStmt::CreateIndex(Box::new(self.parse_create_index_stmt()?)))),
            kw::UNIQUE | kw::FULLTEXT | kw::SPATIAL | kw::VECTOR | kw::COLUMNAR
                if self.is_kw_at(2, kw::INDEX) =>
            {
                return Ok(ddl(DdlStmt::CreateIndex(Box::new(self.parse_create_index_stmt()?))));
            }
            kw::DATABASE | kw::SCHEMA => {
                let (if_not_exists, name, options) = self.parse_create_database_stmt()?;
                return Ok(ddl(DdlStmt::CreateDatabase { if_not_exists, name, options }));
            }
            kw::SEQUENCE => return Ok(ddl(DdlStmt::CreateSequence(Box::new(self.parse_create_sequence_stmt()?)))),
            kw::MATERIALIZED if self.names_materialized_view() => {
                return Ok(ddl(self.parse_materialized_view_ddl_statement()?));
            }
            kw::MASKING if self.is_kw_at(2, kw::POLICY) => {
                return Ok(ddl(self.parse_create_masking_policy_stmt()?));
            }
            kw::AFFINITY => {
                return Ok(ddl(DdlStmt::CreateAffinityTableGroup(Box::new(
                    self.parse_create_affinity_table_group_stmt()?,
                ))));
            }
            kw::PLACEMENT if self.is_kw_at(2, kw::POLICY) => return Ok(ddl(DdlStmt::CreatePlacementPolicy(Box::new(self.parse_create_placement_policy_stmt()?)))),
            kw::OR if self.is_kw_at(2, kw::REPLACE) => {
                return match self.peek_n(3).keyword {
                    kw::MASKING if self.is_kw_at(4, kw::POLICY) => {
                        Ok(ddl(self.parse_create_masking_policy_stmt()?))
                    }
                    kw::PLACEMENT if self.is_kw_at(4, kw::POLICY) => Ok(ddl(DdlStmt::CreatePlacementPolicy(Box::new(self.parse_create_placement_policy_stmt()?)))),
                    kw::MASKING | kw::PLACEMENT => Err(self.err_statement_head()),
                    _ => Ok(ddl(DdlStmt::CreateView(Box::new(self.parse_create_view_stmt()?)))),
                };
            }
            kw::VIEW | kw::ALGORITHM | kw::DEFINER | kw::SQL => return Ok(ddl(DdlStmt::CreateView(Box::new(self.parse_create_view_stmt()?)))),
            kw::RESOURCE if self.is_kw_at(2, kw::GROUP) => {
                return Ok(ddl(DdlStmt::CreateResourceGroup(Box::new(self.parse_create_resource_group_stmt()?))));
            }
            kw::USER | kw::ROLE => return Ok(admin(self.parse_create_user_or_role()?)),
            kw::PROCEDURE => {
                return Ok(admin(AdminStmt::CreateProcedure(Box::new(self.parse_create_procedure_stmt()?))));
            }
            kw::STATISTICS => {
                return Ok(admin(AdminStmt::CreateStatistics(Box::new(self.parse_create_statistics_stmt()?))));
            }
            _ => return Err(self.err_statement_head()),
        }
        Ok(ddl(DdlStmt::CreateTable(Box::new(self.parse_create_table_stmt()?))))
    }

    /// Go `parseAlterStmt`.
    fn parse_alter_stmt(&mut self) -> PResult<Stmt> {
        match self.peek_n(1).keyword {
            // `ALTER IGNORE` continues with TABLE only: `parse_alter_table_stmt`
            // fails at the word after it.
            kw::TABLE | kw::IGNORE => self.parse_alter_table_stmt(),
            kw::DATABASE | kw::SCHEMA => {
                let (name, options) = self.parse_alter_database_stmt()?;
                Ok(ddl(DdlStmt::AlterDatabase { name, options }))
            }
            kw::SEQUENCE => Ok(ddl(DdlStmt::AlterSequence(Box::new(self.parse_alter_sequence_stmt()?)))),
            kw::INSTANCE => Ok(admin(AdminStmt::AlterInstance(Box::new(self.parse_alter_instance_stmt()?)))),
            kw::RANGE => Ok(admin(AdminStmt::AlterRange(Box::new(self.parse_alter_range_stmt()?)))),
            kw::USER => Ok(admin(AdminStmt::AlterUser(Box::new(crate::user::parse_alter_user_stmt(self)?)))),
            kw::MATERIALIZED if self.names_materialized_view() => {
                Ok(ddl(self.parse_materialized_view_ddl_statement()?))
            }
            kw::PLACEMENT if self.is_kw_at(2, kw::POLICY) => {
                Ok(ddl(DdlStmt::AlterPlacementPolicy(Box::new(self.parse_alter_placement_policy_stmt()?))))
            }
            kw::RESOURCE if self.is_kw_at(2, kw::GROUP) => {
                Ok(ddl(DdlStmt::AlterResourceGroup(Box::new(self.parse_alter_resource_group_stmt()?))))
            }
            _ => Err(self.err_statement_head()),
        }
    }

    /// Go `parseDropStmt`.
    fn parse_drop_stmt(&mut self) -> PResult<Stmt> {
        match self.peek_n(1).keyword {
            kw::TABLE | kw::TABLES => self.parse_drop_table_stmt(),
            kw::TEMPORARY if self.is_kw_at(2, kw::TABLE) || self.is_kw_at(2, kw::TABLES) => {
                self.parse_drop_table_stmt()
            }
            kw::GLOBAL
                if self.is_kw_at(2, kw::TEMPORARY)
                    && (self.is_kw_at(3, kw::TABLE) || self.is_kw_at(3, kw::TABLES)) =>
            {
                self.parse_drop_table_stmt()
            }
            kw::BINDING | kw::GLOBAL | kw::SESSION if self.names_binding() => {
                Ok(admin(AdminStmt::DropBinding(Box::new(self.parse_drop_binding_stmt()?))))
            }
            kw::INDEX => self.parse_drop_index_stmt(),
            kw::HYPO if self.is_kw_at(2, kw::INDEX) => self.parse_drop_index_stmt(),
            kw::VIEW => self.parse_drop_view(),
            kw::DATABASE | kw::SCHEMA => {
                self.advance(); // DROP
                self.advance(); // DATABASE / SCHEMA
                let if_exists = self.parse_if_exists()?;
                Ok(ddl(DdlStmt::DropDatabase { if_exists, name: self.parse_identifier()? }))
            }
            kw::SEQUENCE => Ok(ddl(DdlStmt::DropSequence(Box::new(self.parse_drop_sequence_stmt()?)))),
            kw::MATERIALIZED if self.names_materialized_view() => {
                Ok(ddl(self.parse_materialized_view_ddl_statement()?))
            }
            kw::AFFINITY => Ok(ddl(DdlStmt::DropAffinityTableGroup(Box::new(
                self.parse_drop_affinity_table_group_stmt()?,
            )))),
            kw::PLACEMENT if self.is_kw_at(2, kw::POLICY) => {
                Ok(ddl(DdlStmt::DropPlacementPolicy(Box::new(self.parse_drop_placement_policy_stmt()?))))
            }
            kw::RESOURCE if self.is_kw_at(2, kw::GROUP) => {
                Ok(ddl(DdlStmt::DropResourceGroup(Box::new(self.parse_drop_resource_group_stmt()?))))
            }
            kw::USER | kw::ROLE => Ok(admin(self.parse_drop_user_or_role()?)),
            kw::PROCEDURE => Ok(admin(AdminStmt::DropProcedure(Box::new(self.parse_drop_procedure_stmt()?)))),
            kw::PREPARE => self.parse_deallocate_stmt(),
            kw::STATISTICS => {
                self.advance(); // DROP
                self.advance(); // STATISTICS
                Ok(admin(AdminStmt::DropStatistics(self.parse_identifier()?)))
            }
            kw::STATS => self.parse_drop_stats_stmt(),
            _ => Err(self.err_statement_head()),
        }
    }

    fn parse_drop_table_stmt(&mut self) -> PResult<Stmt> {
        Ok(ddl(DdlStmt::DropTable(Box::new(self.parse_drop_table()?))))
    }

    fn parse_drop_index_stmt(&mut self) -> PResult<Stmt> {
        Ok(ddl(DdlStmt::DropIndex(Box::new(self.parse_drop_index()?))))
    }

    fn parse_drop_view(&mut self) -> PResult<Stmt> {
        self.advance(); // DROP
        self.advance(); // VIEW
        let if_exists = self.parse_if_exists()?;
        let mut names = vec![self.parse_table_name()?];
        while self.is_op(",") {
            self.advance();
            names.push(self.parse_table_name()?);
        }
        if self.is_kw(kw::RESTRICT) || self.is_kw(kw::CASCADE) {
            self.advance();
        }
        Ok(ddl(DdlStmt::DropView { if_exists, names }))
    }

    /// Go `parseDropStatsStmt`.
    fn parse_drop_stats_stmt(&mut self) -> PResult<Stmt> {
        self.advance(); // DROP
        self.advance(); // STATS
        let mut tables = vec![self.parse_table_name()?];
        while self.is_op(",") {
            self.advance();
            tables.push(self.parse_table_name()?);
        }
        // GLOBAL or PARTITION follows one table only.
        let single = tables.len() == 1;
        let global = if single && self.is_kw(kw::GLOBAL) {
            self.advance();
            // Go `ErrWarnDeprecatedSyntax` (1287).
            self.warn_coded(&crate::parser_errors::ERR_WARN_DEPRECATED_SYNTAX, "'DROP STATS ... GLOBAL' is deprecated and will be removed in a future release. Please use DROP STATS ... instead");
            true
        } else {
            false
        };
        let mut partitions = Vec::new();
        if single && !global && self.is_kw(kw::PARTITION) {
            self.advance();
            partitions = self.parse_identifier_list()?;
            // Go `ErrWarnDeprecatedSyntaxNoReplacement` (1681).
            self.warn_coded(&crate::parser_errors::ERR_WARN_DEPRECATED_SYNTAX_NO_REPLACEMENT, "'DROP STATS ... PARTITION ...' is deprecated and will be removed in a future release.");
        }
        Ok(admin(AdminStmt::DropStats(Box::new(DropStatsStmt { tables, global, partitions }))))
    }

    /// Go `parseLoadStatsStmt` and `parseLoadDataStmt`.
    fn parse_load_stmt(&mut self) -> PResult<Stmt> {
        if self.is_kw_at(1, kw::DATA) {
            return Ok(dml(DmlStmt::LoadData(Box::new(self.parse_load_data_stmt()?))));
        }
        if !self.is_kw_at(1, kw::STATS) {
            return Err(self.err_statement_head());
        }
        self.advance(); // LOAD
        self.advance(); // STATS
        if self.peek().kind != TokenKind::Str {
            return Err(self.err_here("expected LOAD STATS path string"));
        }
        Ok(admin(AdminStmt::LoadStats(Box::new(LoadStatsStmt { path: self.bumped_string() }))))
    }

    /// Go `parseAnalyzeTableStmt`.
    fn parse_analyze_stmt(&mut self) -> PResult<Stmt> {
        let options = usize::from(self.is_kw_at(1, kw::NO_WRITE_TO_BINLOG) || self.is_kw_at(1, kw::LOCAL));
        if self.is_kw_at(1 + options, kw::INCREMENTAL) {
            return Ok(admin(AdminStmt::AnalyzeIncremental(Box::new(self.parse_analyze_incremental()?))));
        }
        Ok(admin(AdminStmt::AnalyzeTable(Box::new(self.parse_analyze_table_stmt()?))))
    }

    /// Go `parseCancelStmt`.
    fn parse_cancel_stmt(&mut self) -> PResult<Stmt> {
        match self.peek_n(1).keyword {
            kw::DISTRIBUTION if self.is_kw_at(2, kw::JOB) => {
                Ok(admin(AdminStmt::CancelDistributionJob(self.parse_cancelled_job_id()?)))
            }
            kw::IMPORT if self.is_kw_at(2, kw::JOB) => {
                Ok(admin(AdminStmt::CancelImportJob(self.parse_cancelled_job_id()?)))
            }
            kw::TRAFFIC => {
                self.advance(); // CANCEL
                Ok(admin(self.parse_traffic_jobs(tidb_ast::TrafficStmt::CancelJobs)?))
            }
            kw::MATERIALIZED if self.names_materialized_view() => {
                Ok(admin(self.parse_materialized_view_misc_statement()?))
            }
            kw::BR => Ok(admin(AdminStmt::Brie(Box::new(self.parse_cancel_brie()?)))),
            _ => Err(self.err_statement_head()),
        }
    }

    /// `CANCEL <kind> JOB <id>`'s id.
    fn parse_cancelled_job_id(&mut self) -> PResult<i64> {
        self.advance(); // CANCEL
        self.advance(); // the job's kind
        self.advance(); // JOB
        self.parse_int64_num()
    }

    /// Go `parseShowStmt`.
    fn parse_show_stmt(&mut self) -> PResult<AdminStmt> {
        let show = match self.peek_n(1).keyword {
            kw::CREATE if self.is_kw_at(2, kw::USER) => {
                let mut show = tidb_ast::ShowStmt::new(tidb_ast::ShowStmtType::CreateUser);
                show.user = Some(crate::user::parse_show_create_user(self)?);
                show
            }
            kw::GRANTS => self.parse_show_grants()?,
            kw::BINDINGS => self.parse_show_bindings()?,
            kw::GLOBAL | kw::SESSION if self.is_kw_at(2, kw::BINDINGS) => self.parse_show_bindings()?,
            kw::TRAFFIC => {
                self.advance(); // SHOW
                return self.parse_traffic_jobs(tidb_ast::TrafficStmt::ShowJobs);
            }
            kw::BR | kw::BACKUP => return Ok(AdminStmt::Brie(Box::new(self.parse_show_brie()?))),
            _ => return self.parse_show_inspection(),
        };
        Ok(AdminStmt::Show(Box::new(show)))
    }

    /// Go `parseBeginStmt` of `BEGIN`.
    fn parse_begin_stmt(&mut self) -> PResult<Stmt> {
        self.advance();
        // Go's hand parser (`parseBeginStmt`) carries an explicit
        // PESSIMISTIC/OPTIMISTIC token in `ast.BeginStmt.Mode`; it is
        // not merely execution metadata because AST restore preserves
        // the selected `BEGIN` spelling.
        let mode = if self.is_kw(kw::OPTIMISTIC) {
            self.advance();
            TransactionMode::Optimistic
        } else if self.is_kw(kw::PESSIMISTIC) {
            self.advance();
            TransactionMode::Pessimistic
        } else {
            TransactionMode::Default
        };
        Ok(session(SessionStmt::Begin(Box::new(BeginStmt { mode, ..BeginStmt::default() }))))
    }

    /// Go `parseBeginStmt` of `START TRANSACTION`.
    fn parse_start_transaction_stmt(&mut self) -> PResult<Stmt> {
        self.advance(); // START
        self.advance(); // TRANSACTION
        let mut begin = BeginStmt::default();
        if self.is_kw(kw::READ) {
            self.advance();
            if self.is_kw(kw::WRITE) {
                self.advance();
            } else {
                self.expect_kw(kw::ONLY)?;
                begin.read_only = true;
                if self.is_kw(kw::AS_OF) {
                    self.advance();
                    self.expect_kw(kw::TIMESTAMP)?;
                    begin.as_of = Some(self.parse_expression(prec::NONE)?);
                }
            }
        } else if self.is_kw(kw::WITH) {
            self.advance();
            if self.is_kw(kw::CONSISTENT) {
                self.advance();
                self.expect_kw(kw::SNAPSHOT)?;
            } else {
                self.expect_kw(kw::CAUSAL)?;
                self.expect_kw(kw::CONSISTENCY)?;
                self.expect_kw(kw::ONLY)?;
                begin.causal_consistency_only = true;
            }
        }
        Ok(session(SessionStmt::Begin(Box::new(begin))))
    }

    /// Go `parseRollbackStmt`.
    fn parse_rollback_stmt(&mut self) -> PResult<Stmt> {
        self.advance();
        if !self.is_kw(kw::TO) {
            let completion = self.parse_completion_type()?;
            return Ok(session(SessionStmt::Rollback { savepoint: None, completion }));
        }
        self.expect_kw(kw::TO)?;
        // `ROLLBACK TO savepoint` alone names a savepoint `savepoint`.
        if self.is_kw(kw::SAVEPOINT) && crate::is_identifier(self.peek_n(1)) {
            self.advance();
        }
        let name = self.parse_identifier()?;
        Ok(session(SessionStmt::Rollback {
            // An empty name rolls everything back.
            savepoint: Some(name).filter(|name| !name.is_empty()),
            completion: CompletionType::Default,
        }))
    }

    /// Go `parsePrepareStmt`.
    fn parse_prepare_stmt(&mut self) -> PResult<Stmt> {
        self.advance();
        let name = self.parse_identifier()?;
        self.expect_kw(kw::FROM)?;
        let source = if self.at_user_variable() {
            PrepareSource::Var(self.bumped_at_name())
        } else if self.peek().kind == TokenKind::Str {
            PrepareSource::Sql(self.bumped_string())
        } else {
            return Err(self.err_here("expected a string or @variable after FROM"));
        };
        Ok(session(SessionStmt::Prepare { name, source }))
    }

    /// Go `parseExecuteStmt`.
    fn parse_execute_stmt(&mut self) -> PResult<Stmt> {
        self.advance();
        // Go's `parseExecuteStmt` uses its ident-like `parseName`
        // production, so a non-reserved keyword is a valid prepared
        // statement name here (unlike generic strict identifier slots).
        let name = self.parse_identifier()?;
        let mut using = Vec::new();
        if self.is_kw(kw::USING) {
            self.advance();
            loop {
                if !self.at_user_variable() {
                    return Err(self.err_here("expected an @variable in USING"));
                }
                using.push(Expr::UserVar(self.bumped_at_name()));
                if self.is_op(",") {
                    self.advance();
                } else {
                    break;
                }
            }
        }
        Ok(session(SessionStmt::Execute { name, using }))
    }

    /// Go `parseDeallocateStmt`, and `DROP PREPARE`.
    fn parse_deallocate_stmt(&mut self) -> PResult<Stmt> {
        self.advance(); // DEALLOCATE / DROP
        self.advance(); // PREPARE
        Ok(session(SessionStmt::Deallocate(self.parse_identifier()?)))
    }

    /// The UPDATE, DELETE or query a WITH clause leads. The CTEs of an UPDATE
    /// or DELETE belong to the statement itself (Go `UpdateStmt.With`).
    pub(crate) fn parse_statement_after_with(&mut self, with: tidb_ast::WithClause) -> PResult<Stmt> {
        if self.is_kw(kw::UPDATE) {
            let mut update = self.parse_update_stmt()?;
            update.with = Some(with);
            Ok(Stmt::Dml(tidb_ast::NodeBox::new(DmlStmt::Update(Box::new(update)))))
        } else if self.is_kw(kw::DELETE) {
            let mut delete = self.parse_delete_stmt()?;
            delete.with = Some(with);
            Ok(Stmt::Dml(tidb_ast::NodeBox::new(DmlStmt::Delete(Box::new(delete)))))
        } else {
            Ok(Stmt::Query(tidb_ast::NodeBox::new(self.attach_with_to_query(with)?)))
        }
    }

    /// Whether the next token is a USER variable (`@x`) rather than a SYSTEM
    /// one (`@@x`).
    ///
    /// The scanner reports both as [`TokenKind::UserVar`] and leaves the two
    /// apart by their text, but Go's own scanner emits distinct tokens and its
    /// grammar spells `PREPARE ... FROM` and `EXECUTE ... USING` over
    /// `UserVariable` only. Captured from TiDB:
    /// `EXECUTE st2 USING @@sql_mode, @@sql_mode` is
    /// `[parser:1064] ... near "@@sql_mode, @@sql_mode;"`. Without this the
    /// slot would silently read a system variable as the user variable
    /// `@sql_mode` -- an unset name, so NULL, which is a wrong answer rather
    /// than a refusal.
    pub(crate) fn at_user_variable(&self) -> bool {
        let token = self.peek();
        token.kind == TokenKind::UserVar && !token.text.starts_with("@@")
    }

    /// Go `CompletionTypeWithinTransaction`.
    fn parse_completion_type(&mut self) -> PResult<CompletionType> {
        if self.is_kw(kw::AND) {
            self.advance();
            if self.is_kw(kw::CHAIN) {
                self.advance();
                if self.is_kw(kw::NO) {
                    self.advance();
                    self.expect_kw(kw::RELEASE)?;
                }
                return Ok(CompletionType::Chain);
            }

            self.expect_kw(kw::NO)?;
            self.expect_kw(kw::CHAIN)?;
            if self.is_kw(kw::RELEASE) {
                self.advance();
                return Ok(CompletionType::Release);
            }
            if self.is_kw(kw::NO) {
                self.advance();
                self.expect_kw(kw::RELEASE)?;
            }
            return Ok(CompletionType::Default);
        }
        if self.is_kw(kw::RELEASE) {
            self.advance();
            return Ok(CompletionType::Release);
        }
        if self.is_kw(kw::NO) {
            self.advance();
            self.expect_kw(kw::RELEASE)?;
        }
        Ok(CompletionType::Default)
    }
}

fn admin(stmt: AdminStmt) -> Stmt {
    Stmt::Admin(tidb_ast::NodeBox::new(stmt))
}

fn ddl(stmt: DdlStmt) -> Stmt {
    Stmt::Ddl(tidb_ast::NodeBox::new(stmt))
}

fn dml(stmt: DmlStmt) -> Stmt {
    Stmt::Dml(tidb_ast::NodeBox::new(stmt))
}

fn session(stmt: SessionStmt) -> Stmt {
    Stmt::Session(tidb_ast::NodeBox::new(stmt))
}

/// The leading words of the statements whose first word alone does not choose
/// a parser, to find where a statement of none of them goes wrong.
const STATEMENT_HEADS: &[&[tidb_lexer::KeywordId]] = &[
    &[kw::ALTER, kw::DATABASE],
    &[kw::ALTER, kw::IGNORE, kw::TABLE],
    &[kw::ALTER, kw::INSTANCE],
    &[kw::ALTER, kw::MATERIALIZED, kw::VIEW],
    &[kw::ALTER, kw::PLACEMENT, kw::POLICY],
    &[kw::ALTER, kw::RANGE],
    &[kw::ALTER, kw::RESOURCE, kw::GROUP],
    &[kw::ALTER, kw::SCHEMA],
    &[kw::ALTER, kw::SEQUENCE],
    &[kw::ALTER, kw::TABLE],
    &[kw::ALTER, kw::USER],
    &[kw::CALIBRATE, kw::RESOURCE],
    &[kw::CANCEL, kw::BR, kw::JOB],
    &[kw::CANCEL, kw::DISTRIBUTION, kw::JOB],
    &[kw::CANCEL, kw::IMPORT, kw::JOB],
    &[kw::CANCEL, kw::MATERIALIZED, kw::VIEW],
    &[kw::CANCEL, kw::TRAFFIC, kw::JOBS],
    &[kw::COMPARE, kw::MATERIALIZED, kw::VIEW],
    &[kw::CREATE, kw::AFFINITY, kw::TABLE, kw::GROUP],
    &[kw::CREATE, kw::BINDING],
    &[kw::CREATE, kw::COLUMNAR, kw::INDEX],
    &[kw::CREATE, kw::DATABASE],
    &[kw::CREATE, kw::FULLTEXT, kw::INDEX],
    &[kw::CREATE, kw::GLOBAL, kw::BINDING],
    &[kw::CREATE, kw::GLOBAL, kw::TEMPORARY, kw::TABLE],
    &[kw::CREATE, kw::INDEX],
    &[kw::CREATE, kw::MASKING, kw::POLICY],
    &[kw::CREATE, kw::MATERIALIZED, kw::VIEW],
    &[kw::CREATE, kw::OR, kw::REPLACE, kw::MASKING, kw::POLICY],
    &[kw::CREATE, kw::OR, kw::REPLACE, kw::PLACEMENT, kw::POLICY],
    &[kw::CREATE, kw::PLACEMENT, kw::POLICY],
    &[kw::CREATE, kw::PROCEDURE],
    &[kw::CREATE, kw::RESOURCE, kw::GROUP],
    &[kw::CREATE, kw::ROLE],
    &[kw::CREATE, kw::SCHEMA],
    &[kw::CREATE, kw::SEQUENCE],
    &[kw::CREATE, kw::SESSION, kw::BINDING],
    &[kw::CREATE, kw::SPATIAL, kw::INDEX],
    &[kw::CREATE, kw::STATISTICS],
    &[kw::CREATE, kw::TABLE],
    &[kw::CREATE, kw::TEMPORARY, kw::TABLE],
    &[kw::CREATE, kw::UNIQUE, kw::INDEX],
    &[kw::CREATE, kw::USER],
    &[kw::CREATE, kw::VECTOR, kw::INDEX],
    &[kw::CREATE, kw::VIEW],
    &[kw::DEALLOCATE, kw::PREPARE],
    &[kw::DISTRIBUTE, kw::TABLE],
    &[kw::DROP, kw::AFFINITY, kw::TABLE, kw::GROUP],
    &[kw::DROP, kw::BINDING],
    &[kw::DROP, kw::DATABASE],
    &[kw::DROP, kw::GLOBAL, kw::BINDING],
    &[kw::DROP, kw::GLOBAL, kw::TEMPORARY, kw::TABLE],
    &[kw::DROP, kw::HYPO, kw::INDEX],
    &[kw::DROP, kw::INDEX],
    &[kw::DROP, kw::MATERIALIZED, kw::VIEW],
    &[kw::DROP, kw::PLACEMENT, kw::POLICY],
    &[kw::DROP, kw::PREPARE],
    &[kw::DROP, kw::PROCEDURE],
    &[kw::DROP, kw::RESOURCE, kw::GROUP],
    &[kw::DROP, kw::ROLE],
    &[kw::DROP, kw::SCHEMA],
    &[kw::DROP, kw::SEQUENCE],
    &[kw::DROP, kw::SESSION, kw::BINDING],
    &[kw::DROP, kw::STATISTICS],
    &[kw::DROP, kw::STATS],
    &[kw::DROP, kw::TABLE],
    &[kw::DROP, kw::TEMPORARY, kw::TABLE],
    &[kw::DROP, kw::USER],
    &[kw::DROP, kw::VIEW],
    &[kw::IMPORT, kw::INTO],
    &[kw::LOAD, kw::DATA],
    &[kw::LOAD, kw::STATS],
    &[kw::LOCK, kw::STATS],
    &[kw::LOCK, kw::TABLE],
    &[kw::PAUSE, kw::BACKUP, kw::LOGS],
    &[kw::PLAN, kw::REPLAYER],
    &[kw::PURGE, kw::BACKUP, kw::LOGS],
    &[kw::PURGE, kw::MATERIALIZED, kw::VIEW],
    &[kw::QUERY, kw::WATCH],
    &[kw::RECOMMEND, kw::INDEX],
    &[kw::RECOVER, kw::TABLE],
    &[kw::REFRESH, kw::MATERIALIZED, kw::VIEW],
    &[kw::REFRESH, kw::STATS],
    &[kw::RENAME, kw::TABLE],
    &[kw::RENAME, kw::USER],
    &[kw::RESUME, kw::BACKUP, kw::LOGS],
    &[kw::START, kw::TRANSACTION],
    &[kw::STOP, kw::BACKUP, kw::LOGS],
    &[kw::TRAFFIC],
    &[kw::UNLOCK, kw::STATS],
    &[kw::UNLOCK, kw::TABLE],
];
