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

//! Top-level SQL statement dispatch, preserving source-sensitive branch order.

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
            || self.is_kw_at(offset, kw::VALUES)
    }

    pub(crate) fn starts_parenthesized_query(&self) -> bool {
        let offset = self.open_parens_len();
        offset > 0 && self.is_query_start_at(offset)
    }

    /// Whether the parentheses that open here hold a query rather than an
    /// expression: from the innermost pair out, each one must be followed by
    /// the next `)`, or by the tail or set operator of the query around it.
    /// `((SELECT 1) UNION SELECT 2)` does, `((SELECT 1) + 1)` does not.
    pub(crate) fn starts_subquery(&self) -> bool {
        let depth = self.open_parens_len();
        if depth == 0 || !self.is_query_start_at(depth) {
            return false;
        }
        (1..depth).rev().all(|level| {
            self.matching_paren_offset(level).is_some_and(|close| {
                self.is_op_at(close + 1, ")")
                    || [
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

    /// Whether the parentheses here hold nothing but another pair. Go reads
    /// `((SELECT 1))` in an expression as a parenthesized subquery.
    pub(crate) fn starts_nested_parens(&self) -> bool {
        self.open_parens_len() > 1
            && self
                .matching_paren_offset(1)
                .is_some_and(|close| self.is_op_at(close + 1, ")"))
    }

    pub(crate) fn parse_statement(&mut self) -> PResult<Stmt> {
        self.skip_semicolons();
        if self.is_kw(kw::SLOW) {
            self.parse_slow_query_statement()
        } else if self.is_kw(kw::PLAN) && self.is_kw_at(1, kw::REPLAYER) {
            self.parse_plan_replayer_dump_explain()
        } else if self.is_kw(kw::TRACE) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::Trace(
                Box::new(self.parse_trace()?),
            ))))
        } else if self.is_kw(kw::BINLOG) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::Binlog(
                Box::new(self.parse_binlog()?),
            ))))
        } else if self.is_kw(kw::KILL) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::Kill(
                Box::new(self.parse_kill()?),
            ))))
        } else if self.is_kw(kw::RECOMMEND) && self.is_kw_at(1, kw::INDEX) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(
                AdminStmt::RecommendIndex(Box::new(self.parse_recommend_stmt()?)),
            )))
        } else if self.is_kw(kw::SHUTDOWN) || self.is_kw(kw::RESTART) || self.is_kw(kw::HELP) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(
                AdminStmt::ServerControl(Box::new(self.parse_server_control()?)),
            )))
        } else if self.is_kw(kw::CALIBRATE) && self.is_kw_at(1, kw::RESOURCE) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(
                AdminStmt::CalibrateResource(Box::new(self.parse_calibrate_resource()?)),
            )))
        } else if self.is_kw(kw::CREATE) && self.is_kw_at(1, kw::STATISTICS) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(
                AdminStmt::CreateStatistics(Box::new(self.parse_create_statistics()?)),
            )))
        } else if self.is_kw(kw::DROP) && self.is_kw_at(1, kw::STATISTICS) {
            self.advance();
            self.advance();
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(
                AdminStmt::DropStatistics(self.bumped_table_name()),
            )))
        } else if self.is_kw(kw::SET) && self.is_kw_at(1, kw::CONFIG) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::SetConfig(
                Box::new(self.parse_set_config()?),
            ))))
        } else if self.is_kw(kw::CANCEL)
            && self.is_kw_at(1, kw::DISTRIBUTION)
            && self.is_kw_at(2, kw::JOB)
        {
            self.advance();
            self.advance();
            self.advance();
            let token = self.bump();
            let job_id = token
                .text
                .parse::<i64>()
                .map_err(|_| self.err_here("expected distribution job ID"))?;
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(
                AdminStmt::CancelDistributionJob(job_id),
            )))
        } else if self.is_kw(kw::QUERY) && self.is_kw_at(1, kw::WATCH) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(
                self.parse_query_watch()?,
            )))
        } else if self.is_kw(kw::EXPLAIN) {
            self.parse_explain()
        } else if self.is_kw(kw::DESCRIBE) || self.is_kw(kw::DESC) {
            self.advance();
            // Go gives all three leaders to `parseExplainStmt`.  A bare
            // table target is its ShowColumns/`DESC` normal form, while a
            // query, DML, or ALTER target remains an EXPLAIN wrapper even
            // when the source spelling was DESC or DESCRIBE.
            self.parse_explain_tail()
        } else if self.is_kw(kw::SELECT)
            || self.is_kw(kw::TABLE)
            || self.is_kw(kw::VALUES)
            || self.starts_parenthesized_query()
        {
            Ok(Stmt::Query(tidb_ast::NodeBox::new(
                self.parse_select_or_setopr()?,
            )))
        } else if self.is_kw(kw::CALL) {
            Ok(Stmt::Dml(tidb_ast::NodeBox::new(DmlStmt::Call(Box::new(
                self.parse_call()?,
            )))))
        } else if self.is_kw(kw::BATCH) {
            Ok(Stmt::Dml(tidb_ast::NodeBox::new(DmlStmt::Batch(Box::new(
                self.parse_batch_dml()?,
            )))))
        } else if self.is_kw(kw::DISTRIBUTE) && self.is_kw_at(1, kw::TABLE) {
            Ok(Stmt::Dml(tidb_ast::NodeBox::new(DmlStmt::DistributeTable(
                Box::new(self.parse_distribute_table()?),
            ))))
        } else if self.is_kw(kw::LOAD) && self.is_kw_at(1, kw::STATS) {
            self.advance();
            self.advance();
            if self.peek().kind != TokenKind::Str {
                return Err(self.err_here("expected LOAD STATS path string"));
            }
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::LoadStats(
                Box::new(LoadStatsStmt {
                    path: self.bumped_string(),
                }),
            ))))
        } else if self.is_kw(kw::DROP) && self.is_kw_at(1, kw::STATS) {
            self.advance();
            self.advance();
            let mut tables = vec![self.parse_table_name()?];
            while self.is_op(",") {
                self.advance();
                tables.push(self.parse_table_name()?);
            }
            let global = if self.is_kw(kw::GLOBAL) {
                self.advance();
                // Go `ErrWarnDeprecatedSyntax` (1287).
                self.warn_coded(&crate::parser_errors::ERR_WARN_DEPRECATED_SYNTAX, "'DROP STATS ... GLOBAL' is deprecated and will be removed in a future release. Please use DROP STATS ... instead");
                true
            } else {
                false
            };
            let mut partitions = Vec::new();
            if self.is_kw(kw::PARTITION) {
                self.advance();
                partitions.push(self.parse_non_string_ident_like_name()?);
                while self.is_op(",") {
                    self.advance();
                    partitions.push(self.parse_non_string_ident_like_name()?);
                }
                // Go `ErrWarnDeprecatedSyntaxNoReplacement` (1681).
                self.warn_coded(&crate::parser_errors::ERR_WARN_DEPRECATED_SYNTAX_NO_REPLACEMENT, "'DROP STATS ... PARTITION ...' is deprecated and will be removed in a future release.");
            }
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::DropStats(
                Box::new(DropStatsStmt {
                    tables,
                    global,
                    partitions,
                }),
            ))))
        } else if self.is_kw(kw::DO) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::Do(
                self.parse_do_stmt()?,
            ))))
        } else if self.is_kw(kw::BACKUP) || self.is_kw(kw::RESTORE) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::Brie(
                Box::new(self.parse_brie()?),
            ))))
        } else if (self.is_kw(kw::PAUSE) || self.is_kw(kw::RESUME) || self.is_kw(kw::STOP))
            && self.is_kw_at(1, kw::BACKUP)
        {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::Brie(
                Box::new(self.parse_brie_control()?),
            ))))
        } else if self.is_kw(kw::PURGE) && self.is_kw_at(1, kw::BACKUP) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::Brie(
                Box::new(self.parse_purge_backup_logs()?),
            ))))
        } else if self.is_kw(kw::LOAD) && self.is_kw_at(1, kw::DATA) {
            Ok(Stmt::Dml(tidb_ast::NodeBox::new(DmlStmt::LoadData(
                Box::new(self.parse_load_data()?),
            ))))
        } else if self.is_kw(kw::INSERT) || self.is_kw(kw::REPLACE) {
            // `REPLACE` reuses `parse_insert` (same grammar; see its own
            // doc and `tidb_ast::InsertStmt::replace`).
            Ok(Stmt::Dml(tidb_ast::NodeBox::new(DmlStmt::Insert(
                Box::new(self.parse_insert()?),
            ))))
        } else if self.is_kw(kw::UPDATE) {
            Ok(Stmt::Dml(tidb_ast::NodeBox::new(DmlStmt::Update(
                Box::new(self.parse_update()?),
            ))))
        } else if self.is_kw(kw::DELETE) {
            Ok(Stmt::Dml(tidb_ast::NodeBox::new(DmlStmt::Delete(
                Box::new(self.parse_delete()?),
            ))))
        } else if self.is_kw(kw::IMPORT) && self.is_kw_at(1, kw::INTO) {
            Ok(Stmt::Dml(tidb_ast::NodeBox::new(DmlStmt::ImportInto(
                Box::new(self.parse_import_into_stmt()?),
            ))))
        } else if self.is_kw(kw::CANCEL) && self.is_kw_at(1, kw::IMPORT) && self.is_kw_at(2, kw::JOB) {
            self.advance();
            self.advance();
            self.advance();
            let token = self.bump();
            if token.kind != TokenKind::IntLit {
                return Err(self.err_here("expected import job ID"));
            }
            let job_id = token
                .text
                .parse::<i64>()
                .map_err(|_| self.err_here("expected import job ID"))?;
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(
                AdminStmt::CancelImportJob(job_id),
            )))
        } else if self.is_kw(kw::CREATE) && self.is_kw_at(1, kw::PROCEDURE) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::CreateProcedure(
                Box::new(self.parse_create_procedure()?),
            ))))
        } else if self.is_kw(kw::DROP) && self.is_kw_at(1, kw::PROCEDURE) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::DropProcedure(
                Box::new(self.parse_drop_procedure()?),
            ))))
        } else if self.is_kw(kw::LOCK) && (self.is_kw_at(1, kw::TABLE) || self.is_kw_at(1, kw::TABLES)) {
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::LockTables(
                Box::new(self.parse_lock_tables()?),
            ))))
        } else if self.is_kw(kw::UNLOCK) && (self.is_kw_at(1, kw::TABLE) || self.is_kw_at(1, kw::TABLES))
        {
            self.parse_unlock_tables()?;
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::UnlockTables)))
        } else if self.is_kw(kw::LOCK) && self.is_kw_at(1, kw::STATS) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::LockStats(
                Box::new(self.parse_stats_lock(true)?),
            ))))
        } else if self.is_kw(kw::UNLOCK) && self.is_kw_at(1, kw::STATS) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::UnlockStats(
                Box::new(self.parse_stats_lock(false)?),
            ))))
        } else if self.is_kw(kw::SPLIT) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::SplitRegion(
                Box::new(self.parse_split_region()?),
            ))))
        } else if self.is_kw(kw::FLUSH) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::Flush(
                Box::new(self.parse_flush()?),
            ))))
        } else if self.is_kw(kw::GRANT) {
            if self.is_kw_at(1, kw::PROXY) {
                Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::GrantProxy(
                    Box::new(self.parse_grant_proxy_stmt()?),
                ))))
            } else if self.starts_role_membership("TO") {
                Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::GrantRole(
                    Box::new(self.parse_grant_role_stmt()?),
                ))))
            } else {
                Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::Grant(
                    Box::new(self.parse_grant_privilege_stmt()?),
                ))))
            }
        } else if self.is_kw(kw::REVOKE) {
            if self.starts_role_membership("FROM") {
                Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::RevokeRole(
                    Box::new(self.parse_revoke_role_stmt()?),
                ))))
            } else {
                Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::Revoke(
                    Box::new(self.parse_revoke_privilege_stmt()?),
                ))))
            }
        } else if self.is_kw(kw::ANALYZE)
            && (self.is_kw_at(1, kw::INCREMENTAL)
                || ((self.is_kw_at(1, kw::NO_WRITE_TO_BINLOG) || self.is_kw_at(1, kw::LOCAL))
                    && self.is_kw_at(2, kw::INCREMENTAL)))
        {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(
                AdminStmt::AnalyzeIncremental(Box::new(self.parse_analyze_incremental()?)),
            )))
        } else if self.is_kw(kw::ANALYZE) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(
                AdminStmt::AnalyzeTable(Box::new(self.parse_analyze_table()?)),
            )))
        } else if self.is_traffic_source_statement() {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(
                self.parse_traffic_source_statement()?,
            )))
        } else if self.is_kw(kw::ADMIN) && self.is_kw_at(1, kw::REPAIR) {
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::RepairTable(
                Box::new(self.parse_repair_table()?),
            ))))
        } else if self.is_kw(kw::OPTIMIZE) {
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::OptimizeTable(
                Box::new(self.parse_optimize_table()?),
            ))))
        } else if self.is_kw(kw::RECOVER) && self.is_kw_at(1, kw::TABLE) {
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::RecoverTable(
                Box::new(self.parse_recover_table()?),
            ))))
        } else if self.is_kw(kw::FLASHBACK) {
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(
                self.parse_flashback_statement()?,
            )))
        } else if self.is_kw(kw::ADMIN)
            && self.is_kw_at(1, kw::CLEANUP)
            && self.is_kw_at(2, kw::TABLE)
            && self.is_kw_at(3, kw::LOCK)
        {
            // Go's `CleanupTableLockStmt` is a `DDLNode`.
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::CleanupTableLock(
                Box::new(self.parse_admin_cleanup_table_lock()?),
            ))))
        } else if self.is_kw(kw::ADMIN) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(
                self.parse_admin_statement()?,
            )))
        } else if self.is_resource_group_source_statement() {
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(
                self.parse_resource_group_source_statement()?,
            )))
        } else if self.is_materialized_view_ddl_statement() {
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(
                self.parse_materialized_view_ddl_statement()?,
            )))
        } else if self.is_materialized_view_misc_statement() {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(
                self.parse_materialized_view_misc_statement()?,
            )))
        } else if self.is_create_masking_policy_source_statement() {
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(
                self.parse_create_masking_policy_source_statement()?,
            )))
        } else if self.is_placement_policy_source_statement() {
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(
                self.parse_placement_policy_source_statement()?,
            )))
        } else if self.is_user_ddl_statement() {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(
                self.parse_user_ddl_statement()?,
            )))
        } else if self.is_kw(kw::CREATE)
            && (self.is_kw_at(1, kw::DATABASE) || self.is_kw_at(1, kw::SCHEMA))
        {
            let (if_not_exists, name, options) = self.parse_create_database_stmt()?;
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::CreateDatabase {
                if_not_exists,
                name,
                options,
            })))
        } else if self.is_kw(kw::CREATE)
            && (self.is_kw_at(1, kw::INDEX)
                || (self.is_kw_at(1, kw::UNIQUE) && self.is_kw_at(2, kw::INDEX))
                || (self.is_kw_at(1, kw::FULLTEXT) && self.is_kw_at(2, kw::INDEX))
                || (self.is_kw_at(1, kw::SPATIAL) && self.is_kw_at(2, kw::INDEX))
                || (self.is_kw_at(1, kw::VECTOR) && self.is_kw_at(2, kw::INDEX))
                || (self.is_kw_at(1, kw::COLUMNAR) && self.is_kw_at(2, kw::INDEX)))
        {
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::CreateIndex(
                Box::new(self.parse_create_index()?),
            ))))
        } else if self.is_kw(kw::CREATE)
            && (self.is_kw_at(1, kw::VIEW)
                || self.is_kw_at(1, kw::ALGORITHM)
                || self.is_kw_at(1, kw::DEFINER)
                || self.is_kw_at(1, kw::SQL)
                || (self.is_kw_at(1, kw::OR) && self.is_kw_at(2, kw::REPLACE))
                || (self.is_kw_at(1, kw::ALGORITHM)
                    && self.is_op_at(2, "=")
                    && self.is_kw_at(4, kw::VIEW)))
        {
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::CreateView(
                Box::new(self.parse_create_view()?),
            ))))
        } else if self.is_kw(kw::CREATE)
            && (self.is_kw_at(1, kw::TABLE)
                || (self.is_kw_at(1, kw::TEMPORARY) && self.is_kw_at(2, kw::TABLE))
                || (self.is_kw_at(1, kw::GLOBAL)
                    && self.is_kw_at(2, kw::TEMPORARY)
                    && self.is_kw_at(3, kw::TABLE)))
        {
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::CreateTable(
                Box::new(self.parse_create_table_stmt()?),
            ))))
        } else if self.is_kw(kw::CREATE)
            && (self.is_kw_at(1, kw::BINDING)
                || ((self.is_kw_at(1, kw::GLOBAL) || self.is_kw_at(1, kw::SESSION))
                    && self.is_kw_at(2, kw::BINDING)))
        {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(
                AdminStmt::CreateBinding(Box::new(self.parse_create_binding()?)),
            )))
        } else if self.is_kw(kw::ALTER)
            && (self.is_kw_at(1, kw::DATABASE) || self.is_kw_at(1, kw::SCHEMA))
        {
            let (name, options) = self.parse_alter_database()?;
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::AlterDatabase {
                name,
                options,
            })))
        } else if self.is_kw(kw::ALTER)
            && (self.is_kw_at(1, kw::TABLE)
                || (self.is_kw_at(1, kw::IGNORE) && self.is_kw_at(2, kw::TABLE)))
        {
            self.parse_alter_table_statement()
        } else if self.is_kw(kw::ALTER) && self.is_kw_at(1, kw::SEQUENCE) {
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::AlterSequence(
                Box::new(self.parse_alter_sequence()?),
            ))))
        } else if self.is_kw(kw::ALTER) && self.is_kw_at(1, kw::INSTANCE) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::AlterInstance(
                Box::new(self.parse_alter_instance()?),
            ))))
        } else if self.is_kw(kw::ALTER) && self.is_kw_at(1, kw::RANGE) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::AlterRange(
                Box::new(self.parse_alter_range()?),
            ))))
        } else if self.is_kw(kw::ALTER) {
            // go's yacc grammar: ALTER only continues with the productions
            // dispatched above; anything else fails AT the offending token,
            // which the alter-table parser's own `expect_kw(kw::TABLE)` should
            // reproduce (captured: `ALTER VIEW v` answers column 10 near
            // "VIEW v" on go).
            self.parse_alter_table_statement()
        } else if self.is_kw(kw::RENAME) && self.is_kw_at(1, kw::TABLE) {
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::RenameTable(
                Box::new(self.parse_rename_table()?),
            ))))
        } else if self.is_kw(kw::DROP)
            && ((self.is_kw_at(1, kw::TABLE) || self.is_kw_at(1, kw::TABLES))
                || (self.is_kw_at(1, kw::TEMPORARY)
                    && (self.is_kw_at(2, kw::TABLE) || self.is_kw_at(2, kw::TABLES)))
                || (self.is_kw_at(1, kw::GLOBAL)
                    && self.is_kw_at(2, kw::TEMPORARY)
                    && (self.is_kw_at(3, kw::TABLE) || self.is_kw_at(3, kw::TABLES))))
        {
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::DropTable(
                Box::new(self.parse_drop_table()?),
            ))))
        } else if self.is_kw(kw::DROP)
            && (self.is_kw_at(1, kw::INDEX)
                || (self.is_kw_at(1, kw::HYPO) && self.is_kw_at(2, kw::INDEX)))
        {
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::DropIndex(
                Box::new(self.parse_drop_index()?),
            ))))
        } else if self.is_kw(kw::DROP)
            && (self.is_kw_at(1, kw::BINDING)
                || ((self.is_kw_at(1, kw::GLOBAL) || self.is_kw_at(1, kw::SESSION))
                    && self.is_kw_at(2, kw::BINDING)))
        {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::DropBinding(
                Box::new(self.parse_drop_binding()?),
            ))))
        } else if self.is_kw(kw::DROP) && self.is_kw_at(1, kw::VIEW) {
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
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::DropView {
                if_exists,
                names,
            })))
        } else if self.is_kw(kw::DROP) && (self.is_kw_at(1, kw::DATABASE) || self.is_kw_at(1, kw::SCHEMA))
        {
            self.advance(); // DROP
            self.advance(); // DATABASE / SCHEMA
            let if_exists = self.parse_if_exists()?;
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::DropDatabase {
                if_exists,
                // Go's parseDropDatabase consumes the next token directly
                // rather than requiring a plain identifier.  Reserved
                // keywords are therefore valid bare database names here;
                // e.g. `DROP DATABASE IF EXISTS plan_cache` is accepted by
                // TiDB and restored with a quoted name.  Keep this broad
                // identifier-like slot local to DROP DATABASE rather than
                // widening the stricter parse_name contract globally.
                name: {
                    let token = self.bump();
                    if token.kind == TokenKind::Eof {
                        return Err(self.err_here("expected database name"));
                    }
                    self.table_name_token_text(token)
                },
            })))
        } else if self.is_kw(kw::TRUNCATE) {
            // `TRUNCATE [TABLE] name` — the `TABLE` keyword is optional
            // (always restored). A single table only.
            self.advance();
            if self.is_kw(kw::TABLE) {
                self.advance();
            }
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::TruncateTable(
                Box::new(self.parse_table_name()?),
            ))))
        } else if self.is_kw(kw::USE) {
            // `USE dbname` — a single database identifier.
            self.advance();
            Ok(Stmt::Session(tidb_ast::NodeBox::new(SessionStmt::Use(
                // Go's parseUseStmt uses isIdentLike: non-reserved
                // keywords such as PLAN_CACHE are valid bare database names,
                // while reserved grammar words such as SELECT remain errors.
                // Keep this broader slot local to USE rather than widening
                // parse_name globally.
                self.parse_ident_like_name()?,
            ))))
        } else if self.is_kw(kw::PREPARE) {
            self.advance();
            let name = self.parse_name_or_keyword()?;
            self.expect_kw(kw::FROM)?;
            let source = if self.at_user_variable() {
                PrepareSource::Var(self.bumped_at_name())
            } else if self.peek().kind == TokenKind::Str {
                PrepareSource::Sql(self.bumped_string())
            } else {
                return Err(self.err_here("expected a string or @variable after FROM"));
            };
            Ok(Stmt::Session(tidb_ast::NodeBox::new(
                SessionStmt::Prepare { name, source },
            )))
        } else if self.is_kw(kw::EXECUTE) {
            self.advance();
            // Go's `parseExecuteStmt` uses its ident-like `parseName`
            // production, so a non-reserved keyword is a valid prepared
            // statement name here (unlike generic strict identifier slots).
            let name = self.parse_name_or_keyword()?;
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
            Ok(Stmt::Session(tidb_ast::NodeBox::new(
                SessionStmt::Execute { name, using },
            )))
        } else if (self.is_kw(kw::DEALLOCATE) || self.is_kw(kw::DROP)) && self.is_kw_at(1, kw::PREPARE) {
            self.advance(); // DEALLOCATE / DROP
            self.advance(); // PREPARE
            Ok(Stmt::Session(tidb_ast::NodeBox::new(
                SessionStmt::Deallocate(self.parse_name_or_keyword()?),
            )))
        } else if self.is_kw(kw::SHOW) && self.is_kw_at(1, kw::CREATE) && self.is_kw_at(2, kw::USER) {
            let mut show = tidb_ast::ShowStmt::new(tidb_ast::ShowStmtType::CreateUser);
            show.user = Some(crate::user::parse_show_create_user(self)?);
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::Show(Box::new(show)))))
        } else if self.is_kw(kw::SHOW) && self.ident_like_literal_is_at(1, "GRANTS") {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::Show(
                Box::new(self.parse_show_grants()?),
            ))))
        } else if self.is_kw(kw::SHOW)
            && (self.ident_like_literal_is_at(1, "BINDINGS")
                || ((self.is_kw_at(1, kw::GLOBAL) || self.is_kw_at(1, kw::SESSION))
                    && self.token_literal_is_at(2, "BINDINGS")))
        {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(
                AdminStmt::Show(Box::new(self.parse_show_bindings()?)),
            )))
        } else if self.is_kw(kw::SHOW)
            && (self.ident_like_literal_is_at(1, "BR")
                || self.ident_like_literal_is_at(1, "BACKUP"))
        {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::Brie(
                Box::new(self.parse_show_brie()?),
            ))))
        } else if self.is_kw(kw::CANCEL) && self.is_kw_at(1, kw::BR) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::Brie(
                Box::new(self.parse_cancel_brie()?),
            ))))
        } else if self.is_kw(kw::SHOW) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(
                self.parse_show_inspection()?,
            )))
        } else if self.is_kw(kw::CREATE) && self.is_kw_at(1, kw::SEQUENCE) {
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::CreateSequence(
                Box::new(self.parse_create_sequence()?),
            ))))
        } else if self.is_kw(kw::DROP) && self.is_kw_at(1, kw::SEQUENCE) {
            Ok(Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::DropSequence(
                Box::new(self.parse_drop_sequence()?),
            ))))
        } else if self.is_kw(kw::SET) && self.is_kw_at(1, kw::BINDING) {
            Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::SetBinding(
                Box::new(self.parse_set_binding_stmt()?),
            ))))
        } else if self.is_kw(kw::SET) {
            Ok(Stmt::Session(tidb_ast::NodeBox::new(
                self.parse_set_stmt()?,
            )))
        } else if self.is_kw(kw::BEGIN) {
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
            Ok(Stmt::Session(tidb_ast::NodeBox::new(SessionStmt::Begin(
                Box::new(BeginStmt {
                    mode,
                    ..BeginStmt::default()
                }),
            ))))
        } else if self.is_kw(kw::START) && self.is_kw_at(1, kw::TRANSACTION) {
            self.advance(); // START
            self.advance(); // TRANSACTION
                         // Mirrors Go's `parseBeginStmt` directly. `READ WRITE` and
                         // `WITH CONSISTENT SNAPSHOT` are intentionally represented by
                         // the all-default payload because Go restores both as a bare
                         // `START TRANSACTION`; read-only/AS OF and causal consistency
                         // are AST-visible and cannot be collapsed.
            let mut begin = BeginStmt::default();
            if self.is_kw(kw::READ) {
                self.advance();
                if self.is_kw(kw::WRITE) {
                    self.advance();
                } else if self.is_kw(kw::ONLY) {
                    self.advance();
                    begin.read_only = true;
                    if self.is_kw(kw::AS_OF) {
                        self.advance();
                        self.expect_kw(kw::TIMESTAMP)?;
                        begin.as_of = Some(self.parse_expr(prec::NONE)?);
                    }
                }
            } else if self.is_kw(kw::WITH) {
                self.advance();
                if self.is_kw(kw::CONSISTENT) {
                    self.advance();
                    self.expect_kw(kw::SNAPSHOT)?;
                } else if self.is_kw(kw::CAUSAL) {
                    self.advance();
                    self.expect_kw(kw::CONSISTENCY)?;
                    self.expect_kw(kw::ONLY)?;
                    begin.causal_consistency_only = true;
                }
            }
            Ok(Stmt::Session(tidb_ast::NodeBox::new(SessionStmt::Begin(
                Box::new(begin),
            ))))
        } else if self.is_kw(kw::COMMIT) {
            self.advance();
            let completion = self.parse_completion_type()?;
            Ok(Stmt::Session(tidb_ast::NodeBox::new(SessionStmt::Commit(
                completion,
            ))))
        } else if self.is_kw(kw::ROLLBACK) && self.is_kw_at(1, kw::TO) {
            self.advance(); // ROLLBACK
            self.advance(); // TO
            if self.is_kw(kw::SAVEPOINT) {
                self.advance();
            }
            let name = self.parse_name_or_keyword()?;
            Ok(Stmt::Session(tidb_ast::NodeBox::new(
                SessionStmt::Rollback {
                    savepoint: Some(name),
                    completion: CompletionType::Default,
                },
            )))
        } else if self.is_kw(kw::ROLLBACK) {
            self.advance();
            let completion = self.parse_completion_type()?;
            Ok(Stmt::Session(tidb_ast::NodeBox::new(
                SessionStmt::Rollback {
                    savepoint: None,
                    completion,
                },
            )))
        } else if self.is_kw(kw::SAVEPOINT) {
            self.advance();
            let name = self.parse_name_or_keyword()?;
            Ok(Stmt::Session(tidb_ast::NodeBox::new(
                SessionStmt::Savepoint(Box::new(name)),
            )))
        } else if self.is_kw(kw::RELEASE) {
            self.advance();
            self.expect_kw(kw::SAVEPOINT)?;
            let name = self.parse_name_or_keyword()?;
            Ok(Stmt::Session(tidb_ast::NodeBox::new(
                SessionStmt::ReleaseSavepoint(Box::new(name)),
            )))
        } else if self.is_kw(kw::WITH) {
            let with = self.parse_with_clause()?;
            // Go `UpdateStmt.With` / `DeleteStmt.With`: the CTEs belong to
            // the statement itself.
            if self.is_kw(kw::UPDATE) {
                let mut update = self.parse_update()?;
                update.with = Some(with);
                Ok(Stmt::Dml(tidb_ast::NodeBox::new(DmlStmt::Update(
                    Box::new(update),
                ))))
            } else if self.is_kw(kw::DELETE) {
                let mut delete = self.parse_delete()?;
                delete.with = Some(with);
                Ok(Stmt::Dml(tidb_ast::NodeBox::new(DmlStmt::Delete(
                    Box::new(delete),
                ))))
            } else {
                Ok(Stmt::Query(tidb_ast::NodeBox::new(
                    self.attach_with_to_query(with)?,
                )))
            }
        } else if self.is_kw(kw::CREATE) {
            // Go `parseCreateStmt`: an unrecognized CREATE target is the
            // syntax error, reported at that token rather than at CREATE.
            let target = self.peek_n(1);
            Err(crate::ParseError {
                message: "unsupported statement in this phase".to_owned(),
                offset: target.end_offset,
                near_offset: target.offset,
                terror: None,
                message_follows_near: false,
            })
        } else {
            Err(self.err_here("unsupported statement in this phase"))
        }
    }

    /// Direct transcreation of Go `parseCompletionType` for COMMIT/ROLLBACK.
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
    fn at_user_variable(&self) -> bool {
        let token = self.peek();
        token.kind == TokenKind::UserVar && !token.text.starts_with("@@")
    }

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
