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

//! The session a DDL statement runs in, as Go's `pkg/ddl` sees it.

use tidb_variable::session_vars::DdlReorgVars;

/// Go `sessionctx.Context` as `pkg/ddl`'s executor reads it while it checks a
/// statement and builds its job: the session variables the job records, the
/// statement's warnings, and the `metabuild.Context` its builders take
/// (`NewMetaBuildContextWithSctx`).
pub trait DdlSessionContext: Send + Sync {
    /// Go `NewMetaBuildContextWithSctx(sctx)`.
    fn metabuild_context(&self) -> tidb_metabuild::Context;
    /// Go `SessionVars.InRestrictedSQL`: the statement is internal SQL.
    fn in_restricted_sql(&self) -> bool;
    /// Go `SessionVars.EnableRowLevelChecksum` (the default is false).
    fn enable_row_level_checksum(&self) -> bool {
        false
    }
    /// `tidb_enable_check_constraint`.
    fn enable_check_constraint(&self) -> bool;
    /// Go master `SessionVars.EnableMView` (`tidb_mview_enable`).
    fn enable_mview(&self) -> bool;
    /// `foreign_key_checks`.
    fn foreign_key_checks(&self) -> bool;
    /// `tidb_allow_remove_auto_inc`.
    fn allow_remove_auto_inc(&self) -> bool;
    /// `tidb_enable_auto_increment_in_generated`.
    fn auto_increment_in_generated(&self) -> bool;
    /// Go `sessionctx.QueryString`: the statement text the job records.
    fn ddl_query(&self) -> &str;
    /// Go `StmtCtx.IsDDLJobInQueue.Store(in_queue)`.
    fn set_ddl_job_in_queue(&self, _in_queue: bool) {}
    /// Go `SessionVars.SQLKiller`; `None` outside a session.
    fn sql_killer(&self) -> Option<std::sync::Arc<tidb_sqlkiller::SqlKiller>> {
        None
    }
    /// The complete `SessionVars.SQLMode` the job records.
    fn ddl_sql_mode(&self) -> i64;
    /// The lexer's view of the SQL mode (`ANSI_QUOTES` and friends).
    fn sql_mode(&self) -> tidb_lexer::SqlMode;
    /// Go `SessionVars.BuildParserConfig()`: the session's parser switches.
    fn build_parser_config(&self) -> tidb_parser::ParserConfig {
        tidb_parser::ParserConfig::default()
    }
    /// The `QueryString` rewrite a partition statement's sugar recorded.
    fn ddl_query_rewrite(&self) -> Option<(String, String)>;
    /// Go `ctx.SetValue(sessionctx.QueryString, ...)`.
    fn rewrite_ddl_job_query(&self, original: String, replacement: String);
    /// `SessionVars.CDCWriteSource`.
    fn ddl_cdc_write_source(&self) -> u64;
    /// The variables a reorganizing job's `ReorgMeta` records.
    fn ddl_reorg_vars(&self) -> &DdlReorgVars;
    /// Go `ctx.GetDomain().GetGlobalVar(name)`; `None` outside a node.
    fn get_global_var(&self, _name: &str) -> Option<String> {
        None
    }
    /// The statement's trace id.
    fn ddl_trace_id(&self) -> Vec<u8>;
    /// `tidb_session_alias`.
    fn ddl_session_alias(&self) -> &str;
    /// `tidb_ddl_reorg_priority`.
    fn ddl_reorg_priority(&self) -> i64;
    /// `SessionVars.ConnectionID`.
    fn ddl_connection_id(&self) -> u64;
    /// Go `sessionctx.Context`'s `TableLockContext`: the session's held
    /// table locks, which `LockTables` / `UnlockTables` / `CleanupTableLock`
    /// change. `None` outside a session.
    fn table_lock_context(&self) -> Option<tidb_sessionctx::SessionTableLocks> {
        None
    }
    /// Go `SessionVars.User`.
    fn session_user(&self) -> Option<&tidb_parser::auth::UserIdentity> {
        None
    }
    /// Go `privilege.HasExplicitReplicaWriterAdmin` (bf712cf67f6): an
    /// authenticated session explicitly granted
    /// `RESTRICTED_REPLICA_WRITER_ADMIN`; SUPER and internal sessions do not
    /// imply it.
    fn has_explicit_replica_writer_admin(&self) -> bool {
        false
    }
    /// Go `privilege.CanWriteReadOnlySchema` (bf712cf67f6): the explicit
    /// grant, or a trusted internal operation's bypass scoped to `database`.
    fn can_write_read_only_schema(&self, _database: &str) -> bool {
        self.has_explicit_replica_writer_admin()
    }
    /// Go `privilege.GetPrivilegeManager(ctx).RequestDynamicVerification(
    /// activeRoles, privilege, false)`; `None` where the session has no
    /// privilege manager (internal and bootstrap sessions).
    fn request_dynamic_verification(&self, _privilege: &str) -> Option<bool> {
        None
    }
    /// Go `privilege.GetPrivilegeManager(ctx).RequestVerification(
    /// activeRoles, database, table, "", privilege)`; `None` where the
    /// session has no privilege manager.
    fn request_verification(
        &self,
        _database: &str,
        _table: &str,
        _privilege: tidb_mysql::PrivilegeType,
    ) -> Option<bool> {
        None
    }
    /// The connection's `(charset, collation)`.
    fn connection_charset_info(&self) -> (&str, &str);
    /// The session time zone.
    fn session_zone(&self) -> tidb_datatype::SessionTimeZone;
    /// The `LIKE` escape a pattern without `ESCAPE` uses.
    fn like_default_escape(&self) -> u8;
    /// Go `EvalContext.GetDefaultWeekFormatMode`: `default_week_format`.
    fn default_week_format(&self) -> i64 {
        0
    }
    /// `default_collation_for_utf8mb4`.
    fn default_collation_for_utf8mb4(&self) -> &str;
    /// Go `StatementContext.AppendWarning`.
    fn append_warning_parts(&self, code: u16, message: &str);
    /// Go `StatementContext.AppendError`.
    fn append_error_parts(&self, code: u16, message: &str);
    /// Go `StatementContext.AppendNote`.
    fn append_note_parts(&self, code: u16, message: &str);
    /// Go `SessionVars.PlacementMode == PlacementModeIgnore`.
    fn placement_mode_ignore(&self) -> bool;
    /// Go `setHypoTiFlashReplica`: adds (`add`) or removes a hypothetical
    /// TiFlash replica in `SessionVars.HypoTiFlashReplicas`, by lowercase
    /// schema and table name.
    fn set_hypo_tiflash_replica(&self, schema: &str, table: &str, add: bool);
    /// Go `addHypoIndexIntoCtx`: `index` and the hidden columns its
    /// expression parts name join `SessionVars.HypoIndexes` under the
    /// lowercase schema and table name; a name already there is Go's
    /// "conflict hypo index name" error.
    fn add_hypo_index(
        &self,
        schema: &str,
        table: &str,
        index: tidb_model::index::IndexInfo,
        hidden_columns: Vec<tidb_model::ColumnInfo>,
    ) -> Result<(), tidb_terror::MysqlError>;
    /// Go `dropHypoIndexFromCtx`: 1091 for a missing index unless
    /// `if_exists`.
    fn drop_hypo_index(
        &self,
        schema: &str,
        table: &str,
        index: &str,
        if_exists: bool,
    ) -> Result<(), tidb_terror::MysqlError>;
    /// The statement's warnings, taken.
    fn take_warnings(&self) -> Vec<tidb_context::SqlWarn>;

    /// Go `StatementContext.AppendWarning` / `AppendNote` / `AppendError` of a
    /// warning kept with its error.
    fn append_sql_warn(&self, warning: tidb_context::SqlWarn);
    /// The same session with a warning buffer of its own.
    fn with_isolated_warnings(&self) -> Box<dyn DdlSessionContext>;
}

/// A shared session is the session.
impl<T: DdlSessionContext + ?Sized> DdlSessionContext for std::sync::Arc<T> {
    fn metabuild_context(&self) -> tidb_metabuild::Context {
        (**self).metabuild_context()
    }

    fn in_restricted_sql(&self) -> bool {
        (**self).in_restricted_sql()
    }

    fn build_parser_config(&self) -> tidb_parser::ParserConfig {
        (**self).build_parser_config()
    }

    fn table_lock_context(&self) -> Option<tidb_sessionctx::SessionTableLocks> {
        (**self).table_lock_context()
    }

    fn session_user(&self) -> Option<&tidb_parser::auth::UserIdentity> {
        (**self).session_user()
    }

    fn has_explicit_replica_writer_admin(&self) -> bool {
        (**self).has_explicit_replica_writer_admin()
    }

    fn can_write_read_only_schema(&self, database: &str) -> bool {
        (**self).can_write_read_only_schema(database)
    }

    fn request_dynamic_verification(&self, privilege: &str) -> Option<bool> {
        (**self).request_dynamic_verification(privilege)
    }

    fn request_verification(
        &self,
        database: &str,
        table: &str,
        privilege: tidb_mysql::PrivilegeType,
    ) -> Option<bool> {
        (**self).request_verification(database, table, privilege)
    }

    fn enable_row_level_checksum(&self) -> bool {
        (**self).enable_row_level_checksum()
    }

    fn enable_check_constraint(&self) -> bool {
        (**self).enable_check_constraint()
    }

    fn enable_mview(&self) -> bool {
        (**self).enable_mview()
    }

    fn foreign_key_checks(&self) -> bool {
        (**self).foreign_key_checks()
    }

    fn allow_remove_auto_inc(&self) -> bool {
        (**self).allow_remove_auto_inc()
    }

    fn auto_increment_in_generated(&self) -> bool {
        (**self).auto_increment_in_generated()
    }

    fn ddl_query(&self) -> &str {
        (**self).ddl_query()
    }

    fn set_ddl_job_in_queue(&self, in_queue: bool) {
        (**self).set_ddl_job_in_queue(in_queue);
    }

    fn sql_killer(&self) -> Option<std::sync::Arc<tidb_sqlkiller::SqlKiller>> {
        (**self).sql_killer()
    }

    fn ddl_sql_mode(&self) -> i64 {
        (**self).ddl_sql_mode()
    }

    fn sql_mode(&self) -> tidb_lexer::SqlMode {
        (**self).sql_mode()
    }

    fn ddl_query_rewrite(&self) -> Option<(String, String)> {
        (**self).ddl_query_rewrite()
    }

    fn rewrite_ddl_job_query(&self, original: String, replacement: String) {
        (**self).rewrite_ddl_job_query(original, replacement)
    }

    fn ddl_cdc_write_source(&self) -> u64 {
        (**self).ddl_cdc_write_source()
    }

    fn ddl_reorg_vars(&self) -> &DdlReorgVars {
        (**self).ddl_reorg_vars()
    }

    fn get_global_var(&self, name: &str) -> Option<String> {
        (**self).get_global_var(name)
    }

    fn ddl_trace_id(&self) -> Vec<u8> {
        (**self).ddl_trace_id()
    }

    fn ddl_session_alias(&self) -> &str {
        (**self).ddl_session_alias()
    }

    fn ddl_reorg_priority(&self) -> i64 {
        (**self).ddl_reorg_priority()
    }

    fn ddl_connection_id(&self) -> u64 {
        (**self).ddl_connection_id()
    }

    fn connection_charset_info(&self) -> (&str, &str) {
        (**self).connection_charset_info()
    }

    fn session_zone(&self) -> tidb_datatype::SessionTimeZone {
        (**self).session_zone()
    }

    fn like_default_escape(&self) -> u8 {
        (**self).like_default_escape()
    }

    fn default_week_format(&self) -> i64 {
        (**self).default_week_format()
    }

    fn default_collation_for_utf8mb4(&self) -> &str {
        (**self).default_collation_for_utf8mb4()
    }

    fn append_warning_parts(&self, code: u16, message: &str) {
        (**self).append_warning_parts(code, message)
    }

    fn append_error_parts(&self, code: u16, message: &str) {
        (**self).append_error_parts(code, message)
    }

    fn append_note_parts(&self, code: u16, message: &str) {
        (**self).append_note_parts(code, message)
    }

    fn placement_mode_ignore(&self) -> bool {
        (**self).placement_mode_ignore()
    }

    fn set_hypo_tiflash_replica(&self, schema: &str, table: &str, add: bool) {
        (**self).set_hypo_tiflash_replica(schema, table, add)
    }

    fn add_hypo_index(
        &self,
        schema: &str,
        table: &str,
        index: tidb_model::index::IndexInfo,
        hidden_columns: Vec<tidb_model::ColumnInfo>,
    ) -> Result<(), tidb_terror::MysqlError> {
        (**self).add_hypo_index(schema, table, index, hidden_columns)
    }

    fn drop_hypo_index(
        &self,
        schema: &str,
        table: &str,
        index: &str,
        if_exists: bool,
    ) -> Result<(), tidb_terror::MysqlError> {
        (**self).drop_hypo_index(schema, table, index, if_exists)
    }

    fn append_sql_warn(&self, warning: tidb_context::SqlWarn) {
        (**self).append_sql_warn(warning);
    }

    fn take_warnings(&self) -> Vec<tidb_context::SqlWarn> {
        (**self).take_warnings()
    }

    fn with_isolated_warnings(&self) -> Box<dyn DdlSessionContext> {
        (**self).with_isolated_warnings()
    }
}
