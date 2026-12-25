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

//! Go `pkg/ddl/metabuild.go`: the `metabuild.Context` a DDL statement's
//! builders take, over the session context the statement runs in, and that
//! context as `pkg/ddl` reads it.

use tidb_sessionctx::StmtContext;

/// Go `NewMetaBuildContextWithSctx`: creates a new MetaBuildContext with the given session context.
pub fn new_metabuild_context_with_sctx(ctx: &StmtContext) -> tidb_metabuild::Context {
    use tidb_metabuild::{
        with_clustered_index_def_mode, with_enable_auto_increment_in_generated, with_expr_ctx,
        with_info_schema, with_pre_split_regions, with_primary_key_required,
        with_shard_row_id_bits, Context,
    };
    use tidb_infoschema_context::MetaOnlyInfoSchema;
    Context::new([
        with_expr_ctx(std::sync::Arc::new(ctx.clone())),
        with_enable_auto_increment_in_generated(ctx.auto_increment_in_generated()),
        with_primary_key_required(ctx.primary_key_required()),
        with_clustered_index_def_mode(ctx.clustered_index_def_mode()),
        with_shard_row_id_bits(ctx.shard_row_id_bits()),
        with_pre_split_regions(ctx.pre_split_regions()),
        with_info_schema(
            ctx.latest_info_schema()
                .map(|schema| schema.meta_only() as std::sync::Arc<dyn MetaOnlyInfoSchema>),
        ),
    ])
}

/// Go's `sessionctx.Context` as `pkg/ddl` reads it: a statement's context.
impl crate::session_context::DdlSessionContext for StmtContext {
    fn metabuild_context(&self) -> tidb_metabuild::Context {
        new_metabuild_context_with_sctx(self)
    }

    fn in_restricted_sql(&self) -> bool {
        tidb_exprctx::Columns::in_restricted_sql(self)
    }

    fn set_ddl_job_in_queue(&self, in_queue: bool) {
        StmtContext::set_ddl_job_in_queue(self, in_queue);
    }

    fn sql_killer(&self) -> Option<std::sync::Arc<tidb_sqlkiller::SqlKiller>> {
        Some(std::sync::Arc::clone(self.statement_memory().sql_killer()))
    }

    fn enable_row_level_checksum(&self) -> bool {
        self.ddl_enable_row_level_checksum()
    }

    fn enable_check_constraint(&self) -> bool {
        StmtContext::enable_check_constraint(self)
    }

    fn enable_mview(&self) -> bool {
        StmtContext::enable_mview(self)
    }

    fn placement_mode_ignore(&self) -> bool {
        StmtContext::placement_mode_ignore(self)
    }

    fn foreign_key_checks(&self) -> bool {
        StmtContext::foreign_key_checks(self)
    }

    fn allow_remove_auto_inc(&self) -> bool {
        StmtContext::allow_remove_auto_inc(self)
    }

    fn auto_increment_in_generated(&self) -> bool {
        StmtContext::auto_increment_in_generated(self)
    }

    fn ddl_query(&self) -> &str {
        StmtContext::ddl_query(self)
    }

    fn ddl_sql_mode(&self) -> i64 {
        StmtContext::ddl_sql_mode(self)
    }

    fn sql_mode(&self) -> tidb_lexer::SqlMode {
        StmtContext::sql_mode(self)
    }

    fn ddl_query_rewrite(&self) -> Option<(String, String)> {
        StmtContext::ddl_query_rewrite(self)
    }

    fn rewrite_ddl_job_query(&self, original: String, replacement: String) {
        StmtContext::rewrite_ddl_job_query(self, original, replacement);
    }

    fn ddl_cdc_write_source(&self) -> u64 {
        StmtContext::ddl_cdc_write_source(self)
    }

    fn ddl_reorg_vars(&self) -> &tidb_variable::session_vars::DdlReorgVars {
        StmtContext::ddl_reorg_vars(self)
    }

    fn get_global_var(&self, name: &str) -> Option<String> {
        StmtContext::get_global_var(self, name)
    }

    fn ddl_trace_id(&self) -> Vec<u8> {
        StmtContext::ddl_trace_id(self)
    }

    fn ddl_session_alias(&self) -> &str {
        StmtContext::ddl_session_alias(self)
    }

    fn ddl_reorg_priority(&self) -> i64 {
        StmtContext::ddl_reorg_priority(self)
    }

    fn ddl_connection_id(&self) -> u64 {
        StmtContext::ddl_connection_id(self)
    }

    fn table_lock_context(&self) -> Option<tidb_sessionctx::SessionTableLocks> {
        StmtContext::table_lock_context(self).cloned()
    }

    fn ddl_current_user(&self) -> Option<String> {
        self.current_user_name().map(str::to_owned)
    }

    fn has_explicit_replica_writer_admin(&self) -> bool {
        self.can_write_read_only_schema(None)
    }

    fn can_write_read_only_schema(&self, database: &str) -> bool {
        StmtContext::can_write_read_only_schema(self, Some(database))
    }

    fn request_dynamic_verification(&self, privilege: &str) -> Option<bool> {
        self.dynamic_privilege().map(|check| check(privilege, false))
    }

    fn request_verification(
        &self,
        database: &str,
        table: &str,
        privilege: tidb_mysql::PrivilegeType,
    ) -> Option<bool> {
        self.session_privilege()
            .map(|check| check(database, table, "", privilege))
    }

    fn ddl_login_user(&self) -> Option<(String, String)> {
        let (user, host) = self.login_user_name()?.split_once('@')?;
        Some((user.to_owned(), host.to_owned()))
    }

    fn connection_charset_info(&self) -> (&str, &str) {
        StmtContext::connection_charset_info(self)
    }

    fn session_zone(&self) -> tidb_datatype::SessionTimeZone {
        StmtContext::session_zone(self)
    }

    fn like_default_escape(&self) -> u8 {
        StmtContext::like_default_escape(self)
    }

    fn default_week_format(&self) -> i64 {
        tidb_exprctx::Columns::default_week_format(self)
    }

    fn default_collation_for_utf8mb4(&self) -> &str {
        StmtContext::default_collation_for_utf8mb4(self)
    }

    fn append_warning_parts(&self, code: u16, message: &str) {
        StmtContext::append_warning_parts(self, code, message);
    }

    fn append_error_parts(&self, code: u16, message: &str) {
        StmtContext::append_error_parts(self, code, message);
    }

    fn append_note_parts(&self, code: u16, message: &str) {
        StmtContext::append_note_parts(self, code, message);
    }

    fn set_hypo_tiflash_replica(&self, schema: &str, table: &str, add: bool) {
        StmtContext::set_hypo_tiflash_replica(self, schema, table, add);
    }

    fn add_hypo_index(
        &self,
        schema: &str,
        table: &str,
        index: tidb_model::index::IndexInfo,
        hidden_columns: Vec<tidb_model::ColumnInfo>,
    ) -> Result<(), tidb_terror::MysqlError> {
        StmtContext::add_hypo_index(self, schema, table, index, hidden_columns)
    }

    fn drop_hypo_index(
        &self,
        schema: &str,
        table: &str,
        index: &str,
        if_exists: bool,
    ) -> Result<(), tidb_terror::MysqlError> {
        StmtContext::drop_hypo_index_from_ctx(self, schema, table, index, if_exists)
    }

    fn append_sql_warn(&self, warning: tidb_context::SqlWarn) {
        StmtContext::append_sql_warn(self, warning);
    }

    fn take_warnings(&self) -> Vec<tidb_context::SqlWarn> {
        StmtContext::take_warnings(self)
    }

    fn with_isolated_warnings(&self) -> Box<dyn crate::session_context::DdlSessionContext> {
        Box::new(StmtContext::with_isolated_warnings(self))
    }
}
