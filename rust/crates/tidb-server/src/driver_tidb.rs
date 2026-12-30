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

//! Go `pkg/server/driver_tidb.go`: `TiDBDriver` over the domain and
//! `TiDBContext` over the session, each step answered by the session.

use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use tidb_ast::Stmt;
use tidb_execdetails::exec_details::ExecDetails;
use tidb_metrics::metricsutil::DbNames;
use tidb_executor::compiler::prepared::PrepareExec as _;
use tidb_session::domain::cluster_session_node::DomainSessions;
use tidb_domain_core::domain::Domain;
use tidb_session::domain::session_api::{ActiveQueryCancellation, GeneralExecuteOutcome, PreparedGeneral, QueryResult, SessionContext};
use tidb_terror::MysqlError;
use tidb_variable::wire_status::WireStatus;
use tidb_session::Session;
use tidb_globalconn::Allocator;

use crate::driver::{should_install_connection_alive, QuerySession, QuerySessionFactory};

impl QuerySessionFactory for Domain {
    type Session = Session;

    fn open_session(&self, context: SessionContext) -> Result<Session, MysqlError> {
        DomainSessions::open_session(self, context)
    }

    fn install_tls_manager(
        &self,
        manager: Arc<dyn tidb_sessmgr::TlsManager>,
        variables: Vec<(&'static str, String)>,
    ) {
        Domain::install_tls_manager(self, manager, variables);
    }

    fn server_identity(&self) -> Option<Arc<tidb_domain::server_id::ServerIdAuthority>> {
        Domain::server_identity(self)
    }

    fn connection_ids(&self) -> Option<Arc<dyn Allocator + Send + Sync>> {
        Some(self.next_conn_id())
    }

    fn session_manager(&self) -> Option<Arc<dyn tidb_sessmgr::processinfo::SessionManager>> {
        Some(Domain::session_manager(self))
    }

    fn expensive_query_handle(&self) -> Option<Arc<tidb_expensivequery::Handle>> {
        Some(Domain::expensive_query_handle(self))
    }

    fn keyspace_context(&self) -> Option<Arc<tidb_keyspace::KeyspaceContext>> {
        Domain::keyspace_context(self).cloned()
    }

    fn stop_auto_analyze(&self) {
        Domain::stop_auto_analyze(self);
    }

    fn kill_sys_processes(&self) {
        self.processes().kill_sys_processes();
    }
}

/// Go `TiDBContext`: the connection's session, as the protocol layer drives it.
impl QuerySession for Session {
    fn set_extensions(
        &mut self,
        extensions: tidb_extension::SessionExtensions,
        info: tidb_variable::connection_info::ConnectionInfo,
    ) {
        Session::set_extensions(self, extensions, info);
    }
    fn extension_connection_event_info(&self) -> Option<tidb_extension::ConnEventInfo> {
        Session::extension_connection_event_info(self)
    }
    fn session_user_for_log(&self) -> String {
        Session::session_user_for_log(self)
    }
    fn on_extension_stmt_end(
        &mut self,
        stmt_ctx_valid: bool,
        sql: &str,
        node: Option<&Stmt>,
        binary: Option<(&PreparedGeneral, &[tidb_param::PreparedValue])>,
        error: Option<&str>,
    ) {
        Session::on_extension_stmt_end(self, stmt_ctx_valid, sql, node, binary, error);
    }
    fn close_for_reset(&mut self) {
        Session::close_for_reset(self);
    }
    fn current_database(&self) -> &str {
        Session::current_database(self)
    }
    fn session_alias(&self) -> &str {
        self.vars().session_alias()
    }
    fn reset_connection(&mut self, db_name: &str, in_sandbox_mode: bool) -> Result<(), MysqlError> {
        // USE can rebind a dropped group. Bind only after USE.
        let resource_group = self.take_resource_group();
        if !db_name.is_empty() {
            crate::driver::use_db(self, db_name).1?;
        }
        // The saved database is restored before the sandbox, which blocks
        // the client's USE.
        if in_sandbox_mode {
            self.enable_sandbox_mode();
        }
        self.bind_resource_group(resource_group);
        Ok(())
    }

    fn migration_session(&mut self) -> Option<&mut Session> {
        Some(self)
    }

    fn retry_after_query_error(&mut self, error: &MysqlError) -> Result<bool, MysqlError> {
        Session::retry_after_query_error(self, error)
    }

    fn retrying(&self) -> bool {
        Session::retrying(self)
    }

    fn enable_lazy_cursor_fetch(&self) -> bool {
        self.vars().enable_lazy_cursor_fetch()
    }

    fn set_retrying(&mut self, retrying: bool) {
        Session::set_retrying(self, retrying);
    }

    fn with_write_retry_usage(&mut self, same_ctx: bool) {
        Session::with_write_retry_usage(self, same_ctx);
    }

    fn clear_write_retry_usage(&mut self) {
        Session::clear_write_retry_usage(self);
    }

    fn tiflash_fallback_allowed(&self, code: u16) -> bool {
        Session::tiflash_fallback_allowed(self, code)
    }

    fn set_tiflash_fallback(&mut self, on: bool) {
        Session::set_tiflash_fallback(self, on);
    }

    fn reopen_statement_boundary(&mut self, fallback_error: Option<&MysqlError>) {
        Session::reopen_statement_boundary(self, fallback_error);
    }

    fn append_statement_error(&mut self, error: &MysqlError) {
        Session::append_statement_error(self, error);
    }

    fn record_parse_failure(&mut self, error: &MysqlError) {
        self.record_parse_failure_coded(error.code, error.message.clone(), error.identity);
    }

    fn compile_failed(&self) -> bool {
        Session::compile_failed(self)
    }

    fn sql_cpu_usages(&self) -> Option<std::sync::Arc<tidb_ppcpuusage::SqlCpuUsages>> {
        Some(std::sync::Arc::clone(Session::sql_cpu_usages(self)))
    }

    fn prepared_stmt_by_name(&self, name: &str) -> Option<&tidb_ast::Stmt> {
        Session::prepared_stmt_by_name(self, name)
    }

    fn metrics_resource_group(&self) -> &str {
        self.current_resource_group()
    }
    fn metrics_statement_resource_group(&self) -> &str {
        self.active_resource_group()
    }
    fn with_statement_metrics(&self, observe: &mut dyn FnMut(DbNames<'_>, Option<&ExecDetails>)) {
        Session::with_statement_metrics(self, observe);
    }

    /// Go `TiDBContext.Parse`.
    fn parse_statement(&mut self, sql: &str) -> Result<Stmt, MysqlError> {
        self.parse_at_statement_boundary(sql).map_err(MysqlError::from)
    }

    fn affected_rows(&self) -> u64 {
        Session::affected_rows(self)
    }

    fn last_insert_id(&self) -> u64 {
        self.statement_insert_id()
    }

    fn take_local_infile_request(&mut self) -> Option<String> {
        self.local_infile_request()
    }

    fn finish_execute_stmt(&mut self, cost: Duration) {
        self.finish_txn_write_throughput(cost);
    }

    fn set_connection_attributes(
        &mut self,
        attributes: std::collections::BTreeMap<String, String>,
    ) {
        Session::set_connection_attributes(self, attributes);
    }

    fn attach_client_conn_writer(&mut self) {
        Session::attach_client_conn_writer(self);
    }

    fn query_cancellation(&self) -> Option<Arc<dyn ActiveQueryCancellation>> {
        Some(Arc::new(self.begin_command()))
    }

    fn sql_killer(&self) -> Option<Arc<tidb_sqlkiller::SqlKiller>> {
        Some(Session::sql_killer(self))
    }

    fn should_install_connection_alive(&self, stmt: &Stmt) -> bool {
        let session = self;
        should_install_connection_alive(stmt, |name| {
            session.prepared_statement_node(name)
        })
    }

    fn wait_timeout(&self) -> Duration {
        Session::wait_timeout(self)
    }

    fn release_deferred_drops(&mut self) {
        Session::release_deferred_drops(self);
    }

    fn commit_wait_group(&self) -> Option<&Arc<tidb_goruntime::wait_group::WaitGroup>> {
        Some(Session::commit_wait_group(self))
    }

    /// This session's own `@@max_allowed_packet`; see the trait's own doc for
    /// why Go rebinds the packet reader from it on every packet.
    fn max_allowed_packet(&self) -> Option<usize> {
        Some(Session::max_allowed_packet(self) as usize)
    }

    fn try_consume_long_data(&mut self, bytes: i64) -> bool {
        Session::try_consume_long_data(self, bytes)
    }

    fn release_long_data(&mut self, bytes: i64) {
        Session::release_long_data(self, bytes);
    }

    fn connection_id(&self) -> u64 {
        Session::connection_id(self)
    }

    fn parse<'a>(&mut self, sql: &'a str) -> Result<Vec<(Cow<'a, str>, Stmt)>, MysqlError> {
        self.parse_command(sql).map_err(MysqlError::from)
    }

    fn check_multi_statement_mode(&mut self, client_multi_statements: bool) -> Result<(), MysqlError> {
        Session::check_multi_statement_mode(self, client_multi_statements).map_err(MysqlError::from)
    }

    fn begin_parsed_statement(&mut self, sql: &str, stmt: &Stmt) -> Result<(), MysqlError> {
        Session::begin_parsed_statement(self, sql, stmt).map_err(MysqlError::from)
    }

    fn in_multi_stmts(&self) -> bool {
        self.vars().in_multi_stmts
    }

    fn prefetch_point_plan_keys(&mut self, statements: &[(Cow<'_, str>, Stmt)], sql: &str) -> Result<(), MysqlError> {
        self.node_conn().prefetch_point_plan_keys(statements, sql)
    }

    fn set_point_plan_value(&mut self, index: Option<usize>) {
        Session::set_point_plan_value(self, index);
    }

    fn finish_multi_statements(&mut self) {
        Session::finish_multi_statements(self);
    }

    fn field_list(&mut self, table: &str) -> Result<Vec<tidb_server_internal_column::ColumnInfo>, MysqlError> {
        self.node_conn().rebuild_catalog_if_stale();
        let fields = Session::field_list(self, table).map_err(MysqlError::from)?;
        Ok(fields
            .into_iter()
            .map(|(field, column)| crate::column_convert::convert_field_list_column(field, &column.read()))
            .collect())
    }

    /// The live status word Go reads with `cc.ctx.Status()` before every
    /// OK/EOF packet. The driver session owns the transaction state this tier
    /// acts on, so the wire word and the tier's behaviour cannot disagree.
    fn wire_status(&self) -> WireStatus {
        tidb_session::domain::wire_status::session_status(self)
    }

    /// The OK/EOF packet's warning count, read off the same buffer
    /// `SHOW WARNINGS` reports (Go `ctx.WarningCount()`).
    fn warning_count(&self) -> u16 {
        self.wire_warning_count()
    }

    fn statement_info(&self) -> Vec<u8> {
        self.statement_message().as_bytes().to_vec()
    }

    fn warning_codes(&self) -> Vec<u16> {
        self.warnings()
            .iter()
            .map(|warning| warning.code())
            .collect()
    }

    /// Go `clientConn.initResultEncoder`'s read: this session's
    /// `@@character_set_results`.
    fn result_charset(&self) -> Cow<'_, str> {
        Session::result_charset(self)
    }

    fn init_input_encoder(&self) -> Cow<'_, str> {
        Session::input_charset(self)
    }

    /// Go leaves `CurrentDB` empty when the handshake carried no schema; see
    /// the trait's own doc.
    fn deselect_database(&mut self) {
        Session::deselect_database(self);
    }

    fn set_collation(&mut self, collation_id: u8) -> Result<(), MysqlError> {
        Session::set_collation(self, i32::from(collation_id)).map_err(MysqlError::unknown)
    }

    fn close_prepared(&mut self, statement: &PreparedGeneral) {
        if let Some(prepared) = statement.prepared_ast() {
            Session::close_prepared(self, prepared);
        }
        // Go `TiDBStatement.Close`'s `RemovePreparedStmt`.
        tidb_executor::sessionctx::SessionContext::session_vars_mut(self).remove_prepared_stmt();
    }
    fn execute_stmt<'a>(
        &'a mut self,
        sql: &str,
        stmt: &Stmt,
    ) -> Result<Option<QueryResult<'a>>, MysqlError> {
        self.node_conn().execute_stmt(sql, stmt)
    }
    fn finish_local_infile(
        &mut self,
        file: std::sync::Arc<dyn tidb_executor::load_data::LoadDataReaderBuilder>,
    ) -> Result<(), MysqlError> {
        self.node_conn().finish_local_infile(file)
    }
    fn refuse_local_infile(&mut self, error: MysqlError) -> MysqlError {
        self.node_conn().refuse_local_infile(error)
    }
    fn stmt_ctx_task_id(&self) -> u64 {
        Self::stmt_ctx_task_id(self)
    }
    fn prepare_general(&mut self, sql: &str) -> Result<PreparedGeneral, MysqlError> {
        let prepared = self.node_conn().prepare_general(sql)?;
        // Go `PrepareExec`'s `vars.AddPreparedStmt`.
        tidb_executor::sessionctx::SessionContext::session_vars_mut(self)
            .add_prepared_stmt()
            .map_err(|error| MysqlError::from(tidb_driver_error::DriverError::from(error)))?;
        Ok(prepared)
    }
    fn execute_general<'a>(
        &'a mut self,
        statement: &PreparedGeneral,
        values: &[tidb_param::PreparedValue],
    ) -> Result<GeneralExecuteOutcome<'a>, MysqlError> {
        self.node_conn().execute_general(statement, values)
    }
}
