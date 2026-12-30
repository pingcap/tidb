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

//! The session's one DDL orchestration.
//!
//! Go has a single DDL path: the executor checks privileges, commits the open
//! transaction, builds a job, hands it to the `ddl` package and then copies the
//! job's outcome (warnings, the last-DDL record, a dropped current database)
//! back onto the session. Here the statement kinds that reach the cluster's
//! stored schema call their Go-named executor methods through
//! [`tidb_ddl::ClusterDdl`]; `DDLExec.Next` around that call is
//! `tidb_executor::ddl_exec::DdlExecSession`, whose session state this module
//! implements.

use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use tidb_driver_error::DriverError;
use tidb_sessionctx::StmtContext;

use crate::Session;

impl Session {
    /// The system session `AlterDDLJobExec` and `CommandDDLJobsExec` change
    /// jobs on (`GetSysSession`), under Go's `kv.WithInternalSourceType(ctx,
    /// kv.InternalTxnDDL)`; `None` without a domain.
    pub(crate) fn ddl_job_session(&self) -> Result<Option<tidb_ddl_session::DdlSession>, DriverError> {
        use crate::domain::cluster_session_node::DomainSessions as _;
        let Some(services) = self.domain_services() else {
            return Ok(None);
        };
        let domain = services
            .domain
            .upgrade()
            .ok_or_else(|| DriverError::unsupported("the node's domain is closed"))?;
        let mut session = domain.open_system_session().map_err(DriverError::from)?;
        session.set_internal_request_source(tidb_kv::INTERNAL_TXN_DDL);
        Ok(Some(crate::ddl_session_pool::ddl_session(session)))
    }

    /// Go `preprocessor.Enter`: inPrepare sets inCreateOrDropTable for
    /// ALTER TABLE and CREATE INDEX, so neither records a resolved name.
    pub(crate) fn ddl_names_skipped_in_prepare(&self, stmt: &tidb_ast::Stmt) -> bool {
        (self.in_prepare || self.binary_prepared_execution)
            && matches!(stmt, tidb_ast::Stmt::Ddl(ddl)
                if matches!(&**ddl, tidb_ast::DdlStmt::AlterTable(_) | tidb_ast::DdlStmt::CreateIndex(_)))
    }

    /// The executor's target checks Go makes before a DDL is built into a
    /// job, after `Compile` ([`Session::compile_statement`]): `SchemaByName`
    /// for CREATE TABLE, the LIKE source's kind, ALTER's base-table check.
    /// The executor builds the table and validates its definitions, so running
    /// it first answered build errors where Go answers 1049/1347.
    pub fn ddl_target_checks(&mut self, stmt: &tidb_ast::Stmt) -> Result<(), DriverError> {
        use tidb_ast::DdlStmt;
        let tidb_ast::Stmt::Ddl(ddl) = stmt else {
            return Ok(());
        };
        match ddl.as_ref() {
            DdlStmt::AlterTable(alter) => self.alter_table_target_precheck(alter)?,
            DdlStmt::CreateTable(create) => {
                let current_db = self.vars.current_db.clone();
                let (database, _) =
                    tidb_infoschema::split_table_path(&create.name, &current_db)?;
                let database = database.to_owned();
                let source = create
                    .like_table
                    .as_ref()
                    .map(|like| -> Result<(String, String), DriverError> {
                        let (schema, name) =
                            tidb_infoschema::split_table_path(like, &current_db)?;
                        Ok((schema.to_owned(), name.to_owned()))
                    })
                    .transpose()?;
                self.with_catalog_mut(|catalog| {
                    // Go `executor.CreateTable`'s `SchemaByName` (1049)
                    // precedes `BuildTableInfoWithStmt`.
                    if !catalog.schema_exists(&database) {
                        return Err(DriverError::from(
                            tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS
                                .gen_with_stack_by_args(&[(database.clone()).into()]),
                        ));
                    }
                    // Go `BuildTableInfoWithLike`: the source must be a base
                    // table; the message names the TARGET schema.
                    if let Some((schema, name)) = &source {
                        if let Some(
                            tidb_infoschema::TableEntry::View(_)
                            | tidb_infoschema::TableEntry::Sequence(_),
                        ) = catalog.table_in(schema, name)
                        {
                            return Err(DriverError::from(
                                tidb_infoschema::infoschema_errors::ERR_WRONG_OBJECT
                                    .gen_with_stack_by_args(&[
                                        (&database).into(),
                                        (&name).into(),
                                        ("BASE TABLE").into(),
                                    ]),
                            ));
                        }
                    }
                    Ok(())
                })?;
            }
            _ => {}
        }
        Ok(())
    }

    /// Go's preprocessor name resolution for one table reference: no current
    /// database is 1046 and a missing table 1146. It runs before the
    /// planner's privilege check, so a missing table answers 1146 even to a
    /// user who holds no privilege on it. A failure is Go `Compile`'s.
    pub fn require_table_exists(&mut self, path: &[tidb_ast::Name]) -> Result<(), DriverError> {
        let current_db = self.vars.current_db.clone();
        let (database, name) = tidb_infoschema::split_table_path(path, &current_db)
            .inspect_err(|_| self.set_compile_failed())?;
        let (database, name) = (database.to_owned(), name.to_owned());
        self.with_catalog_mut(|catalog| {
            catalog.table_by_name(&database, &name)?;
            Ok(())
        })
        .inspect_err(|_| self.set_compile_failed())
    }

    /// Go `executor.AlterTable`'s checks before its specification loop: the
    /// table must exist (1146) and be a base table (1347), for a caller that
    /// answers a specification refusal itself.
    pub fn alter_table_target_precheck(
        &mut self,
        alter: &tidb_ast::AlterTableStmt,
    ) -> Result<(), DriverError> {
        let current_db = self.vars.current_db.clone();
        let (database, name) =
            tidb_infoschema::split_table_path(&alter.name, &current_db)?;
        let (database, name) = (database.to_owned(), name.to_owned());
        self.with_catalog_mut(|catalog| match catalog.table_in(&database, &name) {
            None => Err(DriverError::from(
                tidb_infoschema::err_table_not_exists(&database, &name),
            )),
            Some(tidb_infoschema::TableEntry::View(_) | tidb_infoschema::TableEntry::Sequence(_)) => {
                Err(DriverError::from(
                    tidb_infoschema::infoschema_errors::ERR_WRONG_OBJECT.gen_with_stack_by_args(
                        &[(&database).into(), (&name).into(), ("BASE TABLE").into()],
                    ),
                ))
            }
            Some(_) => Ok(()),
        })
    }

    /// The check Go makes between `Compile` and its implicit-commit
    /// boundary (`ExecStmt`'s `tidb_snapshot` write refusal), while the
    /// connection's transaction is still intact, so a refusal neither
    /// publishes staged writes nor reaches the schema authority. The
    /// staleness check precedes `Compile` and the privileges are `Compile`'s
    /// ([`Session::compile_statement`]).
    pub fn begin_ddl_statement(&mut self, parsed: &tidb_ast::Stmt) -> Result<(), DriverError> {
        tidb_executor::adapter::check_no_delay_snapshot_writes(self, parsed)
    }
}

/// Go `DDLExec.Next`'s session.
impl tidb_executor::ddl_exec::DdlExecSession for Session {
    type LockEffect = crate::table_lock::ClusterDdlLockEffect;

    fn current_database(&self) -> &str {
        Session::current_database(self)
    }

    fn validate_executor_ddl_references(&mut self, parsed: &tidb_ast::Stmt) -> Result<(), DriverError> {
        Session::validate_executor_ddl_references(self, parsed)
    }

    fn cluster_executor_lock_effect(&self, parsed: &tidb_ast::Stmt) -> Self::LockEffect {
        Session::cluster_executor_lock_effect(self, parsed)
    }

    fn finish_cluster_ddl_lock_effect(&mut self, effect: Self::LockEffect, created_id: Option<i64>) {
        Session::finish_cluster_ddl_lock_effect(self, effect, created_id);
    }

    fn ddl_statement_context(&self) -> StmtContext {
        ResetContextOfStmt::ddl_statement_context(self)
    }

    fn drain_fold_stash(&mut self) {
        Session::drain_fold_stash(self);
    }

    fn record_last_ddl_info(&mut self, query: &str, seq_num: u64) {
        Session::record_last_ddl_info(self, query, seq_num);
    }

    fn append_sql_warning(&mut self, warning: tidb_context::SqlWarn) {
        Session::append_sql_warning(self, warning);
    }

    fn deselect_database(&mut self) {
        Session::deselect_database(self);
    }

    fn set_system_var(&mut self, name: &str, value: String) -> Result<(), DriverError> {
        self.vars.set_system(name, value)?;
        Ok(())
    }

    fn set_hypo_indexes(&mut self, indexes: tidb_variable::hypo_index::HypoIndexes) {
        self.hypo_indexes = std::sync::Arc::new(indexes);
    }

    fn set_hypo_tiflash_replica(&mut self, schema: &str, table: &str, add: bool) {
        std::sync::Arc::make_mut(&mut self.hypo_tiflash_replicas).set(schema, table, add);
    }
}
