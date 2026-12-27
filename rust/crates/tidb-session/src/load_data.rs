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

//! `LOAD DATA` in the session: Go's planner privilege check
//! (`buildLoadData`'s visit info), `ResetContextOfStmt`'s LOAD DATA arm and
//! `LoadDataExec`, over [`tidb_executor::load_data`].
//!
//! A LOCAL load is two steps on the wire. The connection first asks
//! [`crate::Session::preprocess_load_data_local`], which runs everything Go runs
//! before `LoadDataExec.Open` sends the `0xfb` file request; it then installs
//! the builder of the file's reader
//! ([`crate::Session::set_load_data_reader_builder`]) and runs the statement,
//! whose dispatch arm reads the file through it.

use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use tidb_ast::{LoadDataOnDuplicate, LoadDataStmt, Stmt};
use tidb_executor::load_data::{LoadDataExec, LoadDataReaderBuilder, LoadDataSource};

use crate::{DriverError, StmtOutput};

impl LoadDataExec for crate::Session {
    /// Go `Compile` for LOAD DATA: resolve the table, check privileges and
    /// table mode, then let `executorBuilder.buildLoadData` validate input.
    fn prepare_load_data(
        &mut self,
        load: &LoadDataStmt,
    ) -> Result<tidb_executor::load_data::PreparedLoadData, DriverError> {
        // Go `Compile`'s preprocessor refuses a read-only target
        // (bf712cf67f6) before `buildLoadData` checks the input.
        let statement = Stmt::Dml(tidb_ast::NodeBox::new(tidb_ast::DmlStmt::LoadData(Box::new(load.clone()))));
        tidb_planner::preprocess::schema_read_only_checker(&statement, &*self)
            .map_err(tidb_executor::driver::planner_error_to_driver)?;
        // LOCAL paths name client files and must not be interpreted as
        // storage URLs.
        if !load.local {
            tidb_planner::plan_builder::parse_import_source(&load.path, &|| self.cloud_storage_allowed_endpoints())
                .map_err(tidb_executor::driver::planner_error_to_driver)?;
        }
        let current_db = self.vars.current_db.clone();
        let env = self.load_data_env();
        let privileges = match load.table.as_slice() {
            [schema, table] => self.load_data_privileges(schema, table, load.on_duplicate),
            [table] if !current_db.is_empty() => {
                self.load_data_privileges(&current_db, table, load.on_duplicate)
            }
            _ => Ok(()),
        };
        let checks = privileges.and_then(|()| {
            self.check_table_mode(&Stmt::Dml(tidb_ast::NodeBox::new(tidb_ast::DmlStmt::LoadData(Box::new(load.clone())))))
        });
        self.with_catalog_mut(|catalog| {
            tidb_executor::load_data::build_load_data(
                load, catalog, &current_db, &env, |_, _| checks,
            )
        })
    }
}

impl crate::Session {
    /// `@@global.tidb_cloud_storage_allowed_endpoints`.
    pub(crate) fn cloud_storage_allowed_endpoints(&self) -> Option<String> {
        self.vars
            .global_sysvars()
            .get(tidb_vardef::tidb_vars::TIDB_CLOUD_STORAGE_ALLOWED_ENDPOINTS)
            .ok()
    }

    /// Go `clientConn.preprocessLoadDataLocal` accepted the statement (the
    /// client can send files) and the executor was built: on success the
    /// connection may request the file. A failure is the statement's error,
    /// recorded as Go records one after its statement context reset.
    pub fn preprocess_load_data_local(&mut self, stmt: &Stmt) -> Result<(), DriverError> {
        let Stmt::Dml(dml) = stmt else {
            return Ok(());
        };
        let tidb_ast::DmlStmt::LoadData(load) = dml.as_ref() else {
            return Ok(());
        };
        self.local_infile_accepted = true;
        // The statement context resets now that the connection accepted the
        // load (the parse kept the previous statement's warnings in case it
        // refused).
        self.warnings.clear();
        let prepared = self.prepare_load_data(load);
        if let Err(error) = &prepared {
            self.local_infile_accepted = false;
            let reported = error.clone().to_mysql_error();
            self.record_parse_failure_coded(reported.code, reported.message, reported.identity);
        }
        prepared.map(|_| ())
    }

    /// Go `SetValue(LoadDataReaderBuilderKey, readerBuilder)`: what the
    /// accepted LOCAL load reads its file through, each time it runs. The
    /// connection keeps the builder; it is gone once the exchange ended.
    pub fn set_load_data_reader_builder(&mut self, builder: std::sync::Weak<dyn LoadDataReaderBuilder>) {
        self.load_data_reader_builder = Some(builder);
    }

    /// Ends the LOCAL load's file exchange once its statement finished.
    pub fn clear_local_infile(&mut self) {
        self.load_data_reader_builder = None;
        self.local_infile_accepted = false;
    }

    /// Go `LoadDataExec` under `ResetContextOfStmt`'s `*ast.LoadDataStmt` arm.
    pub(crate) fn run_load_data_stmt(
        &mut self,
        load: &LoadDataStmt,
        stmt: &Stmt,
    ) -> Result<StmtOutput, DriverError> {
        let builder = self.load_data_reader_builder.as_ref().and_then(std::sync::Weak::upgrade);
        // Go `handleLoadData` refuses a LOCAL load the connection did not
        // accept before anything else runs.
        let not_allowed = || {
            DriverError::from(
                (&tidb_server_err::servererr_errors::ERR_NOT_ALLOWED_COMMAND).gen_with_stack(
                    "The used command is not allowed with this MySQL version".to_owned(),
                ),
            )
        };
        if load.local && (!self.local_infile_accepted || builder.is_none()) {
            return Err(not_allowed());
        }
        let prepared = self.prepare_load_data(load)?;
        self.end_compile();
        // Go `LoadDataExec.Next`'s `loadRemote`.
        let controller = if load.local {
            None
        } else {
            Some(self.with_catalog_mut(|catalog| tidb_executor::load_data::load_remote(&prepared, catalog))?)
        };
        let env = self.load_data_env();
        let restrictive = env.strict_sql_mode && load.on_duplicate != LoadDataOnDuplicate::Ignore;
        let ctx = self
            .statement_context_ignoring(true, !restrictive)
            .with_statement_priority(tidb_executor::stmt_ctx_build::statement_priority(stmt))
            .with_statement_class(tidb_sessionctx::StatementClass::LoadData);
        // Go `LoadDataWorker.checkAndInsertOneBatch`: LOW_PRIORITY lowers both
        // the reads and the commit of the transaction it writes in.
        if ctx.statement_priority() == tidb_ast::StatementPriority::Low {
            self.statement_kv_context.update(|context| context.txn_priority = Some(tidb_kv::Priority::Low));
        }
        let current_db = self.vars.current_db.clone();
        let result = self.with_staged_catalog(|catalog| {
            let source = match (&controller, &builder) {
                (Some(controller), _) => LoadDataSource::Remote(controller),
                (None, Some(builder)) => LoadDataSource::Client(&**builder),
                (None, None) => return Err(not_allowed()),
            };
            tidb_executor::load_data::run_load_data(
                &prepared,
                source,
                catalog,
                &current_db,
                &ctx,
                &env,
            )
        });
        if let Some(controller) = &controller {
            controller.close();
        } else if let Err(error) = &result {
            self.logger().error("load local data failed", &[tidb_logutil::zap_error(error.error_string())]);
        }
        self.drain_eval_warnings(&ctx);
        self.vars.statement_insert_id = ctx
            .published_last_insert_id()
            .unwrap_or_else(|| ctx.given_insert_id());
        self.publish_statement_info(&ctx);
        let (affected, _) = result?;
        Ok(StmtOutput::Affected(affected))
    }
}
