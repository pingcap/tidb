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

//! Go `LOAD DATA` (`pkg/executor/load_data.go`): [`LoadDataWorker`] over the
//! importer's `LoadDataController`, and its encode and commit workers.
//!
//! [`build_load_data`] is everything Go decides before `LoadDataExec.Open`
//! asks the client for its file; [`LoadDataWorker::next`] is the rest. Go's
//! two workers are goroutines over a channel of batches; here one batch is
//! encoded, then committed. Rows are written as INSERT writes them
//! ([`InsertValues`]), inside the statement's own transaction.

use std::io::Read;

use tidb_ast::{LoadDataOnDuplicate, LoadDataStmt};
use tidb_datatype::Datum;
use tidb_executor_importer::{ASTArgs, LoadDataController, LoadDataReaderInfo, Plan};
use tidb_expr::expression::Expression;
use tidb_gocontext::Context;
use tidb_hack::raw_bytes::bytes_to_str;
use tidb_lightning_mydump::{parse_compression_on_file_extension, to_storage_compress_type, CsvError, Parser};
use tidb_log::{Field, Value};
use tidb_objstore::objectio::Reader;
use tidb_privilege::PrivilegeTypeExt;

use crate::driver::MLogTables;
use crate::insert_common::{resolve_insert_target, InsertTargetLayout, InsertValues};
use crate::{DriverError, SessionExtendedInfoSchema, StmtContext, TableEntry};

/// Go `InsertValues.maxRowsInBatch` of a LOAD DATA.
const MAX_ROWS_IN_BATCH: usize = 1000;

/// Session state Go's LOAD DATA reads while it is built.
#[derive(Clone, Debug)]
pub struct LoadDataEnv {
    /// `character_set_database`, the default `CHARACTER SET`.
    pub charset_database: Option<String>,
    /// Go `SessionVars.SQLMode`.
    pub sql_mode: tidb_mysql::SqlMode,
    /// The session's materialized view maintenance state.
    pub mview_session_vars: tidb_planner::util::MViewSessionVars,
}

fn plain_error(message: impl Into<String>) -> DriverError {
    DriverError::Mysql(crate::MysqlError::unknown(message.into()))
}

/// Go `PlanBuilder.buildLoadData` and `executorBuilder.buildLoadData`.
/// `check_privileges` is the planner's visit-info check, run after the table
/// resolves and before the executor builder's own checks.
pub fn build_load_data(
    load: &LoadDataStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    env: &LoadDataEnv,
    check_privileges: impl FnOnce(&str, &str) -> Result<(), DriverError>,
) -> Result<LoadDataWorker, DriverError> {
    let (database, name) = match load.table.as_slice() {
        [database, name] => (database.as_str(), name.as_str()),
        [_] if current_db.is_empty() => {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[]),
            ));
        }
        [name] => (current_db, name.as_str()),
        _ => return Err(DriverError::unsupported("LOAD DATA names a table path")),
    };
    let entry = catalog.table_by_name(database, name)?;
    // Go master `buildLoadData`: the plan's guard, before its visit infos.
    if let TableEntry::Kv(table) = entry {
        let info = table.meta();
        let info = info.read();
        tidb_planner::util::check_mview_updatable(&env.mview_session_vars, &info, info.name.original(), "LOAD")
            .map_err(crate::driver::planner_error_to_driver)?;
    }
    check_privileges(database, name)?;
    let TableEntry::Kv(table) = entry else {
        return Err(DriverError::from(
            tidb_plannererrors::ERR_NON_UPDATABLE_TABLE
                .gen_with_stack_by_args(&[name.into(), "LOAD".into()]),
        ));
    };
    LoadDataWorker::new(load, database, table, env)
}

/// Go `LoadDataReaderBuilder`: asks the client for its file and reads it from
/// the connection as the client sends it.
pub trait LoadDataReaderBuilder: Send + Sync {
    /// Go `LoadDataReaderBuilder.Build`. A statement that runs again asks for
    /// the file again.
    ///
    /// # Errors
    ///
    /// The connection could not send the request.
    fn build(&self, filepath: &str) -> std::io::Result<Box<dyn std::io::Read + Send>>;
}

/// A client file already in memory.
impl LoadDataReaderBuilder for Vec<u8> {
    fn build(&self, _filepath: &str) -> std::io::Result<Box<dyn std::io::Read + Send>> {
        Ok(Box::new(std::io::Cursor::new(self.clone())))
    }
}

/// Go `clientConn.getDataFromPath`: the whole file.
///
/// # Errors
///
/// The connection's own failure.
pub fn get_data_from_path(builder: &dyn LoadDataReaderBuilder, path: &str) -> std::io::Result<Vec<u8>> {
    let mut data = Vec::new();
    builder.build(path)?.read_to_end(&mut data)?;
    Ok(data)
}

/// Go `SimpleSeekerOnReadCloser`: answers its position, and seeks nowhere.
struct SimpleSeekerOnReadCloser {
    r: Box<dyn Read + Send>,
    pos: u64,
}

impl Read for SimpleSeekerOnReadCloser {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.r.read(buf)?;
        self.pos += n as u64;
        Ok(n)
    }
}

impl std::io::Seek for SimpleSeekerOnReadCloser {
    fn seek(&mut self, pos: std::io::SeekFrom) -> std::io::Result<u64> {
        if pos == std::io::SeekFrom::Current(0) {
            return Ok(self.pos);
        }
        Err(std::io::Error::other(format!("unsupported seek on SimpleSeekerOnReadCloser: {pos:?}")))
    }
}

impl Reader for SimpleSeekerOnReadCloser {
    fn get_file_size(&self) -> tidb_objstore::error::Result<i64> {
        Err(tidb_objstore::Error::other("unsupported GetFileSize on SimpleSeekerOnReadCloser"))
    }
}

/// Go `NewPlanFromLoadDataPlan`.
fn new_plan_from_load_data_plan(load: &LoadDataStmt, database: &str, env: &LoadDataEnv) -> Plan {
    let info = tidb_planner::explain::new_line_fields_info(Some(&load.fields), Some(&load.lines));
    let text = |bytes: &[u8]| bytes_to_str(bytes).into_owned();
    let mut field_null_def = Vec::new();
    let mut null_value_opt_enclosed = false;
    if let Some(defined) = &load.fields.defined_null_by {
        field_null_def.push(defined.clone());
        null_value_opt_enclosed = load.fields.null_optionally_enclosed;
    } else if !info.fields_enclosed_by.is_empty() {
        field_null_def.push("NULL".to_owned());
    }
    if let Some(&escape) = info.fields_escaped_by.first() {
        field_null_def.push(text(&[escape, b'N']));
    }
    Plan {
        db_name: tidb_hack::go_to_lower(database),
        path: load.path.clone(),
        format: tidb_executor_importer::DATA_FORMAT_DELIMITED_DATA.to_owned(),
        data_source_type: "file".to_owned(),
        restrictive: env.sql_mode.has_strict_mode() && load.on_duplicate != LoadDataOnDuplicate::Ignore,
        field_null_def,
        null_value_opt_enclosed,
        fields_terminated_by: text(&info.fields_terminated_by),
        fields_enclosed_by: text(&info.fields_enclosed_by),
        fields_escaped_by: text(&info.fields_escaped_by),
        fields_opt_enclosed: info.fields_opt_enclosed,
        lines_starting_by: text(&info.lines_starting_by),
        lines_terminated_by: text(&info.lines_terminated_by),
        ignore_lines: load.ignore_lines.unwrap_or(0),
        sql_mode: env.sql_mode.0,
        charset: load.charset.clone().or_else(|| env.charset_database.clone()),
        ..Plan::default()
    }
}

/// Go `ASTArgsFromPlan`.
fn ast_args_from_plan(load: &LoadDataStmt) -> ASTArgs {
    ASTArgs {
        columns_and_user_vars: load.columns_and_user_vars.clone(),
        column_assignments: load.column_assignments.clone(),
    }
}

/// Go `LoadDataWorker`: does a LOAD DATA job.
#[derive(Debug)]
pub struct LoadDataWorker {
    controller: LoadDataController,
    database: String,
    /// Go `LoadDataController.OnDuplicate`.
    on_duplicate: LoadDataOnDuplicate,
    /// Go `LoadDataExec.FileLocRef` is `FileLocClient`.
    local: bool,
}

/// What [`InsertValues`] borrows while a load runs.
struct InsertTarget {
    insert: tidb_ast::InsertStmt,
    layout: InsertTargetLayout,
    mlogs: MLogTables,
    /// Go's LOAD DATA `InsertValues` carries no foreign-key checks.
    fk: std::cell::RefCell<crate::foreign_key::WithForeignKeyTrigger>,
}

impl LoadDataWorker {
    /// Go `NewLoadDataWorker`. The statement's context takes
    /// `setNonRestrictiveFlags` when it is made, from [`Self::restrictive`].
    fn new(
        load: &LoadDataStmt,
        database: &str,
        table: &tidb_table::tables::TableCommon,
        env: &LoadDataEnv,
    ) -> Result<Self, DriverError> {
        let import_plan = new_plan_from_load_data_plan(load, database, env);
        let controller = LoadDataController::new(import_plan, table.clone(), ast_args_from_plan(load))?;
        Ok(Self {
            controller,
            database: database.to_owned(),
            on_duplicate: load.on_duplicate,
            local: load.local,
        })
    }

    /// Go `Plan.Restrictive`: a strict SQL mode without `IGNORE`. Otherwise
    /// every value-level error is a warning.
    #[must_use]
    pub fn restrictive(&self) -> bool {
        self.controller.plan.restrictive
    }

    /// Go `GetInfilePath`: the `INFILE` path the client is asked for.
    #[must_use]
    pub fn get_infile_path(&self) -> &str {
        &self.controller.plan.path
    }

    /// Go `LoadDataExec.Open` and `Next`; `reader_builder` is the
    /// connection's, for a LOCAL load.
    ///
    /// # Errors
    ///
    /// The source's, or of a row that cannot be encoded or written.
    pub fn next(
        &mut self,
        reader_builder: Option<&dyn LoadDataReaderBuilder>,
        catalog: &mut SessionExtendedInfoSchema,
        ctx: &StmtContext,
    ) -> Result<(), DriverError> {
        if !self.local {
            return self.load_remote(catalog, ctx);
        }
        let reader = reader_builder
            .ok_or_else(|| plain_error("load local data, reader is nil"))?
            .build(self.get_infile_path())
            .map_err(|error| plain_error(error.to_string()))?;
        self.load_local(reader, catalog, ctx)
    }

    /// Go `LoadDataWorker.Close`.
    pub fn close(&self) {
        self.controller.close();
    }

    /// Go `LoadDataWorker.loadRemote`: every file of the statement's URL. A
    /// path on the server is refused.
    fn load_remote(&mut self, catalog: &mut SessionExtendedInfoSchema, ctx: &StmtContext) -> Result<(), DriverError> {
        self.controller.init_data_files(&Context::background())?;
        self.load(self.controller.get_load_data_reader_infos(), catalog, ctx)
    }

    /// Go `LoadDataWorker.LoadLocal`: reads from the client's connection.
    fn load_local(
        &self,
        r: Box<dyn Read + Send>,
        catalog: &mut SessionExtendedInfoSchema,
        ctx: &StmtContext,
    ) -> Result<(), DriverError> {
        let compress_tp = to_storage_compress_type(parse_compression_on_file_extension(self.get_infile_path()))
            .map_err(plain_error)?;
        let reader = LoadDataReaderInfo {
            opener: Box::new(move |_| {
                tidb_objstore::compress::intercept_decompress_reader(
                    Box::new(SimpleSeekerOnReadCloser { r, pos: 0 }),
                    compress_tp,
                    tidb_objstore::compressedio::DecompressConfig { zstd_decode_concurrency: 1 },
                )
                .map_err(|error| plain_error(error.to_string()))
            }),
            remote: None,
        };
        self.load(vec![reader], catalog, ctx)
    }

    /// Go `LoadDataWorker.load`.
    fn load(
        &self,
        reader_infos: Vec<LoadDataReaderInfo<'_>>,
        catalog: &mut SessionExtendedInfoSchema,
        ctx: &StmtContext,
    ) -> Result<(), DriverError> {
        // Go `initEncodeCommitWorkers`.
        let target = self.create_insert_values(catalog, ctx)?;
        let (col_assign_exprs, expr_warnings) = self.create_col_assign_exprs(catalog, ctx)?;
        let mut values = InsertValues::new(
            &target.insert,
            &target.layout,
            None,
            Some(self.restrictive()),
            catalog,
            ctx,
            &target.fk,
            &target.mlogs,
            None,
        )?;
        let mut encoder =
            EncodeWorker { controller: &self.controller, col_assign_exprs, rows: Vec::new(), cur_batch_cnt: 0 };
        let mut committer = CommitWorker { on_duplicate: self.on_duplicate, task_cnt: 0 };
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/BeforeCommitWork", |_| {});
        let result = encoder.process_stream(&Context::background(), reader_infos, &mut values, &mut committer);
        set_result(&values, &expr_warnings);
        result
    }

    /// Go `createInsertValues`.
    fn create_insert_values(
        &self,
        catalog: &SessionExtendedInfoSchema,
        ctx: &StmtContext,
    ) -> Result<InsertTarget, DriverError> {
        let insert_columns: Vec<String> = self
            .controller
            .insert_columns
            .iter()
            .map(|column| column.read().name.original().to_owned())
            .collect();
        if insert_columns.iter().any(|column| column == tidb_model::column::EXTRA_HANDLE_NAME)
            && !ctx.allow_write_row_id()
        {
            return Err(plain_error("load data statement for _tidb_rowid are not supported"));
        }
        let table = self.controller.table.name();
        let insert = tidb_ast::InsertStmt {
            hints: Default::default(),
            priority: tidb_ast::StatementPriority::None,
            ignore: self.on_duplicate == LoadDataOnDuplicate::Ignore,
            table: tidb_ast::name_path([self.database.as_str(), table.as_str()]),
            partitions: Vec::new(),
            columns: insert_columns.iter().map(|column| tidb_ast::name_path([column])).collect(),
            columns_specified: true,
            set_columns: Vec::new(),
            rows: Vec::new(),
            source: None,
            on_duplicate: Vec::new(),
            row_alias: None,
            column_aliases: Vec::new(),
            returning: Default::default(),
            set_syntax: false,
            replace: self.on_duplicate == LoadDataOnDuplicate::Replace,
        };
        let layout = resolve_insert_target(&insert, catalog, &self.database, ctx)?;
        let mlogs = MLogTables::wrap(
            catalog,
            [(layout.database.as_str(), layout.table_name.as_str())],
            tidb_table::tables::mview_log::MLogSourceStmt::LoadData,
        )?;
        let fk = std::cell::RefCell::new(crate::foreign_key::WithForeignKeyTrigger::empty());
        Ok(InsertTarget { insert, layout, mlogs, fk })
    }

    /// Go `createColAssignExprs`: the SET expressions, built once, and the
    /// statement's warnings so far, which count for each row encoded.
    fn create_col_assign_exprs(
        &self,
        catalog: &SessionExtendedInfoSchema,
        ctx: &StmtContext,
    ) -> Result<(Vec<Expression>, Vec<tidb_context::SqlWarn>), DriverError> {
        let hooks = crate::driver::planner_bridge::driver_hooks(catalog);
        let assignments = &self.controller.ast_args.column_assignments;
        let mut all_warnings = Vec::new();
        let mut exprs = Vec::with_capacity(assignments.len());
        for assign in assignments {
            let expr = tidb_planner::statement_plan::rewrite_ast_expr_with_plan_ctx(
                &hooks,
                &assign.value,
                catalog,
                &self.database,
                ctx,
            );
            ctx.drain_fold_warnings();
            all_warnings.extend(ctx.split_off_warnings(0));
            let expr = expr.map_err(crate::driver::planner_error_to_driver)?;
            // `1 IN (SELECT ...)` becomes a join, and the expression the join's
            // column, which no row has: Go dereferences a nil chunk there.
            if !tidb_expr::simple_expr::extract_columns(&expr).is_empty() {
                return Err(DriverError::unsupported("a LOAD DATA assignment over a subquery that becomes a join"));
            }
            exprs.push(expr);
        }
        Ok((exprs, all_warnings))
    }
}

/// Go `LoadDataWorker.setResult`: the assignment expressions' build warnings
/// count once for each row processed.
fn set_result(values: &InsertValues<'_>, col_assign_expr_warnings: &[tidb_context::SqlWarn]) {
    let ctx = values.ctx;
    let num_records = values.record_rows;
    let num_warnings = (ctx.warning_count() as u64)
        .saturating_add(num_records.saturating_mul(col_assign_expr_warnings.len() as u64))
        .min(u64::from(u16::MAX));
    if !col_assign_expr_warnings.is_empty() {
        let room = (num_warnings as usize).saturating_sub(ctx.warning_count());
        ctx.extend_warnings(col_assign_expr_warnings.iter().cycle().take(room).cloned().collect());
    }
    ctx.set_message(format!(
        "Records: {num_records}  Deleted: {}  Skipped: {}  Warnings: {num_warnings}",
        values.deleted_rows,
        num_records.saturating_sub(values.copied_rows),
    ));
}

/// Go `encodeWorker`: a sub-worker of [`LoadDataWorker`] that encodes data.
struct EncodeWorker<'a> {
    controller: &'a LoadDataController,
    col_assign_exprs: Vec<Expression>,
    /// The batch's rows. One that could not be built counts in
    /// `cur_batch_cnt` and is not here; Go keeps a nil row in its place.
    rows: Vec<Vec<Datum>>,
    /// Go `curBatchCnt`.
    cur_batch_cnt: u64,
}

impl EncodeWorker<'_> {
    /// Go `processStream`: parses each reader's file and processes it.
    fn process_stream(
        &mut self,
        ctx: &Context,
        reader_infos: Vec<LoadDataReaderInfo<'_>>,
        values: &mut InsertValues<'_>,
        committer: &mut CommitWorker,
    ) -> Result<(), DriverError> {
        let csv_config = self.controller.generate_csv_config();
        for reader_info in reader_infos {
            let mut data_parser = tidb_executor_importer::new_load_data_parser(
                ctx,
                &self.controller.plan,
                &csv_config,
                self.controller.data_store.as_ref(),
                reader_info,
            )?;
            tidb_executor_importer::handle_skip_n_rows(data_parser.as_mut(), self.controller.plan.ignore_lines)
                .map_err(|error| plain_error(error.to_string()))?;
            self.process_one_stream(data_parser.as_mut(), values, committer)?;
        }
        // Go's `commitWork` waits for a task once more before it ends.
        commit_work_error()
    }

    /// Go `processOneStream`: returns when the parser has no more rows.
    fn process_one_stream(
        &mut self,
        parser: &mut dyn Parser,
        values: &mut InsertValues<'_>,
        committer: &mut CommitWorker,
    ) -> Result<(), DriverError> {
        loop {
            self.rows = Vec::with_capacity(MAX_ROWS_IN_BATCH);
            self.cur_batch_cnt = 0;
            self.read_one_batch_rows(parser, values)?;
            if self.cur_batch_cnt == 0 {
                return Ok(());
            }
            if let Some(error) = values.ctx.statement_memory().sql_killer().handle_signal() {
                values.ctx.logger().info("load data query interrupted quit data processing", &[]);
                return Err(DriverError::from(error));
            }
            committer.commit_work(values, &self.rows, self.cur_batch_cnt)?;
        }
    }

    /// Go `readOneBatchRows`: `cur_batch_cnt` stays 0 at the end of the file.
    fn read_one_batch_rows(
        &mut self,
        parser: &mut dyn Parser,
        values: &mut InsertValues<'_>,
    ) -> Result<(), DriverError> {
        loop {
            match parser.read_row() {
                Ok(()) => {}
                Err(CsvError::Eof) => return Ok(()),
                Err(error) => {
                    return Err(DriverError::from(tidb_exeerrors::ERR_LOAD_DATA_CANT_READ.gen_with_stack_by_args(&[
                        error.to_string().into(),
                        "Only the following formats delimited text file (csv, tsv), parquet, sql are supported. Please provide the valid source file(s)".into(),
                    ])));
                }
            }
            // The first row is row 1: its number names it in errors.
            values.row_count += 1;
            if let Some(row) = self.parser_data_2_table_data(&parser.last_row().row, values)? {
                self.rows.push(row);
            }
            self.cur_batch_cnt += 1;
            if values.row_count % MAX_ROWS_IN_BATCH == 0 {
                values.ctx.logger().info(
                    "batch limit hit when inserting rows",
                    &[
                        Field::new("maxBatchRows", Value::I64(values.ctx.executor_chunk_sizes().1 as i64)),
                        Field::new("totalRows", Value::U64(values.row_count as u64)),
                    ],
                );
                return Ok(());
            }
        }
    }

    /// Go `parserData2TableData`: `None` for a row that is left out with a
    /// warning.
    fn parser_data_2_table_data(
        &self,
        parser_data: &[Datum],
        values: &mut InsertValues<'_>,
    ) -> Result<Option<Vec<Datum>>, DriverError> {
        let ctx = values.ctx;
        let restrictive = self.controller.plan.restrictive;
        let mismatch = match parser_data.len().cmp(&self.controller.get_field_count()) {
            std::cmp::Ordering::Less => Some(&tidb_exeerrors::ERR_WARN_TOO_FEW_RECORDS),
            std::cmp::Ordering::Greater => Some(&tidb_exeerrors::ERR_WARN_TOO_MANY_RECORDS),
            std::cmp::Ordering::Equal => None,
        };
        if let Some(mismatch) = mismatch {
            let error = DriverError::from(mismatch.gen_with_stack_by_args(&[values.row_count.into()]));
            if restrictive {
                return Err(error);
            }
            values.handle_warning(&error.to_mysql_error());
        }
        let set_var = |name: Option<&str>, col: Option<&Datum>| {
            let Some(vars) = ctx.user_vars() else { return };
            // User variable names are not case-sensitive.
            let name = tidb_hack::go_to_lower(name.unwrap_or_default());
            match col {
                Some(value) if !value.is_null() => vars.set_user_var_val(&name, value.clone()),
                _ => vars.unset_user_var(&name),
            }
        };
        let field_mappings = &self.controller.field_mappings;
        let mut row = Vec::with_capacity(field_mappings.len() + self.col_assign_exprs.len());
        for (i, mapping) in field_mappings.iter().enumerate() {
            let data = parser_data.get(i);
            let Some(column) = &mapping.column else {
                // A `_tidb_rowid` field has neither a column nor a variable.
                set_var(mapping.user_var.as_deref(), data);
                continue;
            };
            let column = column.read();
            row.push(match data {
                // Don't set the value for generated columns.
                _ if column.is_generated() => Datum::Null,
                Some(data) => data.clone(),
                // Missing fields use schema defaults; explicit NULL and empty
                // fields do not.
                None => values.get_col_default_value(column.offset as usize)?,
            });
        }
        for expr in &self.col_assign_exprs {
            // eval expression of `SET` clause
            row.push(match expr.eval(ctx, tidb_chunk::row::Row::empty()) {
                Ok(value) => value,
                Err(error) => {
                    let error = DriverError::Exec(crate::ExecError::Eval(error));
                    if restrictive {
                        return Err(error);
                    }
                    values.handle_warning(&error.to_mysql_error());
                    Datum::Null
                }
            });
        }
        match values.get_row(row) {
            Ok(row) => Ok(Some(row)),
            Err(error) if restrictive || error.equal(&tidb_dbterror::ERR_INVALID_AUTO_RANDOM) => Err(error),
            Err(error) => {
                values.handle_warning(&error.clone().to_mysql_error());
                ctx.logger().error("failed to get row", &[tidb_logutil::zap_error(error.error_string())]);
                Ok(None)
            }
        }
    }
}

/// Go `commitWorker`: a sub-worker of [`LoadDataWorker`] that commits data.
struct CommitWorker {
    on_duplicate: LoadDataOnDuplicate,
    task_cnt: u64,
}

/// The failpoint at the top of Go `commitWork`'s loop.
fn commit_work_error() -> Result<(), DriverError> {
    match tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/CommitWorkError") {
        Some(_) => Err(plain_error("mock commit work error")),
        None => Ok(()),
    }
}

impl CommitWorker {
    /// Go `commitWork`, for one task.
    fn commit_work(&mut self, values: &mut InsertValues<'_>, rows: &[Vec<Datum>], cnt: u64) -> Result<(), DriverError> {
        commit_work_error()?;
        let start = std::time::Instant::now();
        self.commit_one_task(values, rows, cnt)?;
        self.task_cnt += 1;
        values.ctx.logger().info(
            "commit one task success",
            &[
                Field::duration("commit time usage", start.elapsed()),
                Field::new("keys processed", Value::U64(cnt)),
                Field::new("taskCnt processed", Value::U64(self.task_cnt)),
            ],
        );
        Ok(())
    }

    /// Go `commitOneTask`.
    fn commit_one_task(&self, values: &mut InsertValues<'_>, rows: &[Vec<Datum>], cnt: u64) -> Result<(), DriverError> {
        self.check_and_insert_one_batch(values, rows, cnt).inspect_err(|error| {
            values
                .ctx
                .logger()
                .error("commit error CheckAndInsert", &[tidb_logutil::zap_error(error.error_string())]);
        })?;
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/commitOneTaskErr").is_some() {
            return Err(plain_error("mock commit one task error"));
        }
        Ok(())
    }

    /// Go `checkAndInsertOneBatch`. The transaction already has the priority
    /// of a `LOW_PRIORITY` statement.
    fn check_and_insert_one_batch(
        &self,
        values: &mut InsertValues<'_>,
        rows: &[Vec<Datum>],
        cnt: u64,
    ) -> Result<(), DriverError> {
        values.record_rows += cnt;
        // Go `Txn(true)`. A start timestamp of zero is an activation that
        // failed, which the second call reports.
        let store = crate::statement_store_ref(values.ctx);
        if store.start_ts() == 0 {
            store.stmt_for_update_ts()?;
        }
        match self.on_duplicate {
            LoadDataOnDuplicate::Replace => values.batch_check_and_insert(rows, true)?,
            LoadDataOnDuplicate::Ignore => values.batch_check_and_insert(rows, false)?,
            LoadDataOnDuplicate::Error => values.add_records(rows)?,
        }
        crate::txn_may_flush(values.ctx)
    }
}

/// Go `buildLoadData`'s privilege check and `LoadDataExec`'s preparation,
/// over the session.
pub trait LoadDataExec: crate::show::exec::ShowExec {
    /// The session's values `buildLoadData` and `NewPlanFromLoadDataPlan` read.
    fn load_data_env(&self) -> LoadDataEnv {
        LoadDataEnv {
            charset_database: self
                .session_vars()
                .get_system("character_set_database")
                .inspect_err(|error| {
                    tidb_logutil::bg_logger()
                        .error("LOAD DATA get charset failed", &[tidb_logutil::zap_error(error)]);
                })
                .ok(),
            sql_mode: self.session_vars().sql_mode(),
            mview_session_vars: tidb_planner::util::MViewSessionVars {
                in_mview_maintenance: self.session_vars().in_mview_maintenance,
                in_restricted_sql: self.session_vars().restricted_sql,
                auth_user: self.privilege_context().map(|(_, user, host)| (user.to_owned(), host.to_owned())),
            },
        }
    }

    /// Go `buildLoadData`'s visit info: INSERT on the table, and DELETE too
    /// for REPLACE, named by the table as written.
    fn load_data_privileges(
        &self,
        schema: &str,
        table: &str,
        on_duplicate: LoadDataOnDuplicate,
    ) -> Result<(), DriverError> {
        let Some((_, user, host)) = self.privilege_context() else {
            return Ok(());
        };
        let mut required = vec![tidb_mysql::InsertPriv];
        if on_duplicate == LoadDataOnDuplicate::Replace {
            required.push(tidb_mysql::DeletePriv);
        }
        for privilege in required {
            let granted =
                tidb_privilege::verification::mem_db_verdict_mask(schema, privilege.bit())
                    .unwrap_or_else(|| self.has_scoped_privilege(schema, table, privilege));
            if !granted {
                return Err(DriverError::from(
                    tidb_plannererrors::ERR_TABLEACCESS_DENIED.gen_with_stack_by_args(
                        &[
                            privilege.print_name().into(),
                            user.to_owned().into(),
                            host.to_owned().into(),
                            table.to_owned().into(),
                        ],
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Everything Go checks before `LoadDataExec.Open`: the table, the
    /// privileges, then the executor builder and `NewLoadDataWorker`.
    fn prepare_load_data(&mut self, load: &LoadDataStmt) -> Result<LoadDataWorker, DriverError>;
}
