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

//! Go `pkg/domain/plan_replayer_dump.go`: `DumpPlanReplayerInfo`, which
//! writes the archive of a `PLAN REPLAYER DUMP` or of a captured statement.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use tidb_ast::{SelectStmt, Stmt, TableRef, Visitable as _, VisitorRef};
use tidb_datatype::Datum;
use tidb_domain::plan_replayer::{
    dump_file, exec_error, plan_replayer_ctx, PlanReplayerDumpTask, PlanReplayerSessionVars,
    PLAN_REPLAYER_PRESIGN_EXPIRE,
};
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_log::{Field, Value};
use tidb_logutil::zap_error;
use tidb_mysql::to_lowercase;
use tidb_replayer::zip::ZipWriter;
use tidb_replayer::WriteCloser;
use tidb_sqlexec::{RestrictedSqlExecutor, SqlExecutor};
use tidb_stats_handle_metrics::domain_metrics;
use tidb_stats_handle_types::stats_cache::PhysicalTableStatsGetter;
use tidb_syssession::SessionVarsProvider;
use tidb_terror::MysqlError;

use super::plan_replayer::{insert_plan_replayer_status, PlanReplayerStatusRecord};
use super::Domain;
use crate::sys_session::DomainSysSession;

/// Go `sql_meta.toml`'s keys.
const PLAN_REPLAYER_SQL_META_START_TS: &str = "startTS";
const PLAN_REPLAYER_TASK_META_IS_CAPTURE: &str = "isCapture";
const PLAN_REPLAYER_TASK_META_IS_CONTINUES: &str = "isContinues";
const PLAN_REPLAYER_TASK_META_SQL_DIGEST: &str = "sqlDigest";
const PLAN_REPLAYER_TASK_META_PLAN_DIGEST: &str = "planDigest";

/// The archive of one dump: Go `zip.NewWriter(zf)`.
pub(super) type Archive = ZipWriter<Box<dyn WriteCloser + Send>>;

/// Go `sessionctx.Context`, as far as a dump or an extract task uses the
/// session it runs on.
pub struct DumpSession<'a> {
    /// Go `GetSQLExecutor()`.
    pub sql: &'a dyn SqlExecutor,
    /// Go `GetRestrictedSQLExecutor()`.
    pub restricted_sql: &'a dyn RestrictedSqlExecutor,
    /// Go `GetSessionVars()`.
    pub vars: &'a dyn SessionVarsProvider,
    /// Go `infoschema.SysVarHiddenForSem(sctx, name)`.
    pub sys_var_hidden_for_sem: &'a dyn Fn(&str) -> bool,
}

/// Runs `run` with the system session `sctx`.
pub(super) fn with_dump_session<T>(sctx: &dyn DomainSysSession, run: impl FnOnce(&DumpSession<'_>) -> T) -> T {
    let (sql, restricted_sql) = (sctx.sql_executor(), sctx.restricted_sql_executor());
    run(&DumpSession {
        sql: sql.as_ref(),
        restricted_sql: restricted_sql.as_ref(),
        vars: sctx,
        sys_var_hidden_for_sem: &|name| sctx.sys_var_hidden_for_sem(name),
    })
}

fn io_error(error: std::io::Error) -> MysqlError {
    MysqlError::unknown(error.to_string())
}

fn logger() -> tidb_log::Logger {
    tidb_logutil::with_category(&tidb_logutil::bg_logger(), "plan-replayer-dump")
}

/// Go `tableNamePair`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct TableNamePair {
    /// Go `DBName`.
    pub(super) db_name: String,
    /// Go `TableName`.
    pub(super) table_name: String,
    /// Go `IsView`.
    pub(super) is_view: bool,
}

/// Go `is.TableByName(ctx, schema, table)`'s `Meta()`.
pub(super) fn table_by_name(
    is: &SessionExtendedInfoSchema,
    schema: &str,
    table: &str,
) -> Result<tidb_model::GoShared<tidb_model::TableInfo>, MysqlError> {
    is.table_info_by_name(schema, table)
        .map(|(_, table)| table)
        .ok_or_else(|| MysqlError::from_owned_terror(tidb_infoschema::err_table_not_exists(schema, table)))
}

/// Go `tableNameExtractor`.
pub(super) struct TableNameExtractor<'a> {
    executor: &'a dyn RestrictedSqlExecutor,
    is: &'a SessionExtendedInfoSchema,
    cur_db: &'a str,
    names: BTreeSet<TableNamePair>,
    cte_names: HashSet<String>,
    err: Option<MysqlError>,
}

impl<'a> TableNameExtractor<'a> {
    pub(super) fn new(
        executor: &'a dyn RestrictedSqlExecutor,
        is: &'a SessionExtendedInfoSchema,
        cur_db: &'a str,
    ) -> Self {
        Self { executor, is, cur_db, names: BTreeSet::new(), cte_names: HashSet::new(), err: None }
    }

    /// Go `getTablesAndViews`, after the check of `tne.err` its callers make.
    pub(super) fn get_tables_and_views(self) -> Result<BTreeSet<TableNamePair>, MysqlError> {
        if let Some(error) = self.err {
            return Err(error);
        }
        let mut r = BTreeSet::new();
        for tablename in self.names {
            if tablename.is_view {
                r.insert(tablename);
                continue;
            }
            let TableNamePair { db_name, table_name, .. } = tablename.clone();
            // remove cte in table names
            if !self.cte_names.contains(&table_name) {
                r.insert(tablename);
            }
            // if the table has a foreign key, we need to add the referenced table to the list
            find_fk(self.is, &db_name, &table_name, &mut r)?;
        }
        Ok(r)
    }

    /// Go `ParseWithParams(ctx, view.SelectStmt)` and the walk over it.
    pub(super) fn walk_view(&mut self, view: &tidb_model::GoShared<tidb_model::TableInfo>) -> Result<(), MysqlError> {
        let sql = view.read().view.as_ref().map(|view| view.read().select_stmt.clone()).unwrap_or_default();
        let node = self.executor.parse_with_params(&plan_replayer_ctx(), &sql, &[]).map_err(exec_error)?;
        node.accept_ref(self);
        Ok(())
    }

    /// Go `handleIsView`, with `infoschema.TableIsView`.
    fn handle_is_view(&mut self, schema: &str, table: &str) -> Result<bool, MysqlError> {
        let Some((_, info)) = self.is.table_info_by_name(schema, table) else {
            return Ok(false);
        };
        if !info.read().is_view() {
            return Ok(false);
        }
        self.walk_view(&info).map(|()| true)
    }
}

fn find_fk(
    is: &SessionExtendedInfoSchema,
    db_name: &str,
    table_name: &str,
    table_map: &mut BTreeSet<TableNamePair>,
) -> Result<(), MysqlError> {
    let table = table_by_name(is, db_name, table_name)?;
    let foreign_keys = table.read().foreign_keys.clone();
    for fk in foreign_keys.iter_deref() {
        let fk = fk.read();
        let key = TableNamePair {
            db_name: fk.ref_schema.lowercase().to_owned(),
            table_name: fk.ref_table.lowercase().to_owned(),
            is_view: false,
        };
        // Skip already visited tables to prevent infinite recursion in case of circular foreign key definitions.
        if table_map.insert(key.clone()) {
            find_fk(is, &key.db_name, &key.table_name, table_map)?;
        }
    }
    Ok(())
}

impl VisitorRef for TableNameExtractor<'_> {
    fn enter(&mut self, node: &dyn std::any::Any) -> bool {
        node.is::<TableRef>()
    }

    fn leave(&mut self, node: &dyn std::any::Any) -> bool {
        if self.err.is_some() {
            return true;
        }
        if let Some(table) = node.downcast_ref::<TableRef>() {
            let (schema, name) = tidb_ast::schema_and_name(&table.name, self.cur_db);
            let (db_name, table_name) = (to_lowercase(schema), to_lowercase(name));
            match self.handle_is_view(&db_name, &table_name) {
                Err(error) => self.err = Some(error),
                Ok(is_view) => {
                    if self.is.table_info_by_name(&db_name, &table_name).is_some() {
                        self.names.insert(TableNamePair { db_name, table_name, is_view });
                    }
                }
            }
        } else if let Some(select) = node.downcast_ref::<SelectStmt>() {
            for cte in select.with.iter().flat_map(|with| with.ctes.iter()) {
                self.cte_names.insert(to_lowercase(&cte.name));
            }
        }
        true
    }
}

/// A statement's `Text()`.
fn text(stmt: &Stmt) -> String {
    String::from_utf8_lossy(stmt.text()).into_owned()
}

/// Go `DumpPlanReplayerInfo` dumps the information about the task's
/// statements into `task.zf` and records the dump in
/// `mysql.plan_replayer_status`.
///
/// # Errors
/// The first file that could not be written. A failed EXPLAIN is reported in
/// the archive's `errors.txt` instead.
///
/// # Panics
/// The task has no file.
pub fn dump_plan_replayer_info(
    dom: &Domain,
    sctx: &DumpSession<'_>,
    task: &mut PlanReplayerDumpTask,
) -> Result<(), MysqlError> {
    let mut zw = ZipWriter::new(task.zf.take().expect("the dump's file is open"));
    let mut records = Vec::new();
    let sqls: Vec<String> = task.exec_stmts.iter().map(text).collect();
    let quoted = Value::Array(sqls.iter().cloned().map(Value::Str).collect());
    let fields = if task.is_capture {
        vec![
            Field::string("sql-digest", task.key.sql_digest.as_str()),
            Field::string("plan-digest", task.key.plan_digest.as_str()),
            Field::new("sql", quoted),
            Field::new("isContinues", Value::Bool(task.is_continues_capture)),
        ]
    } else {
        vec![Field::new("sqls", quoted)]
    };
    logger().info("start to dump plan replayer result", &fields);

    let result = dump_files(dom, sctx, task, &sqls, &mut zw, &mut records);
    let mut err_msg = String::new();
    if let Err(error) = &result {
        // Go repeats the start line for a failed `PLAN REPLAYER DUMP`.
        let message = if task.is_capture { "dump file failed" } else { "start to dump plan replayer result" };
        logger().info(message, &fields);
        err_msg = error.error_string();
        domain_metrics::plan_replayer_dump_task_failed().inc();
    } else {
        domain_metrics::plan_replayer_dump_task_success().inc();
    }
    let mut closed = |message: &str, result: std::io::Result<()>| {
        if let Err(error) = result {
            logger().warn(message, &[zap_error(&error), Field::string("filename", task.file_name.as_str())]);
            err_msg = format!("{err_msg},{error}");
        }
    };
    closed("Closing zip writer failed", zw.close());
    closed("Closing zip file failed", zw.into_inner().close());
    if !err_msg.is_empty() {
        for record in &mut records {
            record.failed_reason.clone_from(&err_msg);
        }
    }
    insert_plan_replayer_status(dom, sctx.restricted_sql, &records);
    result
}

/// The files of `DumpPlanReplayerInfo`, in Go's order.
fn dump_files(
    dom: &Domain,
    sctx: &DumpSession<'_>,
    task: &mut PlanReplayerDumpTask,
    sqls: &[String],
    zw: &mut Archive,
    records: &mut Vec<PlanReplayerStatusRecord>,
) -> Result<(), MysqlError> {
    dump_sql_meta(zw, task)?;
    dump_config(zw)?;
    dump_meta(zw)?;
    // Retrieve all tables
    let is = dom.catalog.get_latest();
    let pairs = extract_table_names(sctx, &is, &task.exec_stmts, &task.session_vars.current_db).map_err(|error| {
        MysqlError::unknown(format!("plan replayer: invalid SQL text, err: {}", error.error_string()))
    })?;
    dump_schemas(sctx, zw, &pairs)?;
    dump_tiflash_replica(&is, zw, &pairs)?;
    dump_stats(dom, &is, zw, &pairs)?;
    dump_stats_mem_status(dom, &is, zw, &pairs)?;
    dump_variables(sctx, &task.session_vars, zw)?;
    dump_sqls(sqls, zw)?;
    // Dump session bindings: Go `dumpSessionBindings` or `dumpSessionBindRecords`
    if task.session_bindings.is_empty() {
        dump_query(sctx, zw, dump_file::PLAN_REPLAYER_SESSION_BINDING_FILE, "show bindings", true)?;
    } else {
        write_file(zw, dump_file::PLAN_REPLAYER_SESSION_BINDING_FILE, tab_lines(&task.session_bindings).as_bytes())?;
    }
    dump_global_bindings(sctx, zw)?;
    // Go `generateRecords`, or `dumpPlanReplayerExplain`'s records. The
    // presigned URL and the records come before the plan itself, so a
    // failure below is recorded.
    set_task_presigned_url(task);
    let encoded = !task.encoded_plan.is_empty();
    records.extend(sqls.iter().map(|sql| PlanReplayerStatusRecord {
        // A dump without a captured plan has no digests.
        sql_digest: if encoded { task.key.sql_digest.clone() } else { String::new() },
        plan_digest: if encoded { task.key.plan_digest.clone() } else { String::new() },
        origin_sql: sql.clone(),
        token: task.file_name.clone(),
        failed_reason: String::new(),
    }));
    let mut err_msgs = String::new();
    if encoded {
        // Go `dumpEncodedPlan`.
        let sql = format!("select tidb_decode_plan('{}')", task.encoded_plan);
        dump_query(sctx, zw, "explain/sql.txt", &sql, false)?;
    } else if let Err(error) = dump_explain(sctx, zw, task.analyze, sqls) {
        err_msgs = format!("{}\n", error.error_string());
    }
    // Go `dumpDebugTrace` and `dumpOneDebugTrace`: without a trace there is still one empty file for compatibility.
    write_file(zw, "debug_trace/debug_trace0.json", b"")?;
    // Go `dumpErrorMsgs`.
    if !err_msgs.is_empty() {
        write_file(zw, dump_file::PLAN_REPLAYER_ERROR_MESSAGE_FILE, err_msgs.as_bytes())?;
    }
    Ok(())
}

/// Go `zw.Create(name)` and the writes of `contents`.
pub(super) fn write_file(zw: &mut Archive, name: &str, contents: &[u8]) -> Result<(), MysqlError> {
    zw.create_file(name, contents).map_err(io_error)
}

/// Go `setTaskPresignedURL`.
fn set_task_presigned_url(task: &mut PlanReplayerDumpTask) {
    if task.is_capture {
        return;
    }
    match get_presigned_url(&task.file_name) {
        Ok(url) => task.presigned_url = url,
        Err(error) => logger().warn(
            "failed to get plan replayer presigned URL",
            &[zap_error(error), Field::string("filename", task.file_name.as_str())],
        ),
    }
}

fn get_presigned_url(file_name: &str) -> Result<String, String> {
    let path = format!("{}/{file_name}", tidb_replayer::get_plan_replayer_dir_name());
    tidb_planner_extstore::get_global_ext_storage()?
        .presign_file(&tidb_gocontext::Context::background(), &path, PLAN_REPLAYER_PRESIGN_EXPIRE)
        .map_err(|error| error.to_string())
}

fn dump_sql_meta(zw: &mut Archive, task: &PlanReplayerDumpTask) -> Result<(), MysqlError> {
    let var_map = BTreeMap::from([
        (PLAN_REPLAYER_SQL_META_START_TS.to_owned(), task.start_ts.to_string()),
        (PLAN_REPLAYER_TASK_META_IS_CAPTURE.to_owned(), task.is_capture.to_string()),
        (PLAN_REPLAYER_TASK_META_IS_CONTINUES.to_owned(), task.is_continues_capture.to_string()),
        (PLAN_REPLAYER_TASK_META_SQL_DIGEST.to_owned(), task.key.sql_digest.clone()),
        (PLAN_REPLAYER_TASK_META_PLAN_DIGEST.to_owned(), task.key.plan_digest.clone()),
    ]);
    write_file(zw, dump_file::PLAN_REPLAYER_SQL_META_FILE, encode_toml(&var_map).as_bytes())
}

pub(super) fn dump_config(zw: &mut Archive) -> Result<(), MysqlError> {
    if tidb_keyspace::is_multi_keyspace_mode() {
        return write_file(zw, dump_file::PLAN_REPLAYER_CONFIG_FILE,
            b"# Withheld: this server serves other keyspaces too, and its configuration is its operator's.\n");
    }
    let mut cfg = (*tidb_config::config_tree::config::get_global_config()).clone();
    // Exclude configured RU formulas from the exported plan replayer archive.
    cfg.ru_v2.ru_formula = tidb_config::config_tree::sections::RuFormula::default();
    let text = tidb_config::config_tree::to_toml(&cfg).map_err(|error| MysqlError::unknown(error.to_string()))?;
    write_file(zw, dump_file::PLAN_REPLAYER_CONFIG_FILE, text.as_bytes())
}

pub(super) fn dump_meta(zw: &mut Archive) -> Result<(), MysqlError> {
    write_file(zw, dump_file::PLAN_REPLAYER_META_FILE, tidb_printer::get_tidb_info().as_bytes())
}

pub(super) fn dump_tiflash_replica(
    is: &SessionExtendedInfoSchema,
    zw: &mut Archive,
    pairs: &BTreeSet<TableNamePair>,
) -> Result<(), MysqlError> {
    let mut rows = String::new();
    for pair in pairs {
        match table_by_name(is, &pair.db_name, &pair.table_name) {
            Err(error) => tidb_logutil::bg_logger().warn(
                "failed to find table info",
                &[
                    zap_error(error.error_string()),
                    Field::string("dbName", pair.db_name.as_str()),
                    Field::string("tableName", pair.table_name.as_str()),
                ],
            ),
            Ok(table) => {
                let count = table.read().tiflash_replica.as_ref().map_or(0, |replica| replica.read().count);
                if count > 0 {
                    rows.push_str(&format!("{}\t{}\t{count}\n", pair.db_name, pair.table_name));
                }
            }
        }
    }
    write_file(zw, dump_file::PLAN_REPLAYER_TIFLASH_REPLICAS_FILE, rows.as_bytes())
}

pub(super) fn dump_schemas(
    sctx: &DumpSession<'_>,
    zw: &mut Archive,
    pairs: &BTreeSet<TableNamePair>,
) -> Result<(), MysqlError> {
    let mut schema_meta = String::new();
    for pair in pairs {
        get_show_create_table(pair, zw, sctx)?;
        if !pair.is_view {
            schema_meta.push_str(&format!("{}.{};", pair.db_name, pair.table_name));
        }
    }
    // Go `dumpSchemaMeta`.
    let name = format!("schema/{}", dump_file::PLAN_REPLAYER_SCHEMA_META_FILE);
    write_file(zw, &name, schema_meta.as_bytes())
}

fn dump_stats_mem_status(
    dom: &Domain,
    is: &SessionExtendedInfoSchema,
    zw: &mut Archive,
    pairs: &BTreeSet<TableNamePair>,
) -> Result<(), MysqlError> {
    for pair in pairs.iter().filter(|pair| !pair.is_view) {
        let table = table_by_name(is, &pair.db_name, &pair.table_name)?;
        let table = table.read();
        let stats = PhysicalTableStatsGetter::get_physical_table_stats(dom.stats().as_ref(), table.id, &table, &pair.db_name)
            .unwrap_or_else(|| tidb_stats::pseudo_table(&table, false, true).into());
        let mut lines = "[INDEX]\n".to_owned();
        stats.hist_coll.for_each_index(|_, idx| {
            let name = idx.info.as_ref().map(|info| info.read().name.original().to_owned()).unwrap_or_default();
            lines.push_str(&format!("{name}={}\n", idx.stats_loaded_status.status_to_string()));
            false
        });
        lines.push_str("[COLUMN]\n");
        stats.hist_coll.for_each_column(|_, c| {
            let name = c.info.as_ref().map(|info| info.read().name.original().to_owned()).unwrap_or_default();
            lines.push_str(&format!("{name}={}\n", c.stats_loaded_status.status_to_string()));
            false
        });
        write_file(zw, &format!("statsMem/{}.{}.txt", pair.db_name, pair.table_name), lines.as_bytes())?;
    }
    Ok(())
}

pub(super) fn dump_stats(
    dom: &Domain,
    is: &SessionExtendedInfoSchema,
    zw: &mut Archive,
    pairs: &BTreeSet<TableNamePair>,
) -> Result<(), MysqlError> {
    for pair in pairs.iter().filter(|pair| !pair.is_view) {
        // Go `getStatsForTable`.
        let table = table_by_name(is, &pair.db_name, &pair.table_name)?.read().clone();
        let json = dom.dump_stats_to_json(&pair.db_name, &table, true).map_err(MysqlError::unknown)?;
        let data = serde_json::to_vec(&json).map_err(|error| MysqlError::unknown(error.to_string()))?;
        write_file(zw, &format!("stats/{}.{}.json", pair.db_name, pair.table_name), &data)?;
    }
    Ok(())
}

fn dump_sqls(sqls: &[String], zw: &mut Archive) -> Result<(), MysqlError> {
    for (i, sql) in sqls.iter().enumerate() {
        write_file(zw, &format!("sql/sql{i}.sql"), sql.as_bytes())?;
    }
    Ok(())
}

pub(super) fn dump_variables(
    sctx: &DumpSession<'_>,
    session_vars: &PlanReplayerSessionVars,
    zw: &mut Archive,
) -> Result<(), MysqlError> {
    let noop = tidb_vardef::snapshot::current().enable_noop_variables().load(std::sync::atomic::Ordering::Relaxed);
    let mut var_map = BTreeMap::new();
    for v in tidb_variable::sysvar::sys_vars() {
        if (v.is_noop() && !noop) || (sctx.sys_var_hidden_for_sem)(v.name) {
            continue;
        }
        let value = session_vars.get_session_or_global_system_var(v.name).map_err(MysqlError::unknown)?;
        var_map.insert(v.name.to_owned(), value);
    }
    write_file(zw, dump_file::PLAN_REPLAYER_VARIABLES_FILE, encode_toml(&var_map).as_bytes())
}

pub(super) fn dump_global_bindings(sctx: &DumpSession<'_>, zw: &mut Archive) -> Result<(), MysqlError> {
    dump_query(sctx, zw, dump_file::PLAN_REPLAYER_GLOBAL_BINDING_FILE, "show global bindings", false)
}

/// Go's repeated body: `sql`'s rows, tab-separated, as the file `name`.
fn dump_query(
    sctx: &DumpSession<'_>,
    zw: &mut Archive,
    name: &str,
    sql: &str,
    empty_as_nil: bool,
) -> Result<(), MysqlError> {
    let rows = execute(sctx, sql, empty_as_nil)?;
    write_file(zw, name, tab_lines(&rows).as_bytes())
}

/// Go `dumpExplain`; no debug trace is collected here.
fn dump_explain(sctx: &DumpSession<'_>, zw: &mut Archive, is_analyze: bool, sqls: &[String]) -> Result<(), MysqlError> {
    let in_plan_replayer =
        |on: bool| sctx.vars.with_session_vars(&mut |vars| vars.in_plan_replayer = on).map_err(exec_error);
    in_plan_replayer(true)?;
    let explain = if is_analyze { "explain analyze" } else { "explain" };
    let result = sqls.iter().enumerate().try_for_each(|(i, sql)| {
        // If there are multiple SQLs, write separate explain files
        let name = if sqls.len() > 1 { format!("explain/explain{i}.txt") } else { "explain.txt".to_owned() };
        // The file exists even when the statement fails.
        zw.create(&name).map_err(io_error)?;
        let rows = execute(sctx, &format!("{explain} {sql}"), false)?;
        zw.write_current(tab_lines(&rows).as_bytes()).map_err(io_error)
    });
    in_plan_replayer(false)?;
    result
}

fn extract_table_names(
    sctx: &DumpSession<'_>,
    is: &SessionExtendedInfoSchema,
    exec_stmts: &[Stmt],
    cur_db: &str,
) -> Result<BTreeSet<TableNamePair>, MysqlError> {
    let mut table_extractor = TableNameExtractor::new(sctx.restricted_sql, is, cur_db);
    for exec_stmt in exec_stmts {
        exec_stmt.accept_ref(&mut table_extractor);
    }
    table_extractor.get_tables_and_views()
}

fn get_show_create_table(pair: &TableNamePair, zw: &mut Archive, sctx: &DumpSession<'_>) -> Result<(), MysqlError> {
    let TableNamePair { db_name, table_name, is_view } = pair;
    let rows = execute(sctx, &format!("show create table `{db_name}`.`{table_name}`"), false)?;
    let (name, kind, columns) = if *is_view {
        (format!("view/{db_name}.{table_name}.view.txt"), "view", 4)
    } else {
        (format!("schema/{db_name}.{table_name}.schema.txt"), "table", 2)
    };
    zw.create(&name).map_err(io_error)?;
    let Some(row) = rows.first().filter(|row| row.len() == columns) else {
        return Err(MysqlError::unknown(format!("plan replayer: get create {kind} {db_name}.{table_name} failed")));
    };
    let text = format!("create database if not exists `{db_name}`; use `{db_name}`;{}", row[1]);
    zw.write_current(text.as_bytes()).map_err(io_error)
}

/// Go `GetSQLExecutor().Execute(ctx, sql)` and `resultSetToStringSlice` of
/// its first record set.
fn execute(sctx: &DumpSession<'_>, sql: &str, empty_as_nil: bool) -> Result<Vec<Vec<String>>, MysqlError> {
    let ctx = plan_replayer_ctx();
    let record_sets = sctx.sql.execute(&ctx, sql).map_err(exec_error)?;
    let Some(mut rs) = record_sets.into_iter().next() else {
        return Ok(Vec::new());
    };
    let rows = tidb_sqlexec::drain_record_set(&ctx, rs.as_mut(), 1024).map_err(exec_error)?;
    rs.close().map_err(exec_error)?;
    let cell = |datum: Datum| {
        if datum.is_null() {
            return Ok("<nil>".to_owned());
        }
        let text = datum.sql_string().map_err(|error| MysqlError::unknown(error.to_string()))?;
        Ok(if text.is_empty() && empty_as_nil { "<nil>".to_owned() } else { text })
    };
    rows.into_iter().map(|row| row.into_iter().map(cell).collect()).collect()
}

fn tab_lines(rows: &[Vec<String>]) -> String {
    rows.iter().map(|row| format!("{}\n", row.join("\t"))).collect()
}

/// A flat `map[string]string` as Go's `toml.NewEncoder(...).Encode(map)`
/// renders it: alphabetically sorted `key = "value"` lines.
#[must_use]
pub(super) fn encode_toml(records: &BTreeMap<String, String>) -> String {
    let mut out = String::new();
    for (key, value) in records {
        out.push_str(&toml_maybe_quoted_key(key));
        out.push_str(" = ");
        out.push_str(&toml_quoted(value));
        out.push('\n');
    }
    out
}

/// BurntSushi/toml `Key.maybeQuoted`: a bare key stays bare.
fn toml_maybe_quoted_key(key: &str) -> String {
    if key.is_empty() {
        return "\"\"".to_owned();
    }
    if key.chars().all(|r| r.is_ascii_alphanumeric() || r == '_' || r == '-') {
        return key.to_owned();
    }
    toml_quoted(key)
}

/// BurntSushi/toml `Encoder.writeQuoted`: `"` + `dblQuotedReplacer` + `"`.
fn toml_quoted(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\u{c}' => out.push_str("\\f"),
            '\r' => out.push_str("\\r"),
            '\u{0}'..='\u{1f}' | '\u{7f}' => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod flat_toml_tests {
    use super::encode_toml;

    /// BurntSushi/toml's `Encode(map[string]string)`: sorted keys, quoted
    /// values escaped by `dblQuotedReplacer`, keys bare unless they need
    /// quoting, so `LoadConfigForPlanReplayerLoad` decodes them back.
    #[test]
    fn flat_toml_escapes_like_gos_encoder() {
        let records = [
            ("ft_boolean_syntax", "+ -><()~*:\"\"&|"),
            ("a.b", "x"),
            ("path", "C:\\tmp\n\t\r\u{1}\u{7f}é"),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect();
        let text = encode_toml(&records);
        assert_eq!(
            text,
            "\"a.b\" = \"x\"\nft_boolean_syntax = \"+ -><()~*:\\\"\\\"&|\"\npath = \"C:\\\\tmp\\n\\t\\r\\u0001\\u007fé\"\n"
        );
        let decoded: std::collections::BTreeMap<String, String> = toml::from_str(&text).unwrap();
        assert_eq!(decoded, records);
    }
}
