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

//! Go `pkg/domain/extract.go`: the extract handle that dumps the plans of
//! the statements a statement summary recorded in a time range, with their
//! schemas, statistics, variables and bindings, into the extract task
//! directory (which the dump-file GC also walks).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, PoisonError, Weak};

use base64::engine::general_purpose::URL_SAFE;
use base64::Engine as _;
use chrono::{DateTime, FixedOffset};
use serde::Serialize;
use tidb_datatype::DatumRow as _;
use tidb_domain::plan_replayer::{exec_error, plan_replayer_ctx, PlanReplayerSessionVars};
use tidb_goruntime::sync::Mutex;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_logutil::zap_error;
use tidb_replayer::zip::ZipWriter;
use tidb_terror::MysqlError;

use super::plan_replayer::with_sctx;
use super::plan_replayer_dump::{
    create_file, dump_config, dump_global_bindings, dump_meta, dump_schemas, dump_stats, dump_tiflash_replica,
    dump_variables, encode_toml, table_by_name, with_dump_session, Archive, DumpSession, TableNameExtractor,
    TableNamePair,
};
use super::Domain;
use crate::sys_session::DomainSysSessionPool;

/// Go `ExtractMetaFile` indicates meta file for extract.
pub const EXTRACT_META_FILE: &str = "extract_meta.txt";

/// Go `ExtractTaskType` indicates type of extract task.
pub const EXTRACT_TASK_TYPE: &str = "taskType";
/// Go `ExtractPlanTaskSkipStats` indicates skip stats for extract plan task.
pub const EXTRACT_PLAN_TASK_SKIP_STATS: &str = "SkipStats";
/// Go `ExtractTaskDirName` indicates directory name for extract task.
pub const EXTRACT_TASK_DIR_NAME: &str = "extract";

/// Go `ExtractType` indicates type.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ExtractType {
    /// Go `ExtractPlanType` indicates extract plan task.
    #[default]
    Plan,
}

fn task_type_to_string(t: ExtractType) -> &'static str {
    match t {
        ExtractType::Plan => "Plan",
    }
}

/// Go `ExtractTask` indicates task.
#[derive(Clone, Debug)]
pub struct ExtractTask {
    /// Go `ExtractType`.
    pub extract_type: ExtractType,
    /// Go `IsBackgroundJob`.
    pub is_background_job: bool,
    // Param for Extract Plan
    /// Go `SkipStats`.
    pub skip_stats: bool,
    /// Go `UseHistoryView`.
    pub use_history_view: bool,
    // variables for plan task type
    /// Go's `time.Time`, formatted in its own location.
    pub begin: DateTime<FixedOffset>,
    /// Go `End`.
    pub end: DateTime<FixedOffset>,
}

/// Go `NewExtractPlanTask` returns extract plan task.
#[must_use]
pub fn new_extract_plan_task(
    begin: DateTime<FixedOffset>,
    end: DateTime<FixedOffset>,
) -> ExtractTask {
    ExtractTask {
        extract_type: ExtractType::Plan,
        is_background_job: false,
        skip_stats: false,
        use_history_view: false,
        begin,
        end,
    }
}

/// Go `ExtractHandle` handles the extractWorker to run extract the
/// information task like Plan or any others.
pub struct ExtractHandle {
    worker: ExtractWorker,
}

impl ExtractHandle {
    /// Go `ExtractHandle.ExtractTask` extract tasks.
    ///
    /// # Errors
    /// The extract task's error.
    pub fn extract_task(&self, task: &ExtractTask) -> Result<String, MysqlError> {
        // TODO: support background job later
        if task.is_background_job {
            return Ok(String::new());
        }
        self.worker.extract_task(task)
    }
}

impl Domain {
    /// Go `SetupExtractHandle` setups extract handler; a second call keeps
    /// the first handle.
    pub fn setup_extract_handle(self: &Arc<Self>) {
        self.extract_task_handle.get_or_init(|| {
            let worker = ExtractWorker {
                mu: Mutex::default(),
                dom: Arc::downgrade(self),
                sctx: self.advanced_sys_session_pool(),
            };
            Arc::new(ExtractHandle { worker })
        });
    }

    /// Go `GetExtractHandle` returns extract handle, absent until set up.
    #[must_use]
    pub fn get_extract_handle(&self) -> Option<Arc<ExtractHandle>> {
        self.extract_task_handle.get().cloned()
    }
}

struct ExtractWorker {
    mu: Mutex<()>,
    /// Go `GetDomain(w.sctx)`; the domain owns this worker.
    dom: Weak<Domain>,
    sctx: Arc<DomainSysSessionPool>,
}

/// The session one extract task runs on, and its domain's schema.
struct ExtractContext<'a> {
    dom: &'a Domain,
    is: &'a SessionExtendedInfoSchema,
    sctx: &'a DumpSession<'a>,
}

/// Go `stmtSummaryHistoryKey`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct StmtSummaryHistoryKey {
    digest: String,
    plan_digest: String,
}

/// Go `stmtSummaryHistoryRecord`.
#[derive(Clone, Debug, Default)]
struct StmtSummaryHistoryRecord {
    stmt_type: String,
    schema_name: String,
    tables: Vec<TableNamePair>,
    digest: String,
    plan_digest: String,
    sql: String,
    binary_plan: String,
    user_name: String,

    plan: String,
    skip: bool,
}

/// Go `extractPlanPackage`.
struct ExtractPlanPackage {
    tables: BTreeSet<TableNamePair>,
    records: HashMap<StmtSummaryHistoryKey, StmtSummaryHistoryRecord>,
}

impl ExtractWorker {
    fn extract_task(&self, task: &ExtractTask) -> Result<String, MysqlError> {
        let dom = self.dom.upgrade().ok_or_else(|| MysqlError::unknown("the domain is closed"))?;
        match task.extract_type {
            ExtractType::Plan => self.extract_plan_task(&dom, task),
        }
    }

    fn extract_plan_task(&self, dom: &Domain, task: &ExtractTask) -> Result<String, MysqlError> {
        if task.use_history_view
            && !tidb_config::config_tree::config::get_global_config().instance.stmt_summary_enable_persistent
        {
            return Err(MysqlError::unknown("tidb_stmt_summary_enable_persistent should be enabled for extract task"));
        }
        let failed = |message: &'static str| {
            move |error: &MysqlError| {
                tidb_logutil::bg_logger().error(message, &[zap_error(error.error_string())]);
            }
        };
        with_sctx(&self.sctx, |sctx| {
            with_dump_session(sctx, |sctx| {
                let is = dom.catalog.get_latest();
                let sctx = ExtractContext { dom, is: &is, sctx };
                let guard = self.mu.lock().unwrap_or_else(PoisonError::into_inner);
                let records = collect_records(&sctx, task)
                    .inspect_err(failed("collect stmt summary records failed for extract plan task"))?;
                drop(guard);
                let p = package_extract_plan_records(&sctx, records)
                    .inspect_err(failed("package stmt summary records failed for extract plan task"))?;
                dump_extract_plan_package(&sctx, task, &p)
            })
        })
    }
}

fn collect_records(
    sctx: &ExtractContext<'_>,
    task: &ExtractTask,
) -> Result<HashMap<StmtSummaryHistoryKey, StmtSummaryHistoryRecord>, MysqlError> {
    let source_table = if task.use_history_view {
        "STATEMENTS_SUMMARY_HISTORY"
    } else {
        "STATEMENTS_SUMMARY"
    };
    let (rows, _) = sctx
        .sctx
        .restricted_sql
        .exec_restricted_sql(
            &plan_replayer_ctx(),
            &[],
            &format!(
                "SELECT STMT_TYPE, DIGEST, PLAN_DIGEST,QUERY_SAMPLE_TEXT, BINARY_PLAN, TABLE_NAMES, SAMPLE_USER FROM INFORMATION_SCHEMA.{source_table} WHERE SUMMARY_END_TIME > '{}' AND SUMMARY_BEGIN_TIME < '{}'",
                task.begin.format(TIME_FORMAT),
                task.end.format(TIME_FORMAT)
            ),
            &[],
        )
        .map_err(exec_error)?;
    let mut collect_map = HashMap::new();
    for row in rows {
        let get = |i: usize| row.get_string(i);
        let mut record = StmtSummaryHistoryRecord {
            stmt_type: get(0),
            digest: get(1),
            plan_digest: get(2),
            sql: get(3),
            binary_plan: get(4),
            user_name: get(6),
            ..StmtSummaryHistoryRecord::default()
        };
        let table_names = get(5);
        let key = StmtSummaryHistoryKey {
            digest: record.digest.clone(),
            plan_digest: record.plan_digest.clone(),
        };
        let set_record = handle_table_names(sctx.is, &table_names, &mut record)?;
        if set_record && check_record_valid(&record) {
            collect_map.insert(key, record);
        }
    }
    Ok(collect_map)
}

/// Go `types.TimeFormat`.
const TIME_FORMAT: &str = "%Y-%m-%d %H:%M:%S";

fn handle_table_names(
    is: &SessionExtendedInfoSchema,
    table_names: &str,
    record: &mut StmtSummaryHistoryRecord,
) -> Result<bool, MysqlError> {
    for t in table_names.split(',') {
        let names: Vec<&str> = t.split('.').collect();
        let &[db_name, tbl_name] = names.as_slice() else {
            return Ok(false);
        };
        record.schema_name = db_name.to_owned();
        // skip internal schema record
        if matches!(
            tidb_mysql::to_lowercase(db_name).as_str(),
            "performance_schema" | "information_schema" | "metrics_schema" | "mysql"
        ) {
            return Ok(false);
        }
        let Some((_, table)) = is.table_info_by_name(db_name, tbl_name) else {
            return Ok(false);
        };
        record.tables.push(TableNamePair {
            db_name: db_name.to_owned(),
            table_name: tbl_name.to_owned(),
            is_view: table.read().is_view(),
        });
    }
    Ok(true)
}

fn check_record_valid(r: &StmtSummaryHistoryRecord) -> bool {
    if r.stmt_type != "Select" {
        return false;
    }
    if r.schema_name.is_empty() {
        return false;
    }
    if r.plan_digest.is_empty() {
        return false;
    }
    true
}

fn package_extract_plan_records(
    sctx: &ExtractContext<'_>,
    mut records: HashMap<StmtSummaryHistoryKey, StmtSummaryHistoryRecord>,
) -> Result<ExtractPlanPackage, MysqlError> {
    let mut tables = BTreeSet::new();
    for record in records.values_mut() {
        // skip the sql which has been cut off
        if record.sql.contains("(len:") {
            record.skip = true;
            continue;
        }
        record.plan = decode_binary_plan(sctx, &record.binary_plan)?;
        for tbl in &record.tables {
            tables.insert(tbl.clone());
        }
    }
    let mut p = ExtractPlanPackage { tables, records };
    handle_is_view(sctx, &mut p)?;
    Ok(p)
}

fn handle_is_view(sctx: &ExtractContext<'_>, p: &mut ExtractPlanPackage) -> Result<(), MysqlError> {
    let mut tne = TableNameExtractor::new(sctx.sctx.restricted_sql, sctx.is, "");
    for v in p.tables.iter().filter(|v| v.is_view) {
        tne.walk_view(&table_by_name(sctx.is, &v.db_name, &v.table_name)?)?;
    }
    p.tables.extend(tne.get_tables_and_views()?);
    Ok(())
}

fn decode_binary_plan(sctx: &ExtractContext<'_>, b_plan: &str) -> Result<String, MysqlError> {
    let (rows, _) = sctx
        .sctx
        .restricted_sql
        .exec_restricted_sql(
            &plan_replayer_ctx(),
            &[],
            &format!("SELECT tidb_decode_binary_plan('{b_plan}')"),
            &[],
        )
        .map_err(exec_error)?;
    let plan = rows.first().map(|row| row.get_string(0)).unwrap_or_default();
    Ok(plan.trim_matches('\n').to_owned())
}

/// Go `dumpExtractPlanPackage` will dump the information about sqls
/// collected in stmt_summary_history.
fn dump_extract_plan_package(
    sctx: &ExtractContext<'_>,
    task: &ExtractTask,
    p: &ExtractPlanPackage,
) -> Result<String, MysqlError> {
    let (f, name) = generate_extract_file()?;
    let mut zw = ZipWriter::new(f);
    let result = dump_package_files(sctx, task, p, &mut zw);
    if let Err(error) = &result {
        tidb_logutil::bg_logger().error("dump extract plan task failed", &[zap_error(error.error_string())]);
    }
    let closed = |message: &str, result: std::io::Result<()>| {
        if let Err(error) = result {
            let file = tidb_log::Field::string("file", name.as_str());
            tidb_logutil::bg_logger().warn(message, &[file, zap_error(error)]);
        }
    };
    closed("close zip writer failed", zw.close());
    closed("close file failed", zw.into_inner().close());
    result.map(|()| name)
}

/// The files of `dumpExtractPlanPackage`, in Go's order.
fn dump_package_files(
    sctx: &ExtractContext<'_>,
    task: &ExtractTask,
    p: &ExtractPlanPackage,
    zw: &mut Archive,
) -> Result<(), MysqlError> {
    let ExtractContext { dom, is, sctx } = sctx;
    dump_config(zw)?;
    dump_meta(zw)?;
    dump_extract_meta(task, zw)?;
    dump_schemas(sctx, zw, &p.tables)?;
    dump_tiflash_replica(is, zw, &p.tables)?;
    let mut session_vars = PlanReplayerSessionVars::default();
    sctx.vars
        .with_session_vars(&mut |vars| session_vars = PlanReplayerSessionVars::new(vars))
        .map_err(exec_error)?;
    dump_variables(sctx, &session_vars, zw)?;
    dump_global_bindings(sctx, zw)?;
    if !task.skip_stats {
        dump_stats(dom, is, zw, &p.tables)?;
    }
    // Dump sqls and plan
    dump_sql_records(&p.records, zw)
}

fn dump_sql_records(
    records: &HashMap<StmtSummaryHistoryKey, StmtSummaryHistoryRecord>,
    zw: &mut Archive,
) -> Result<(), MysqlError> {
    for (key, record) in records {
        if record.skip {
            dump_sql_record(record, &format!("skippedSQLs/{}.json", key.digest), zw)?;
        } else {
            dump_sql_record(record, &format!("SQLs/{}.json", key.digest), zw)?;
        }
    }
    Ok(())
}

/// Go `singleSQLRecord`.
#[derive(Serialize)]
struct SingleSqlRecord<'a> {
    schema: &'a str,
    plan: &'a str,
    sql: &'a str,
    digest: &'a str,
    #[serde(rename = "binaryPlan")]
    binary_plan: &'a str,
    #[serde(rename = "userName")]
    user_name: &'a str,
}

/// Go `dumpSQLRecord` dumps sql records into one file for each record, the
/// format is in json.
fn dump_sql_record(
    record: &StmtSummaryHistoryRecord,
    path: &str,
    zw: &mut Archive,
) -> Result<(), MysqlError> {
    let single_sql_record = SingleSqlRecord {
        schema: &record.schema_name,
        plan: &record.plan,
        sql: &record.sql,
        digest: &record.digest,
        binary_plan: &record.binary_plan,
        user_name: &record.user_name,
    };
    let content = serde_json::to_string(&single_sql_record)
        .map_err(|error| MysqlError::unknown(error.to_string()))?;
    // Go `json.Marshal`'s HTML escaping.
    create_file(
        zw,
        path,
        tidb_stringutil::go_json_html_escape(&content).as_bytes(),
    )
}

fn dump_extract_meta(
    task: &ExtractTask,
    zw: &mut Archive,
) -> Result<(), MysqlError> {
    let mut var_map = BTreeMap::new();
    var_map.insert(
        EXTRACT_TASK_TYPE.to_owned(),
        task_type_to_string(task.extract_type).to_owned(),
    );
    if task.extract_type == ExtractType::Plan {
        var_map.insert(
            EXTRACT_PLAN_TASK_SKIP_STATS.to_owned(),
            task.skip_stats.to_string(),
        );
    }
    create_file(zw, EXTRACT_META_FILE, encode_toml(&var_map).as_bytes())
}

/// Go `GenerateExtractFile` generates extract stmt file.
fn generate_extract_file(
) -> Result<(Box<dyn tidb_replayer::WriteCloser + Send>, String), MysqlError> {
    let path = get_extract_task_dir_name();
    let file_name = generate_extract_stmt_file()?;
    let storage =
        tidb_planner_extstore::get_global_ext_storage().map_err(MysqlError::unknown)?;
    let writer = tidb_replayer::Storage::create(
        storage.as_ref(),
        &std::path::Path::new(path).join(&file_name),
    )
    .map_err(|error| MysqlError::unknown(error.to_string()))?;
    let zf = tidb_replayer::new_file_writer(writer);
    Ok((Box::new(zf), file_name))
}

fn generate_extract_stmt_file() -> Result<String, MysqlError> {
    // Generate key and create zip file
    let time = match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(duration) => duration.as_nanos() as i64,
        Err(error) => -(error.duration().as_nanos() as i64),
    };
    let mut b = [0_u8; 16];
    getrandom::fill(&mut b).map_err(|error| MysqlError::unknown(error.to_string()))?;
    let key = URL_SAFE.encode(b);
    Ok(format!("extract_{key}_{time}.zip"))
}

/// Go `GetExtractTaskDirName` get extract dir name.
#[must_use]
pub const fn get_extract_task_dir_name() -> &'static str {
    EXTRACT_TASK_DIR_NAME
}
