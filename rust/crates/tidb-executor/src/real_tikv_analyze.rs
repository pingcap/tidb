// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Cluster ANALYZE sampling and statistics persistence.
//!
//! SessionExtendedInfoSchema selection and previous statistics are read at the sampling TSO.
//! Coprocessor sampling follows Go's analyze snapshot setting: snapshot reads
//! use that TSO, while the default reads use RC at the latest version.
//! Statistics are saved in a separate transaction; its version and the
//! build's snapshot serve distinct purposes in concurrent-ANALYZE checks.

use std::collections::HashSet;
use tidb_goruntime::sync::Mutex;
use std::sync::Arc;

use tidb_stats::row_sampler::get_adjusted_sample_rate;
use tidb_stats_handle_globalstats::global_stats::GlobalStatsInfo;
use tidb_kv::kv_storage::Storage;
use tidb_sqlkiller::SqlKiller;

use crate::cluster_analyze::{analyze_independent_index_with_progress, AnalyzeStatement};
use tidb_stats::analyze::AnalyzeOptions;
use tidb_planner::plan_builder::analyze::{
    Analyze, AnalyzeColumnsTask, AnalyzeIndexTask, AnalyzeOptionType, AnalyzeOpts, AnalyzeResets, AnalyzeTableID,
};
use tidb_stats_handle_storage::save::{AnalyzeResults, STATS_VERSION_2};
use tidb_stats_handle_storage::stats_read_writer::{self, StatsSessionPool};
use tidb_terror::MysqlError;
use tidb_sqlescape::SqlArg;
pub use crate::analyze::sample_rate_reason;
use tidb_pdhelper::{CountingSession, GLOBAL_PD_HELPER};
use tidb_stats_handle_analyze::Handle;


pub use tidb_stats::analyze_jobs::{AnalyzeJob, JobType};
pub use tidb_stats_handle_types::analyze_jobs::AnalyzeJobRecorder;

/// What Go's `AnalyzeExec` and its builder take from the statement's
/// `sessionctx.Context`.
pub struct AnalyzeSession {
    /// Go `GetStore()`.
    pub store: Arc<dyn Storage>,
    /// Go `domain.GetAnalyzeStatsHandle(sctx)`.
    pub stats_handle: Arc<Handle>,
    /// Go `executorBuilder.getSnapshotTS()`.
    pub snapshot_ts: u64,
    /// Go `GetSessionVars().SnapshotInfoschema` of a cross keyspace session.
    pub snapshot_info_schema: Option<crate::SessionExtendedInfoSchema>,
    /// Go `GetSessionVars().StmtCtx.ResourceGroupName`.
    pub resource_group: String,
    /// Go `infosync.GetServerInfo()`'s address, which the analyze jobs name.
    pub instance: String,
    /// Go `GetSessionVars().ConnectionID`.
    pub connection_id: u64,
    /// Go `domain.GetDomain(sctx).SysProcTracker()`, which Go's failpoints
    /// kill the running auto analyzes through.
    pub sys_proc_tracker: Option<Arc<dyn tidb_sqlexec::Tracker>>,
}

impl AnalyzeSession {
    /// Go `executorBuilder.getApproximateTableCountFromStorage`.
    fn get_approximate_table_count_from_storage(
        &self,
        ctx: &tidb_gocontext::Context,
        tid: i64,
        task: &AnalyzeColumnsTask,
    ) -> (f64, bool) {
        let info = &task.analyze_info;
        GLOBAL_PD_HELPER.get_approximate_table_count_from_storage(
            ctx,
            CountingSession {
                store: &*self.store,
                stats_pool: &*self.stats_handle.session_pool,
                snapshot_info_schema: self.snapshot_info_schema.as_ref(),
            },
            tid,
            &info.db_name,
            &info.table_name,
            &info.partition_name,
        )
    }

    /// Go `dom.SysProcTracker().KillSysProcess` of every running auto
    /// analyze.
    pub(crate) fn kill_auto_analyzes(&self) {
        let Some(tracker) = &self.sys_proc_tracker else { return };
        for id in tidb_stats_handle_util::GLOBAL_AUTO_ANALYZE_PROCESS_LIST.all() {
            tracker.kill_sys_process(id);
        }
    }
}

/// Go `AddNewAnalyzeJob`.
pub(crate) fn add_new_analyze_job(sctx: &AnalyzeSession, job: &mut AnalyzeJob) {
    if let Err(error) = sctx.stats_handle.analyze_job_recorder.insert_analyze_job(job, &sctx.instance, sctx.connection_id) {
        tidb_stats_handle_logutil::stats_err_verbose_logger()
            .error("failed to insert analyze job", &[tidb_logutil::zap_error(error)]);
    }
}

/// Go `finishJobWithLog`.
fn finish_job_with_log(jobs: &dyn AnalyzeJobRecorder, job: &AnalyzeJob, analyze_err: Option<&str>) {
    jobs.finish_analyze_job(job, analyze_err, JobType::TableAnalysisJob);
    let [start, end] = job.start_and_end_time();
    let time = |key, time: chrono::DateTime<chrono::Utc>| {
        tidb_log::Field::string(key, tidb_log::format_time(&time.with_timezone(&chrono::Local).fixed_offset()))
    };
    let cost = end.signed_duration_since(start).num_nanoseconds();
    let mut fields = vec![
        tidb_log::Field::string("partition", &job.partition_name),
        tidb_log::Field::string("job info", &job.job_info),
        time("start time", start),
        time("end time", end),
        // Go's `Sub` saturates.
        tidb_log::Field::string("cost", tidb_goruntime::go_duration::format_go_duration(cost.unwrap_or(i64::MAX))),
    ];
    let table = format!("analyze table `{}`.`{}` has", job.db_name, job.table_name);
    let logger = tidb_stats_handle_logutil::stats_logger();
    match analyze_err {
        Some(error) => {
            fields.push(tidb_logutil::zap_error(error));
            logger.warn(&format!("{table} failed"), &fields);
        }
        None => logger.info(&format!("{table} finished"), &fields),
    }
}

/// Go `collectStatsDeltaFlushObjectsForAnalyze`'s input: the
/// `(DBName, TableName)` of each column task, whose deltas are flushed before
/// the tasks read `mysql.stats_meta`.
#[must_use]
pub fn analyze_col_task_tables(plan: &Analyze) -> Vec<(String, String)> {
    plan.col_tasks
        .iter()
        .map(|task| (task.analyze_info.db_name.clone(), task.analyze_info.table_name.clone()))
        .collect()
}

/// Go `executorBuilder.buildAnalyze`: every column task
/// (`buildAnalyzeSamplingPushdown`), then every index task
/// (`buildAnalyzeIndexPushdown`). The sample-rate notes are appended to
/// `notes`.
fn build_analyze<'a>(
    sctx: &AnalyzeSession,
    plan: &'a Analyze,
    vars: &AnalyzeStatement,
    ctx: &tidb_gocontext::Context,
    notes: &mut Vec<(bool, u16, String)>,
) -> Result<Vec<AnalyzeTask<'a>>, MysqlError> {
    let mut tasks = Vec::with_capacity(plan.col_tasks.len() + plan.idx_tasks.len());
    for task in &plan.col_tasks {
        tasks.push(build_analyze_sampling_pushdown(sctx, plan, task, vars, ctx, notes)?);
    }
    for task in &plan.idx_tasks {
        tasks.push(build_analyze_index_pushdown(plan, task, vars, sctx.snapshot_ts));
    }
    Ok(tasks)
}

/// Go `buildAnalyzeSamplingPushdown`.
fn build_analyze_sampling_pushdown<'a>(
    sctx: &AnalyzeSession,
    plan: &'a Analyze,
    task: &'a AnalyzeColumnsTask,
    vars: &AnalyzeStatement,
    ctx: &tidb_gocontext::Context,
    notes: &mut Vec<(bool, u16, String)>,
) -> Result<AnalyzeTask<'a>, MysqlError> {
    let info = &task.analyze_info;
    let options = info.v2_options.as_ref().map_or(plan.opts, |options| options.filled_opts);
    let mut snapshot = sctx.snapshot_ts;
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/injectAnalyzeSnapshot", |val| {
        snapshot = val.int() as u64;
    });
    let (count, modify_count, _) = stats_meta_count_and_modify_count(&*sctx.stats_handle.session_pool, info.table_id.get_statistics_id())?;
    let (mut count, mut modify_count) = (count, modify_count);
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/injectBaseCount", |val| count = val.int());
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/injectBaseModifyCount", |val| modify_count = val.int());
    let mut sample_rate = if options.num_samples == 0 { options.sample_rate } else { 0.0 };
    if sample_rate < 0.0 {
        // Go `getAdjustedSampleRate`.
        let tbl_info = task.tbl_info.read();
        let physical_id = info.table_id.get_statistics_id();
        let realtime_count = sctx
            .stats_handle
            .physical_table_stats_getter
            .get_physical_table_stats(physical_id, &tbl_info, &info.db_name)
            .map_or(tidb_stats::PSEUDO_ROW_COUNT, |cached| cached.hist_coll.realtime_count);
        let (approximate_count, has_pd) = sctx.get_approximate_table_count_from_storage(ctx, physical_id, task);
        let approximate_count = has_pd.then_some(approximate_count);
        let rate = get_adjusted_sample_rate(Some(realtime_count), approximate_count);
        let reason = sample_rate_reason(Some(realtime_count), approximate_count, rate);
        sample_rate = rate;
        let message = if info.partition_name.is_empty() {
            format!(
                "Analyze use auto adjusted sample rate {rate:.6} for table {}.{}, reason to use this rate is \"{reason}\"",
                info.db_name, info.table_name
            )
        } else {
            format!(
                "Analyze use auto adjusted sample rate {rate:.6} for table {}.{}'s partition {}, reason to use this rate is \"{reason}\"",
                info.db_name, info.table_name, info.partition_name
            )
        };
        notes.push((true, 1105, message));
    }
    // A rate raised to 1 is still sent, so the job shows it and NDVRATE does
    // not look unused. TiKV reads every row at 1.
    let (rate, raised) = choose_ndv_rate(
        task,
        &options,
        count,
        sample_rate,
        plan.sampled_ndv_threshold,
        || sctx.get_approximate_table_count_from_storage(ctx, info.table_id.get_statistics_id(), task).0,
        notes,
    );
    let mut statement = vars.clone();
    statement.schema = info.db_name.clone();
    statement.table = info.table_name.clone();
    statement.options = options;
    statement.sample_rate = sample_rate;
    statement.ndv_rate = (rate < 1.0 || raised).then_some(rate);
    let selected_columns =
        (!task.all_columns).then(|| task.cols_info.iter().map(|column| column.read().id).collect::<HashSet<_>>());
    let job = AnalyzeJob::new(&info.db_name, &info.table_name, &info.partition_name, prepare_analyze_columns_job_info(task, &statement));
    Ok(AnalyzeTask {
        kind: AnalyzeTaskKind::Col(task),
        table_id: info.table_id,
        job,
        statement,
        selected_columns,
        base_count: count,
        base_modify_count: modify_count,
        snapshot,
    })
}

/// Go `minNDVRate`: the lowest rate the row-count rule picks. Below it,
/// scanning every row dominates ANALYZE, so a lower rate saves little time
/// while the NDV error keeps growing.
const MIN_NDV_RATE: f64 = 0.05;

/// Go `statsCountFarBehindPD`: like `getAdjustedSampleRate`, trust PD when
/// stats_meta is far behind (physical import, #29216).
fn stats_count_far_behind_pd(stats_count: f64, pd_count: f64) -> bool {
    stats_count * 5.0 < pd_count
}

/// Go `chooseNDVRate` (f40ad1d845c): the fraction of rows TiKV processes for
/// NDV, and whether it was raised to cover the TopN and histogram sample.
fn choose_ndv_rate(
    task: &AnalyzeColumnsTask,
    opts: &AnalyzeOptions,
    count: i64,
    sample_rate: f64,
    sampled_ndv_threshold: i64,
    approximate_count: impl FnOnce() -> f64,
    notes: &mut Vec<(bool, u16, String)>,
) -> (f64, bool) {
    let mut rate = opts.ndv_rate;
    // 1 NDVRATE reads every row whatever the row count, so skip the PD lookup.
    if sampled_ndv_threshold == 0 || rate >= 1.0 {
        return (1.0, false);
    }
    let mut rows = count as f64;
    let approx = approximate_count();
    if stats_count_far_behind_pd(rows, approx) {
        rows = approx;
    }
    if rows <= sampled_ndv_threshold as f64 {
        return (1.0, false);
    }
    if rate <= 0.0 {
        rate = MIN_NDV_RATE.max(sampled_ndv_threshold as f64 / rows);
    }
    let mut needed = sample_rate;
    if opts.num_samples > 0 {
        needed = (opts.num_samples as f64 / rows).min(1.0);
    }
    if rate >= needed {
        return (rate, false);
    }
    // Raise instead of failing: the low rate can come from saved options or
    // an adjusted SAMPLERATE, and Auto Analyze has no user to fix it.
    let info = &task.analyze_info;
    let mut table = format!("{}.{}", info.db_name, info.table_name);
    if !info.partition_name.is_empty() {
        table.push_str("'s partition ");
        table.push_str(&info.partition_name);
    }
    let g = |value: f64| tidb_go_strconv::format_float(value, b'g', -1, 64);
    notes.push((
        true,
        1105,
        format!(
            "Analyze raised the NDV rate from {} to {} for table {table}, because TopN and histograms sample only the rows selected for NDV",
            g(rate),
            g(needed)
        ),
    ));
    (needed, true)
}

/// Go `warnUnusedNDVRate`: warns when the tables and partitions to analyze
/// ask for an NDVRATE below 1 but none samples rows, because none has more
/// than `tidb_analyze_sampled_ndv_threshold` rows.
fn warn_unused_ndv_rate(warnings: &mut Vec<MysqlError>, tasks: &[AnalyzeTask<'_>], sampled_ndv_threshold: i64) {
    // Zero turns sampled NDV off, so skip the warning.
    if sampled_ndv_threshold == 0 {
        return;
    }
    let (mut requested, mut used) = (false, false);
    for task in tasks {
        // Multi-valued and special global index tasks never sample.
        if !matches!(task.kind, AnalyzeTaskKind::Col(_)) {
            continue;
        }
        // The builder sends NdvRate only above the threshold.
        if task.statement.ndv_rate.is_some() {
            used = true;
        }
        let rate = task.statement.options.ndv_rate;
        if rate > 0.0 && rate < 1.0 {
            requested = true;
        }
    }
    if requested && !used {
        warnings.push(MysqlError::unknown(format!(
            "NDVRATE is not used because no table or partition has more rows than {}({sampled_ndv_threshold})",
            tidb_vardef::tidb_vars::TIDB_ANALYZE_SAMPLED_NDV_THRESHOLD
        )));
    }
}

/// Go `buildAnalyzeIndexPushdown`.
fn build_analyze_index_pushdown<'a>(
    plan: &'a Analyze,
    task: &'a AnalyzeIndexTask,
    vars: &AnalyzeStatement,
    snapshot: u64,
) -> AnalyzeTask<'a> {
    let info = &task.analyze_info;
    let auto_analyze = if vars.auto_analyze { "auto " } else { "" };
    let mut statement = vars.clone();
    statement.schema = info.db_name.clone();
    statement.table = info.table_name.clone();
    statement.options = plan.opts;
    AnalyzeTask {
        kind: AnalyzeTaskKind::Idx(task),
        table_id: info.table_id,
        job: AnalyzeJob::new(&info.db_name, &info.table_name, &info.partition_name, format!("{auto_analyze}analyze index {}", task.index_info.read().name.original())),
        statement,
        selected_columns: None,
        base_count: 0,
        base_modify_count: 0,
        snapshot,
    }
}

/// Go `prepareAnalyzeColumnsJobInfo` with `prepareIndexes` and
/// `prepareColumns`.
fn prepare_analyze_columns_job_info(
    task: &AnalyzeColumnsTask,
    statement: &AnalyzeStatement,
) -> String {
    let options = &statement.options;
    let tbl_info = task.tbl_info.read();
    let mut b = String::new();
    if statement.auto_analyze {
        b.push_str("auto ");
    }
    b.push_str("analyze table");
    // Go `prepareIndexes`.
    let indexes = &task.indexes;
    if !indexes.is_empty() {
        if indexes.len() < tbl_info.indices.len() {
            b.push_str(if indexes.len() > 1 { " indexes " } else { " index " });
            b.push_str(
                &indexes
                    .iter()
                    .map(|index| index.read().name.original().to_owned())
                    .collect::<Vec<_>>()
                    .join(", "),
            );
        } else {
            b.push_str(" all indexes");
        }
    }
    let cols = task
        .cols_info
        .iter()
        .filter(|col| col.read().id != tidb_model::column::EXTRA_HANDLE_ID)
        .collect::<Vec<_>>();
    if !indexes.is_empty() && !task.cols_info.is_empty() {
        b.push(',');
    }
    // Go `prepareColumns`.
    if !cols.is_empty() {
        let filtered_cols = cols
            .iter()
            .filter(|col| {
                let col = col.read();
                !col.is_changing() && !col.is_removing()
            })
            .collect::<Vec<_>>();
        if filtered_cols.len() < tbl_info.get_non_temp_columns().len() {
            b.push_str(if cols.len() > 1 { " columns " } else { " column " });
            b.push_str(
                &filtered_cols
                    .iter()
                    .map(|col| col.read().name.original().to_owned())
                    .collect::<Vec<_>>()
                    .join(", "),
            );
        } else {
            b.push_str(" all columns");
        }
    }
    b.push_str(&format!(" with {} buckets, {} topn, ", options.histogram.num_buckets, options.histogram.num_top_n));
    if options.num_samples != 0 {
        b.push_str(&format!("{} samples", options.num_samples));
    } else {
        b.push_str(&format!("{} samplerate", tidb_go_strconv::format_float(statement.sample_rate, b'g', -1, 64)));
    }
    if let Some(rate) = statement.ndv_rate {
        b.push_str(&format!(", {} ndvrate", tidb_go_strconv::format_float(rate, b'g', -1, 64)));
    }
    b
}

/// Go `AnalyzeExec.saveAnalyzeOptions`: one `REPLACE INTO
/// mysql.analyze_options` of the statement's options (in dynamic prune mode
/// only the tables').
///
/// # Errors
///
/// The statement's failure, which Go reports as a warning.
pub fn save_analyze_options(
    stats_pool: &dyn StatsSessionPool,
    vars: &AnalyzeStatement,
    options_map: &std::collections::BTreeMap<i64, tidb_planner::plan_builder::analyze::V2AnalyzeOptions>,
) -> Result<(), MysqlError> {
    if options_map.is_empty() {
        return Ok(());
    }
    // Only to save table options if dynamic prune mode.
    let dynamic_prune = vars.dynamic_partition_prune;
    let to_save = options_map
        .values()
        .filter(|opts| !opts.is_partition || !dynamic_prune)
        .collect::<Vec<_>>();
    let mut sql = String::from(
        "REPLACE INTO mysql.analyze_options (table_id,sample_num,sample_rate,buckets,topn,column_choice,column_ids,ndv_rate) VALUES ",
    );
    let col_ids = to_save
        .iter()
        .map(|opts| {
            opts.column_list
                .iter()
                .map(|col| col.read().id.to_string())
                .collect::<Vec<_>>()
                .join(",")
        })
        .collect::<Vec<_>>();
    let mut args = Vec::with_capacity(to_save.len() * 8);
    // Go `writeSavedAnalyzeOption`: an option the statement did not set
    // writes the column DEFAULT, which the reader treats as unset.
    let write_option = |sql: &mut String, args: &mut Vec<SqlArg>, raw: &AnalyzeOpts, opt_type: AnalyzeOptionType| {
        let Some(value) = raw.get(&opt_type) else {
            sql.push_str("DEFAULT");
            return;
        };
        sql.push_str("%?");
        args.push(match opt_type {
            AnalyzeOptionType::SampleRate | AnalyzeOptionType::NdvRate => SqlArg::Float64(f64::from_bits(*value)),
            _ => SqlArg::Unsigned(*value),
        });
    };
    for (idx, opts) in to_save.iter().enumerate() {
        let raw = &opts.raw_opts;
        sql.push_str("(%?,");
        args.push(SqlArg::Signed(opts.phy_table_id));
        write_option(&mut sql, &mut args, raw, AnalyzeOptionType::NumSamples);
        sql.push(',');
        write_option(&mut sql, &mut args, raw, AnalyzeOptionType::SampleRate);
        sql.push(',');
        write_option(&mut sql, &mut args, raw, AnalyzeOptionType::NumBuckets);
        sql.push(',');
        write_option(&mut sql, &mut args, raw, AnalyzeOptionType::NumTopN);
        sql.push_str(",%?,%?,");
        args.push(SqlArg::from(opts.col_choice.sql()));
        args.push(SqlArg::from(col_ids[idx].as_str()));
        write_option(&mut sql, &mut args, raw, AnalyzeOptionType::NdvRate);
        sql.push(')');
        if idx < to_save.len() - 1 {
            sql.push(',');
        }
    }
    stats_pool.call_with_sctx(
        &mut |sctx| tidb_stats_handle_util::exec_rows(sctx, &sql, &args).map(|_| ()),
        &[],
    )?;
    if !dynamic_prune {
        return Ok(());
    }
    let resets = options_map.values().flat_map(|opts| &opts.reset_opts).copied().collect();
    let partition_ids = options_map
        .iter()
        .filter(|(_, opts)| opts.is_partition)
        .map(|(id, _)| *id)
        .collect::<Vec<_>>();
    reset_analyze_options_for_partitions(stats_pool, &resets, &partition_ids)
}

/// Go `resetAnalyzeOptionsForPartitions`: clears the options an ANALYZE of the
/// whole table reset from the partitions' own rows. Dynamic pruning saves only
/// the table's row, but the partitions' would apply again under static pruning.
fn reset_analyze_options_for_partitions(
    stats_pool: &dyn StatsSessionPool,
    resets: &AnalyzeResets,
    partition_ids: &[i64],
) -> Result<(), MysqlError> {
    let columns = [
        (AnalyzeOptionType::NumSamples, "sample_num=DEFAULT"),
        (AnalyzeOptionType::SampleRate, "sample_rate=DEFAULT"),
        (AnalyzeOptionType::NumBuckets, "buckets=DEFAULT"),
        (AnalyzeOptionType::NumTopN, "topn=DEFAULT"),
        (AnalyzeOptionType::NdvRate, "ndv_rate=DEFAULT"),
    ]
    .into_iter()
    .filter(|(opt_type, _)| resets.contains(opt_type))
    .map(|(_, column)| column)
    .collect::<Vec<_>>();
    if columns.is_empty() || partition_ids.is_empty() {
        return Ok(());
    }
    let ids = partition_ids.iter().map(i64::to_string).collect::<Vec<_>>();
    let sql = format!(
        "UPDATE mysql.analyze_options SET {} WHERE table_id IN ({})",
        columns.join(","),
        ids.join(",")
    );
    stats_pool.call_with_sctx(
        &mut |sctx| tidb_stats_handle_util::exec_rows(sctx, &sql, &[]).map(|_| ()),
        &[],
    )
}

/// Go `errAnalyzeWorkerPanic`.
pub(crate) const ERR_ANALYZE_WORKER_PANIC: &str = "analyze worker panic";

/// Go `taskType` with the task its executor runs.
enum AnalyzeTaskKind<'a> {
    /// Go `colTask`: `AnalyzeColumnsExec`'s full sampling of one physical
    /// table.
    Col(&'a AnalyzeColumnsTask),
    /// Go `idxTask`: `AnalyzeIndexExec` over one index.
    Idx(&'a AnalyzeIndexTask),
}

/// Go `analyzeTask` with what `buildAnalyzeSamplingPushdown` /
/// `buildAnalyzeIndexPushdown` put in its executor.
struct AnalyzeTask<'a> {
    kind: AnalyzeTaskKind<'a>,
    table_id: AnalyzeTableID,
    job: AnalyzeJob,
    /// The session's analyze variables with this task's table and options.
    statement: AnalyzeStatement,
    /// Go `colsInfo` when not every column is analyzed.
    selected_columns: Option<HashSet<i64>>,
    /// Go `baseCount` / `baseModifyCnt`.
    base_count: i64,
    base_modify_count: i64,
    /// Go `snapshot`: the statement's read timestamp at the build
    /// (`getSnapshotTS`), which the task reads at under
    /// `tidb_enable_analyze_snapshot`.
    snapshot: u64,
}

/// One task's outcome, from its worker to the handler: Go
/// `statistics.AnalyzeResults` with the `Job` and `Err` it carries.
pub(crate) struct TaskResults {
    /// The task, whose job this is (Go `Job`).
    task: usize,
    results: Result<AnalyzeResults, MysqlError>,
}

/// What one ANALYZE statement's executor leaves for its session.
#[derive(Debug, Default)]
pub struct AnalyzeExecReport {
    /// What the executor builder appends: the sample-rate notes, as
    /// `(is_note, code, message)`.
    pub build_diagnostics: Vec<(bool, u16, String)>,
    /// What `AnalyzeExec.Next` appends.
    pub exec_warnings: Vec<MysqlError>,
}

/// Go `filterAndCollectTasks`: drops the tasks of locked tables and
/// partitions, and names each locked physical table once.
fn filter_and_collect_tasks<'a>(
    tasks: Vec<AnalyzeTask<'a>>,
    stats_pool: &dyn StatsSessionPool,
) -> Result<(Vec<AnalyzeTask<'a>>, usize, Vec<String>), MysqlError> {
    let locked = get_locked_table_and_partition_ids(stats_pool, &tasks)?;
    let mut filtered = Vec::new();
    let mut skipped_tables = Vec::new();
    let mut need_analyze_table_cnt = 0;
    let mut tid_and_pids = HashSet::new();
    for task in tasks {
        let table_id = task.table_id;
        let mut is_locked = locked.contains(&table_id.table_id);
        // If the whole table is not locked, check whether the partition is.
        if !is_locked && table_id.is_partition_table() {
            is_locked = locked.contains(&table_id.partition_id);
        }
        let physical_table_id = table_id.get_statistics_id();
        if tid_and_pids.insert(physical_table_id) {
            if is_locked {
                let table_name = match &task.kind {
                    AnalyzeTaskKind::Col(col) => col.tbl_info.read().name.original().to_owned(),
                    AnalyzeTaskKind::Idx(idx) => idx.tbl_info.read().name.original().to_owned(),
                };
                if table_id.is_partition_table() {
                    skipped_tables.push(format!(
                        "{}.{table_name} partition ({})",
                        task.statement.schema, task.job.partition_name
                    ));
                } else {
                    skipped_tables.push(format!("{}.{table_name}", task.statement.schema));
                }
            } else {
                need_analyze_table_cnt += 1;
            }
        }
        if !is_locked {
            filtered.push(task);
        }
    }
    Ok((filtered, need_analyze_table_cnt, skipped_tables))
}

/// Go `getLockedTableAndPartitionIDs` (`statsHandle.GetLockedTables`).
fn get_locked_table_and_partition_ids(
    stats_pool: &dyn StatsSessionPool,
    tasks: &[AnalyzeTask<'_>],
) -> Result<std::collections::BTreeSet<i64>, MysqlError> {
    let tid_and_pids = tasks
        .iter()
        .flat_map(|task| {
            std::iter::once(task.table_id.table_id)
                .chain(task.table_id.is_partition_table().then_some(task.table_id.partition_id))
        })
        .collect::<Vec<_>>();
    let mut locked = std::collections::BTreeSet::new();
    stats_pool
        .call_with_sctx(
            &mut |sctx| {
                locked = tidb_stats_handle_lockstats::session_stats_lock::query_locked_tables(sctx)?;
                Ok(())
            },
            &[],
        )?;
    Ok(tidb_stats_handle_lockstats::lock_stats::get_locked_tables(&locked, tid_and_pids))
}

/// Go `warnLockedTableMsg`.
fn warn_locked_table_msg(warnings: &mut Vec<MysqlError>, need_analyze_table_cnt: usize, skipped_tables: &[String]) {
    if skipped_tables.is_empty() {
        return;
    }
    let tables = skipped_tables.join(", ");
    let msg = if skipped_tables.len() > 1 {
        if need_analyze_table_cnt > 0 {
            format!("skip analyze locked tables: {tables}, other tables will be analyzed")
        } else {
            format!("skip analyze locked tables: {tables}")
        }
    } else {
        format!("skip analyze locked table: {tables}")
    };
    warnings.push(MysqlError::unknown(msg));
}

/// Go `errors.New(err.Error())` for a job's failure text.
fn interrupted() -> MysqlError {
    MysqlError::from_terror(&tidb_exeerrors::ERR_QUERY_INTERRUPTED)
}

/// Pure channel-dispatch half of Go `trySendAnalyzeResult`: returns
/// `Some((task, failure))` when the result could not be delivered (either
/// because `results_tx` was closed or because `err_exit_rx` closed on abort),
/// so the caller finishes the analyze job as failed.
fn send_or_finish_analyze_result(
    results_tx: &tidb_goruntime::chan::Sender<TaskResults>,
    err_exit_rx: &tidb_goruntime::chan::Receiver<()>,
    killer: &SqlKiller,
    result: TaskResults,
) -> Option<(usize, String)> {
    let task = result.task;
    let failure = result.results.as_ref().err().map_or_else(
        || {
            killer
                .handle_signal()
                .map_or_else(|| interrupted().error_string(), |e| MysqlError::from_terror(&e).error_string())
        },
        MysqlError::error_string,
    );
    let sent_ok = tidb_goruntime::select! {
        send(results_tx, result) -> sent => match sent {
            Ok(()) => {
                tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/executor/analyzeResultSent", &mut ());
                true
            }
            Err(tidb_goruntime::chan::SendError(_)) => false,
        },
        recv(err_exit_rx) -> _ => false,
    };
    (!sent_ok).then_some((task, failure))
}

/// What one statement's `AnalyzeExec` shares with its workers.
struct AnalyzeExec<'a> {
    sctx: &'a AnalyzeSession,
    /// Go `e.ctx.GetClient()`.
    client: Arc<dyn tidb_kv::Client>,
    killer: &'a SqlKiller,
    tasks: Vec<AnalyzeTask<'a>>,
}

/// Go `AnalyzeExec.Next` over the plan's tasks, after `buildAnalyze`: the
/// locked tables are skipped, `tidb_build_stats_concurrency` workers analyze
/// the tasks, the result handler hands them to
/// `tidb_analyze_partition_concurrency` save workers (a failed save does not
/// stop the others), then the global stats of dynamically pruned partitioned
/// tables are merged and the options are saved.
pub fn analyze_exec_next(
    sctx: &AnalyzeSession,
    plan: &Analyze,
    vars: &AnalyzeStatement,
    info_schema: &crate::SessionExtendedInfoSchema,
    report: &mut AnalyzeExecReport,
) -> Result<(), MysqlError> {
    let stats_handle = &sctx.stats_handle;
    let statement_memory = vars.eval_context.statement_memory();
    let killer = statement_memory.sql_killer();
    let tasks = build_analyze(
        sctx,
        plan,
        vars,
        &vars.eval_context.statement_memory().execution_context(),
        &mut report.build_diagnostics,
    )?;
    // Filter the locked tables.
    let (mut tasks, need_analyze_table_cnt, skipped_tables) = filter_and_collect_tasks(tasks, &*stats_handle.session_pool)?;
    warn_locked_table_msg(&mut report.exec_warnings, need_analyze_table_cnt, &skipped_tables);
    warn_unused_ndv_rate(&mut report.exec_warnings, &tasks, plan.sampled_ndv_threshold);
    if tasks.is_empty() {
        return Ok(());
    }
    let mut table_and_partition_ids = Vec::with_capacity(tasks.len());
    for task in &tasks {
        table_and_partition_ids.push(task.table_id.table_id);
        if task.table_id.is_partition_table() {
            table_and_partition_ids.push(task.table_id.partition_id);
        }
    }
    for task in &mut tasks {
        add_new_analyze_job(sctx, &mut task.job);
    }
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/mockKillPendingAnalyzeJob", |_| sctx.kill_auto_analyzes());
    let exec = AnalyzeExec {
        sctx,
        client: crate::cop_client(sctx.store.get_client()).map_err(|error| crate::DriverError::from(error).to_mysql_error())?,
        killer,
        tasks,
    };
    let global_stats_map = exec.run(vars)?;
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/mockKillFinishedAnalyzeJob", |_| sctx.kill_auto_analyzes());
    // Go: "If we enabled dynamic prune mode, then we need to generate global
    // stats here for partition tables."
    if vars.dynamic_partition_prune {
        crate::analyze_global_stats::handle_global_stats(
            sctx,
            plan,
            vars,
            &global_stats_map,
            &mut report.exec_warnings,
            killer,
        );
    }
    if tidb_intest::in_test() {
        while tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/mockStuckAnalyze").is_some() {
            tidb_goruntime::proc::yield_now();
        }
    }

    // Update analyze options to mysql.analyze_options for auto analyze.
    if let Err(error) = save_analyze_options(&*stats_handle.session_pool, vars, &plan.options_map) {
        report.exec_warnings.push(error);
    }
    stats_handle
        .stats_cache_loader
        .update(info_schema, &table_and_partition_ids)
}

impl AnalyzeExec<'_> {
    fn finish(&self, task: usize, failure: Option<&str>) {
        finish_job_with_log(&*self.sctx.stats_handle.analyze_job_recorder, &self.tasks[task].job, failure);
    }

    /// The task loop, the workers and the result handler of Go's `Next`;
    /// returns Go's `globalStatsMap`.
    fn run(
        &self,
        session: &AnalyzeStatement,
    ) -> Result<std::collections::BTreeMap<(i64, i64), GlobalStatsInfo>, MysqlError> {
        let build_stats_concurrency = session.build_stats_concurrency.clamp(1, self.tasks.len());
        let (task_tx, task_rx) = tidb_goruntime::chan::bounded::<usize>(build_stats_concurrency);
        let (results_tx, results_rx) = tidb_goruntime::chan::bounded::<TaskResults>(1);
        // Go `errExitCh`: dropping the sender closes it.
        let (err_exit_tx, err_exit_rx) = tidb_goruntime::chan::bounded::<()>(0);
        let err_exit_tx = Mutex::new(Some(err_exit_tx));
        let taken = (0..self.tasks.len()).map(|_| std::sync::atomic::AtomicBool::new(false)).collect::<Vec<_>>();
        let mut global_stats_map = std::collections::BTreeMap::new();
        let handled = tidb_goruntime::thread::scope(|scope| {
            let workers = (0..build_stats_concurrency)
                .map(|_| {
                    let task_rx = task_rx.clone();
                    let results_tx = results_tx.clone();
                    let err_exit_rx = err_exit_rx.clone();
                    let taken = &taken;
                    scope.spawn(tidb_cpuprofile::labels::inherit(move || {
                        self.analyze_worker(&task_rx, &results_tx, &err_exit_rx, taken);
                    }))
                })
                .collect::<Vec<_>>();
            drop(results_tx);
            let handler = scope.spawn(tidb_cpuprofile::labels::inherit(|| {
                let result = self.handle_results_error(
                    build_stats_concurrency,
                    session,
                    &mut global_stats_map,
                    &results_rx,
                );
                if result.is_err() {
                    // Go `waitFinish`: a failed handler closes `errExitCh`.
                    drop(err_exit_tx.lock().expect("errExitCh").take());
                }
                result
            }));
            for task in 0..self.tasks.len() {
                tidb_goruntime::select! {
                    send(task_tx, task) -> sent => if sent.is_err() { break },
                    recv(err_exit_rx) -> _ => break,
                }
            }
            drop(task_tx);
            let handled = handler
                .join()
                .unwrap_or_else(|_| Err(MysqlError::unknown(ERR_ANALYZE_WORKER_PANIC.to_owned())));
            for worker in workers {
                let _ = worker.join();
            }
            handled
        });
        // Go `Next`: "Preserve the original cancellation cause" when the
        // workers stopped on a kill the handler did not see.
        let handled = handled.and_then(|()| {
            self.killer
                .handle_signal()
                .map_or(Ok(()), |error| Err(MysqlError::from_terror(&error)))
        });
        if let Err(error) = handled {
            let failure = error.error_string();
            // The tasks no worker took, and the results the handler never
            // read.
            while let Ok(task) = task_rx.try_recv() {
                taken[task].store(true, std::sync::atomic::Ordering::SeqCst);
                self.finish(task, Some(&failure));
            }
            for (task, taken) in taken.iter().enumerate() {
                if !taken.load(std::sync::atomic::Ordering::SeqCst) {
                    self.finish(task, Some(&failure));
                }
            }
            while let Ok(result) = results_rx.try_recv() {
                self.finish(result.task, Some(&failure));
            }
            return Err(error);
        }
        Ok(global_stats_map)
    }

    /// Go `analyzeWorker`. A panic sends `errAnalyzeWorkerPanic` as the
    /// task's results and ends the worker, as Go's recovered goroutine does.
    fn analyze_worker(
        &self,
        task_rx: &tidb_goruntime::chan::Receiver<usize>,
        results_tx: &tidb_goruntime::chan::Sender<TaskResults>,
        err_exit_rx: &tidb_goruntime::chan::Receiver<()>,
        taken: &[std::sync::atomic::AtomicBool],
    ) {
        while let Ok(task) = task_rx.recv() {
            taken[task].store(true, std::sync::atomic::Ordering::SeqCst);
            // Go `analyzeWorkerExitErr`.
            if let Some(error) = self.killer.handle_signal() {
                self.finish(task, Some(&MysqlError::from_terror(&error).error_string()));
                return;
            }
            if matches!(err_exit_rx.try_recv(), Err(tidb_goruntime::chan::TryRecvError::Disconnected)) {
                self.finish(task, Some(&interrupted().error_string()));
                return;
            }
            let log = |fields: &[tidb_log::Field]| {
                tidb_stats_handle_logutil::stats_logger().warn("analyze worker panicked", fields);
            };
            let outcome = crate::analyze::panic_recovery::recover_analyze_worker_panic(log, || {
                tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/handleAnalyzeWorkerPanic");
                self.sctx.stats_handle.analyze_job_recorder.start_analyze_job(&self.tasks[task].job);
                self.analyze_task(task)
            });
            let (result, exit) = match outcome {
                Ok(result) => (result, false),
                Err(panic) => {
                    let results = Err(MysqlError::unknown(panic.rendered_message().to_owned()));
                    (TaskResults { task, results }, true)
                }
            };
            if exit {
                self.send_panicked_worker_result(results_tx, err_exit_rx, result);
                return;
            }
            self.try_send_analyze_result(results_tx, err_exit_rx, result);
        }
    }

    /// Go `trySendAnalyzeResult`: a result the aborting statement does not
    /// take finishes its job here.
    fn try_send_analyze_result(
        &self,
        results_tx: &tidb_goruntime::chan::Sender<TaskResults>,
        err_exit_rx: &tidb_goruntime::chan::Receiver<()>,
        result: TaskResults,
    ) {
        if let Some((task, failure)) = send_or_finish_analyze_result(results_tx, err_exit_rx, self.killer, result) {
            self.finish(task, Some(&failure));
        }
    }

    /// Go `analyzeWorker`'s deferred send: a panicked worker's result, which
    /// an aborted statement no longer waits for.
    fn send_panicked_worker_result(
        &self,
        results_tx: &tidb_goruntime::chan::Sender<TaskResults>,
        err_exit_rx: &tidb_goruntime::chan::Receiver<()>,
        result: TaskResults,
    ) {
        if let Some((task, failure)) = send_or_finish_analyze_result(results_tx, err_exit_rx, self.killer, result) {
            tidb_stats_handle_logutil::stats_err_verbose_logger().warn(
                "analyze worker exits because the whole analyze task is aborted",
                &[tidb_logutil::zap_error(&failure)],
            );
            self.finish(task, Some(&failure));
        }
    }

    /// Go `handleResultsError`.
    fn handle_results_error(
        &self,
        build_stats_concurrency: usize,
        session: &AnalyzeStatement,
        global_stats_map: &mut std::collections::BTreeMap<(i64, i64), GlobalStatsInfo>,
        results_rx: &tidb_goruntime::chan::Receiver<TaskResults>,
    ) -> Result<(), MysqlError> {
        // The concurrency of saving partition-level stats does not exceed the
        // number of tasks.
        let save_stats_concurrency = session.analyze_partition_concurrency.clamp(1, self.tasks.len());
        let logger = tidb_stats_handle_logutil::stats_logger();
        crate::analyze::panic_recovery::recover_analyze_panic(|fields| logger.error("analyze save stats panic", fields), || {
            let concurrency = |name, value| tidb_log::Field::uint(name, value as u64);
            let fields = [
                concurrency("buildStatsConcurrency", build_stats_concurrency),
                concurrency("saveStatsConcurrency", save_stats_concurrency),
            ];
            if save_stats_concurrency > 1 {
                logger.info("save analyze results concurrently", &fields);
            } else {
                logger.info("save analyze results in single-thread", &fields);
                tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/handleResultsErrorSingleThreadPanic");
            }
            self.handle_results_error_with_concurrency(
                build_stats_concurrency,
                save_stats_concurrency,
                session,
                global_stats_map,
                results_rx,
            )
        })
        .unwrap_or_else(|panic| {
            Err(MysqlError::unknown(panic.rendered_message().to_owned()))
        })
    }

    /// Go `handleResultsErrorWithConcurrency`.
    fn handle_results_error_with_concurrency(
        &self,
        _build_stats_concurrency: usize,
        save_stats_concurrency: usize,
        session: &AnalyzeStatement,
        global_stats_map: &mut std::collections::BTreeMap<(i64, i64), GlobalStatsInfo>,
        results_rx: &tidb_goruntime::chan::Receiver<TaskResults>,
    ) -> Result<(), MysqlError> {
        let (save_tx, save_rx) = tidb_goruntime::chan::bounded::<(usize, AnalyzeResults)>(save_stats_concurrency);
        let (err_tx, err_rx) = tidb_goruntime::chan::bounded::<String>(save_stats_concurrency);
        let analyze_snapshot = session.analyze_snapshot;
        let need_global_stats = session.dynamic_partition_prune;
        tidb_goruntime::thread::scope(|scope| {
            let savers = (0..save_stats_concurrency)
                .map(|_| {
                    let worker = crate::analyze_worker::AnalyzeSaveStatsWorker::new(save_rx.clone(), err_tx.clone(), self.killer);
                    scope.spawn(tidb_cpuprofile::labels::inherit(move || {
                        worker.run(
                            |(_, results)| self.save_analyze_result_to_storage(results, analyze_snapshot),
                            |(task, _), failure| self.finish(*task, failure),
                        );
                    }))
                })
                .collect::<Vec<_>>();
            drop(save_rx);
            drop(err_tx);
            let mut err = None;
            loop {
                if let Some(error) = self.killer.handle_signal() {
                    // Go returns before reading the next result; `Next`
                    // finishes the jobs of those left in the channel.
                    drop(save_tx);
                    return Err(MysqlError::from_terror(&error));
                }
                let Ok(TaskResults { task, results }) = results_rx.recv() else {
                    break;
                };
                let results = match results {
                    Ok(results) => results,
                    Err(error) => {
                        if !crate::analyze::panic_recovery::is_analyze_worker_panic(&error.to_string()) {
                            tidb_stats_handle_logutil::stats_err_verbose_logger().error(
                                "receive error when saving analyze results",
                                &[tidb_logutil::zap_error(&error)],
                            );
                        }
                        self.finish(task, Some(&error.error_string()));
                        err = Some(error);
                        continue;
                    }
                };
                handle_global_stats(need_global_stats, global_stats_map, &results);
                tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/executor/analyzeBeforeSendToSaveResults", &mut ());
                if save_tx.send((task, results)).is_err() {
                    self.finish(task, Some(&interrupted().error_string()));
                }
            }
            drop(save_tx);
            for saver in savers {
                let _ = saver.join();
            }
            let mut err_set = err_rx.try_iter().collect::<Vec<_>>();
            if !err_set.is_empty() {
                err_set.sort();
                err_set.dedup();
                return Err(MysqlError::unknown(err_set.join(",")));
            }
            err.map_or(Ok(()), Err)
        })
    }

    /// Go `statsHandle.SaveAnalyzeResultToStorage`.
    fn save_analyze_result_to_storage(&self, results: &AnalyzeResults, analyze_snapshot: bool) -> Result<(), String> {
        stats_read_writer::save_analyze_result_to_storage(
            &*self.sctx.stats_handle.session_pool,
            self.sctx.stats_handle.lease.lease(),
            results,
            analyze_snapshot,
        )
            .map(|_| ())
            .map_err(|error| error.error_string())
    }

    /// Go `analyzeColumnsPushDown` / `analyzeIndexPushdown` for one task.
    fn analyze_task(&self, task: usize) -> TaskResults {
        let table_id = self.tasks[task].table_id;
        let progress = |count| self.sctx.stats_handle.analyze_job_recorder.update_analyze_job_progress(&self.tasks[task].job, count);
        let outcome = match &self.tasks[task].kind {
            AnalyzeTaskKind::Col(col) => self.analyze_columns(&self.tasks[task], col, &progress),
            AnalyzeTaskKind::Idx(idx) => self.analyze_index(&self.tasks[task], idx, &progress).map(|stats| (stats, 0, 0)),
        };
        let results = outcome.map(|(stats, base_count, base_modify_count)| AnalyzeResults {
            table_id,
            stats,
            base_count,
            base_modify_count,
            stats_ver: STATS_VERSION_2,
            for_mv_index_or_global_index: matches!(self.tasks[task].kind, AnalyzeTaskKind::Idx(_)),
        });
        TaskResults { task, results }
    }

    /// Go `AnalyzeColumnsExec.analyzeColumnsPushDown`: samples one physical
    /// table. Its result keeps the build's snapshot, whichever data it read.
    fn analyze_columns(
        &self,
        task: &AnalyzeTask<'_>,
        col: &AnalyzeColumnsTask,
        progress: &(dyn Fn(i64) + Sync),
    ) -> Result<(tidb_stats_handle_storage::cluster_stats_load::ClusterTableStats, i64, i64), MysqlError> {
        let statement = &task.statement;
        let report = {
            let table = col.tbl_info.read();
            crate::cluster_analyze::sampling::analyze_table(
                &*self.client,
                &table,
                task.table_id.get_statistics_id(),
                statement,
                task.snapshot,
                task.selected_columns.as_ref(),
                crate::cluster_analyze::sampling::adaptive_anlayze_dist_sql_concurrency(
                    statement.scan_concurrency,
                    &*self.sctx.store,
                ),
                self.killer,
                &self.sctx.resource_group,
                progress,
                self.sctx,
                &task.job,
            )
            .map_err(|error| crate::DriverError::from(error).to_mysql_error())?
        };
        Ok((report.stats, task.base_count, task.base_modify_count))
    }

    /// Go `analyzeIndexPushdown` for a multi-valued index of one physical
    /// table or a special global index of the logical table.
    fn analyze_index(
        &self,
        task: &AnalyzeTask<'_>,
        idx: &AnalyzeIndexTask,
        progress: &(dyn Fn(i64) + Sync),
    ) -> Result<tidb_stats_handle_storage::cluster_stats_load::ClusterTableStats, MysqlError> {
        let statement = &task.statement;
        let index = idx.index_info.read().clone();
        let report = analyze_independent_index_with_progress(
            &*self.client,
            task.table_id.get_statistics_id(),
            &index,
            statement,
            task.snapshot,
            crate::cluster_analyze::sampling::adaptive_anlayze_dist_sql_concurrency(
                statement.scan_concurrency,
                &*self.sctx.store,
            ),
            self.killer,
            &self.sctx.resource_group,
            progress,
        )
        .map_err(|error| crate::DriverError::from(error).to_mysql_error())?;
        Ok(report.stats)
    }
}

/// Go `handleGlobalStats` (analyze.go): the global merges a dynamically
/// pruned partition's results call for, keyed by `(tableID, indexID)` with
/// `-1` for the columns.
fn handle_global_stats(
    need_global_stats: bool,
    global_stats_map: &mut std::collections::BTreeMap<(i64, i64), GlobalStatsInfo>,
    results: &AnalyzeResults,
) {
    if !(results.table_id.is_partition_table() && need_global_stats) {
        return;
    }
    let stats = &results.stats;
    let table_id = results.table_id.table_id;
    if !results.for_mv_index_or_global_index {
        // The columns' result, whose virtual columns have no histogram.
        global_stats_map.insert(
            (table_id, -1),
            GlobalStatsInfo {
                is_index: false,
                hist_ids: stats.columns.iter().map(|item| item.id).collect(),
                stats_version: results.stats_ver,
            },
        );
    }
    for index in &stats.indexes {
        global_stats_map.insert(
            (table_id, index.id),
            GlobalStatsInfo { is_index: true, hist_ids: vec![index.id], stats_version: results.stats_ver },
        );
    }
}

/// Go `statsReadWriter.StatsMetaCountAndModifyCount`: `(count,
/// modify_count, no row)` in a wrapped transaction on a statistics session.
fn stats_meta_count_and_modify_count(
    stats_pool: &dyn StatsSessionPool,
    table_id: i64,
) -> Result<(i64, i64, bool), MysqlError> {
    let mut counts = (0, 0, true);
    stats_pool
        .call_with_sctx(
            &mut |sctx| {
                counts = tidb_stats_handle_storage::read::stats_meta_count_and_modify_count(
                    sctx, table_id, false,
                )?;
                Ok(())
            },
            &[tidb_stats_handle_util::FLAG_WRAP_TXN],
        )?;
    Ok(counts)
}

#[cfg(test)]
mod tests {
    #[test]
    fn try_send_analyze_result_finishes_job_when_err_exit_closes() {
        // Fill results_tx so sending would block, and close err_exit_tx to
        // simulate the handler aborting on KILL while a worker tries to send
        // its result. Go `trySendAnalyzeResult` must finish the unsent job as
        // failed instead of silently dropping it in `running` state.
        let (results_tx, _results_rx) = tidb_goruntime::chan::bounded::<super::TaskResults>(1);
        let (err_exit_tx, err_exit_rx) = tidb_goruntime::chan::bounded::<()>(0);
        drop(err_exit_tx);
        let dummy = |task| super::TaskResults {
            task,
            results: Ok(super::AnalyzeResults {
                table_id: super::AnalyzeTableID { table_id: 1, partition_id: -1 },
                stats: tidb_stats_handle_storage::cluster_stats_load::ClusterTableStats {
                    table_id: 1,
                    snapshot: 0,
                    row_count: 0,
                    columns: Vec::new(),
                    indexes: Vec::new(),
                },
                base_count: 0,
                base_modify_count: 0,
                stats_ver: super::STATS_VERSION_2,
                for_mv_index_or_global_index: false,
            }),
        };
        results_tx.send(dummy(0)).unwrap();
        let killer = super::SqlKiller::default();
        killer.send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);
        let dropped = super::send_or_finish_analyze_result(&results_tx, &err_exit_rx, &killer, dummy(1));
        let (task, reason) = dropped.expect("unsent result on closed err_exit_rx must finish as failed");
        assert_eq!(task, 1);
        assert!(reason.contains("Query execution was interrupted"), "unexpected reason: {reason}");
    }
}
