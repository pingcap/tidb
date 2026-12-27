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
//! sampling snapshot serve distinct purposes in concurrent-ANALYZE checks.

use std::collections::HashSet;
use std::fmt;
use tidb_goruntime::sync::Mutex;
use std::time::{Duration, Instant};

use tidb_mysql::errors::SqlError;
use tidb_stats::row_sample_collector::get_adjusted_sample_rate;
use tidb_stats_handle_globalstats::global_stats::GlobalStatsInfo;
use tidb_store_driver_txn::transaction::StoreClient;
use tidb_store_driver_txn::transaction::TikvStorage;
use tidb_sqlkiller::SqlKiller;

use crate::cluster_analyze::{analyze_independent_index_with_progress, AnalyzeError, AnalyzeStatement};
use tidb_planner::plan_builder::analyze::{
    Analyze, AnalyzeColumnsTask, AnalyzeIndexTask, AnalyzeOptionType, AnalyzeOpts, AnalyzeResets, AnalyzeTableID,
};
use tidb_stats_handle_storage::save::{AnalyzeResults as AnalyzeResults_, STATS_VERSION_2};
use tidb_stats_handle_storage::stats_read_writer::{self, StatsSessionPool};
use tidb_terror::MysqlError;
use tidb_sqlescape::SqlArg;
pub use crate::analyze::sample_rate_reason;
use tidb_pdhelper::ApproximateTableCountProvider;

const ANALYZE_JOB_MAX_DELTA: i64 = 10_000_000;
const ANALYZE_JOB_DUMP_INTERVAL: Duration = Duration::from_secs(5);


pub use tidb_stats_handle_types::analyze_jobs::{AnalyzeJobKind, AnalyzeJobLifecycle, AnalyzeJobSpec};

/// Go `statistics.AnalyzeProgress`: progress writes are throttled by both a
/// row threshold and elapsed time, while finish consumes the residual count.
struct AnalyzeJobProgress {
    state: Mutex<AnalyzeJobProgressState>,
}

struct AnalyzeJobProgressState {
    last_dump: Instant,
    delta: i64,
}

impl AnalyzeJobProgress {
    fn started() -> Self {
        Self {
            state: Mutex::new(AnalyzeJobProgressState {
                last_dump: Instant::now(),
                delta: 0,
            }),
        }
    }

    fn update(&self, row_count: i64) -> i64 {
        let mut state = self.state.lock().expect("analyze job progress lock");
        state.delta = state.delta.saturating_add(row_count);
        let now = Instant::now();
        if state.delta > ANALYZE_JOB_MAX_DELTA
            && now.duration_since(state.last_dump) > ANALYZE_JOB_DUMP_INTERVAL
        {
            let delta = state.delta;
            state.delta = 0;
            state.last_dump = now;
            delta
        } else {
            0
        }
    }

    fn start(&self) {
        self.state
            .lock()
            .expect("analyze job progress lock")
            .last_dump = Instant::now();
    }

    fn residual(&self) -> i64 {
        self.state.lock().expect("analyze job progress lock").delta
    }
}

pub(crate) struct AnalyzeJobHandle {
    id: Option<u64>,
    progress: AnalyzeJobProgress,
}

impl AnalyzeJobHandle {
    pub(crate) fn pending(jobs: &dyn AnalyzeJobLifecycle, spec: &AnalyzeJobSpec) -> Self {
        Self {
            id: jobs.insert(spec),
            progress: AnalyzeJobProgress::started(),
        }
    }

    pub(crate) fn start(&self, jobs: &dyn AnalyzeJobLifecycle) {
        self.progress.start();
        if let Some(id) = self.id {
            jobs.start(id);
        }
    }

    fn update(&self, jobs: &dyn AnalyzeJobLifecycle, row_count: i64) {
        let delta = self.progress.update(row_count);
        if delta == 0 {
            return;
        }
        if let Some(id) = self.id {
            jobs.update_progress(id, delta);
        }
    }

    pub(crate) fn finish(&self, jobs: &dyn AnalyzeJobLifecycle, failure: Option<&str>, kind: AnalyzeJobKind) {
        if let Some(id) = self.id {
            jobs.finish(id, self.progress.residual(), failure, kind);
        }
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
#[allow(clippy::too_many_arguments)]
fn build_analyze<'a>(
    plan: &'a Analyze,
    vars: &AnalyzeStatement,
    stats: &tidb_stats_handle_syncload::stats_watch::SharedStats,
    approximate_counts: &dyn ApproximateTableCountProvider,
    ctx: &tidb_gocontext::Context,
    stats_pool: &dyn StatsSessionPool,
    snapshot: u64,
    notes: &mut Vec<(bool, u16, String)>,
) -> Result<Vec<AnalyzeTask<'a>>, ClusterAnalyzeError> {
    let mut tasks = Vec::with_capacity(plan.col_tasks.len() + plan.idx_tasks.len());
    for task in &plan.col_tasks {
        tasks.push(build_analyze_sampling_pushdown(
            plan,
            task,
            vars,
            stats,
            approximate_counts,
            ctx,
            stats_pool,
            snapshot,
            notes,
        )?);
    }
    for task in &plan.idx_tasks {
        tasks.push(build_analyze_index_pushdown(plan, task, vars, snapshot));
    }
    Ok(tasks)
}

/// The executor's options from Go's filled option map.
fn analyze_options_of(opts: &AnalyzeOpts) -> crate::analyze::AnalyzeOptions {
    let get = |opt| opts.get(&opt).copied().unwrap_or_default();
    let num_samples = get(AnalyzeOptionType::NumSamples);
    let sample_rate = f64::from_bits(get(AnalyzeOptionType::SampleRate));
    crate::analyze::AnalyzeOptions {
        num_buckets: get(AnalyzeOptionType::NumBuckets) as isize,
        num_topn: get(AnalyzeOptionType::NumTopN) as isize,
        num_samples: num_samples as usize,
        sample_rate: (num_samples == 0 && sample_rate >= 0.0).then_some(sample_rate),
        defaults: tidb_stats::builder::AnalyzeDefaults::current(),
        requested_ndv_rate: f64::from_bits(get(AnalyzeOptionType::NdvRate)),
        ndv_rate: None,
    }
}

/// Go `buildAnalyzeSamplingPushdown`.
#[allow(clippy::too_many_arguments)]
fn build_analyze_sampling_pushdown<'a>(
    plan: &'a Analyze,
    task: &'a AnalyzeColumnsTask,
    vars: &AnalyzeStatement,
    stats: &tidb_stats_handle_syncload::stats_watch::SharedStats,
    approximate_counts: &dyn ApproximateTableCountProvider,
    ctx: &tidb_gocontext::Context,
    stats_pool: &dyn StatsSessionPool,
    snapshot: u64,
    notes: &mut Vec<(bool, u16, String)>,
) -> Result<AnalyzeTask<'a>, ClusterAnalyzeError> {
    let info = &task.analyze_info;
    let opts = info.v2_options.as_ref().map_or(&plan.opts, |options| &options.filled_opts);
    let mut snapshot = snapshot;
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/injectAnalyzeSnapshot", |val| {
        snapshot = val.int() as u64;
    });
    let (count, modify_count, no_meta) = stats_meta_count_and_modify_count(stats_pool, info.table_id.get_statistics_id())?;
    let realtime_count = (!no_meta).then_some(count);
    let (mut count, mut modify_count) = (count, modify_count);
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/injectBaseCount", |val| count = val.int());
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/injectBaseModifyCount", |val| modify_count = val.int());
    let mut options = analyze_options_of(opts);
    if options.num_samples == 0 && options.sample_rate.is_none() {
        // Go `getAdjustedSampleRate`.
        let tbl_info = task.tbl_info.read();
        let physical_id = info.table_id.get_statistics_id();
        let pseudo_cacheable = tbl_info.temp_table_type == tidb_model::TempTableType::NONE
            && !tidb_filter::is_system_schema(&tidb_hack::go_to_lower(&info.db_name));
        let realtime_count = stats
            .get_physical_table_stats(physical_id, tbl_info.partition.is_some(), pseudo_cacheable, || {
                tidb_stats::pseudo_table(&tbl_info, false, true)
            })
            .map_or(tidb_stats::PSEUDO_ROW_COUNT, |cached| cached.hist_coll.realtime_count);
        let (rate, reason) = automatic_sample_rate(
            Some(realtime_count),
            approximate_counts,
            ctx,
            physical_id,
            &info.db_name,
            &info.table_name,
            &info.partition_name,
        );
        options.sample_rate = Some(rate);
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
        opts,
        count,
        options.sample_rate.unwrap_or(0.0),
        || {
            approximate_counts
                .approximate_table_count(
                    ctx,
                    info.table_id.get_statistics_id(),
                    &info.db_name,
                    &info.table_name,
                    &info.partition_name,
                )
                .0
        },
        notes,
    );
    if rate < 1.0 || raised {
        options.ndv_rate = Some(rate);
    }
    let mut statement = vars.clone();
    statement.schema = info.db_name.clone();
    statement.table = info.table_name.clone();
    statement.options = options;
    let selected_columns =
        (!task.all_columns).then(|| task.cols_info.iter().map(|column| column.read().id).collect::<HashSet<_>>());
    let job = AnalyzeJobSpec {
        schema: info.db_name.clone(),
        table: info.table_name.clone(),
        partition: info.partition_name.clone(),
        job_info: prepare_analyze_columns_job_info(vars.auto_analyze, task, &options),
    };
    Ok(AnalyzeTask {
        kind: AnalyzeTaskKind::Col(task),
        table_id: info.table_id,
        job,
        statement,
        selected_columns,
        base_count: count,
        base_modify_count: modify_count,
        realtime_count,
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
    opts: &AnalyzeOpts,
    count: i64,
    sample_rate: f64,
    approximate_count: impl FnOnce() -> f64,
    notes: &mut Vec<(bool, u16, String)>,
) -> (f64, bool) {
    // The statement's keyspace's threshold, as `AnalyzeDefaults::current` reads.
    let threshold = tidb_vardef::snapshot::current().analyze_sampled_ndv_threshold().load(std::sync::atomic::Ordering::SeqCst);
    let mut rate = f64::from_bits(opts.get(&AnalyzeOptionType::NdvRate).copied().unwrap_or_default());
    // 1 NDVRATE reads every row whatever the row count, so skip the PD lookup.
    if threshold == 0 || rate >= 1.0 {
        return (1.0, false);
    }
    let mut rows = count as f64;
    let approx = approximate_count();
    if stats_count_far_behind_pd(rows, approx) {
        rows = approx;
    }
    if rows <= threshold as f64 {
        return (1.0, false);
    }
    if rate <= 0.0 {
        rate = MIN_NDV_RATE.max(threshold as f64 / rows);
    }
    let mut needed = sample_rate;
    let samples = opts.get(&AnalyzeOptionType::NumSamples).copied().unwrap_or_default();
    if samples > 0 {
        needed = (samples as f64 / rows).min(1.0);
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
fn warn_unused_ndv_rate(warnings: &mut Vec<(u16, String)>, tasks: &[AnalyzeTask<'_>]) {
    // Zero turns sampled NDV off, so skip the warning.
    // The statement's keyspace's threshold, as `AnalyzeDefaults::current` reads.
    let threshold = tidb_vardef::snapshot::current().analyze_sampled_ndv_threshold().load(std::sync::atomic::Ordering::SeqCst);
    if threshold == 0 {
        return;
    }
    let (mut requested, mut used) = (false, false);
    for task in tasks {
        // Multi-valued and special global index tasks never sample.
        if !matches!(task.kind, AnalyzeTaskKind::Col(_)) {
            continue;
        }
        // The builder sends NdvRate only above the threshold.
        if task.statement.options.ndv_rate.is_some() {
            used = true;
        }
        let rate = task.statement.options.requested_ndv_rate;
        if rate > 0.0 && rate < 1.0 {
            requested = true;
        }
    }
    if requested && !used {
        warnings.push((
            1105,
            format!(
                "NDVRATE is not used because no table or partition has more rows than {}({threshold})",
                tidb_vardef::tidb_vars::TIDB_ANALYZE_SAMPLED_NDV_THRESHOLD
            ),
        ));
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
    statement.options = analyze_options_of(&plan.opts);
    AnalyzeTask {
        kind: AnalyzeTaskKind::Idx(task),
        table_id: info.table_id,
        job: AnalyzeJobSpec {
            schema: info.db_name.clone(),
            table: info.table_name.clone(),
            partition: info.partition_name.clone(),
            job_info: format!("{auto_analyze}analyze index {}", task.index_info.read().name.original()),
        },
        statement,
        selected_columns: None,
        base_count: 0,
        base_modify_count: 0,
        realtime_count: None,
        snapshot,
    }
}

/// Go `prepareAnalyzeColumnsJobInfo` with `prepareIndexes` and
/// `prepareColumns`.
fn prepare_analyze_columns_job_info(
    auto_analyze: bool,
    task: &AnalyzeColumnsTask,
    options: &crate::analyze::AnalyzeOptions,
) -> String {
    let tbl_info = task.tbl_info.read();
    let mut b = String::new();
    if auto_analyze {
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
    b.push_str(&format!(" with {} buckets, {} topn, ", options.num_buckets, options.num_topn));
    if options.num_samples != 0 {
        b.push_str(&format!("{} samples", options.num_samples));
    } else {
        b.push_str(&format!("{} samplerate", options.sample_rate.unwrap_or(1.0)));
    }
    if let Some(rate) = options.ndv_rate {
        b.push_str(&format!(", {} ndvrate", tidb_go_strconv::format_float(rate, b'g', -1, 64)));
    }
    b
}

fn automatic_sample_rate(
    realtime_count: Option<i64>,
    approximate_counts: &dyn ApproximateTableCountProvider,
    ctx: &tidb_gocontext::Context,
    physical_id: i64,
    database: &str,
    table: &str,
    partition: &str,
) -> (f64, String) {
    let (approximate_count, has_pd) = approximate_counts.approximate_table_count(
        ctx,
        physical_id,
        database,
        table,
        partition,
    );
    let rate = get_adjusted_sample_rate(realtime_count, has_pd.then_some(approximate_count));
    let reason = sample_rate_reason(realtime_count, has_pd.then_some(approximate_count), rate);
    (rate, reason)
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
    if !vars.persist_options || options_map.is_empty() {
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
        args.push(SqlArg::from(opts.col_choice.as_str()));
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

/// Why an `ANALYZE TABLE` transaction did not produce a committed report.
#[derive(Debug)]
pub enum ClusterAnalyzeError {
    /// A sampling/computation failure retaining its execution error owner.
    Analyze(AnalyzeError),
    /// The commit may have landed, so the server must not report failure.
    Undetermined(String),
    /// A determinate commit failure with its driver error code and SQLSTATE.
    Commit(MysqlError),
    /// A statement kill retaining its MySQL error identity.
    Killed(SqlError),
    /// A determinate failure with its existing diagnostic.
    Other(String),
    /// The error value Go's ANALYZE raises as it is: `ErrTableNotExists`,
    /// `ErrAnalyzeMissIndex`, `ErrPartitionMgmtOnNonpartitioned`, and the
    /// global-stats `ErrPartitionStatsMissing` /
    /// `ErrPartitionColumnStatsMissing` that ANALYZE demotes to a warning.
    Mysql(tidb_terror::MysqlError),
    /// A statistics-session statement's error, as the statement raised it.
    Sql(MysqlError),
    /// A statement error inside a statistics-session callback, returned
    /// through the callback so the pool keeps its MySQL code.
    StatsRead(Box<dyn std::error::Error + Send + Sync>),
}

impl fmt::Display for ClusterAnalyzeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Analyze(error) => write!(formatter, "{error}"),
            Self::Undetermined(detail) => {
                write!(formatter, "execution result undetermined: {detail}")
            }
            Self::Commit(error) => formatter.write_str(&error.message),
            Self::Killed(error) => formatter.write_str(&error.message),
            Self::Other(detail) => formatter.write_str(detail),
            Self::Mysql(error) => formatter.write_str(&error.message),
            Self::Sql(error) => formatter.write_str(&error.message),
            Self::StatsRead(error) => write!(formatter, "{error}"),
        }
    }
}

impl std::error::Error for ClusterAnalyzeError {}

/// A Go error raised as ANALYZE's failure.
impl From<tidb_terror::TerrorError> for ClusterAnalyzeError {
    fn from(error: tidb_terror::TerrorError) -> Self {
        Self::Mysql(tidb_terror::MysqlError::from_terror(&error))
    }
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
    job: AnalyzeJobSpec,
    /// The session's analyze variables with this task's table and options.
    statement: AnalyzeStatement,
    /// Go `colsInfo` when not every column is analyzed.
    selected_columns: Option<HashSet<i64>>,
    /// Go `baseCount` / `baseModifyCnt`.
    base_count: i64,
    base_modify_count: i64,
    /// The `mysql.stats_meta` count, `None` without a row.
    realtime_count: Option<i64>,
    /// Go `snapshot`: the statement's read timestamp at the build
    /// (`getSnapshotTS`), which the task reads at under
    /// `tidb_enable_analyze_snapshot`.
    snapshot: u64,
}

/// Go `statistics.AnalyzeResults`, from a worker to the savers.
pub(crate) struct AnalyzeResults {
    pub(crate) table_id: AnalyzeTableID,
    /// The task, whose job this is (Go `Job`).
    task: usize,
    /// Go `Err`.
    err: Option<ClusterAnalyzeError>,
    stats: Option<tidb_stats_handle_storage::cluster_stats_load::ClusterTableStats>,
    base_count: i64,
    base_modify_count: i64,
    /// Go `ForMVIndexOrGlobalIndex`: an index task's results.
    for_mv_index_or_global_index: bool,
}

/// What one ANALYZE statement's executor leaves for its session.
#[derive(Debug, Default)]
pub struct AnalyzeExecReport {
    /// What the executor builder appends: the sample-rate notes, as
    /// `(is_note, code, message)`.
    pub build_diagnostics: Vec<(bool, u16, String)>,
    /// What `AnalyzeExec.Next` appends.
    pub exec_warnings: Vec<(u16, String)>,
    /// Go `statsHandle.Update(ctx, is, tableAndPartitionIDs...)`; `None`
    /// when no task ran, where Go returns before the update.
    pub table_and_partition_ids: Option<Vec<i64>>,
}

/// Go `filterAndCollectTasks`: drops the tasks of locked tables and
/// partitions, and names each locked physical table once.
fn filter_and_collect_tasks<'a>(
    tasks: Vec<AnalyzeTask<'a>>,
    stats_pool: &dyn StatsSessionPool,
) -> Result<(Vec<AnalyzeTask<'a>>, usize, Vec<String>), ClusterAnalyzeError> {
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
                        task.statement.schema, task.job.partition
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
) -> Result<std::collections::BTreeSet<i64>, ClusterAnalyzeError> {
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
        )
        .map_err(ClusterAnalyzeError::Sql)?;
    Ok(tidb_stats_handle_lockstats::lock_stats::get_locked_tables(&locked, tid_and_pids))
}

/// Go `warnLockedTableMsg`.
fn warn_locked_table_msg(warnings: &mut Vec<(u16, String)>, need_analyze_table_cnt: usize, skipped_tables: &[String]) {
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
    warnings.push((1105, msg));
}

/// Go `errors.New(err.Error())` for a job's failure text.
fn interrupted() -> ClusterAnalyzeError {
    ClusterAnalyzeError::Mysql(tidb_terror::MysqlError::from_terror(&tidb_exeerrors::ERR_QUERY_INTERRUPTED))
}

/// Pure channel-dispatch half of Go `trySendAnalyzeResult`: returns
/// `Some((task, failure))` when the result could not be delivered (either
/// because `results_tx` was closed or because `err_exit_rx` closed on abort),
/// so the caller finishes the analyze job as failed.
fn send_or_finish_analyze_result(
    results_tx: &tidb_goruntime::chan::Sender<AnalyzeResults>,
    err_exit_rx: &tidb_goruntime::chan::Receiver<()>,
    killer: &SqlKiller,
    result: AnalyzeResults,
) -> Option<(usize, String)> {
    let task = result.task;
    let failure = result.err.as_ref().map_or_else(
        || {
            killer
                .handle_signal()
                .map_or_else(|| interrupted().to_string(), |e| e.to_sql_error().to_string())
        },
        ToString::to_string,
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
struct AnalyzeExec<'a, S: StoreClient> {
    opener: &'a TikvStorage<S>,
    stats_pool: &'a dyn StatsSessionPool,
    jobs: &'a dyn AnalyzeJobLifecycle,
    killer: &'a SqlKiller,
    resource_group: &'a str,
    timeout: Duration,
    stats_lease: Duration,
    tasks: Vec<AnalyzeTask<'a>>,
    handles: Vec<AnalyzeJobHandle>,
}

/// Go `AnalyzeExec.Next` over the plan's tasks, after `buildAnalyze`: the
/// locked tables are skipped, `tidb_build_stats_concurrency` workers analyze
/// the tasks, the result handler hands them to
/// `tidb_analyze_partition_concurrency` save workers (a failed save does not
/// stop the others), then the global stats of dynamically pruned partitioned
/// tables are merged and the options are saved.
#[allow(clippy::too_many_arguments)]
pub fn analyze_exec_next<S: StoreClient>(
    opener: &TikvStorage<S>,
    plan: &Analyze,
    vars: &AnalyzeStatement,
    stats: &tidb_stats_handle_syncload::stats_watch::SharedStats,
    approximate_counts: &dyn ApproximateTableCountProvider,
    resource_group: &str,
    timeout: Duration,
    stats_lease: Duration,
    killer: &SqlKiller,
    jobs: &dyn AnalyzeJobLifecycle,
    stats_pool: &dyn StatsSessionPool,
) -> Result<AnalyzeExecReport, ClusterAnalyzeError> {
    let mut report = AnalyzeExecReport::default();
    // Go `buildAnalyzeSamplingPushdown`'s `getSnapshotTS`: the statement's
    // read timestamp, taken as the executor is built.
    let snapshot = opener
        .store()
        .get_timestamp_async()
        .wait()
        .map_err(ClusterAnalyzeError::Other)?;
    let tasks = build_analyze(
        plan,
        vars,
        stats,
        approximate_counts,
        &vars.eval_context.statement_memory().execution_context(),
        stats_pool,
        snapshot,
        &mut report.build_diagnostics,
    )?;
    // Filter the locked tables.
    let (tasks, need_analyze_table_cnt, skipped_tables) = filter_and_collect_tasks(tasks, stats_pool)?;
    warn_locked_table_msg(&mut report.exec_warnings, need_analyze_table_cnt, &skipped_tables);
    warn_unused_ndv_rate(&mut report.exec_warnings, &tasks);
    if tasks.is_empty() {
        return Ok(report);
    }
    let mut table_and_partition_ids = Vec::with_capacity(tasks.len());
    for task in &tasks {
        table_and_partition_ids.push(task.table_id.table_id);
        if task.table_id.is_partition_table() {
            table_and_partition_ids.push(task.table_id.partition_id);
        }
    }
    // Go `AddNewAnalyzeJob`, once the workers wait for the tasks.
    let handles = tasks.iter().map(|task| AnalyzeJobHandle::pending(jobs, &task.job)).collect();
    let exec = AnalyzeExec {
        opener,
        stats_pool,
        jobs,
        killer,
        resource_group,
        timeout,
        stats_lease,
        tasks,
        handles,
    };
    let global_stats_map = exec.run(vars)?;
    // Go: "If we enabled dynamic prune mode, then we need to generate global
    // stats here for partition tables."
    if vars.dynamic_partition_prune {
        crate::analyze_global_stats::handle_global_stats(
            stats_pool,
            jobs,
            plan,
            vars,
            &global_stats_map,
            &mut report.exec_warnings,
            stats_lease,
            killer,
        );
    }
    // Update analyze options to mysql.analyze_options for auto analyze.
    if let Err(error) = save_analyze_options(stats_pool, vars, &plan.options_map) {
        report.exec_warnings.push((1105, error.message));
    }
    report.table_and_partition_ids = Some(table_and_partition_ids);
    Ok(report)
}

impl<S: StoreClient> AnalyzeExec<'_, S> {
    fn finish(&self, task: usize, failure: Option<&str>) {
        let job = &self.tasks[task].job;
        match failure {
            Some(error) => tidb_stats_handle_logutil::stats_logger().warn(
                &format!("analyze table `{}`.`{}` has failed", job.schema, job.table),
                &[
                    tidb_log::Field::new("partition", tidb_log::Value::Str(job.partition.clone())),
                    tidb_log::Field::new("job info", tidb_log::Value::Str(job.job_info.clone())),
                    tidb_log::Field::new("error", tidb_log::Value::Str(error.to_owned())),
                ],
            ),
            None => tidb_stats_handle_logutil::stats_logger().info(
                &format!("analyze table `{}`.`{}` has finished", job.schema, job.table),
                &[
                    tidb_log::Field::new("partition", tidb_log::Value::Str(job.partition.clone())),
                    tidb_log::Field::new("job info", tidb_log::Value::Str(job.job_info.clone())),
                ],
            ),
        }
        self.handles[task].finish(self.jobs, failure, AnalyzeJobKind::Table);
    }

    /// The task loop, the workers and the result handler of Go's `Next`;
    /// returns Go's `globalStatsMap`.
    fn run(
        &self,
        session: &AnalyzeStatement,
    ) -> Result<std::collections::BTreeMap<(i64, i64), GlobalStatsInfo>, ClusterAnalyzeError> {
        let build_stats_concurrency = session.build_stats_concurrency.clamp(1, self.tasks.len());
        let (task_tx, task_rx) = tidb_goruntime::chan::bounded::<usize>(build_stats_concurrency);
        let (results_tx, results_rx) = tidb_goruntime::chan::bounded::<AnalyzeResults>(1);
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
                    scope.spawn(tidb_cpuprofile::labels::inherit(tidb_vardef::snapshot::inherit(move || {
                        self.analyze_worker(&task_rx, &results_tx, &err_exit_rx, taken);
                    })))
                })
                .collect::<Vec<_>>();
            drop(results_tx);
            let handler = scope.spawn(tidb_cpuprofile::labels::inherit(tidb_vardef::snapshot::inherit(|| {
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
            })));
            for task in 0..self.tasks.len() {
                tidb_goruntime::select! {
                    send(task_tx, task) -> sent => if sent.is_err() { break },
                    recv(err_exit_rx) -> _ => break,
                }
            }
            drop(task_tx);
            let handled = handler
                .join()
                .unwrap_or_else(|_| Err(ClusterAnalyzeError::Other(ERR_ANALYZE_WORKER_PANIC.to_owned())));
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
                .map_or(Ok(()), |error| Err(ClusterAnalyzeError::Killed(error.to_sql_error())))
        });
        if let Err(error) = handled {
            let failure = error.to_string();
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
        results_tx: &tidb_goruntime::chan::Sender<AnalyzeResults>,
        err_exit_rx: &tidb_goruntime::chan::Receiver<()>,
        taken: &[std::sync::atomic::AtomicBool],
    ) {
        while let Ok(task) = task_rx.recv() {
            taken[task].store(true, std::sync::atomic::Ordering::SeqCst);
            // Go `analyzeWorkerExitErr`.
            if let Some(error) = self.killer.handle_signal() {
                self.finish(task, Some(&error.to_sql_error().message));
                return;
            }
            if matches!(err_exit_rx.try_recv(), Err(tidb_goruntime::chan::TryRecvError::Disconnected)) {
                self.finish(task, Some(&interrupted().to_string()));
                return;
            }
            let log = |fields: &[tidb_log::Field]| {
                tidb_stats_handle_logutil::stats_logger().warn("analyze worker panicked", fields);
            };
            let outcome = crate::analyze::panic_recovery::recover_analyze_worker_panic(log, || {
                tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/handleAnalyzeWorkerPanic");
                self.handles[task].start(self.jobs);
                self.analyze_task(task)
            });
            let (result, exit) = match outcome {
                Ok(result) => (result, false),
                Err(panic) => {
                    let table_id = self.tasks[task].table_id;
                    (
                        AnalyzeResults {
                            table_id,
                            task,
                            err: Some(ClusterAnalyzeError::Other(panic.rendered_message().to_owned())),
                            stats: None,
                            base_count: 0,
                            base_modify_count: 0,
                            for_mv_index_or_global_index: false,
                        },
                        true,
                    )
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
        results_tx: &tidb_goruntime::chan::Sender<AnalyzeResults>,
        err_exit_rx: &tidb_goruntime::chan::Receiver<()>,
        result: AnalyzeResults,
    ) {
        if let Some((task, failure)) = send_or_finish_analyze_result(results_tx, err_exit_rx, self.killer, result) {
            self.finish(task, Some(&failure));
        }
    }

    /// Go `analyzeWorker`'s deferred send: a panicked worker's result, which
    /// an aborted statement no longer waits for.
    fn send_panicked_worker_result(
        &self,
        results_tx: &tidb_goruntime::chan::Sender<AnalyzeResults>,
        err_exit_rx: &tidb_goruntime::chan::Receiver<()>,
        result: AnalyzeResults,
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
        results_rx: &tidb_goruntime::chan::Receiver<AnalyzeResults>,
    ) -> Result<(), ClusterAnalyzeError> {
        // The concurrency of saving partition-level stats does not exceed the
        // number of tasks.
        let save_stats_concurrency = session.analyze_partition_concurrency.clamp(1, self.tasks.len());
        let logger = tidb_stats_handle_logutil::stats_logger();
        crate::analyze::panic_recovery::recover_analyze_panic(|fields| logger.error("analyze save stats panic", fields), || {
            let concurrency = |name, value| tidb_log::Field::new(name, tidb_log::Value::U64(value as u64));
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
            Err(ClusterAnalyzeError::Other(panic.rendered_message().to_owned()))
        })
    }

    /// Go `handleResultsErrorWithConcurrency`.
    fn handle_results_error_with_concurrency(
        &self,
        _build_stats_concurrency: usize,
        save_stats_concurrency: usize,
        session: &AnalyzeStatement,
        global_stats_map: &mut std::collections::BTreeMap<(i64, i64), GlobalStatsInfo>,
        results_rx: &tidb_goruntime::chan::Receiver<AnalyzeResults>,
    ) -> Result<(), ClusterAnalyzeError> {
        let (save_tx, save_rx) = tidb_goruntime::chan::bounded::<AnalyzeResults>(save_stats_concurrency);
        let (err_tx, err_rx) = tidb_goruntime::chan::bounded::<String>(save_stats_concurrency);
        let analyze_snapshot = session.analyze_snapshot;
        let need_global_stats = session.dynamic_partition_prune;
        tidb_goruntime::thread::scope(|scope| {
            let savers = (0..save_stats_concurrency)
                .map(|_| {
                    let worker = crate::analyze_worker::AnalyzeSaveStatsWorker::new(save_rx.clone(), err_tx.clone(), self.killer);
                    scope.spawn(tidb_cpuprofile::labels::inherit(tidb_vardef::snapshot::inherit(move || {
                        worker.run(
                            |results: &AnalyzeResults| self.save_analyze_result_to_storage(results, analyze_snapshot),
                            |results: &AnalyzeResults, failure| self.finish(results.task, failure),
                        );
                    })))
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
                    return Err(ClusterAnalyzeError::Killed(error.to_sql_error()));
                }
                let Ok(mut results) = results_rx.recv() else {
                    break;
                };
                if let Some(error) = results.err.take() {
                    if !crate::analyze::panic_recovery::is_analyze_worker_panic(&error.to_string()) {
                        tidb_stats_handle_logutil::stats_err_verbose_logger().error(
                            "receive error when saving analyze results",
                            &[tidb_logutil::zap_error(&error)],
                        );
                    }
                    self.finish(results.task, Some(&error.to_string()));
                    err = Some(error);
                    continue;
                }
                handle_global_stats_map(need_global_stats, global_stats_map, &results);
                tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/executor/analyzeBeforeSendToSaveResults", &mut ());
                if let Err(tidb_goruntime::chan::SendError(results)) = save_tx.send(results) {
                    self.finish(results.task, Some(&interrupted().to_string()));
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
                return Err(ClusterAnalyzeError::Other(err_set.join(",")));
            }
            err.map_or(Ok(()), Err)
        })
    }

    /// Go `statsHandle.SaveAnalyzeResultToStorage`.
    fn save_analyze_result_to_storage(&self, results: &AnalyzeResults, analyze_snapshot: bool) -> Result<(), String> {
        let Some(stats) = &results.stats else {
            return Ok(());
        };
        stats_read_writer::save_analyze_result_to_storage(
            self.stats_pool,
            self.stats_lease,
            &AnalyzeResults_ {
                stats,
                is_partition: results.table_id.is_partition_table(),
                base_count: results.base_count,
                base_modify_count: results.base_modify_count,
                stats_ver: STATS_VERSION_2,
                for_mv_index_or_global_index: results.for_mv_index_or_global_index,
            },
            analyze_snapshot,
        )
        .map(|_| ())
        .map_err(|error| error.message)
    }

    /// Go `analyzeColumnsPushDown` / `analyzeIndexPushdown` for one task.
    fn analyze_task(&self, task: usize) -> AnalyzeResults {
        let table_id = self.tasks[task].table_id;
        let progress = |count| self.handles[task].update(self.jobs, count);
        let outcome = match &self.tasks[task].kind {
            AnalyzeTaskKind::Col(col) => self.analyze_columns(&self.tasks[task], col, &progress),
            AnalyzeTaskKind::Idx(idx) => self.analyze_index(&self.tasks[task], idx, &progress).map(|stats| (stats, 0, 0)),
        };
        let for_mv_index_or_global_index = matches!(self.tasks[task].kind, AnalyzeTaskKind::Idx(_));
        match outcome {
            Ok((stats, base_count, base_modify_count)) => AnalyzeResults {
                table_id,
                task,
                err: None,
                stats: Some(stats),
                base_count,
                base_modify_count,
                for_mv_index_or_global_index,
            },
            Err(error) => AnalyzeResults {
                table_id,
                task,
                err: Some(error),
                stats: None,
                base_count: 0,
                base_modify_count: 0,
                for_mv_index_or_global_index,
            },
        }
    }

    /// Go `AnalyzeColumnsExec.analyzeColumnsPushDown`: samples one physical
    /// table at its own snapshot.
    fn analyze_columns(
        &self,
        task: &AnalyzeTask<'_>,
        col: &AnalyzeColumnsTask,
        progress: &(dyn Fn(i64) + Sync),
    ) -> Result<(tidb_stats_handle_storage::cluster_stats_load::ClusterTableStats, i64, i64), ClusterAnalyzeError> {
        let statement = &task.statement;
        let sample_transaction = self
            .opener
            .begin()
            .map_err(|error| ClusterAnalyzeError::Other(error.to_string()))?;
        // Go `buildResp`: the build's snapshot under
        // `tidb_enable_analyze_snapshot`, else the latest data.
        let sample_ts = if statement.analyze_snapshot { task.snapshot } else { sample_transaction.start_ts() };
        let report = {
            let table = col.tbl_info.read();
            crate::cluster_analyze::sampling::analyze_table(
                self.opener,
                &table,
                task.table_id.get_statistics_id(),
                statement,
                task.realtime_count,
                sample_ts,
                task.selected_columns.as_ref(),
                crate::cluster_analyze::sampling::adaptive_anlayze_dist_sql_concurrency(
                    statement.scan_concurrency,
                    self.opener.store().pd_http_client(),
                    self.timeout,
                ),
                self.timeout,
                self.killer,
                self.resource_group,
                progress,
                Some((self.jobs, &task.job)),
            )
            .map_err(ClusterAnalyzeError::Analyze)?
        };
        sample_transaction
            .rollback()
            .map_err(|error| ClusterAnalyzeError::Other(error.to_string()))?;
        Ok((report.stats, task.base_count, task.base_modify_count))
    }

    /// Go `analyzeIndexPushdown` for a multi-valued index of one physical
    /// table or a special global index of the logical table.
    fn analyze_index(
        &self,
        task: &AnalyzeTask<'_>,
        idx: &AnalyzeIndexTask,
        progress: &(dyn Fn(i64) + Sync),
    ) -> Result<tidb_stats_handle_storage::cluster_stats_load::ClusterTableStats, ClusterAnalyzeError> {
        let statement = &task.statement;
        let transaction = self
            .opener
            .begin_read_only()
            .map_err(|error| ClusterAnalyzeError::Other(error.to_string()))?;
        let start_ts = if statement.analyze_snapshot { task.snapshot } else { transaction.start_ts() };
        let index = idx.index_info.read().clone();
        let report = analyze_independent_index_with_progress(
            self.opener,
            task.table_id.get_statistics_id(),
            &index,
            statement,
            &statement.options,
            start_ts,
            crate::cluster_analyze::sampling::adaptive_anlayze_dist_sql_concurrency(
                statement.scan_concurrency,
                self.opener.store().pd_http_client(),
                self.timeout,
            ),
            self.timeout,
            self.killer,
            self.resource_group,
            progress,
        )
        .map_err(ClusterAnalyzeError::Analyze)?;
        transaction
            .rollback()
            .map_err(|error| ClusterAnalyzeError::Other(error.to_string()))?;
        Ok(report.stats)
    }
}

/// Go `handleGlobalStats` (analyze.go): the global merges a dynamically
/// pruned partition's results call for, keyed by `(tableID, indexID)` with
/// `-1` for the columns.
fn handle_global_stats_map(
    need_global_stats: bool,
    global_stats_map: &mut std::collections::BTreeMap<(i64, i64), GlobalStatsInfo>,
    results: &AnalyzeResults,
) {
    if !(results.table_id.is_partition_table() && need_global_stats) {
        return;
    }
    let Some(stats) = &results.stats else {
        return;
    };
    let table_id = results.table_id.table_id;
    if !results.for_mv_index_or_global_index {
        // The columns' result, whose virtual columns have no histogram.
        global_stats_map.insert(
            (table_id, -1),
            GlobalStatsInfo {
                is_index: false,
                hist_ids: stats.columns.iter().map(|item| item.id).collect(),
                stats_version: STATS_VERSION_2,
            },
        );
    }
    for index in &stats.indexes {
        global_stats_map.insert(
            (table_id, index.id),
            GlobalStatsInfo { is_index: true, hist_ids: vec![index.id], stats_version: STATS_VERSION_2 },
        );
    }
}

/// Go `statsReadWriter.StatsMetaCountAndModifyCount`: `(count,
/// modify_count, no row)` in a wrapped transaction on a statistics session.
fn stats_meta_count_and_modify_count(
    stats_pool: &dyn StatsSessionPool,
    table_id: i64,
) -> Result<(i64, i64, bool), ClusterAnalyzeError> {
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
        )
        .map_err(ClusterAnalyzeError::Sql)?;
    Ok(counts)
}

/// The session-visible error of a cluster ANALYZE.
pub fn cluster_analyze_error(error: ClusterAnalyzeError) -> tidb_terror::MysqlError {
    match error {
        ClusterAnalyzeError::Analyze(error) => {
            let error = crate::DriverError::from(error).to_mysql_error();
            error
        }
        ClusterAnalyzeError::Undetermined(_) => tidb_terror::MysqlError::result_undetermined(),
        ClusterAnalyzeError::Commit(error) => error,
        ClusterAnalyzeError::Killed(error) => {
            tidb_terror::MysqlError::from_sql_error(error)
        }
        ClusterAnalyzeError::Other(detail) => tidb_terror::MysqlError::unknown(detail),
        ClusterAnalyzeError::Mysql(error) => error,
        ClusterAnalyzeError::Sql(error) => error,
        // Returned through its callback before it gets here; the pool's own
        // conversion of an error it does not recognize.
        ClusterAnalyzeError::StatsRead(error) => {
            tidb_terror::MysqlError::unknown(error.to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        automatic_sample_rate,
        AnalyzeJobProgress, ApproximateTableCountProvider,
        ANALYZE_JOB_MAX_DELTA,
    };
    use std::thread;
    use std::time::Duration;

    struct RecordingApproximateCount {
        call: tidb_goruntime::sync::Mutex<Option<(i64, String, String, String)>>,
    }

    impl ApproximateTableCountProvider for RecordingApproximateCount {
        fn approximate_table_count(
            &self,
            _ctx: &tidb_gocontext::Context,
            physical_id: i64,
            database: &str,
            table: &str,
            partition: &str,
        ) -> (f64, bool) {
            *self.call.lock().unwrap() = Some((
                physical_id,
                database.to_owned(),
                table.to_owned(),
                partition.to_owned(),
            ));
            (1_000_000.0, true)
        }
    }

    #[test]
    fn automatic_sample_rate_uses_pdhelper_identity_and_stale_count() {
        let provider = RecordingApproximateCount {
            call: tidb_goruntime::sync::Mutex::new(None),
        };
        assert_eq!(
            automatic_sample_rate(Some(10_000), &provider, &tidb_gocontext::Context::background(), 42, "test", "orders", "p0",).0,
            0.15
        );
        assert_eq!(
            provider.call.into_inner().unwrap(),
            Some((
                42,
                "test".to_owned(),
                "orders".to_owned(),
                "p0".to_owned(),
            ))
        );
    }

    #[test]
    fn analyze_job_progress_uses_go_row_and_time_gates() {
        let progress = AnalyzeJobProgress::started();
        progress.state.lock().unwrap().last_dump =
            std::time::Instant::now() - Duration::from_secs(6);

        assert_eq!(progress.update(ANALYZE_JOB_MAX_DELTA), 0);
        assert_eq!(progress.update(1), ANALYZE_JOB_MAX_DELTA + 1);
        assert_eq!(progress.residual(), 0);
        assert_eq!(progress.update(7), 0);
        assert_eq!(progress.residual(), 7);
    }


    #[test]
    fn the_commit_budget_is_minted_after_the_scan_not_before_it() {
        // Regression for the ANALYZE commit that reached prewrite with
        // {bt}timed out after 0ms{bt}: the commit used to inherit one
        // {bt}tidb_gocontext::Context{bt} stamped at function entry, so a
        // table-sized sample consumed the whole statement budget before the
        // commit was ever submitted -- on a 5.5M-row table the scan alone ran
        // past the 300s deadline and every commit arrived expired. The
        // commit must mint its budget where it is spent, the way
        // {bt}MultiStatementTransaction::transaction_end_call{bt} already
        // does for sessions.
        let statement_budget = Duration::from_millis(50);
        let inherited = tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), statement_budget).0;
        // The sample of a deep table: far longer than one request's budget.
        thread::sleep(statement_budget * 3);
        assert!(
            inherited.err() == Some(tidb_gocontext::CtxError::DeadlineExceeded),
            "a context minted before the scan is exhausted by it"
        );
        let commit_call = tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), statement_budget).0;
        assert!(
            commit_call.err().is_none(),
            "the commit mints its own full budget at commit time"
        );
    }

    #[test]
    fn try_send_analyze_result_finishes_job_when_err_exit_closes() {
        // Fill results_tx so sending would block, and close err_exit_tx to
        // simulate the handler aborting on KILL while a worker tries to send
        // its result. Go `trySendAnalyzeResult` must finish the unsent job as
        // failed instead of silently dropping it in `running` state.
        let (results_tx, _results_rx) = tidb_goruntime::chan::bounded::<super::AnalyzeResults>(1);
        let (err_exit_tx, err_exit_rx) = tidb_goruntime::chan::bounded::<()>(0);
        drop(err_exit_tx);
        let dummy = |task| super::AnalyzeResults {
            table_id: super::AnalyzeTableID { table_id: 1, partition_id: -1 },
            task,
            err: None,
            stats: None,
            base_count: 0,
            base_modify_count: 0,
            for_mv_index_or_global_index: false,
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
