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

//! Go master `pkg/ddl/storage_class_interval_recalc.go` (74567244061): the
//! DDL owner periodically re-evaluates interval selectors and submits
//! `ActionRecalculateStorageClassInterval` jobs for tables whose partitions
//! newly cross their `less_than` time.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tidb_ddl_build::storage_class::{StorageClassPartitionEvaluator, StorageClassPartitionKey};
use tidb_ddl_jobsubmit::JobSpec;
use tidb_infoschema_issyncer::catalog_watch::InfoCache;
use tidb_model::engine_attribute::{
    STORAGE_CLASS_TIER_DEFAULT, STORAGE_CLASS_TIER_IA, STORAGE_CLASS_TIER_STANDARD,
};
use tidb_model::{ActionType, GoField, GoShared, JobArgsValue, StorageClassTransitRule, TableInfo};
use tidb_store_driver_txn::transaction::{RealOptimisticTransactionOpener, StoreClient};
use tidb_terror::MysqlError;

use crate::job_submitter::JobSubmitter;
use crate::real_tikv_ddl::{DdlJobDoneChMap, JobDoneCh};

/// Go `storageClassIntervalRecalcCheckInterval`: how often the owner re-reads
/// the recalculation period, so changing it takes effect without waiting for
/// the previous period to end.
const STORAGE_CLASS_INTERVAL_RECALC_CHECK_INTERVAL: Duration = Duration::from_secs(60);

const STORAGE_CLASS_INTERVAL_RECALC_FAILED_METRIC: &str = "storage_class_interval_recalc_failed";

const FAILPOINT_PREFIX: &str = "github.com/pingcap/tidb/pkg/ddl/";

/// Go `storageClassIntervalChanges`: the partition storage class changes
/// that re-evaluating the interval selectors of a table would make.
#[derive(Debug, Default)]
pub(crate) struct StorageClassIntervalChanges {
    pub(crate) has_interval: bool,
    /// The partitions that move from STANDARD to IA, with the rules that
    /// match them. Other changes are not recorded: recalculation only moves
    /// partitions to IA and leaves every other partition as it is.
    pub(crate) to_ia: Vec<StorageClassIntervalMove>,
}

/// Go `storageClassIntervalMove`.
#[derive(Debug)]
pub(crate) struct StorageClassIntervalMove {
    /// The index in `tblInfo.Partition.Definitions`.
    partition: usize,
    tier: String,
    transitions: Vec<StorageClassTransitRule>,
}

/// Go `normalizedStorageClassTransitionTarget`.
fn normalized_storage_class_transition_target(tier: &str) -> &str {
    if tier.is_empty() {
        STORAGE_CLASS_TIER_DEFAULT
    } else {
        tier
    }
}

/// Go `evalStorageClassIntervalChanges`.
pub(crate) fn eval_storage_class_interval_changes(
    tbl_info: &TableInfo,
    now: DateTime<Utc>,
) -> Result<StorageClassIntervalChanges, MysqlError> {
    let mut changes = StorageClassIntervalChanges::default();
    let Some(partition) = tbl_info.partition.as_ref() else {
        return Ok(changes);
    };
    if tbl_info.engine_attribute.is_empty() {
        return Ok(changes);
    }
    let Some(settings) = tidb_ddl_build::storage_class::get_storage_class_settings_from_table_info(
        &tbl_info.engine_attribute,
    )?
    else {
        return Ok(changes);
    };
    let partition = partition.read().clone();
    let columns = tbl_info.columns.iter_deref().collect::<Vec<_>>();
    let spec = tidb_table::table_from_meta::partition_spec_for(&columns, &partition)?;
    let partitions = partition.definitions.snapshot();
    let partition_refs = partitions.iter().collect::<Vec<_>>();
    // Go matches under a fresh `exprstatic.NewExprContext()`.
    let ctx = tidb_metabuild::Context::new([]);
    let evaluator = StorageClassPartitionEvaluator::new(
        StorageClassPartitionKey {
            kind: &spec.kind,
            expr: &partition.expr,
        },
        &partition_refs,
        &settings,
        now,
        &ctx,
    )?;
    changes.has_interval = evaluator.has_interval();
    if !changes.has_interval {
        return Ok(changes);
    }
    for (i, part) in partitions.iter().enumerate() {
        let def = evaluator.matching_def(part)?;
        let new_tier = def.map_or(STORAGE_CLASS_TIER_DEFAULT, |def| def.tier());
        let old_tier = normalized_storage_class_transition_target(&part.storage_class_tier);
        let new_tier = normalized_storage_class_transition_target(new_tier);
        if old_tier == STORAGE_CLASS_TIER_STANDARD && new_tier == STORAGE_CLASS_TIER_IA {
            let def = def.expect("only a definition moves a partition to IA");
            changes.to_ia.push(StorageClassIntervalMove {
                partition: i,
                tier: def.tier().to_owned(),
                transitions: def.transitions().to_vec(),
            });
        }
    }
    Ok(changes)
}

/// Go `applyStorageClassIntervalChanges`: moves the partitions in `changes`
/// to IA and returns their names.
pub(crate) fn apply_storage_class_interval_changes(
    tbl_info: &TableInfo,
    changes: &StorageClassIntervalChanges,
) -> Vec<String> {
    let Some(partition) = tbl_info.partition.as_ref() else {
        return Vec::new();
    };
    let partition = partition.read();
    let mut names = Vec::with_capacity(changes.to_ia.len());
    for change in &changes.to_ia {
        partition
            .definitions
            .update(change.partition, |definition| {
                definition.storage_class_tier.clone_from(&change.tier);
                definition.storage_class_transitions = change.transitions.clone().into();
                names.push(definition.name.original().to_owned());
            });
    }
    names
}

/// Go `storageClassIntervalPendingJob`.
struct StorageClassIntervalPendingJob {
    job_id: i64,
    /// Closed by the job scheduler when the job finishes.
    done: Arc<JobDoneCh>,
}

/// Go `storageClassIntervalRecalculator`: periodically re-evaluates interval
/// selectors on the DDL owner and submits
/// `ActionRecalculateStorageClassInterval` jobs for tables with partitions
/// newly crossing their `less_than` time.
pub(crate) struct StorageClassIntervalRecalculator<S: StoreClient> {
    pub(crate) info_cache: Arc<InfoCache>,
    pub(crate) submitter: JobSubmitter,
    pub(crate) ddl_job_done_ch_map: Arc<DdlJobDoneChMap>,
    pub(crate) opener: Arc<RealOptimisticTransactionOpener<S>>,
    pub(crate) timeout: Duration,
    /// Go `executor.ctx`: ends with the DDL, not with this owner term.
    pub(crate) executor_ctx: tidb_gocontext::Context,
    /// The jobs submitted by this owner that have not finished, by table ID.
    /// A table with a pending job is skipped, so a blocked DDL queue holds at
    /// most one recalculation job per table.
    pending_jobs: HashMap<i64, StorageClassIntervalPendingJob>,
}

fn warn(message: &str, fields: &[tidb_log::Field]) {
    tidb_ddl_logutil::ddl_logger().warn(message, fields);
}

fn field(name: &str, value: tidb_log::Value) -> tidb_log::Field {
    tidb_log::Field::new(name, value)
}

fn count_failed() {
    tidb_metrics::ddl::DDL_COUNTER
        .with_label_values(&[STORAGE_CLASS_INTERVAL_RECALC_FAILED_METRIC])
        .inc();
}

impl<S: StoreClient> StorageClassIntervalRecalculator<S> {
    pub(crate) fn new(
        info_cache: Arc<InfoCache>,
        submitter: JobSubmitter,
        ddl_job_done_ch_map: Arc<DdlJobDoneChMap>,
        opener: Arc<RealOptimisticTransactionOpener<S>>,
        timeout: Duration,
        executor_ctx: tidb_gocontext::Context,
    ) -> Self {
        Self {
            info_cache,
            submitter,
            ddl_job_done_ch_map,
            opener,
            timeout,
            executor_ctx,
            pending_jobs: HashMap::new(),
        }
    }

    /// Go `forgetPendingJobs`: drops all pending jobs when this node stops
    /// being the owner. The new owner runs them, so their done signals are
    /// never closed here.
    fn forget_pending_jobs(&mut self) {
        for (_, job) in self.pending_jobs.drain() {
            self.ddl_job_done_ch_map.delete(job.job_id);
        }
    }

    /// Go `forgetFinishedJobs`: drops the pending jobs that have finished. The
    /// done signal is only a fast path: a job can finish without closing it,
    /// so a job whose signal is open is looked up in the DDL history. It
    /// stops when `ctx` ends.
    fn forget_finished_jobs(&mut self, ctx: &tidb_gocontext::Context) {
        let table_ids = self.pending_jobs.keys().copied().collect::<Vec<_>>();
        for table_id in table_ids {
            if ctx.err().is_some() {
                return;
            }
            let job = &self.pending_jobs[&table_id];
            if !job.done.wait_until(Instant::now()) {
                let finished = match self.is_job_in_history(job.job_id) {
                    Ok(finished) => finished,
                    Err(error) => {
                        warn(
                            "storage class interval recalculation cannot check a pending job",
                            &[
                                field("jobID", tidb_log::Value::I64(job.job_id)),
                                field("error", tidb_log::Value::Str(error)),
                            ],
                        );
                        false
                    }
                };
                if !finished {
                    continue;
                }
            }
            let job = self.pending_jobs.remove(&table_id).expect("listed above");
            self.ddl_job_done_ch_map.delete(job.job_id);
        }
    }

    /// Go `isJobInHistory`.
    fn is_job_in_history(&self, job_id: i64) -> Result<bool, String> {
        crate::real_tikv_ddl::load_history_persisted_ddl_job(
            Arc::clone(&self.opener),
            job_id,
            self.timeout,
        )
        .map(|job| job.is_some())
        .map_err(|error| error.to_string())
    }

    /// Go `run`.
    pub(crate) fn run(&mut self, ctx: &tidb_gocontext::Context) {
        let mut last_round: Option<Instant> = None;
        let mut wait = Duration::ZERO;
        loop {
            crossbeam_channel::select! {
                recv(ctx.done()) -> _ => break,
                default(wait) => {}
            }
            // Until the system variable cache is loaded, the period is its
            // default rather than the value saved for the cluster, which can be
            // zero. The rebuild stores the period before it publishes
            // readiness, so readiness is read first.
            let sys_var_cache_loaded =
                tidb_vardef::SYS_VAR_CACHE_LOADED.load(std::sync::atomic::Ordering::SeqCst);
            let period_nanos = tidb_vardef::STORAGE_CLASS_INTERVAL_RECALC_PERIOD
                .load(std::sync::atomic::Ordering::SeqCst);
            let mut period = Duration::from_nanos(u64::try_from(period_nanos).unwrap_or(0));
            tidb_failpoint::inject_call(
                &format!("{FAILPOINT_PREFIX}mockStorageClassIntervalRecalcPeriod"),
                &mut period,
            );
            if sys_var_cache_loaded
                && !period.is_zero()
                && last_round.is_none_or(|last| last.elapsed() >= period)
                && tidb_config::config_tree::config::get_global_config().enable_storage_class
            {
                last_round = Some(Instant::now());
                self.run_round(ctx);
                tidb_failpoint::inject_call(
                    &format!("{FAILPOINT_PREFIX}afterStorageClassIntervalRecalcRound"),
                    &mut (),
                );
            }
            let mut check_interval = STORAGE_CLASS_INTERVAL_RECALC_CHECK_INTERVAL;
            tidb_failpoint::inject_call(
                &format!("{FAILPOINT_PREFIX}mockStorageClassIntervalRecalcCheckInterval"),
                &mut check_interval,
            );
            wait = check_interval;
        }
        self.forget_pending_jobs();
    }

    /// Go `runRound`.
    fn run_round(&mut self, ctx: &tidb_gocontext::Context) {
        let round =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.run_round_inner(ctx)));
        if let Err(panic) = round {
            warn(
                "storage class interval recalculation panicked",
                &[field(
                    "recover",
                    tidb_log::Value::Str(panic_message(&panic)),
                )],
            );
            count_failed();
        }
    }

    fn run_round_inner(&mut self, ctx: &tidb_gocontext::Context) {
        let is = self.info_cache.get_latest();
        self.forget_finished_jobs(ctx);
        let now = tidb_ddl_build::storage_class_interval::storage_class_interval_now();
        let (mut tables, mut submitted, mut failed) = (0_i64, 0_i64, 0_i64);
        'schemas: for (db_name, table_infos) in
            is.list_tables_with_special_attribute(|table| table.partition.is_some())
        {
            let Some(db_info) = is.schema_by_name(db_name.original()) else {
                continue;
            };
            for tbl_info in table_infos {
                if ctx.err().is_some() {
                    break 'schemas;
                }
                tables += 1;
                let tbl_info = tbl_info.read().clone_like_go();
                let (is_submitted, error) = self.recalc_table(ctx, &db_info.read(), &tbl_info, now);
                if is_submitted {
                    submitted += 1;
                }
                if let Some(error) = error {
                    if ctx.err().is_none() {
                        failed += 1;
                        warn(
                            "storage class interval recalculation failed",
                            &[
                                field("tableID", tidb_log::Value::I64(tbl_info.id)),
                                field(
                                    "table",
                                    tidb_log::Value::Str(tbl_info.name.original().to_owned()),
                                ),
                                field("error", tidb_log::Value::Str(error)),
                            ],
                        );
                        count_failed();
                    }
                }
            }
        }
        tidb_ddl_logutil::ddl_logger().info(
            "storage class interval recalculation round finished",
            &[
                field("now", tidb_log::Value::Str(now.to_rfc3339())),
                field("tables", tidb_log::Value::I64(tables)),
                field("submitted", tidb_log::Value::I64(submitted)),
                field("failed", tidb_log::Value::I64(failed)),
            ],
        );
    }

    /// Go `recalcTable`: submits a job if partitions of the table newly cross
    /// their `less_than` time, and reports whether it did.
    fn recalc_table(
        &mut self,
        ctx: &tidb_gocontext::Context,
        db_info: &tidb_model::db::DBInfo,
        tbl_info: &TableInfo,
        now: DateTime<Utc>,
    ) -> (bool, Option<String>) {
        let recalc = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if self.pending_jobs.contains_key(&tbl_info.id)
                || tbl_info.mode != tidb_model::TableMode::NORMAL
            {
                return Ok(false);
            }
            let changes = eval_storage_class_interval_changes(tbl_info, now)
                .map_err(|error| error.to_string())?;
            if !changes.has_interval || changes.to_ia.is_empty() {
                return Ok(false);
            }
            let mut table_id = tbl_info.id;
            tidb_failpoint::inject_call(
                &format!("{FAILPOINT_PREFIX}beforeStorageClassIntervalRecalcSubmit"),
                &mut table_id,
            );
            self.submit(ctx, db_info, tbl_info, changes.to_ia.len())?;
            Ok(true)
        }));
        match recalc {
            Ok(Ok(submitted)) => (submitted, None),
            Ok(Err(error)) => (false, Some(error)),
            Err(panic) => {
                warn("storage class interval recalculation panicked", &[]);
                (
                    false,
                    Some(format!(
                        "storage class interval recalculation panicked: {}",
                        panic_message(&panic)
                    )),
                )
            }
        }
    }

    /// Go `submit`: enqueues the job without waiting for it to finish, and
    /// records it as pending. A failed or skipped job is retried by a later
    /// round, which re-evaluates the table.
    fn submit(
        &mut self,
        ctx: &tidb_gocontext::Context,
        db_info: &tidb_model::db::DBInfo,
        tbl_info: &TableInfo,
        to_ia: usize,
    ) -> Result<(), String> {
        // The job carries the EngineAttribute it read, and does nothing unless
        // the table still has it. It has its own type and no Query: an older
        // owner cancels a job type it does not know instead of running it as a
        // user ALTER, and BR incremental restore does not replay it.
        let mut job = tidb_model::Job::default();
        job.version = tidb_model::get_job_ver_in_use();
        job.schema_id = db_info.id;
        job.table_id = tbl_info.id;
        job.schema_name = db_info.name.lowercase().to_owned().into();
        job.table_name = tbl_info.name.lowercase().to_owned().into();
        job.type_ = ActionType::ACTION_RECALCULATE_STORAGE_CLASS_INTERVAL;
        job.binlog_info = Some(GoShared::new(tidb_model::HistoryInfo::default()));
        job.trace_info = Some(GoShared::new(tidb_model::TraceInfo::default()));
        let args = JobArgsValue::ModifyTableEngineAttribute(Some(GoShared::new(
            tidb_model::ModifyTableEngineAttributeArgs {
                engine_attribute: GoField::new(tbl_info.engine_attribute.clone().into()),
            },
        )));
        // The job is not checked against READ ONLY databases: like
        // ActionUpdateTiFlashReplicaStatus, it updates system-managed
        // placement metadata, not user data.
        let (job_id, mut done) = crate::job_submitter::submit_job_without_waiting(
            &self.submitter,
            ctx,
            &self.executor_ctx,
            &self.ddl_job_done_ch_map,
            JobSpec {
                job,
                args,
                id_allocated: false,
            },
        )
        .map_err(|error| error.to_string())?;
        tidb_failpoint::inject_call(
            &format!("{FAILPOINT_PREFIX}afterStorageClassIntervalRecalcSubmit"),
            &mut done,
        );
        self.pending_jobs
            .insert(tbl_info.id, StorageClassIntervalPendingJob { job_id, done });
        tidb_ddl_logutil::ddl_logger().info(
            "storage class interval recalculation submitted",
            &[
                field("jobID", tidb_log::Value::I64(job_id)),
                field("tableID", tidb_log::Value::I64(tbl_info.id)),
                field(
                    "table",
                    tidb_log::Value::Str(format!(
                        "{}.{}",
                        db_info.name.original(),
                        tbl_info.name.original()
                    )),
                ),
                field(
                    "toIA",
                    tidb_log::Value::I64(i64::try_from(to_ia).unwrap_or(i64::MAX)),
                ),
            ],
        );
        Ok(())
    }
}

fn panic_message(panic: &Box<dyn std::any::Any + Send>) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|message| (*message).to_owned())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDateTime;

    fn utc(text: &str) -> DateTime<Utc> {
        NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S")
            .unwrap()
            .and_utc()
    }

    /// Go `buildStorageClassTableInfo`.
    fn table_info(sql: &str) -> TableInfo {
        let tidb_ast::Stmt::Ddl(ddl) = tidb_parser::parse(sql).unwrap() else {
            panic!("{sql} is DDL")
        };
        let tidb_ast::DdlStmt::CreateTable(create) = ddl.as_ref() else {
            panic!("{sql} creates a table")
        };
        tidb_ddl_build::table_info_build::build_table_info_from_ast(
            create,
            "utf8mb4",
            "utf8mb4_bin",
            &tidb_metabuild::Context::new([]),
            false,
        )
        .unwrap_or_else(|error| panic!("{sql}: {error:?}"))
    }

    /// Go `BuildStorageClassForPartitions(tbInfo.Partition.Definitions,
    /// tbInfo, settings)`.
    fn build_for_partitions(info: &TableInfo, storage_class: &str) {
        let defs = tidb_ddl_build::storage_class::build_storage_class_settings_from_json(Some(
            storage_class.as_bytes(),
        ))
        .unwrap();
        let partition = info.partition.as_ref().unwrap().read().clone();
        let columns = info.columns.iter_deref().collect::<Vec<_>>();
        let spec = tidb_table::table_from_meta::partition_spec_for(&columns, &partition).unwrap();
        let definitions = partition.definitions.snapshot();
        let refs = definitions.iter().collect::<Vec<_>>();
        let classes = tidb_ddl_build::storage_class::build_storage_class_for_partitions(
            &defs,
            StorageClassPartitionKey {
                kind: &spec.kind,
                expr: &partition.expr,
            },
            &refs,
            &tidb_metabuild::Context::new([]),
        )
        .unwrap();
        let live = info.partition.as_ref().unwrap().read();
        for (ordinal, (tier, transitions)) in classes.into_iter().enumerate() {
            live.definitions.update(ordinal, |definition| {
                definition.storage_class_tier = tier;
                definition.storage_class_transitions = transitions.into();
            });
        }
    }

    fn partition_tiers(info: &TableInfo) -> Vec<String> {
        info.partition
            .as_ref()
            .unwrap()
            .read()
            .definitions
            .snapshot()
            .into_iter()
            .map(|definition| definition.storage_class_tier)
            .collect()
    }

    /// Go `TestEvalStorageClassIntervalChanges`.
    #[test]
    fn eval_storage_class_interval_changes_follows_go() {
        let mut info = table_info(
            r#"create table t (dt date) ENGINE_ATTRIBUTE = '{"storage_class":{"tier":"IA","less_than":"INTERVAL 1 MONTH"}}'
partition by range columns (dt) (partition p1 values less than ('2026-01-01'), partition p2 values less than ('2026-02-01'),
partition p3 values less than ('2026-03-01'))"#,
        );
        build_for_partitions(&info, r#"{"tier":"IA","less_than":"2026-01-01"}"#);

        let changes =
            eval_storage_class_interval_changes(&info, utc("2026-02-15 00:00:00")).unwrap();
        assert!(changes.has_interval);
        assert!(changes.to_ia.is_empty());

        let changes =
            eval_storage_class_interval_changes(&info, utc("2026-03-01 00:00:00")).unwrap();
        assert_eq!(
            apply_storage_class_interval_changes(&info.clone_like_go(), &changes),
            ["p2"]
        );

        // The clock moved backwards: p1 would leave IA, which is not a change to IA.
        let changes =
            eval_storage_class_interval_changes(&info, utc("2025-12-01 00:00:00")).unwrap();
        assert!(changes.to_ia.is_empty());

        // A partition the rules would move out of IA, here a recent one left
        // in IA, neither moves nor blocks the partitions that cross.
        let stale = info.clone_like_go();
        stale
            .partition
            .as_ref()
            .unwrap()
            .read()
            .definitions
            .update(2, |definition| {
                definition.storage_class_tier = STORAGE_CLASS_TIER_IA.to_owned()
            });
        let changes =
            eval_storage_class_interval_changes(&stale, utc("2026-03-01 00:00:00")).unwrap();
        assert_eq!(
            apply_storage_class_interval_changes(&stale, &changes),
            ["p2"]
        );
        assert_eq!(partition_tiers(&stale), ["IA", "IA", "IA"]);

        // A rule that names a partition STANDARD does not move it, even when
        // it sits in IA (Rust-side guard of the STANDARD -> IA condition).
        let named = stale.clone_like_go();
        let mut named = named;
        named.engine_attribute =
            r#"{"storage_class":[{"tier":"STANDARD","names_in":["p3"]},{"tier":"IA","less_than":"INTERVAL 1 MONTH"}]}"#.to_owned();
        let changes =
            eval_storage_class_interval_changes(&named, utc("2026-03-01 00:00:00")).unwrap();
        assert!(changes.to_ia.is_empty(), "{changes:?}");

        info.engine_attribute = r#"{"storage_class":{"tier":"IA","names_in":["p1"]}}"#.to_owned();
        let changes = eval_storage_class_interval_changes(&info, Utc::now()).unwrap();
        assert!(!changes.has_interval);

        // A rule an older version stored with an invalid value that no
        // partition reaches fails neither the evaluation nor the
        // recalculation job; admission of a new rule rejects it.
        let stored = r#"[{"tier":"STANDARD","names_in":["p1","p2","p3"]},{"tier":"IA","less_than":"abc"},{"tier":"IA","less_than":"INTERVAL 1 MONTH"}]"#;
        info.engine_attribute = format!(r#"{{"storage_class":{stored}}}"#);
        let changes = eval_storage_class_interval_changes(&info, Utc::now()).unwrap();
        assert!(changes.has_interval);
        build_for_partitions(&info.clone_like_go(), stored);
        let error =
            tidb_ddl_build::storage_class_interval::check_storage_class_less_than_partition_key(
                &info.engine_attribute,
                &info,
            )
            .unwrap_err();
        assert!(
            error.message.contains("invalid 'less_than' value"),
            "{}",
            error.message
        );
    }
}
