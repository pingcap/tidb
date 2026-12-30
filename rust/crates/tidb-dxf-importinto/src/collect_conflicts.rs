// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/dxf/importinto/collect_conflicts.go`: the collect-conflicts
//! step, which counts, checksums and records the conflicted rows of each
//! KV group.

use std::sync::atomic::{AtomicI64, Ordering};

use std::sync::Arc;
use tidb_goruntime::sync::{Mutex, RwLock};

use tidb_dxf::{StepResource, Subtask};
use tidb_dxf_execute::{FrameworkInfoSlot, StepExecFrameworkInfo, StepExecutor, SubtaskSummary};
use tidb_dxf_importinto_conflictedkv::{
    BoundedKeySet, CollectResult, Collector, PairReceiver, BUFFERED_HANDLE_LIMIT,
};
use tidb_driver_error::panic_recovery::ErrorGroupWithRecover;
use tidb_executor_importer::chunk_process::ChunkError;
use tidb_executor_importer::kv_encode::TableKVEncoder;
use tidb_executor_importer::table_import::TableImporter;
use tidb_gocontext::GoContext as _;
use tidb_gocontext::Context;

type StepResult<T> = tidb_dxf_execute::Result<T>;
use tidb_ingestor_engineapi::ConflictInfo;
use tidb_ingestor_simplesst::KVPair;
use tidb_log::{Field, Logger, Value};

use crate::conflict_resolution::{conflict_collector, create_encoders, kv_store};
use crate::proto::{self, BaseExternalMeta as _, CollectConflictsStepMeta, Checksum, TaskMeta};
use crate::task_executor::{as_std, get_table_importer, step_err, StepImporter};
use crate::{plain, Error};

/// Go `collectConflictsStepExecutor`.
pub(crate) struct CollectConflictsStepExecutor {
    pub(crate) info: FrameworkInfoSlot,
    pub(crate) task_id: i64,
    pub(crate) meta: TaskMeta,
    pub(crate) logger: Logger,
    /// The task's runtime, whose store Go keeps as `store`.
    pub(crate) runtime: Option<tidb_dxf_dxfutil::TaskRuntime>,
    pub(crate) table_importer: StepImporter,
    pub(crate) summary: Arc<SubtaskSummary>,
}

impl StepExecFrameworkInfo for CollectConflictsStepExecutor {
    fn framework_info_slot(&self) -> &FrameworkInfoSlot {
        &self.info
    }
}

/// Go's per-subtask fields.
struct SubtaskState {
    subtask_id: i64,
    size_of_row_keys_from_index: Arc<AtomicI64>,
    size_limit_of_row_keys_from_index: i64,
    size_of_conflict_row_files: Arc<AtomicI64>,
    result: CollectResult,
    /// One conflicted row can have conflicted KVs in several unique
    /// indexes, so its checksum is taken once: the rows handled in earlier
    /// index KV groups. The groups are handled one by one for this.
    shared_row_key_set: Arc<RwLock<BoundedKeySet>>,
}

impl CollectConflictsStepExecutor {
    /// Go `RunSubtask`.
    fn run(&self, ctx: &Context, subtask: &mut Subtask) -> Result<(), Error> {
        let logger = self.logger.with_fields(&[Field::new("subtask-id", Value::I64(subtask.base.id))]);
        let task = tidb_lightning_log::begin_logutil_task(logger, "run subtask");
        let result = self.collect_conflicts(ctx, subtask);
        task.end(tidb_log::Level::Error, as_std(&result), &[]);
        result
    }

    /// Collects the conflicts of each KV group, one by one.
    fn collect_conflicts(&self, ctx: &Context, subtask: &mut Subtask) -> Result<(), Error> {
        let ti = self.table_importer.get()?;
        let recorded = crate::planner::new_obj_store_with_recording(
            ctx,
            &self.meta.plan,
            &self.summary,
            self.get_meter_recorder(),
        )?;
        let mut st_meta: CollectConflictsStepMeta = proto::unmarshal(&subtask.meta)?;
        st_meta.read_json_from_external_storage(ctx, recorded.store.as_ref())?;
        let res = self.get_resource();
        let mut state = reset_for_new_subtask(&self.logger, subtask.base.id, &res, ti.get_key_space());
        let concurrency = res.cpu.capacity().max(1) as usize;
        for (kv_group, ci) in st_meta.infos.infos() {
            let mut result =
                self.collect_conflicts_of_kv_group(ctx, &ti, &recorded.store, concurrency, kv_group, ci, &mut state);
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/dxf/importinto/afterCollectOneKVGroup", &mut result);
            result?;
        }
        self.on_finished(subtask, st_meta, &state);
        Ok(())
    }

    /// Go `collectConflictsOfKVGroup`.
    #[allow(clippy::too_many_arguments)]
    fn collect_conflicts_of_kv_group(
        &self,
        ctx: &Context,
        ti: &TableImporter,
        obj_store: &Arc<dyn tidb_objstore::storeapi::Storage>,
        mut concurrency: usize,
        kv_group: &str,
        ci: &ConflictInfo,
        state: &mut SubtaskState,
    ) -> Result<(), Error> {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/dxf/importinto/forceHandleConflictsBySingleThread").is_some() {
            concurrency = 1;
        }
        let task = tidb_lightning_log::begin_logutil_task(
            self.logger.with_fields(&[
                Field::new("kvGroup", Value::Str(kv_group.to_owned())),
                Field::new("duplicates", Value::U64(ci.count)),
                Field::new("file-count", Value::I64(ci.files.len() as i64)),
                Field::new("concurrency", Value::I64(concurrency as i64)),
            ]),
            "collect conflicts of kv group",
        );
        let result = (|| {
            let store = kv_store(self.runtime.as_ref())?;
            let progress = conflict_collector(&self.summary);
            let new_local_set = || {
                BoundedKeySet::new(
                    self.logger.clone(),
                    Arc::clone(&state.size_of_row_keys_from_index),
                    state.size_limit_of_row_keys_from_index,
                )
            };
            let merged = Mutex::new((new_local_set(), &mut state.result));
            handle_conflicted_kvs(ctx, ti, obj_store, concurrency, kv_group, ci, |ctx, rx, encoder| {
                let mut collector = Collector::new(
                    ti.controller.table.clone(),
                    self.logger.clone(),
                    Arc::clone(obj_store),
                    &store,
                    ti.get_key_space(),
                    tidb_dxf_importinto_conflictpath::new_file_name_prefix(self.task_id, state.subtask_id),
                    kv_group,
                    encoder,
                    Arc::clone(&state.shared_row_key_set),
                    new_local_set(),
                    Arc::clone(&state.size_of_conflict_row_files),
                    Some(Arc::clone(&progress)),
                    Some(self.get_meter_recorder() as Arc<dyn tidb_dxf_importinto_conflictedkv::TrafficRecorder>),
                );
                let run = collector.run(ctx, rx);
                let result = run.and(collector.close(ctx));
                let mut merged = merged.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(local_set) = collector.take_local_set() {
                    merged.0.merge(local_set);
                }
                merged.1.merge(collector.get_collect_result());
                result
            })?;
            let (merged_local_set, _) = merged.into_inner().unwrap_or_else(std::sync::PoisonError::into_inner);
            state.shared_row_key_set.write().unwrap_or_else(std::sync::PoisonError::into_inner).merge(merged_local_set);
            Ok(())
        })();
        task.end(tidb_log::Level::Error, as_std(&result), &[]);
        result
    }

    /// Go `onFinished`: the result goes into the subtask meta.
    fn on_finished(&self, subtask: &mut Subtask, mut meta: CollectConflictsStepMeta, state: &SubtaskState) {
        let r = &state.result;
        let bound_exceeded =
            state.shared_row_key_set.read().unwrap_or_else(std::sync::PoisonError::into_inner).bound_exceeded();
        self.logger.info(
            "collected conflict row info",
            &[
                Field::new("count", Value::I64(r.row_count)),
                Field::new("checksum", Value::Str(r.checksum.to_string())),
                Field::new("targetFiles", Value::Array(r.filenames.iter().cloned().map(Value::Str).collect())),
                Field::new("fileSize", Value::Str(tidb_config_configtypes::bytes_size(r.total_file_size as f64))),
                Field::new("rowKeySetLimitExceeded", Value::Bool(bound_exceeded)),
            ],
        );
        meta.checksum = Some(Checksum::from_kv_checksum(&r.checksum));
        meta.conflicted_row_count = r.row_count;
        meta.conflicted_row_filenames = Some(r.filenames.clone());
        meta.conflicted_row_recording_capped = r.row_recording_capped;
        meta.too_many_conflicts_from_index = bound_exceeded;
        subtask.meta = meta.marshal();
    }
}

/// Go `resetForNewSubtask`. Only one subtask runs today; there may be more
/// later, each with its own state. Half the subtask memory is for the row
/// keys of index conflicts.
fn reset_for_new_subtask(logger: &Logger, subtask_id: i64, res: &StepResource, keyspace: &[u8]) -> SubtaskState {
    let size_of_row_keys_from_index = Arc::new(AtomicI64::new(0));
    let size_limit = res.mem.capacity() / 2;
    SubtaskState {
        subtask_id,
        shared_row_key_set: Arc::new(RwLock::new(BoundedKeySet::new(
            logger.clone(),
            Arc::clone(&size_of_row_keys_from_index),
            size_limit,
        ))),
        size_of_row_keys_from_index,
        size_limit_of_row_keys_from_index: size_limit,
        size_of_conflict_row_files: Arc::new(AtomicI64::new(0)),
        result: CollectResult::new(keyspace),
    }
}

/// Go `getKVGroupIndexInfo`: the index of an index KV group, `None` for the
/// data KV group.
pub(crate) fn get_kv_group_index_info(ti: &TableImporter, kv_group: &str) -> Result<Option<tidb_model::IndexInfo>, Error> {
    if kv_group == tidb_ingestor_globalsort::DATA_KV_GROUP {
        return Ok(None);
    }
    let index_id = tidb_ingestor_globalsort::kv_group_2_index_id(kv_group).map_err(crate::planner::global_sort_error)?;
    let meta = ti.controller.table.meta();
    let meta = meta.read();
    match meta.find_index_by_id(index_id) {
        Some(index) => Ok(Some(index.read().clone())),
        // should not happen
        None => Err(plain(format!(
            "index {index_id} from KV group {kv_group:?} not found in table {}",
            meta.name.original()
        ))),
    }
}

/// The input of [`dispatch_mv_index_kv_pairs`] and the handlers' senders.
pub(crate) type Dispatch = (PairReceiver, Vec<tidb_goruntime::chan::Sender<KVPair>>);

/// Go `createConflictHandlerChannels`: every handler reads `pair_rx`,
/// except for an MV index with more than one handler. A row can have
/// several unique KVs of an MV index, so each row's KVs go to one handler,
/// each with a buffer of one batch so a busy handler does not hold up the
/// others.
pub(crate) fn create_conflict_handler_channels(
    pair_rx: PairReceiver,
    concurrency: usize,
    target_idx: Option<&tidb_model::IndexInfo>,
) -> (Vec<PairReceiver>, Option<Dispatch>) {
    let need_dispatch = concurrency > 1 && target_idx.is_some_and(|i| i.mv_index);
    if !need_dispatch {
        return ((0..concurrency).map(|_| pair_rx.clone()).collect(), None);
    }
    let (senders, receivers): (Vec<_>, Vec<_>) = (0..concurrency)
        .map(|_| {
            tidb_goruntime::chan::bounded(BUFFERED_HANDLE_LIMIT.load(Ordering::Relaxed))
        })
        .unzip();
    (receivers, Some((pair_rx, senders)))
}

/// Go `dispatchMVIndexKVPairs`: each index KV to the handler of its row's
/// handle, by `crc32(handle) % handlers`. The keys are the store's encoded
/// ones, of `keyspace`.
pub(crate) fn dispatch_mv_index_kv_pairs(
    ctx: &Context,
    keyspace: &[u8],
    pair_rx: &PairReceiver,
    handler_txs: Vec<tidb_goruntime::chan::Sender<KVPair>>,
    index_columns: usize,
) -> Result<(), Error> {
    let canceled = || Err(Arc::new(ctx.err().expect("the context is done")) as Error);
    loop {
        let pair = tidb_goruntime::select! {
            recv(ctx.done()) -> _ => return canceled(),
            recv(pair_rx) -> pair => match pair {
                Ok(pair) => pair,
                Err(_) => return Ok(()),
            },
        };
        let key = tidb_dxf_importinto_conflictedkv::decode_key(keyspace, &pair.key)?;
        let handle = tidb_tablecodec::decode_index_handle(key, &pair.value, index_columns)
            .map_err(|e| plain(e.to_string()))?
            .ok_or_else(|| plain("no handle in index key or value"))?;
        // Keep all index KVs for one row in the same handler.
        let idx = crc32fast::hash(&handle.encoded()) as usize % handler_txs.len();
        tidb_goruntime::select! {
            recv(ctx.done()) -> _ => return canceled(),
            send(handler_txs[idx], pair) -> sent => sent.map_err(|_| plain("conflict handler exited"))?,
        }
    }
}

/// The goroutines of a conflict step for one KV group: the reader of its
/// conflict files, one `handle` for each of `concurrency` encoders, and the
/// dispatcher of an MV index's KVs. The first failure stops the others.
pub(crate) fn handle_conflicted_kvs(
    ctx: &Context,
    ti: &TableImporter,
    obj_store: &Arc<dyn tidb_objstore::storeapi::Storage>,
    concurrency: usize,
    kv_group: &str,
    ci: &ConflictInfo,
    handle: impl Fn(&Context, &PairReceiver, TableKVEncoder) -> Result<(), Error> + Sync,
) -> Result<(), Error> {
    let target_idx = get_kv_group_index_info(ti, kv_group)?;
    let encoders = create_encoders(concurrency, ti)?;
    let (group, ctx) = ErrorGroupWithRecover::with_ctx(ctx, |error| ChunkError::from(error).0);
    let (pair_tx, pair_rx) = tidb_goruntime::chan::bounded::<KVPair>(0);
    let (handler_rxs, dispatch) = create_conflict_handler_channels(pair_rx, concurrency, target_idx.as_ref());
    let (group_ref, ctx, handle) = (&group, &ctx, &handle);
    tidb_goruntime::thread::scope(|scope| {
        scope.spawn(move || {
            group_ref.run(move || {
                tidb_ingestor_globalsort::read_kv_files_async(ctx, obj_store.as_ref(), &ci.files, pair_tx)
                    .map_err(crate::planner::global_sort_error)
            });
        });
        for (rx, encoder) in handler_rxs.into_iter().zip(encoders) {
            scope.spawn(move || group_ref.run(move || handle(ctx, &rx, encoder)));
        }
        if let Some((pair_rx, handler_txs)) = dispatch {
            let index_columns = target_idx.as_ref().map_or(0, |i| i.columns.len());
            scope.spawn(move || {
                group_ref.run(move || dispatch_mv_index_kv_pairs(ctx, ti.get_key_space(), &pair_rx, handler_txs, index_columns));
            });
        }
    });
    group.wait()
}

impl StepExecutor for CollectConflictsStepExecutor {
    /// Go `Init`.
    fn init(&self, ctx: &Context) -> StepResult<()> {
        let ti = get_table_importer(ctx, self.task_id, &self.meta, self.runtime.as_ref(), &self.logger).map_err(step_err)?;
        self.table_importer.set(ti);
        Ok(())
    }

    fn run_subtask(&self, ctx: &Context, subtask: &mut Subtask) -> StepResult<()> {
        self.run(ctx, subtask).map_err(step_err)
    }

    fn realtime_summary(&self) -> Option<Arc<SubtaskSummary>> {
        Some(self.summary.clone())
    }

    fn reset_summary(&self) {
        self.summary.reset();
    }

    /// Go `Cleanup`.
    fn cleanup(&self, _: &Context) -> StepResult<()> {
        self.table_importer.cleanup(&self.logger);
        Ok(())
    }

    fn task_meta_modified(&self, _: &Context, _: &[u8]) -> StepResult<()> {
        Ok(())
    }

    fn resource_modified(&self, _: &Context, _: &StepResource) -> StepResult<()> {
        Ok(())
    }
}

#[cfg(test)]
#[path = "collect_conflicts_tests.rs"]
mod tests;
