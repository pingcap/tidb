// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/dxf/importinto/conflict_resolution.go`: the conflict-resolution
//! step, which deletes the KVs of the conflicted rows from the cluster.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use tidb_dxf::{StepResource, Subtask};
use tidb_dxf_execute::{FrameworkInfoSlot, StepExecFrameworkInfo, StepExecutor, SubtaskSummary};
use tidb_dxf_importinto_conflictedkv::Deleter;
use tidb_executor_importer::kv_encode::TableKVEncoder;
use tidb_executor_importer::table_import::TableImporter;
use tidb_gocontext::Context;

type StepResult<T> = tidb_dxf_execute::Result<T>;
use tidb_ingestor_engineapi::ConflictInfo;
use tidb_log::{Field, Logger, Value};

use crate::collect_conflicts::handle_conflicted_kvs;
use crate::proto::{self, BaseExternalMeta as _, ConflictResolutionStepMeta, TaskMeta};
use crate::task_executor::{as_std, get_table_importer, step_err, StepImporter};
use crate::{plain, Error};

/// Go `conflictResolutionStepExecutor`.
pub(crate) struct ConflictResolutionStepExecutor {
    pub(crate) info: FrameworkInfoSlot,
    pub(crate) task_id: i64,
    pub(crate) meta: TaskMeta,
    pub(crate) logger: Logger,
    /// The task's runtime, whose store Go keeps as `store`.
    pub(crate) runtime: Option<tidb_dxf_dxfutil::TaskRuntime>,
    pub(crate) table_importer: StepImporter,
    pub(crate) summary: Arc<SubtaskSummary>,
}

impl StepExecFrameworkInfo for ConflictResolutionStepExecutor {
    fn framework_info_slot(&self) -> &FrameworkInfoSlot {
        &self.info
    }
}

/// Go's `execute.Collector` of the conflict steps: the conflicted KVs
/// handled are the processed units.
struct ConflictCollector(Arc<SubtaskSummary>);

impl tidb_dxf_execute::Collector for ConflictCollector {
    fn accepted(&self, _: i64) {}
    fn processed(&self, processed_conflict_kvs: i64, _: i64) {
        self.0.processed.fetch_add(processed_conflict_kvs, Ordering::SeqCst);
    }
}

/// The progress collector of a conflict step.
pub(crate) fn conflict_collector(summary: &Arc<SubtaskSummary>) -> Arc<dyn tidb_dxf_execute::Collector> {
    Arc::new(ConflictCollector(Arc::clone(summary)))
}

/// The store the conflict steps read and delete through.
pub(crate) fn kv_store(
    runtime: Option<&tidb_dxf_dxfutil::TaskRuntime>,
) -> Result<Arc<dyn tidb_kv::kv_storage::Storage>, Error> {
    crate::task_import_store(runtime)?.kv_storage().ok_or_else(|| plain("the store of this instance has no TiKV"))
}

impl ConflictResolutionStepExecutor {
    /// Go `RunSubtask`.
    fn run(&self, ctx: &Context, subtask: &mut Subtask) -> Result<(), Error> {
        let recorded = crate::planner::new_obj_store_with_recording(
            ctx,
            &self.meta.plan,
            &self.summary,
            self.get_meter_recorder(),
        )?;
        let logger = self.logger.with_fields(&[Field::new("subtask-id", Value::I64(subtask.base.id))]);
        let task = tidb_lightning_log::begin_logutil_task(logger, "run subtask");
        let result = self.resolve_conflicts(ctx, subtask, &recorded.store);
        task.end(tidb_log::Level::Error, as_std(&result), &[]);
        result
    }

    /// Resolves the KV groups one by one; since the collection is a separate
    /// step, they could run in parallel later.
    fn resolve_conflicts(
        &self,
        ctx: &Context,
        subtask: &Subtask,
        obj_store: &Arc<dyn tidb_objstore::storeapi::Storage>,
    ) -> Result<(), Error> {
        let ti = self.table_importer.get()?;
        let mut step_meta: ConflictResolutionStepMeta = proto::unmarshal(&subtask.meta)?;
        step_meta.read_json_from_external_storage(ctx, obj_store.as_ref())?;
        let concurrency = self.get_resource().cpu.capacity().max(1) as usize;
        for (kv_group, ci) in step_meta.infos.infos() {
            let mut result = self.resolve_conflicts_of_kv_group(ctx, &ti, obj_store, concurrency, kv_group, ci);
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/dxf/importinto/afterResolveOneKVGroup", &mut result);
            result?;
        }
        Ok(())
    }

    /// Go `resolveConflictsOfKVGroup`.
    fn resolve_conflicts_of_kv_group(
        &self,
        ctx: &Context,
        ti: &TableImporter,
        obj_store: &Arc<dyn tidb_objstore::storeapi::Storage>,
        mut concurrency: usize,
        kv_group: &str,
        ci: &ConflictInfo,
    ) -> Result<(), Error> {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/dxf/importinto/forceHandleConflictsBySingleThread").is_some() {
            concurrency = 1;
        }
        let task = tidb_lightning_log::begin_logutil_task(
            self.logger.with_fields(&[
                Field::new("kvGroup", Value::Str(kv_group.to_owned())),
                Field::new("duplicates", Value::U64(ci.count)),
                Field::new("fileCount", Value::I64(ci.files.len() as i64)),
                Field::new("concurrency", Value::I64(concurrency as i64)),
            ]),
            "resolve conflicts of kv group",
        );
        let result = (|| {
            let store = kv_store(self.runtime.as_ref())?;
            let progress = conflict_collector(&self.summary);
            handle_conflicted_kvs(ctx, ti, obj_store, concurrency, kv_group, ci, |ctx, rx, encoder| {
                Deleter::new(
                    ti.controller.table.clone(),
                    self.logger.clone(),
                    Arc::clone(&store),
                    ti.get_key_space(),
                    kv_group,
                    encoder,
                    Some(Arc::clone(&progress)),
                    Some(self.get_meter_recorder() as Arc<dyn tidb_dxf_importinto_conflictedkv::TrafficRecorder>),
                )
                .run(ctx, rx)
            })
        })();
        task.end(tidb_log::Level::Error, as_std(&result), &[]);
        result
    }
}

/// Go `createEncoders`: every encoder is made before any runs, as Go must
/// to keep the generated column expressions from racing.
pub(crate) fn create_encoders(concurrency: usize, ti: &TableImporter) -> Result<Vec<TableKVEncoder>, Error> {
    (0..concurrency).map(|_| ti.get_kv_encoder_for_dup_resolve().map_err(plain)).collect()
}

impl StepExecutor for ConflictResolutionStepExecutor {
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
