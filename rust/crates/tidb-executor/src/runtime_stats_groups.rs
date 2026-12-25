// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The executor stats Go hands `RuntimeStatsColl.RegisterStats` from an
//! executor's `Close`, as groups of the plan's `RootRuntimeStats`.

use tidb_execdetails::RuntimeStats;
use tidb_executor_internal_exec::Executor;

/// Go `executor.runtimeStatsWithSnapshot`: a point reader's snapshot RPCs.
pub(crate) struct RuntimeStatsWithSnapshot {
    /// Go's embedded `*SnapshotRuntimeStats`: the reader's own collector,
    /// shared rather than copied; `merge` into an empty one and
    /// `clone_box` copy it, as Go's `Clone` does.
    snapshot: Option<std::sync::Arc<tikv_client::SnapshotRuntimeStats>>,
}

impl RuntimeStatsWithSnapshot {
    pub(crate) fn new(snapshot: std::sync::Arc<tikv_client::SnapshotRuntimeStats>) -> Self {
        Self { snapshot: Some(snapshot) }
    }
}

impl RuntimeStats for RuntimeStatsWithSnapshot {
    fn string(&self) -> String {
        self.snapshot.as_ref().map(ToString::to_string).unwrap_or_default()
    }

    fn merge(&mut self, other: &dyn RuntimeStats) {
        let Some(other) = other.as_any().downcast_ref::<Self>() else {
            return;
        };
        let Some(theirs) = &other.snapshot else {
            return;
        };
        match &self.snapshot {
            // One shared collector registered twice holds the counts once.
            Some(mine) if std::sync::Arc::ptr_eq(mine, theirs) => {}
            Some(mine) => mine.merge(theirs),
            None => self.snapshot = Some(std::sync::Arc::new((**theirs).clone())),
        }
    }

    fn clone_box(&self) -> Box<dyn RuntimeStats> {
        Box::new(Self {
            snapshot: self.snapshot.as_ref().map(|snapshot| std::sync::Arc::new((**snapshot).clone())),
        })
    }

    fn tp(&self) -> i32 {
        tidb_execdetails::TP_RUNTIME_STATS_WITH_SNAPSHOT
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    /// Go's promoted `SnapshotRuntimeStats.GetPointResponseStats`, which
    /// handles a nil embedded snapshot.
    fn point_response_stats(&self) -> Option<tikv_client::PointResponseStats> {
        Some(self.snapshot.as_ref().map_or_else(tikv_client::PointResponseStats::default, |snapshot| {
            snapshot.point_response_stats()
        }))
    }
}

/// Go `join.joinRuntimeStats` as an apply's `Close` registers it: its
/// concurrency and whether its inner-result cache was used.
pub(crate) struct ApplyJoinRuntimeStats {
    pub(crate) snapshot: crate::apply::native::ApplyRuntimeSnapshot,
}

impl RuntimeStats for ApplyJoinRuntimeStats {
    /// Go `joinRuntimeStats.String`: `RuntimeStatsWithConcurrencyInfo`'s
    /// text (`ParallelNestedLoopApplyExec`'s `Concurrency:N`,
    /// `NestedLoopApplyExec`'s `concurrency:0`, which prints OFF), then the
    /// cache.
    fn string(&self) -> String {
        let snapshot = &self.snapshot;
        let concurrency = tidb_execdetails::RuntimeStatsWithConcurrencyInfo::default();
        let name = if snapshot.concurrency > 1 { "Concurrency" } else { "concurrency" };
        let num = if snapshot.concurrency > 1 { snapshot.concurrency } else { 0 };
        concurrency.set_concurrency_info(vec![tidb_execdetails::ConcurrencyInfo::new(
            name,
            i64::try_from(num).unwrap_or(i64::MAX),
        )]);
        let mut text = concurrency.string();
        if snapshot.enabled {
            let ratio = if snapshot.accesses == 0 {
                0.0
            } else {
                snapshot.hits as f64 / snapshot.accesses as f64
            };
            text.push_str(&format!(", cache:ON, cacheHitRatio:{:.3}%", ratio * 100.0));
        } else {
            text.push_str(", cache:OFF");
        }
        text
    }

    /// Go's embedded `RuntimeStatsWithConcurrencyInfo.Merge`, a no-op.
    fn merge(&mut self, _other: &dyn RuntimeStats) {}

    fn clone_box(&self) -> Box<dyn RuntimeStats> {
        Box::new(Self {
            snapshot: self.snapshot,
        })
    }

    fn tp(&self) -> i32 {
        tidb_execdetails::TP_JOIN_RUNTIME_STATS
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// An executor whose `Close` registers a stats group on its plan in the
/// statement's `RuntimeStatsColl`, as Go's `PointGetExecutor.Close` /
/// `BatchPointGetExec.Close` do with their snapshot stats.
pub(crate) struct RegisterStatsOnClose<F> {
    child: Box<dyn Executor>,
    plan_id: i64,
    /// The collection and the stats to build at close; held unboxed, so
    /// wrapping an executor allocates only the wrapper.
    register: Option<(std::sync::Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>, F)>,
}

/// The stats group an executor registers at `Close`, built then.
pub(crate) trait StatsOnClose: Send + 'static {
    fn into_stats(self) -> Box<dyn RuntimeStats>;

    /// Go `PointGetExecutor.Recreated`: the registration of a kept
    /// executor's next execution, taken from the builder's parts; `None`
    /// when this registration is not one a kept executor makes.
    fn recreated(_parts: &mut dyn std::any::Any) -> Option<(std::sync::Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>, Self)>
    where
        Self: Sized,
    {
        None
    }
}

impl<F: FnOnce() -> Box<dyn RuntimeStats> + Send + 'static> StatsOnClose for F {
    fn into_stats(self) -> Box<dyn RuntimeStats> {
        self()
    }
}

/// Go `PointGetExecutor.Close`'s `RegisterStats(e.ID(), e.stats)` of the
/// reader's `runtimeStatsWithSnapshot`, after merging its read-pool task
/// details into the statement's.
pub(crate) struct PointSnapshotRegistration {
    pub(crate) source: std::sync::Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>,
    pub(crate) dist_sql_stats: Option<std::sync::Arc<tidb_distsql::select_result_stats::DistSqlStats>>,
    pub(crate) stats: std::sync::Arc<tikv_client::SnapshotRuntimeStats>,
}

/// [`PointSnapshotRegistration`] once its collection is held beside it.
pub(crate) struct PointSnapshotStatsOnClose {
    dist_sql_stats: Option<std::sync::Arc<tidb_distsql::select_result_stats::DistSqlStats>>,
    stats: std::sync::Arc<tikv_client::SnapshotRuntimeStats>,
}

impl StatsOnClose for PointSnapshotStatsOnClose {
    fn into_stats(self) -> Box<dyn RuntimeStats> {
        if let Some(dist_sql_stats) = &self.dist_sql_stats {
            dist_sql_stats.merge_read_pool_task_details(self.stats.read_pool_task_details().as_ref());
        }
        Box::new(RuntimeStatsWithSnapshot::new(self.stats))
    }

    fn recreated(parts: &mut dyn std::any::Any) -> Option<(std::sync::Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>, Self)> {
        let parts = parts.downcast_mut::<crate::point_get::PointGetRecreate>()?;
        let PointSnapshotRegistration { source, dist_sql_stats, stats } = parts.registration.take()?;
        Some((source, Self { dist_sql_stats, stats }))
    }
}

impl RegisterStatsOnClose<()> {
    /// `child`, registering `stats` under `plan_id` when it closes, or
    /// `child` itself when the statement collects no runtime stats.
    pub(crate) fn wrap(
        child: Box<dyn Executor>,
        ctx: &crate::StmtContext,
        plan_id: i64,
        stats: impl FnOnce() -> Box<dyn RuntimeStats> + Send + 'static,
    ) -> Box<dyn Executor> {
        let Some(source) = ctx.executor_runtime_stats_source().cloned() else {
            return child;
        };
        Box::new(RegisterStatsOnClose { child, plan_id, register: Some((source, stats)) })
    }

    /// A point reader registering its snapshot stats at `Close`.
    pub(crate) fn wrap_point_snapshot(child: Box<dyn Executor>, plan_id: i64, registration: PointSnapshotRegistration) -> Box<dyn Executor> {
        let PointSnapshotRegistration { source, dist_sql_stats, stats } = registration;
        Box::new(RegisterStatsOnClose { child, plan_id, register: Some((source, PointSnapshotStatsOnClose { dist_sql_stats, stats })) })
    }
}

impl<F: StatsOnClose> Executor for RegisterStatsOnClose<F> {
    /// Not an executor of Go's: every optional hook answers as the executor
    /// it wraps does (Go's `Detach` included).
    fn transparent_child(&mut self) -> Option<&mut dyn Executor> {
        Some(self.child.as_mut())
    }

    fn transparent_child_ref(&self) -> Option<&dyn Executor> {
        Some(self.child.as_ref())
    }

    fn open(&mut self) -> Result<(), crate::ExecError> {
        self.child.open()
    }

    fn next(&mut self, req: &mut tidb_chunk::chunk::Chunk) -> Result<(), crate::ExecError> {
        self.child.next(req)
    }

    /// Go's deferred `RegisterStats`: after the executor's own `Close`.
    fn close(&mut self) -> Result<(), crate::ExecError> {
        let result = self.child.close();
        if let Some((source, stats)) = self.register.take() {
            source.register_stats(self.plan_id, stats.into_stats());
        }
        result
    }

    /// Go `Recreated`'s `Init`: the reader's new snapshot stats, registered
    /// at its next `Close`.
    fn recreated(&mut self, recreate: &mut tidb_executor_internal_exec::Recreate<'_>) -> bool {
        let Some(register) = F::recreated(recreate.builder) else {
            return false;
        };
        self.register = Some(register);
        self.child.recreated(recreate)
    }

    fn kept_for_reuse(&mut self) -> bool {
        self.register = None;
        self.child.kept_for_reuse()
    }

    fn schema(&self) -> &tidb_expr::schema::Schema {
        self.child.schema()
    }

    fn ret_field_types(&self) -> &[tidb_datatype::FieldType] {
        self.child.ret_field_types()
    }

    fn init_cap(&self) -> usize {
        self.child.init_cap()
    }

    fn max_chunk_size(&self) -> usize {
        self.child.max_chunk_size()
    }

    fn new_chunk(&self) -> tidb_chunk::chunk::Chunk {
        self.child.new_chunk()
    }

    fn new_first_chunk(&self) -> tidb_chunk::chunk::Chunk {
        self.child.new_first_chunk()
    }

}
