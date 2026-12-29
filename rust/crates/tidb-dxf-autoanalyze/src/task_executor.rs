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

//! Go `task_executor.go`.

use std::error::Error as StdError;
use std::sync::Arc;
use std::time::Instant;

use tidb_domain_core::domain::Domain;
use tidb_domain_core::sys_session::DomainSysSession;
use tidb_dxf::{StepResource, Subtask, Task, TaskBase};
use tidb_dxf_execute::{FrameworkInfoSlot, StepExecFrameworkInfo, StepExecutor, SubtaskSummary};
use tidb_dxf_storage::SessionContext;
use tidb_dxf_taskexecutor::{BaseStepExecutor, BaseTaskExecutor, Error, Extension, Param, TaskExecutor, TaskTable};
use tidb_gocontext::Context;
use tidb_log::{Field, Value};
use tidb_sqlexec::SqlExecError;
use tidb_stats_handle_autoanalyze_exec::AutoAnalyzeSessionContext;

use crate::proto::TaskMeta;

/// What Go takes from a `sessionctx.Context`, supplied by the session tier,
/// which knows the type of the DXF sessions.
#[derive(Clone, Copy)]
pub struct Sessions {
    /// Go `domain.GetDomain`: the domain of a session of the task table.
    pub get_domain: fn(&dyn SessionContext) -> Option<Arc<Domain>>,
    /// A DXF session as the statistics handle uses it.
    pub stats_session: fn(Arc<dyn SessionContext>) -> Option<Arc<dyn DomainSysSession>>,
}

/// Go `sqlsvrapi.Runtime`: the runtime of the keyspace of a task.
type TaskRuntime = Arc<dyn tidb_domain_sqlsvrapi::Runtime<dyn SessionContext>>;

/// Go `taskExecutor`.
pub(crate) struct TaskExecutorImpl {
    base: BaseTaskExecutor,
    runtime: Option<TaskRuntime>,
    sessions: Sessions,
}

/// Go `newTaskExecutor`.
pub(crate) fn new_task_executor(ctx: &Context, task: Task, param: Param, sessions: Sessions) -> Arc<TaskExecutorImpl> {
    let runtime = param.task_runtime.clone();
    Arc::<TaskExecutorImpl>::new_cyclic(|this| {
        let e = TaskExecutorImpl { base: BaseTaskExecutor::new(ctx, task, param), runtime, sessions };
        e.base.set_extension(this.clone());
        e
    })
}

impl Extension for TaskExecutorImpl {
    /// Re-running ANALYZE only refreshes the statistics again.
    fn is_idempotent(&self, _: &Subtask) -> bool {
        true
    }
    fn get_step_executor(&self, task: &Task) -> Result<Arc<dyn StepExecutor>, Error> {
        Ok(Arc::new(StepExecutorImpl {
            base: BaseStepExecutor::default(),
            keyspace: task.base.keyspace.clone(),
            task_table: Arc::clone(self.base.get_task_table()),
            runtime: self.runtime.clone(),
            sessions: self.sessions,
        }))
    }
    /// The priority queue of the stats owner analyzes the table again later
    /// if the statement fails.
    fn is_retryable_error(&self, _: &(dyn StdError + 'static)) -> bool {
        false
    }
}

/// Go's embedded `*taskexecutor.BaseTaskExecutor`.
impl TaskExecutor for TaskExecutorImpl {
    fn init(&self, ctx: &Context) -> Result<(), Error> {
        TaskExecutor::init(&self.base, ctx)
    }
    fn run(&self) {
        self.base.run();
    }
    fn get_task_base(&self) -> TaskBase {
        self.base.get_task_base()
    }
    fn cancel_running_subtask(&self) {
        TaskExecutor::cancel_running_subtask(&self.base);
    }
    fn cancel(&self) {
        TaskExecutor::cancel(&self.base);
    }
    fn drain(&self) {
        TaskExecutor::drain(&self.base);
    }
    fn close(&self) {
        TaskExecutor::close(&self.base);
    }
    fn is_retryable_error(&self, err: &(dyn StdError + 'static)) -> bool {
        Extension::is_retryable_error(self, err)
    }
}

/// Go `stepExecutor`.
struct StepExecutorImpl {
    base: BaseStepExecutor,
    keyspace: String,
    task_table: Arc<dyn TaskTable>,
    runtime: Option<TaskRuntime>,
    sessions: Sessions,
}

impl StepExecFrameworkInfo for StepExecutorImpl {
    fn framework_info_slot(&self) -> &FrameworkInfoSlot {
        self.base.framework_info_slot()
    }
}

impl StepExecutor for StepExecutorImpl {
    fn init(&self, ctx: &Context) -> tidb_dxf_execute::Result<()> {
        self.base.init(ctx)
    }
    /// Runs the analyze statement in the task keyspace.
    fn run_subtask(&self, ctx: &Context, subtask: &mut Subtask) -> tidb_dxf_execute::Result<()> {
        let meta: TaskMeta = serde_json::from_slice(&subtask.meta)?;
        // The step executor has no domain. Take the domain of this node from a session of the task
        // table.
        let mut local_dom = None;
        self.task_table.with_new_session(&mut |se| {
            local_dom = (self.sessions.get_domain)(se);
            Ok(())
        })?;
        let local_dom = local_dom.ok_or("the current node has no domain")?;

        let start = Instant::now();
        // On next-gen, a DXF service node belongs to the SYSTEM keyspace, so a task of a user
        // keyspace needs a cross keyspace session. On classic, the keyspaces are always the same.
        let cross_keyspace = local_dom.store_keyspace() != self.keyspace;
        let result = if cross_keyspace {
            let runtime = self.runtime.as_ref().ok_or("the task has no runtime")?;
            crate::cross_keyspace::run_cross_keyspace(ctx, &**runtime, self.sessions, &local_dom, &meta)
        } else {
            run_in_local_keyspace(ctx, &local_dom, &meta)
        };
        let mut fields = vec![
            Field::string("taskKeyspace", &self.keyspace),
            Field::string("sql", &meta.sql),
            Field::new("params", Value::Array(meta.params.iter().cloned().map(Value::Str).collect())),
            Field::new("crossKeyspace", Value::Bool(cross_keyspace)),
            Field::duration("cost", start.elapsed()),
        ];
        fields.extend(result.as_ref().err().map(tidb_logutil::zap_error));
        tidb_logutil::bg_logger().info("dist auto analyze subtask finished", &fields);
        result
    }
    fn realtime_summary(&self) -> Option<Arc<SubtaskSummary>> {
        self.base.realtime_summary()
    }
    fn reset_summary(&self) {
        self.base.reset_summary();
    }
    fn cleanup(&self, ctx: &Context) -> tidb_dxf_execute::Result<()> {
        self.base.cleanup(ctx)
    }
    fn task_meta_modified(&self, ctx: &Context, new_meta: &[u8]) -> tidb_dxf_execute::Result<()> {
        self.base.task_meta_modified(ctx, new_meta)
    }
    fn resource_modified(&self, ctx: &Context, new_resource: &StepResource) -> tidb_dxf_execute::Result<()> {
        self.base.resource_modified(ctx, new_resource)
    }
}

/// Go `runInLocalKeyspace`: runs the statement in a session of `dom`, the
/// domain of this node, which must serve the keyspace of the task.
fn run_in_local_keyspace(ctx: &Context, dom: &Arc<Domain>, meta: &TaskMeta) -> Result<(), SqlExecError> {
    let ctx = tidb_kv::with_internal_source_type(ctx, tidb_kv::INTERNAL_TXN_STATS_FOREGROUND_PRIORITY);
    tidb_stats_handle_util::call_with_sctx(
        dom.advanced_sys_session_pool().as_ref(),
        |sctx| run_analyze(&ctx, sctx, dom, meta),
        &[],
    )
}

/// Go `runAnalyze`: runs the statement of `meta` in the session, as a system
/// process of `dom`. The slot of the subtask does not limit it: it builds
/// with `tidb_auto_build_stats_concurrency`, as on the stats owner.
pub(crate) fn run_analyze(
    ctx: &Context,
    sctx: &dyn AutoAnalyzeSessionContext,
    dom: &Domain,
    meta: &TaskMeta,
) -> Result<(), SqlExecError> {
    tidb_stats_handle_autoanalyze_exec::run_analyze_stmt_with_ctx(
        ctx,
        sctx,
        &dom.auto_analyze_proc_id_generator(),
        &dom.sys_proc_tracker(),
        2,
        false,
        &meta.sql,
        &meta.args(),
    )
    .map(drop)
}
