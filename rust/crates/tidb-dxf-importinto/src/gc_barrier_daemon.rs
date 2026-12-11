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

//! Go `gc_barrier_daemon.go`: keeps the ReadTS of IMPORT INTO ... FROM
//! SELECT tasks from GC until their query step finishes, including while
//! the tasks wait for resources or are paused.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use tidb_dxf::TaskBase;
use tidb_dxf_scheduler::{run_periodic, Daemon, DaemonParam};
use tidb_gocontext::Context;
use tidb_log::{Field, Value};

use crate::proto::TaskMeta;

/// Go `gcBarrierConcurrency`: bounds concurrent metadata fetches and
/// per-keyspace PD renewals within a round so slow calls do not starve
/// later tasks past `GC_BARRIER_TTL`.
const GC_BARRIER_CONCURRENCY: usize = 8;

/// Go `gcBarrierInterval`: the cadence for renewing active query snapshot
/// barriers; it also bounds the per-round metadata fetch phase below
/// `GC_BARRIER_TTL`.
pub(crate) static GC_BARRIER_INTERVAL: RwLock<Duration> = RwLock::new(Duration::from_secs(60));
/// Go `gcBarrierTTL`: covers several renewal rounds and a DXF owner switch.
pub(crate) static GC_BARRIER_TTL: RwLock<Duration> = RwLock::new(Duration::from_secs(5 * 60));
/// Go `gcBarrierTaskTimeout`: bounds each metadata lookup and PD RPC so one
/// stalled call cannot block a renewal worker indefinitely.
pub(crate) static GC_BARRIER_TASK_TIMEOUT: RwLock<Duration> = RwLock::new(Duration::from_secs(15));

fn read(duration: &RwLock<Duration>) -> Duration {
    *duration
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Go `querySnapshotTarget`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct QuerySnapshotTarget {
    pub(crate) keyspace: String,
    pub(crate) task_id: i64,
    pub(crate) read_ts: u64,
}

/// Go `gcBarrierDaemon`.
pub(crate) struct GcBarrierDaemon {
    pub(crate) param: DaemonParam,
    /// Go `ksIDs`: keyspace name -> keyspace ID for this ownership term.
    ks_ids: Mutex<HashMap<String, u32>>,
    /// Go `taskSnapshots`: task ID -> its query snapshot.
    task_snapshots: Mutex<HashMap<i64, QuerySnapshotTarget>>,
    /// Go `nextFetchID`: resumes uncached metadata scans where the previous
    /// round's budget ran out.
    next_fetch_id: i64,
}

/// Go `isEligibleTask`.
pub(crate) fn is_eligible_task(task: &TaskBase) -> bool {
    task.tp == tidb_dxf::IMPORT_INTO
        && !task.is_done()
        && (task.step == tidb_dxf::STEP_INIT
            || task.step == tidb_dxf::STEP_PREPARED
            || task.step == tidb_dxf::IMPORT_STEP_QUERY)
}

/// Go `gcBarrierID`.
pub(crate) fn gc_barrier_id(read_ts: u64) -> String {
    format!("import-into-query-{read_ts}")
}

impl Daemon for GcBarrierDaemon {
    /// Go `Run`.
    fn run(&mut self, ctx: &Context) {
        run_periodic(ctx, read(&GC_BARRIER_INTERVAL), |ctx| self.run_once(ctx));
    }
}

impl GcBarrierDaemon {
    pub(crate) fn new(param: DaemonParam) -> Self {
        Self {
            param,
            ks_ids: Mutex::default(),
            task_snapshots: Mutex::default(),
            next_fetch_id: 0,
        }
    }

    fn warn(&self, message: &str, fields: &[Field]) {
        self.param.logger.warn(message, fields);
    }

    /// Go `runOnce`.
    pub(crate) fn run_once(&mut self, ctx: &Context) {
        let Some(task_mgr) = self.param.task_manager.clone() else {
            return;
        };
        let tasks = match task_mgr.get_all_tasks(ctx) {
            Ok(tasks) => tasks,
            Err(err) => {
                self.warn(
                    "get tasks for gc barrier daemon failed",
                    &[error_field(err)],
                );
                return;
            }
        };

        let mut eligible_set = HashSet::with_capacity(tasks.len());
        let mut known = Vec::with_capacity(tasks.len());
        let mut unknown = Vec::with_capacity(tasks.len());
        {
            let mut snapshots = self
                .task_snapshots
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for basic in &tasks {
                if !is_eligible_task(basic) {
                    continue;
                }
                eligible_set.insert(basic.id);
                match snapshots.get(&basic.id) {
                    Some(target) => {
                        if target.read_ts != 0 {
                            known.push(target.clone());
                        }
                    }
                    None => unknown.push(basic.id),
                }
            }
            snapshots.retain(|id, _| eligible_set.contains(id));
        }

        // Renew already-known snapshots first, then fetch metadata for newly
        // seen tasks and renew their barriers.
        self.renew_targets(ctx, known);
        if !unknown.is_empty() {
            let fetched = self.fetch_snapshots(ctx, unknown);
            self.renew_targets(ctx, fetched);
        }
    }

    /// Go `fetchSnapshots`.
    fn fetch_snapshots(
        &mut self,
        ctx: &Context,
        mut unknown: Vec<i64>,
    ) -> Vec<QuerySnapshotTarget> {
        unknown.sort_unstable();
        if self.next_fetch_id != 0 {
            let idx = unknown
                .binary_search(&self.next_fetch_id)
                .unwrap_or_else(|idx| idx);
            if idx > 0 && idx < unknown.len() {
                unknown.rotate_left(idx);
            }
        }

        // Bounded by GC_BARRIER_INTERVAL; if SYSTEM-keyspace metadata is
        // severely degraded on takeover, deferred barrier expiry is expected.
        let (fetch_ctx, _cancel) = Context::with_timeout(ctx, read(&GC_BARRIER_INTERVAL));
        let next_id = AtomicI64::new(0);
        let results = tidb_lightning_mydump::parallel_process(
            ctx,
            &unknown,
            GC_BARRIER_CONCURRENCY,
            |_, task_id| {
                if fetch_ctx.err().is_some() {
                    let _ =
                        next_id.compare_exchange(0, *task_id, Ordering::SeqCst, Ordering::SeqCst);
                    return Ok(QuerySnapshotTarget::default());
                }
                let (call_ctx, _cancel) =
                    Context::with_timeout(&fetch_ctx, read(&GC_BARRIER_TASK_TIMEOUT));
                match self.read_task_snapshot(&call_ctx, *task_id) {
                    Err(err) => {
                        self.warn(
                            "read query snapshot metadata failed",
                            &[
                                Field::new("task-id", Value::I64(*task_id)),
                                error_field(err),
                            ],
                        );
                        Ok(QuerySnapshotTarget::default())
                    }
                    Ok(target) => {
                        if target.task_id != 0 {
                            self.task_snapshots
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .insert(*task_id, target.clone());
                        }
                        Ok(target)
                    }
                }
            },
        );
        self.next_fetch_id = next_id.load(Ordering::SeqCst);
        if self.next_fetch_id != 0 {
            self.warn(
                "metadata fetch phase timed out, deferring remaining tasks",
                &[
                    Field::new("total", Value::I64(unknown.len() as i64)),
                    Field::new("next-task-id", Value::I64(self.next_fetch_id)),
                ],
            );
        }
        results.unwrap_or_default()
    }

    /// Go `renewTargets`.
    fn renew_targets(&self, ctx: &Context, results: Vec<QuerySnapshotTarget>) {
        if results.is_empty() || ctx.err().is_some() {
            return;
        }
        let mut targets: Vec<QuerySnapshotTarget> = results
            .into_iter()
            .filter(|target| target.read_ts != 0)
            .collect();
        if targets.is_empty() {
            return;
        }
        targets.sort_by(|a, b| a.keyspace.cmp(&b.keyspace).then(a.read_ts.cmp(&b.read_ts)));
        targets.dedup_by(|b, a| a.keyspace == b.keyspace && a.read_ts == b.read_ts);

        let mut groups: Vec<Vec<QuerySnapshotTarget>> = Vec::new();
        for target in targets {
            match groups.last_mut() {
                Some(group) if group[0].keyspace == target.keyspace => group.push(target),
                _ => groups.push(vec![target]),
            }
        }
        let _ = tidb_lightning_mydump::parallel_process(
            ctx,
            &groups,
            GC_BARRIER_CONCURRENCY,
            |ctx, group| {
                self.renew_keyspace(ctx, group);
                Ok(())
            },
        );
    }

    /// Go `renewKeyspace`: the group's smallest ReadTS that PD accepts holds
    /// the keyspace's GC back for every task of the group.
    fn renew_keyspace(&self, ctx: &Context, group: &[QuerySnapshotTarget]) {
        for target in group {
            if ctx.err().is_some() {
                return;
            }
            let (call_ctx, _cancel) = Context::with_timeout(ctx, read(&GC_BARRIER_TASK_TIMEOUT));
            match self.set_gc_barrier(&call_ctx, &target.keyspace, target.read_ts) {
                Ok(()) => return,
                Err(err) => {
                    if ctx.err().is_none() {
                        self.warn(
                            "keep query snapshot failed",
                            &[
                                Field::new("keyspace", Value::Str(target.keyspace.clone())),
                                Field::new("task-id", Value::I64(target.task_id)),
                                Field::new("read-ts", Value::U64(target.read_ts)),
                                error_field(err),
                            ],
                        );
                    }
                }
            }
        }
    }

    /// Go `readTaskSnapshot`.
    fn read_task_snapshot(
        &self,
        ctx: &Context,
        task_id: i64,
    ) -> Result<QuerySnapshotTarget, String> {
        let task_mgr = self
            .param
            .task_manager
            .as_ref()
            .ok_or_else(|| "no task manager".to_owned())?;
        let task = match task_mgr.get_task_by_id(ctx, task_id) {
            Ok(task) => task,
            Err(err) if err.is(&tidb_dxf_storage::StorageError::TaskNotFound) => {
                return Ok(QuerySnapshotTarget::default())
            }
            Err(err) => return Err(err.to_string()),
        };
        if !is_eligible_task(&task.base) {
            return Ok(QuerySnapshotTarget::default());
        }
        let task_meta = TaskMeta::from_json(&task.meta).map_err(|err| err.to_string())?;
        Ok(QuerySnapshotTarget {
            keyspace: task.base.keyspace.clone(),
            task_id: task.base.id,
            read_ts: task_meta
                .plan
                .query_source
                .as_ref()
                .map_or(0, |query| query.read_ts),
        })
    }

    /// Go `setGCBarrier`.
    pub(crate) fn set_gc_barrier(
        &self,
        ctx: &Context,
        keyspace_name: &str,
        read_ts: u64,
    ) -> Result<(), String> {
        let store = self.param.store.as_ref();
        let Some(pd_cli) = store.and_then(|store| store.pd_client()) else {
            return Err("GC barrier requires a storage with PD".to_owned());
        };
        let store = store.expect("a PD client comes from a store");
        let ks_id = if keyspace_name.is_empty() || keyspace_name == store.get_keyspace() {
            store.keyspace_id()
        } else {
            let cached = self
                .ks_ids
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(keyspace_name)
                .copied();
            match cached {
                Some(id) => id,
                None => {
                    let id = pd_cli.load_keyspace_id(ctx, keyspace_name)?;
                    self.ks_ids
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .insert(keyspace_name.to_owned(), id);
                    id
                }
            }
        };
        pd_cli.set_gc_barrier(
            ctx,
            ks_id,
            &gc_barrier_id(read_ts),
            read_ts,
            read(&GC_BARRIER_TTL),
        )
    }
}

fn error_field(err: impl std::fmt::Display) -> Field {
    Field::new("error", Value::Str(err.to_string()))
}

/// Go `newGCBarrierDaemon`.
pub(crate) fn new_gc_barrier_daemon(param: DaemonParam) -> Option<Box<dyn Daemon>> {
    if !tidb_config_kerneltype::is_next_gen() {
        return None;
    }
    Some(Box::new(GcBarrierDaemon::new(param)))
}

/// Go `init`: registers the daemon.
pub(crate) fn register() {
    tidb_dxf_scheduler::register_daemon("import-gc-barrier", Arc::new(new_gc_barrier_daemon));
}

#[cfg(test)]
#[path = "gc_barrier_daemon_tests.rs"]
mod tests;
