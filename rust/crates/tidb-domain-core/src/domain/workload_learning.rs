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

//! Go `Domain.SetupWorkloadBasedLearningWorker` and `readTableCostWorker`
//! over the domain's system-session pool.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::Duration;

use tidb_workloadlearning::{Handle, SessionPool, WlCacheWorker};

use super::{Domain, DomainWorker, UsageWorkerStop};
use crate::sys_session::DomainSysSessionPool;

/// Go `do.sysSessionPool` as `workloadlearning` uses it.
pub fn workload_learning_sessions(pool: Arc<DomainSysSessionPool>) -> Arc<SessionPool> {
    Arc::new(tidb_syssession::SessionPoolView::new(pool, |context, run| run(context.workload_learning_session())))
}

/// The node's `readTableCostWorker`.
pub(super) struct WorkloadLearningWorker(#[allow(dead_code)] DomainWorker);

impl WorkloadLearningWorker {
    pub(super) fn start(factory: &Arc<Domain>) -> Self {
        let stop = Arc::new(UsageWorkerStop::default());
        let pool = workload_learning_sessions(factory.advanced_sys_session_pool());
        let handle = Handle::new(Arc::clone(&pool));
        let cache = WlCacheWorker::new(pool);
        let weak: Weak<Domain> = Arc::downgrade(factory);
        let running = Arc::clone(&stop);
        // Go `time.NewTicker(vardef.WorkloadBasedLearningInterval.Load())`:
        // the interval is read once.
        let interval = Duration::from_nanos(
            u64::try_from(tidb_vardef::WORKLOAD_BASED_LEARNING_INTERVAL.load(Ordering::Relaxed)).unwrap_or(0),
        );
        let thread = tidb_worker_stack::sql_worker_thread("read-table-cost")
            .spawn(tidb_util::misc::recovered("domain", "readTableCostWorker", tidb_util::misc::logged_exit(tidb_logutil::bg_logger(), "readTableCostWorker exited.", move || loop {
                if running.wait(interval) {
                    return;
                }
                let Some(factory) = weak.upgrade() else {
                    return;
                };
                let is_owner = factory.stats_owner.as_ref().is_some_and(|owner| owner.is_owner());
                if tidb_vardef::ENABLE_WORKLOAD_BASED_LEARNING.load(Ordering::Relaxed) && is_owner {
                    handle.handle_table_read_cost(&factory.catalog.get_latest());
                    cache.update_table_read_cost_cache();
                }
            })))
            .expect("workload-based learning worker spawns");
        Self(DomainWorker::new(stop, thread))
    }
}

