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

//! Go `Domain.initResourceGroupsController`'s `runaway.NewRunawayManager`
//! and `Domain.Start`'s `runawayRecordFlushLoop` / `runawayWatchSyncLoop`,
//! over the domain's internal sessions, its info cache and its DDL.

use std::sync::Arc;

use tidb_resourcegroup_runaway as runaway;

use super::Domain;
use crate::sys_session::DomainSysSessionPool;

/// Go `do.sysSessionPool` as the runaway package runs SQL on it.
pub(super) fn runaway_sessions(pool: Arc<DomainSysSessionPool>) -> Arc<runaway::SessionPool> {
    Arc::new(tidb_syssession::SessionPoolView::<_, dyn tidb_syssession::SessionContext>::new(pool, |context, run| run(context)))
}

/// Go `do.runawayManager` and its two loops (plus the watch list's cleaner,
/// Go's `go watchList.Start()`).
pub struct RunawayRuntime {
    /// Go `RunawayManager()`.
    pub manager: Arc<runaway::Manager>,
    exit: Arc<runaway::ExitSignal>,
    threads: std::sync::Mutex<Vec<tidb_goruntime::proc::JoinHandle<()>>>,
}

fn spawn(name: &str, run: impl FnOnce() + Send + 'static) -> tidb_goruntime::proc::JoinHandle<()> {
    tidb_worker_stack::sql_worker_thread(name.to_owned()).spawn(run).expect("runaway thread spawns")
}

impl RunawayRuntime {
    /// Go `runaway.NewRunawayManager`, which runs the watch list's cleaner.
    fn new(domain: &Arc<Domain>, controller: Arc<dyn runaway::ResourceGroupsController>) -> Self {
        // Go `net.JoinHostPort(serverInfo.IP, strconv.Itoa(int(serverInfo.Port)))`.
        let server_addr = domain
            .server_info()
            .map(|syncer| {
                let info = syncer.get_local_server_info();
                tidb_go_net::join_host_port(&info.static_info.ip, info.static_info.port as u64)
            })
            .unwrap_or_default();
        let exit = Arc::new(runaway::ExitSignal::default());
        let manager = runaway::Manager::new(
            controller,
            &server_addr,
            runaway_sessions(domain.advanced_sys_session_pool()),
            Arc::clone(&exit),
            Arc::clone(&domain.catalog),
            domain.ddl.owner_manager(),
        );
        let threads = std::sync::Mutex::new(vec![spawn("runaway-watch-list", {
            let manager = Arc::clone(&manager);
            move || manager.watch_list_start()
        })]);
        Self { manager, exit, threads }
    }

    /// Go `Domain.Start`'s `RunawayRecordFlushLoop` and `RunawayWatchSyncLoop`.
    fn start_loops(&self) {
        let (flush, sync) = (Arc::clone(&self.manager), Arc::clone(&self.manager));
        self.threads.lock().unwrap().extend([
            spawn("runawayRecordFlushLoop", move || flush.runaway_record_flush_loop()),
            spawn("runawayWatchSyncLoop", move || sync.runaway_watch_sync_loop()),
        ]);
    }
}

impl Drop for RunawayRuntime {
    fn drop(&mut self) {
        // Go `close(do.exit)`, then `do.runawayManager.Stop()`.
        self.exit.close();
        self.manager.stop();
        for thread in self.threads.get_mut().unwrap().drain(..) {
            let _ = thread.join();
        }
    }
}

impl Domain {
    /// Go `initResourceGroupsController`'s runaway manager over the started
    /// resource-groups controller; a second call keeps the first manager.
    pub fn new_runaway_manager(self: &Arc<Self>, controller: Arc<dyn runaway::ResourceGroupsController>) {
        let _ = self.runaway.get_or_init(|| RunawayRuntime::new(self, controller));
    }

    /// Go `Domain.Start`'s runaway loops, over the manager already made.
    pub fn start_runaway_loops(&self) {
        self.runaway.get().expect("the runaway manager is made before its loops").start_loops();
    }

    /// Go `RunawayManager()`, absent until made.
    pub fn runaway_manager(&self) -> Option<Arc<runaway::Manager>> {
        self.runaway.get().map(|runtime| Arc::clone(&runtime.manager))
    }
}
