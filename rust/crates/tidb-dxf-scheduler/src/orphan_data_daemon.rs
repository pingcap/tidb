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

//! Go `orphan_data_daemon.go`: the owner's global-sort orphan data cleaner.

use std::sync::Arc;

use tidb_gocontext::Context;

use crate::daemon::{run_periodic, Daemon, DaemonParam};
use crate::TaskManager;

/// Go `orphanDataActiveProducerChecker`.
pub(crate) struct OrphanDataActiveProducerChecker {
    pub(crate) task_mgr: Option<Arc<dyn TaskManager>>,
}

impl tidb_ingestor_globalsort_orphandata::ActiveProducerChecker for OrphanDataActiveProducerChecker {
    fn has_active_producers(&self, ctx: &Context) -> Result<bool, String> {
        let task_mgr = self.task_mgr.as_ref().ok_or_else(|| "no task manager".to_owned())?;
        let tasks = task_mgr.get_all_tasks(ctx).map_err(|err| err.to_string())?;
        // Auto-analyze tasks write no global-sort data, but they run almost
        // all the time. Any other type counts, so that a new type that writes
        // such data cannot lose it.
        Ok(tasks.iter().any(|task| task.tp != tidb_dxf::AUTO_ANALYZE))
    }
}

/// Go `orphanDataDaemon`.
pub(crate) struct OrphanDataDaemon {
    pub(crate) param: DaemonParam,
}

impl Daemon for OrphanDataDaemon {
    fn run(&mut self, ctx: &Context) {
        let cleaner = tidb_ingestor_globalsort_orphandata::Cleaner::new(tidb_ingestor_globalsort_orphandata::Config {
            active_producer_checker: Some(Arc::new(OrphanDataActiveProducerChecker {
                task_mgr: self.param.task_manager.clone(),
            })),
            get_storage_uri: Some(Box::new(|| tidb_dxf_handle::get_cloud_storage_uri(tidb_dxf_handle::cluster_id()))),
            logger: Some(self.param.logger.clone()),
            retained_prefixes: vec![tidb_dxf_importinto_conflictpath::STORAGE_PREFIX.to_owned()],
        });
        // Stop publishing this owner's last measurement when ownership ends.
        let _reset = ResetOnDrop(&cleaner);
        run_periodic(ctx, crate::scheduler_manager::read(&crate::DEFAULT_CLEAN_UP_INTERVAL), |ctx| cleaner.trigger(ctx));
    }
}

/// Go `defer cleaner.Reset()`.
struct ResetOnDrop<'a>(&'a tidb_ingestor_globalsort_orphandata::Cleaner);

impl Drop for ResetOnDrop<'_> {
    fn drop(&mut self) {
        self.0.reset();
    }
}

/// Go `newOrphanDataDaemon`.
pub(crate) fn new_orphan_data_daemon(param: DaemonParam) -> Option<Box<dyn Daemon>> {
    if !tidb_config_kerneltype::is_next_gen() {
        return None;
    }
    Some(Box::new(OrphanDataDaemon { param }))
}
