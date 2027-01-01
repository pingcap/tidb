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

//! Go `pkg/statistics/handle/usage/index_usage.go`.

use std::sync::Arc;

use tidb_stats_handle_usage_indexusage::{Collector as IndexUsageCollector, Sample, SessionIndexUsageCollector};
use tidb_terror::MysqlError;

use crate::Tracker;

impl Tracker {
    /// Go `Tracker.NewSessionIndexUsageCollector`.
    pub fn new_session_index_usage_collector(&self) -> SessionIndexUsageCollector {
        self.idx_usage_collector.spawn_session_collector()
    }

    /// Go `Tracker.GCIndexUsage`: removes the usage of the indexes the latest
    /// schema no longer has.
    ///
    /// # Errors
    /// No session could be had.
    pub fn gc_index_usage(&self) -> Result<(), MysqlError> {
        self.pool.call_with_sctx(
            &mut |sctx| {
                let is = sctx.get_latest_info_schema();
                self.idx_usage_collector
                    .gc_index_usage(|id| is.table_info_by_id(id).map(|table| Arc::new(table.read().clone())));
                Ok(())
            },
            &[],
        )
    }

    /// Go `Tracker.StartWorker`.
    pub fn start_worker(&self) {
        self.idx_usage_collector.start_worker();
    }

    /// Go `Tracker.Close`.
    pub fn close(&self) {
        self.idx_usage_collector.close();
    }

    /// Go `Tracker.GetIndexUsage`.
    pub fn get_index_usage(&self, table_id: i64, index_id: i64) -> Sample {
        self.idx_usage_collector.get_index_usage(table_id, index_id)
    }

    /// The collector the statistics tables of a session read.
    #[must_use]
    pub fn index_usage_collector(&self) -> Arc<IndexUsageCollector> {
        Arc::clone(&self.idx_usage_collector)
    }
}

impl Drop for Tracker {
    fn drop(&mut self) {
        self.close();
    }
}
