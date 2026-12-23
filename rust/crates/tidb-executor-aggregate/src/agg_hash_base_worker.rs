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

//! Go `pkg/executor/aggregate/agg_hash_base_worker.go`.

use std::sync::Arc;
use std::time::Instant;

use tidb_executor_aggfuncs::agg_func::AggFunc;
use tidb_goruntime::chan::{Receiver, Sender};
use tidb_memory::Tracker;

use crate::agg_spill::ParallelHashAggSpillHelper;
use crate::agg_util::AfFinalResult;
use crate::stats::{AggWorkerStat, HashAggRuntimeStats};

/// Go `baseHashAggWorker`, and the other handles every worker of a stage
/// has: one object the stage's workers share.
pub(crate) struct BaseHashAggWorker<C> {
    /// Go `finishCh`: closed (every sender dropped) when the executor closes.
    pub(crate) finish_ch: Receiver<()>,
    pub(crate) agg_funcs: Arc<Vec<Box<dyn AggFunc>>>,
    /// The aggregation's, and which of its workers' stats are this stage's.
    pub(crate) stats: Option<(Arc<HashAggRuntimeStats>, fn(&HashAggRuntimeStats, usize) -> &AggWorkerStat)>,
    pub(crate) mem_tracker: Arc<Tracker>,
    pub(crate) ctx: Arc<C>,
    /// Go `finalOutputCh`.
    pub(crate) output_ch: Sender<AfFinalResult>,
    pub(crate) spill_helper: Arc<ParallelHashAggSpillHelper>,
}

impl<C> BaseHashAggWorker<C> {
    /// Go `getPartialResultSliceLenConsiderByteAlign`.
    pub(crate) fn get_partial_result_slice_len_consider_byte_align(&self) -> usize {
        let length = self.agg_funcs.len();
        if length == 1 {
            return 1;
        }
        length + (length & 1)
    }

    /// Go `checkFinishChClosed`.
    pub(crate) fn check_finish_ch_closed(&self) -> bool {
        matches!(self.finish_ch.try_recv(), Err(tidb_goruntime::chan::TryRecvError::Disconnected))
    }

    /// The `id`th worker's stats.
    fn stat(&self, id: usize) -> Option<&AggWorkerStat> {
        self.stats.as_ref().map(|(stats, of)| of(stats, id))
    }

    pub(crate) fn update_wait_time(&self, id: usize, since: Instant) {
        if let Some(stat) = self.stat(id) {
            stat.update_wait_time(since);
        }
    }

    /// Go `updateExecTime`: the time and one task.
    pub(crate) fn update_exec_time(&self, id: usize, since: Instant) {
        if let Some(stat) = self.stat(id) {
            stat.update_exec_time(since);
            stat.add_task();
        }
    }

    pub(crate) fn update_worker_time(&self, id: usize, since: Instant) {
        if let Some(stat) = self.stat(id) {
            stat.update_worker_time(since);
        }
    }

    /// Sends a worker's error to the executor.
    pub(crate) fn send_error(&self, error: tidb_driver_error::ExecError) {
        let _ = self.output_ch.send(AfFinalResult { chk: None, err: Some(error), give_back_ch: None });
    }
}
