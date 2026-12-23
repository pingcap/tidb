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

//! Go `pkg/executor/aggregate/agg_hash_final_worker.go`: a final worker
//! merges every partial worker's mapper for its keys and sends the final
//! results in chunks it borrows from the main thread.

use std::sync::Arc;
use std::time::Instant;

use tidb_goruntime::chan::{bounded, Receiver, Sender};
use tidb_goruntime::select;
use tidb_chunk::chunk::Chunk;
use tidb_datatype::FieldType;
use tidb_driver_error::ExecError;
use tidb_executor_aggfuncs::agg_func::{new_agg_partial_result_mapper, AggPartialResultMapper};
use tidb_exprctx::Columns;

use crate::agg_hash_base_worker::BaseHashAggWorker;
use crate::agg_util::{recover_hash_agg, AfFinalResult};

/// Go `HashAggFinalWorker`.
pub(crate) struct HashAggFinalWorker<C: Columns + Send + Sync + 'static> {
    pub(crate) base: Arc<BaseHashAggWorker<C>>,
    pub(crate) id: usize,
    /// What the result chunks are made of (Go `finalResultHolderCh`'s chunk).
    pub(crate) ret_field_types: Arc<[FieldType]>,
    pub(crate) max_chunk_size: usize,
    pub(crate) partial_result_map: AggPartialResultMapper,
    /// Go `inputCh`: this worker's mapper of each partial worker.
    pub(crate) input: Vec<AggPartialResultMapper>,
    /// Go `finalResultHolderCh`, once a full chunk goes out and the worker
    /// needs it back.
    pub(crate) final_result_holder: Option<(Sender<Chunk>, Receiver<Chunk>)>,
    /// Go `restoredAggResultMapperMem`: the restored partition's bytes,
    /// released before the next partition is restored.
    pub(crate) restored_agg_result_mapper_mem: i64,
    /// Go `hashStateStats`, the executor's, shared by every final worker.
    pub(crate) hash_state_stats: Option<Arc<tidb_execdetails::runtime_stats::HashStateRuntimeStats>>,
}

impl<C: Columns + Send + Sync + 'static> HashAggFinalWorker<C> {
    /// Go `mergeInputIntoResultMap`.
    fn merge_input_into_result_map(&mut self, input: AggPartialResultMapper) -> Result<(), ExecError> {
        // Publishing output may be skipped after LIMIT; construction is
        // chargeable as soon as the groups are admitted to this worker's
        // result map (Go's deferred AddRows).
        let before = self.partial_result_map.len();
        let result = self.merge_input_into_result_map_rows(input);
        if let Some(stats) = &self.hash_state_stats {
            stats.add_rows((self.partial_result_map.len() - before) as u64);
        }
        result
    }

    fn merge_input_into_result_map_rows(&mut self, input: AggPartialResultMapper) -> Result<(), ExecError> {
        // The first input becomes the result map.
        if self.partial_result_map.is_empty() {
            self.partial_result_map = input;
            return Ok(());
        }
        let exec_start = Instant::now();
        let mut all_mem_delta = 0;
        for (key, mut value) in input {
            match self.partial_result_map.get_mut(&key) {
                None => {
                    let delta_bytes = self.partial_result_map.set(key, value);
                    if delta_bytes > 0 {
                        self.base.mem_tracker.consume(delta_bytes)?;
                    }
                }
                Some(dst_val) => {
                    for (j, af) in self.base.agg_funcs.iter().enumerate() {
                        all_mem_delta += af.merge_partial_result(&*self.base.ctx, &mut value[j], &mut dst_val[j])?;
                    }
                }
            }
        }
        self.base.mem_tracker.consume(all_mem_delta)?;
        self.base.update_exec_time(self.id, exec_start);
        Ok(())
    }

    /// Go `consumeIntermData`.
    fn consume_interm_data(&mut self) -> Result<(), ExecError> {
        for input in std::mem::take(&mut self.input) {
            if self.base.check_finish_ch_closed() {
                break;
            }
            tidb_failpoint::eval(
                "github.com/pingcap/tidb/pkg/executor/aggregate/ConsumeRandomPanic",
            );

            self.merge_input_into_result_map(input)?;
        }
        Ok(())
    }

    /// Go `generateResultAndSend`.
    /// `Ok(None)` is Go's `finished`; an `AppendFinalResult2Chunk` error is
    /// returned (Go master 65cf2f0a62d) for the caller to send.
    fn generate_result_and_send(&mut self, mut result: Chunk) -> Result<Option<Chunk>, ExecError> {
        let map = std::mem::replace(&mut self.partial_result_map, new_agg_partial_result_mapper());
        for (_, mut results) in map.into_iter() {
            // Go sends a chunk as soon as it is full. The worker then waits to
            // have it back, so here it goes out when there is more to put in.
            if result.is_full() {
                let (give_back_ch, holder) = self.final_result_holder.get_or_insert_with(|| bounded(1));
                let _ = self.base.output_ch.send(AfFinalResult { chk: Some(result), err: None, give_back_ch: Some(give_back_ch.clone()) });
                // Go `receiveFinalResultHolder`: nothing once the executor closes.
                let returned = select! {
                    recv(self.base.finish_ch) -> _ => None,
                    recv(holder) -> chunk => chunk.ok(),
                };
                let Some(next) = returned else {
                    return Ok(None);
                };
                result = next;
            }
            for (j, af) in self.base.agg_funcs.iter().enumerate() {
                af.append_final_result_2_chunk(&*self.base.ctx, &mut results[j], &mut result)?;
            }
            if self.base.agg_funcs.is_empty() {
                result.set_num_virtual_rows(result.num_rows() + 1);
            }
        }
        Ok(Some(result))
    }

    /// Go `sendFinalResult`.
    fn send_final_result(&mut self) {
        if self.base.check_finish_ch_closed() {
            return;
        }
        let mut result = Chunk::new(&self.ret_field_types, 0, self.max_chunk_size);

        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/aggregate/ConsumeRandomPanic");

        let exec_start = Instant::now();
        self.base.update_exec_time(self.id, exec_start);
        if self.base.spill_helper.is_spilled_chunks_io_empty() {
            match self.generate_result_and_send(result) {
                Ok(Some(next)) => result = next,
                Ok(None) => return,
                Err(error) => {
                    self.base.send_error(error);
                    return;
                }
            }
        } else {
            loop {
                if self.base.check_finish_ch_closed() {
                    return;
                }
                let (eof, has_error) = self.restore_data_from_disk();
                if has_error {
                    return;
                }
                if eof {
                    break;
                }
                match self.generate_result_and_send(result) {
                    Ok(Some(next)) => result = next,
                    Ok(None) => return,
                    Err(error) => {
                        self.base.send_error(error);
                        return;
                    }
                }
            }
        }
        // The last chunk: nobody waits for it to come back.
        let _ = self.base.output_ch.send(AfFinalResult { chk: Some(result), err: None, give_back_ch: None });
    }

    /// Go `restoreDataFromDisk`: one partition at a time, releasing the
    /// previous one's memory first.
    fn restore_data_from_disk(&mut self) -> (bool, bool) {
        let _ = self.base.spill_helper.mem_tracker.consume(-self.restored_agg_result_mapper_mem);
        // Go `getInputFromDisk`.
        let mut restored = self.base.spill_helper.restore_one_partition(&*self.base.ctx);
        if let (Some(stats), Ok((Some(map), _))) = (&self.hash_state_stats, &restored) {
            stats.add_rows(map.len() as u64);
        }
        self.intest_during_final_worker_run(&mut restored);
        match restored {
            Err(error) => {
                self.base.send_error(error);
                (false, true)
            }
            Ok((None, restored_mem)) => {
                // Every partition is restored.
                self.restored_agg_result_mapper_mem = restored_mem;
                (true, false)
            }
            Ok((Some(map), restored_mem)) => {
                self.partial_result_map = map;
                self.restored_agg_result_mapper_mem = restored_mem;
                (false, false)
            }
        }
    }

    /// Go `intestDuringFinalWorkerRun`.
    fn intest_during_final_worker_run<T>(&self, err: &mut Result<T, ExecError>) {
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/executor/aggregate/enableAggSpillIntest",
            |value| {
                if value.bool() {
                    let num = tidb_go_rand::int31n(10000);
                    if num < 5 {
                        panic!("Intest panic: final worker is panicked when running");
                    } else if num < 10 {
                        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(1));
                    } else if num < 15 {
                        let _ = self.base.mem_tracker.consume(1_000_000);
                    } else if num < 20 {
                        *err = Err(ExecError::internal(
                            "Random fail is triggered in final worker",
                        ));
                    }
                }
            },
        );
    }

    /// Go `run`, after every partial worker has finished; `cleanup`
    /// recovers its panic.
    pub(crate) fn run(mut self) {
        let start = Instant::now();
        let base = Arc::clone(&self.base);
        recover_hash_agg(&base.output_ch, || self.run_impl(start));
        base.update_worker_time(self.id, start);
    }

    fn run_impl(&mut self, start: Instant) {
        intest_before_final_worker_start();
        self.base.update_wait_time(self.id, start);
        if self.base.spill_helper.is_spilled_chunks_io_empty() {
            if let Err(error) = self.consume_interm_data() {
                self.base.send_error(error);
                return;
            }
        } else if self.base.spill_helper.check_error() {
            return;
        }
        self.send_final_result();
    }
}

/// Go `intestBeforeFinalWorkerStart`.
fn intest_before_final_worker_start() {
    tidb_failpoint::inject(
        "github.com/pingcap/tidb/pkg/executor/aggregate/enableAggSpillIntest",
        |value| {
            if value.bool() {
                let num = tidb_go_rand::int31n(50);
                if num < 3 {
                    panic!("Intest panic: final worker is panicked before start");
                } else if num < 6 {
                    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(1));
                }
            }
        },
    );
}
