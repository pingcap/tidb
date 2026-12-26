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

//! Go `ProbeWorkerV2`: carry result chunks across inputs, recycle their storage,
//! and scan preserved build rows only after all probe workers have finished.
//! The executor owns worker scheduling and the two broadcast-channel senders:
//! dropping `close` interrupts every wait; dropping `scan_ready` releases the
//! post-probe barrier. Neither the worker nor its queues collect whole results.

use tidb_goruntime::chan::{bounded, Receiver, Sender, TryRecvError};
use tidb_goruntime::select_biased;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::chunk_in_disk::DataInDiskByChunks;

use super::ProbeV2;
use crate::base_join_probe::ProbeError;
use tidb_driver_error::ExecError;
use tidb_variable::mem_quota::StatementMemory;

/// One worker's fetcher and result-chunk resource queues, each of capacity one.
pub struct ProbeWorkerPorts {
    /// Drop after the final input chunk, as Go closes `probeResultCh` at EOF.
    pub input: Sender<Chunk>,
    /// Return a result buffer after swapping its columns into the caller's chunk.
    pub recycle: Sender<Chunk>,
}

/// Messages on the executor's bounded, shared result/resource channel.
/// Bounded spin of [`ProbeWorkerV2::receive`] before it parks: about 20 us
/// of `spin_loop` on this class of CPU, with a `yield_now` every 64 rounds.
const RECEIVE_SPIN_ROUNDS: u32 = 512;

/// What a probe worker or the fetcher reports to the coordinator.
pub enum ProbeWorkerEvent {
    /// Fully consumed input allocation, reset and ready for the fetcher.
    Input {
        /// The worker.
        worker_id: usize,
        /// The emptied chunk.
        chunk: Chunk,
    },
    /// Full output, or the final partial output at the end of a stage.
    Output {
        /// The worker.
        worker_id: usize,
        /// The joined rows.
        chunk: Chunk,
    },
    /// No more probe input remains; used flags are final only after every worker
    /// reports this event. The coordinator then releases `scan_ready`.
    ProbeDone {
        /// The worker.
        worker_id: usize,
        /// Whether the worker scans the build side afterwards.
        scan_required: bool,
    },
    /// Both probe and any post-barrier scan have finished.
    Done {
        /// The worker.
        worker_id: usize,
        /// The hash collisions the worker met.
        collisions: u64,
    },
    /// Terminal error, retaining SQL/expression identity across the queue.
    Error {
        /// The worker.
        worker_id: usize,
        /// The error.
        error: ExecError,
    },
    /// Terminal error raised by the Go-equivalent probe-side fetcher.
    FetcherError {
        /// The error.
        error: ExecError,
    },
    /// The probe source returned an empty chunk and will send no more input.
    FetcherDone,
}

/// Go `ProbeWorkerV2`: probes its share of the probe side.
pub struct ProbeWorkerV2 {
    worker_id: usize,
    input: Receiver<Chunk>,
    resources: Receiver<Chunk>,
    events: Sender<ProbeWorkerEvent>,
    close: Receiver<()>,
    scan_ready: Receiver<()>,
    /// Go `HashJoinCtx.stats` and `startProbeJoinWorkers`' `start`.
    stats: Option<(super::stats::SharedHashJoinRuntimeStatsV2, std::time::Instant)>,
    /// Go `runJoinWorker`'s `probeTime`.
    probe_time: std::cell::Cell<std::time::Duration>,
    /// This worker's `joinRowCounter` slot (Go `JoinProbe.joinedRows`),
    /// when runtime stats are collected.
    joined_rows: Option<(std::sync::Arc<Vec<tidb_goruntime::sync::Mutex<tidb_execdetails::runtime_stats::JoinedRowsRuntimeStats>>>, usize)>,
}

enum Stop {
    Closed,
    Error(ExecError),
}

impl From<ExecError> for Stop {
    fn from(error: ExecError) -> Self {
        Self::Error(error)
    }
}

impl From<tidb_variable::mem_quota::KillStop> for Stop {
    fn from(stop: tidb_variable::mem_quota::KillStop) -> Self {
        Self::Error(stop.into())
    }
}

impl From<ProbeError> for Stop {
    fn from(error: ProbeError) -> Self {
        Self::Error(match error {
            ProbeError::Killed(error) => ExecError::Killed(error),
            ProbeError::Expression(error) => ExecError::Eval(error),
            ProbeError::Spill(error) => ExecError::SpillFailed(error),
            other => ExecError::internal(other.to_string()),
        })
    }
}

impl ProbeWorkerV2 {
    fn checkpoint(&self, memory: &StatementMemory) -> Result<(), Stop> {
        if !matches!(self.close.try_recv(), Err(TryRecvError::Empty)) {
            return Err(Stop::Closed);
        }
        memory.check().map_err(Stop::from)
    }

    /// Go `initializeForProbe`: allocate one output buffer and bounded queues.
    /// `events` must be shared across workers; the coordinator drains it while
    /// dispatching inputs and returns each output via that worker's `recycle`.
    pub fn new(
        worker_id: usize,
        output: Chunk,
        events: Sender<ProbeWorkerEvent>,
        close: Receiver<()>,
        scan_ready: Receiver<()>,
    ) -> (Self, ProbeWorkerPorts) {
        let (input_tx, input) = bounded(1);
        let (recycle, resources) = bounded(1);
        recycle
            .send(output)
            .expect("new resource queue has one slot");
        (
            Self {
                worker_id,
                input,
                resources,
                events,
                close,
                scan_ready,
                stats: None,
                probe_time: std::cell::Cell::new(std::time::Duration::ZERO),
                joined_rows: None,
            },
            ProbeWorkerPorts {
                input: input_tx,
                recycle,
            },
        )
    }

    /// Runs inside the executor's worker task. The probe borrows the immutable
    /// built table for the task's lifetime; no self-reference or leaked Arc is
    /// needed. The coordinator retains that table until all workers exit.
    /// Reports to Go's `HashJoinCtx.stats` (`updateProbeStatistic`) with
    /// the probe stage's start.
    #[must_use]
    pub fn with_stats(
        mut self,
        stats: Option<(super::stats::SharedHashJoinRuntimeStatsV2, std::time::Instant)>,
    ) -> Self {
        self.stats = stats;
        self
    }

    /// The worker's `joinRowCounter` slot among the executor's.
    #[must_use]
    pub fn with_joined_rows(
        mut self,
        joined_rows: Option<(std::sync::Arc<Vec<tidb_goruntime::sync::Mutex<tidb_execdetails::runtime_stats::JoinedRowsRuntimeStats>>>, usize)>,
    ) -> Self {
        self.joined_rows = joined_rows;
        self
    }

    /// Moves the probe's counted candidate pairs into this worker's slot.
    /// Go publishes a probe batch's count even when residual evaluation
    /// fails or the query is killed, so this runs after every probe call.
    fn drain_joined_rows(&self, probe: &mut dyn ProbeV2) {
        let rows = probe.take_joined_rows();
        if let Some((slots, id)) = &self.joined_rows {
            slots[*id]
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .add_rows(rows);
        }
    }

    /// Probes until the input ends.
    pub fn run(self, probe: &mut dyn ProbeV2, memory: &StatementMemory) {
        self.run_mode(probe, memory, None);
    }

    /// Probes the restored partition in `disk`.
    pub fn run_restored(
        self,
        probe: &mut dyn ProbeV2,
        memory: &StatementMemory,
        disk: &mut DataInDiskByChunks,
        chunk: Chunk,
    ) {
        self.run_mode(probe, memory, Some((disk, chunk)));
    }

    fn run_mode(
        self,
        probe: &mut dyn ProbeV2,
        memory: &StatementMemory,
        restored: Option<(&mut DataInDiskByChunks, Chunk)>,
    ) {
        let killed = memory.sql_killer().get_kill_event_chan();
        let result = tidb_driver_error::panic_recovery::recover_and_log(tidb_logutil::log_wait_group_panic, || {
            match self.run_inner(probe, memory, &killed, restored) {
                Ok(()) | Err(Stop::Closed) => Ok(()),
                Err(Stop::Error(error)) => Err(error),
            }
        });
        // Go `runJoinWorker`'s deferred `updateProbeStatistic`.
        if let Some((stats, start)) = &self.stats {
            stats
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .update_probe_statistic(*start, self.probe_time.get());
        }
        if let Err(error) = result {
            // A kill must still be delivered as an error. Only executor Close
            // or a dropped consumer can suppress this terminal publication.
            select_biased! {
                recv(self.close) -> _ => {},
                send(self.events, ProbeWorkerEvent::Error {
                    worker_id: self.worker_id, error,
                }) -> _ => {},
            }
        }
    }

    /// Go's scheduler keeps an idle M spinning briefly before it parks
    /// (`findRunnable`), so a chunk handed over within that window changes
    /// hands without a futex sleep and wake. A worker thread here does the
    /// same: it polls for a bounded spin before it blocks. On q09 the four
    /// handoffs per chunk of this pipeline cost 15% of the node's CPU in
    /// futex wake and park against Go's 3.4%.
    fn receive<T>(
        &self,
        channel: &Receiver<T>,
        memory: &StatementMemory,
        killed: &Receiver<()>,
    ) -> Result<Option<T>, Stop> {
        for spin in 0..RECEIVE_SPIN_ROUNDS {
            match channel.try_recv() {
                Ok(value) => return Ok(Some(value)),
                Err(TryRecvError::Disconnected) => return Ok(None),
                Err(TryRecvError::Empty) => {}
            }
            if spin % 64 == 63 {
                if !matches!(self.close.try_recv(), Err(TryRecvError::Empty)) {
                    return Err(Stop::Closed);
                }
                if !matches!(killed.try_recv(), Err(TryRecvError::Empty)) {
                    memory.check()?;
                    return Err(Stop::Closed);
                }
                std::thread::yield_now();
            } else {
                std::hint::spin_loop();
            }
        }
        select_biased! {
            recv(self.close) -> _ => Err(Stop::Closed),
            recv(killed) -> _ => {
                memory.check()?;
                Err(Stop::Closed)
            },
            recv(channel) -> value => Ok(value.ok()),
        }
    }

    fn send(
        &self,
        event: ProbeWorkerEvent,
        memory: &StatementMemory,
        killed: &Receiver<()>,
    ) -> Result<(), Stop> {
        select_biased! {
            recv(self.close) -> _ => Err(Stop::Closed),
            recv(killed) -> _ => {
                memory.check()?;
                Err(Stop::Closed)
            },
            send(self.events, event) -> result => result.map_err(|_| Stop::Closed),
        }
    }

    fn new_result(&self, memory: &StatementMemory, killed: &Receiver<()>) -> Result<Chunk, Stop> {
        let mut output = self
            .receive(&self.resources, memory, killed)?
            .ok_or(Stop::Closed)?;
        output.reset();
        Ok(output)
    }

    fn publish(
        &self,
        output: Chunk,
        memory: &StatementMemory,
        killed: &Receiver<()>,
    ) -> Result<(), Stop> {
        self.send(
            ProbeWorkerEvent::Output {
                worker_id: self.worker_id,
                chunk: output,
            },
            memory,
            killed,
        )
    }

    fn run_inner(
        &self,
        probe: &mut dyn ProbeV2,
        memory: &StatementMemory,
        killed: &Receiver<()>,
        restored: Option<(&mut DataInDiskByChunks, Chunk)>,
    ) -> Result<(), Stop> {
        self.checkpoint(memory)?;
        let mut output = self.new_result(memory, killed)?;
        let result = (|| -> Result<Chunk, Stop> {
            let (mut disk, mut restored_chunk) = match restored {
                Some((disk, chunk)) => (Some(disk), Some(chunk)),
                None => (None, None),
            };
            let mut index = 0;
            loop {
                self.checkpoint(memory)?;
                let chunk = if let Some(disk) = disk.as_mut() {
                    if index == disk.num_chunks() {
                        break;
                    }
                    let mut chunk = restored_chunk.take().expect("restored input buffer");
                    tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/ConsumeRandomPanic");
                    disk.fill_chunk(index, &mut chunk)
                        .map_err(|error| ExecError::SpillFailed(error.to_string()))?;
                    crate::trigger_intest(2)?;
                    index += 1;
                    chunk
                } else {
                    let received = self.receive(&self.input, memory, killed)?;
                    tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/ConsumeRandomPanic");
                    let Some(chunk) = received else {
                        break;
                    };
                    crate::trigger_intest(2)?;
                    chunk
                };
                // Go `processOneProbeChunk`: its time less the time spent
                // waiting to hand a full result over.
                let chunk_started = std::time::Instant::now();
                let mut wait = std::time::Duration::ZERO;
                if disk.is_some() {
                    probe.set_restored_chunk_for_probe(chunk)?;
                } else {
                    probe.set_chunk_for_probe(chunk)?;
                }
                while !probe.is_current_chunk_probe_done() {
                    self.checkpoint(memory)?;
                    let probed = probe.probe(&mut output, memory.sql_killer());
                    self.drain_joined_rows(probe);
                    probed?;
                    tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/processOneProbeChunkPanic");
                    if output.is_full() {
                        let wait_started = std::time::Instant::now();
                        self.publish(output, memory, killed)?;
                        output = self.new_result(memory, killed)?;
                        wait += wait_started.elapsed();
                    }
                }
                self.probe_time.set(
                    self.probe_time.get() + chunk_started.elapsed().saturating_sub(wait),
                );
                let mut chunk = probe
                    .take_probe_chunk()
                    .expect("successful probe retains input");
                chunk.reset();
                if disk.is_some() {
                    restored_chunk = Some(chunk);
                    continue;
                }
                self.send(
                    ProbeWorkerEvent::Input {
                        worker_id: self.worker_id,
                        chunk,
                    },
                    memory,
                    killed,
                )?;
            }
            Ok(output)
        })();
        if matches!(result, Err(Stop::Closed)) {
            return Err(Stop::Closed);
        }
        // Go flushes even after a probe error; a spill failure replaces it.
        probe.spill_remaining_probe_chunks()?;
        let output = result?;
        // Go publishes the final partial result before reporting probe completion.
        // If empty, retain this buffer for the scan instead of a needless exchange.
        let mut scan_output = if output.num_rows() > 0 {
            self.publish(output, memory, killed)?;
            None
        } else {
            Some(output)
        };
        let scan_required = probe.need_scan_row_table();
        self.send(
            ProbeWorkerEvent::ProbeDone {
                worker_id: self.worker_id,
                scan_required,
            },
            memory,
            killed,
        )?;
        if scan_required {
            self.receive(&self.scan_ready, memory, killed)?;
            self.checkpoint(memory)?;
            probe.init_for_scan_row_table();
            let mut output = match scan_output.take() {
                Some(output) => output,
                None => self.new_result(memory, killed)?,
            };
            while !probe.is_scan_row_table_done() {
                self.checkpoint(memory)?;
                probe.scan_row_table(&mut output, memory.sql_killer())?;
                crate::trigger_intest(4)?;
                if output.is_full() {
                    self.publish(output, memory, killed)?;
                    output = self.new_result(memory, killed)?;
                }
            }
            if output.num_rows() > 0 {
                self.publish(output, memory, killed)?;
            }
        }
        self.send(
            ProbeWorkerEvent::Done {
                worker_id: self.worker_id,
                collisions: probe.get_probe_collision(),
            },
            memory,
            killed,
        )
    }
}
