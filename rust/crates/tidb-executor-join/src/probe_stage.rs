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

//! Go initializeForProbe, probe fetcher, Next, waitJoinWorkers and Close.
//! The initial probe chunk is fetched while the build coordinator runs.
//! The parent owns child Open/Close and the built table until this stage closes.

use std::collections::VecDeque;
use tidb_goruntime::chan::{self, Receiver as CompletionReceiver};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use tidb_goruntime::goroutine::GiveBack;
use crossbeam_channel::{bounded, select_biased, Receiver, Sender, TryRecvError, TrySendError};
use tidb_chunk::chunk::Chunk;

use super::probe_worker::{ProbeWorkerEvent, ProbeWorkerV2};
use super::HashJoinV2Exec;
use crate::joiner::JoinType;
use tidb_driver_error::ExecError;
use tidb_executor_internal_exec::Executor;
use tidb_executor_internal_exec::ExecutorMeta;
use tidb_variable::mem_quota::StatementMemory;

struct FetchRequest {
    worker_id: usize,
    chunk: Chunk,
    required_rows: usize,
}

struct FetcherHandle {
    /// Go `HashJoinCtx.finished`, read by the fetcher at each turn.
    closed: Arc<AtomicBool>,
    /// The fetcher goroutine has ended.
    finished: Arc<AtomicBool>,
    requests: Option<Sender<FetchRequest>>,
    completion: CompletionReceiver<Option<Box<dyn Executor>>>,
}

/// Go `ProbeSideTupleFetcherBase`: the fetcher goroutine's own state. It
/// alone calls the probe child, and its exit drops `inputs`, which is Go's
/// `close(probeResultCh)` for every worker.
struct ProbeFetcher {
    requests: Receiver<FetchRequest>,
    inputs: Vec<Sender<Chunk>>,
    events: chan::Sender<ProbeWorkerEvent>,
    close: Receiver<()>,
    killed: Receiver<()>,
    memory: StatementMemory,
    limit_fetch_size: bool,
    max_chunk_size: usize,
    closed: Arc<AtomicBool>,
    finished: Arc<AtomicBool>,
}

enum FetchResult {
    Chunk { worker_id: usize, chunk: Chunk },
    Eof,
    Closed,
}

pub struct ProbeStage {
    events: Option<chan::Receiver<ProbeWorkerEvent>>,
    close_signal: Option<Sender<()>>,
    scan_ready: Option<Sender<()>>,
    recycles: Vec<Sender<Chunk>>,
    inputs: Vec<Sender<Chunk>>,
    resources: VecDeque<(usize, Chunk)>,
    first_fetched: bool,
    workers: Option<Arc<tidb_goruntime::worker_pool::LanePool>>,
    fetcher: Option<FetcherHandle>,
    source: Option<Box<dyn Executor>>,
    probe_done: Vec<bool>,
    done: Vec<bool>,
    source_eof: bool,
    finished: bool,
    limit_fetch_size: bool,
    memory: StatementMemory,
    collisions: u64,
    /// Go `HashJoinCtxV2.stats` and `fetchAndProbeHashTable`'s `start`.
    stats: Option<(super::stats::SharedHashJoinRuntimeStatsV2, std::time::Instant)>,
}

impl ProbeStage {
    /// Starts one blocking worker lane per Go join worker. The factory captures
    /// an Arc-owned build state and constructs a borrowing probe inside its lane;
    /// it must call worker.run exactly once.
    pub fn new<F>(
        source: &mut Option<Box<dyn Executor>>,
        output: &ExecutorMeta,
        build: &HashJoinV2Exec,
        memory: StatementMemory,
        run: F,
    ) -> Result<Self, ExecError>
    where
        F: Fn(usize, ProbeWorkerV2, &StatementMemory) + Send + Sync + 'static,
    {
        Self::new_with_spill(source, output, build, memory, false, false, None, run)
    }

    pub fn new_with_spill<F>(
        source: &mut Option<Box<dyn Executor>>,
        output: &ExecutorMeta,
        build: &HashJoinV2Exec,
        memory: StatementMemory,
        spilled: bool,
        restored: bool,
        mut first_chunk: Option<Chunk>,
        run: F,
    ) -> Result<Self, ExecError>
    where
        F: Fn(usize, ProbeWorkerV2, &StatementMemory) + Send + Sync + 'static,
    {
        let concurrency = build.ctx.concurrency;
        assert!(concurrency > 0);
        // Go canSkipProbeIfHashTableIsEmpty / shouldLimitProbeFetchSize.
        let right_build = build.ctx.right_as_build_side;
        let skip_probe = !spilled
            && build.hash_table_context.hash_table.is_hash_table_empty()
            && match build.ctx.join_type {
                JoinType::Inner => true,
                JoinType::LeftOuter => !right_build,
                JoinType::RightOuter | JoinType::SemiJoin => right_build,
                _ => false,
            };
        let limit_fetch_size = Self::should_limit_fetch_size(build.ctx.join_type, right_build);
        let source_max_chunk_size = source
            .as_ref()
            .ok_or_else(|| ExecError::internal("probe source missing before stage start"))?
            .max_chunk_size();
        let (events_tx, events) = chan::bounded(concurrency + 1);
        let (close_signal, close) = bounded(0);
        let (scan_ready, scan) = bounded(0);
        let mut stage = Self {
            events: Some(events),
            close_signal: Some(close_signal),
            scan_ready: Some(scan_ready),
            recycles: Vec::with_capacity(concurrency),
            inputs: Vec::with_capacity(concurrency),
            resources: VecDeque::with_capacity(concurrency),
            first_fetched: first_chunk.is_some(),
            workers: Some(Arc::new(tidb_goruntime::worker_pool::LanePool::new(
                "hash-join-probe",
                concurrency,
            ))),
            fetcher: None,
            source: None,
            probe_done: vec![false; concurrency],
            done: vec![false; concurrency],
            source_eof: false,
            finished: false,
            limit_fetch_size,
            memory,
            collisions: 0,
            stats: build
                .ctx
                .stats
                .clone()
                .map(|stats| (stats, std::time::Instant::now())),
        };
        let run = Arc::new(run);
        for id in 0..concurrency {
            // Go `hash_join_base.go` `joinChkResourceCh`: `exec.NewFirstChunk`.
            let (worker, ports) = ProbeWorkerV2::new_with_events(
                id,
                output.new_first_chunk(),
                events_tx.clone().into(),
                close.clone(),
                scan.clone(),
            );
            let worker = worker
                .with_stats(stage.stats.clone())
                .with_joined_rows(build.ctx.joined_rows.clone().map(|slots| (slots, id)));
            stage.inputs.push(ports.input);
            stage.recycles.push(ports.recycle);
            if !restored && !skip_probe {
                stage.resources.push_back((
                    id,
                    first_chunk.take().unwrap_or_else(|| {
                        // Go probe fetcher: `exec.NewFirstChunk(ProbeSideExec)`.
                        tidb_executor_internal_exec::new_first_chunk(
                            source
                                .as_ref()
                                .expect("probe source missing while allocating resources")
                                .as_ref(),
                        )
                    }),
                ));
            }
            let (run, memory, errors) = (
                Arc::clone(&run),
                stage.memory.clone(),
                events_tx.clone(),
            );
            let worker_pool = stage
                .workers
                .as_ref()
                .expect("probe worker pool installed")
                .clone();
            worker_pool
                .submit(move || {
                    let result = tidb_driver_error::panic_recovery::recover_worker_panic(|| {
                        run(id, worker, &memory);
                        Ok(())
                    });
                    if let Err(error) = result {
                        let _ = errors.send(ProbeWorkerEvent::Error { worker_id: id, error });
                    }
                })
                .map_err(|_| ExecError::internal("hash join probe worker pool stopped"))?;
        }
        if skip_probe || restored {
            stage.finish_fetch();
            return Ok(stage);
        }

        // Go `startProbeFetcher`: one goroutine runs `fetchProbeSideChunks`.
        let fetch_source = source
            .take()
            .ok_or_else(|| ExecError::internal("probe source missing for fetcher"))?;
        let (requests_tx, requests_rx) = bounded(concurrency);
        // Closing the stage can wait for a child blocked on another session
        // on this SQL worker. Suspend only the caller until the child returns.
        let (completion_tx, completion_rx) = tidb_goruntime::chan::bounded(1);
        let closed = Arc::new(AtomicBool::new(false));
        let finished = Arc::new(AtomicBool::new(false));
        let fetcher = ProbeFetcher {
            requests: requests_rx,
            inputs: stage.inputs.clone(),
            events: events_tx.clone(),
            close: close.clone(),
            killed: stage.memory.sql_killer().get_kill_event_chan(),
            memory: stage.memory.clone(),
            limit_fetch_size: stage.limit_fetch_size,
            max_chunk_size: source_max_chunk_size,
            closed: Arc::clone(&closed),
            finished: Arc::clone(&finished),
        };
        // The fetcher's hold on the probe child: however the fetcher ends
        // (or when its goroutine never starts), the child goes back.
        let held = GiveBack::new(fetch_source, move |source| {
            let _ = completion_tx.send(Some(source));
        });
        stage.fetcher = Some(FetcherHandle {
            closed,
            finished,
            requests: Some(requests_tx),
            completion: completion_rx,
        });
        tidb_goruntime::goroutine::go(move || fetcher.run(held))
            .map_err(|error| ExecError::internal(format!("hash join probe fetcher creation failure: {error}")))?;
        Ok(stage)
    }

    pub fn should_limit_fetch_size(join_type: JoinType, right_build: bool) -> bool {
        matches!(
            (join_type, right_build),
            (JoinType::LeftOuter, true) | (JoinType::RightOuter, false)
        )
    }

    fn finish_fetch(&mut self) {
        self.source_eof = true;
        self.resources.clear();
        self.inputs.clear();
        if let Some(fetcher) = self.fetcher.as_mut() {
            fetcher.requests.take();
            fetcher.closed.store(true, Ordering::SeqCst);
        }
    }

    fn request_fetch(
        &self,
        request: FetchRequest,
        killed: &Receiver<()>,
    ) -> Result<bool, ExecError> {
        let Some(fetcher) = self.fetcher.as_ref() else {
            return Ok(false);
        };
        if fetcher.finished.load(Ordering::SeqCst) {
            return Ok(false);
        }
        let Some(requests) = fetcher.requests.as_ref() else {
            return Ok(false);
        };
        let sent = select_biased! {
            recv(killed) -> _ => {
                self.memory.check()?;
                Err(ExecError::internal("probe kill event without a kill reason"))
            },
            send(requests, request) -> result => Ok(result.is_ok()),
        }?;
        if !sent {
            return Ok(false);
        }
        Ok(!fetcher.finished.load(Ordering::SeqCst))
    }

    /// Go Next: reset the caller's chunk, swap a result's columns into it,
    /// and recycle the old columns. RequiredRows is a fetch hint for preserved
    /// probe-side outer joins, as in Go; it does not split join-result chunks.
    pub fn next(&mut self, output: &mut Chunk) -> Result<(), ExecError> {
        output.reset();
        if self.finished {
            return Ok(());
        }
        let result = tidb_driver_error::panic_recovery::recover_worker_panic(|| self.next_inner(output));
        if result.is_err() {
            // Preserve the original error; Close only drains and joins workers.
            let _ = self.close();
        }
        result
    }

    fn next_inner(&mut self, output: &mut Chunk) -> Result<(), ExecError> {
        let killed = self.memory.sql_killer().get_kill_event_chan();
        loop {
            self.memory.check()?;
            // Admit returned input resources before the next output event, so
            // a prolific worker cannot starve other lanes of source chunks.
            if let Some((id, chunk)) = self.resources.pop_front() {
                if std::mem::take(&mut self.first_fetched) {
                    if chunk.num_rows() == 0 {
                        self.finish_fetch();
                    } else if let Some(input) = self.inputs.get(id) {
                        match input.try_send(chunk) {
                            Ok(()) | Err(TrySendError::Disconnected(_)) => {}
                            Err(TrySendError::Full(_)) => {
                                return Err(ExecError::internal(
                                    "probe resource returned before input was consumed",
                                ))
                            }
                        }
                    }
                } else if !self.request_fetch(
                    FetchRequest {
                        worker_id: id,
                        chunk,
                        required_rows: output.required_rows(),
                    },
                    &killed,
                )? {
                    self.finish_fetch();
                }
            }
            let events = self.events.as_ref().expect("active stage has a receiver");
            let event = match events.try_recv() {
                Ok(event) => event,
                Err(TryRecvError::Empty) if !self.resources.is_empty() => continue,
                Err(TryRecvError::Empty) => {
                    // Workers publish their kill errors. Suspend only this
                    // session and keep kill priority over a concurrent result.
                    let event = events.recv();
                    self.memory.check()?;
                    if !matches!(killed.try_recv(), Err(TryRecvError::Empty)) {
                        self.memory.check()?;
                        return Err(ExecError::internal("probe kill event without a kill reason"));
                    }
                    event.map_err(|_| ExecError::internal("probe workers exited without completion"))?
                }
                Err(TryRecvError::Disconnected) => {
                    return Err(ExecError::internal(
                        "probe workers exited without completion",
                    ))
                }
            };
            match event {
                ProbeWorkerEvent::Input { worker_id, chunk } => {
                    if !self.source_eof {
                        if !self.request_fetch(
                            FetchRequest {
                                worker_id,
                                chunk,
                                required_rows: output.required_rows(),
                            },
                            &killed,
                        )? {
                            self.finish_fetch();
                        }
                    }
                }
                ProbeWorkerEvent::Output {
                    worker_id,
                    mut chunk,
                } => {
                    output.swap_columns(&mut chunk);
                    match self.recycles[worker_id].try_send(chunk) {
                        Ok(()) | Err(TrySendError::Disconnected(_)) => {}
                        Err(TrySendError::Full(_)) => {
                            return Err(ExecError::internal("probe output resource returned twice"))
                        }
                    }
                    // The final partial output may outlive its finished worker.
                    return Ok(());
                }
                ProbeWorkerEvent::ProbeDone { worker_id, .. } => {
                    self.probe_done[worker_id] = true;
                    if self.probe_done.iter().all(|&done| done) {
                        self.scan_ready.take(); // broadcast the global probe barrier
                    }
                }
                ProbeWorkerEvent::Done {
                    worker_id,
                    collisions,
                } => {
                    self.done[worker_id] = true;
                    self.collisions += collisions;
                    if self.done.iter().all(|&done| done) {
                        // Go `waitJoinWorkers`.
                        if let Some((stats, start)) = self.stats.take() {
                            stats
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .finish_probe(start, self.collisions);
                        }
                        self.close()?;
                        return Ok(());
                    }
                }
                ProbeWorkerEvent::Error { error, .. }
                | ProbeWorkerEvent::FetcherError { error } => return Err(error),
                ProbeWorkerEvent::FetcherDone => self.finish_fetch(),
            }
        }
    }

    /// Close wakes every queue/barrier wait before joining, then drops buffers.
    /// The parent may release the built table and close children after this.
    pub fn close(&mut self) -> Result<(), ExecError> {
        self.close_signal.take();
        // A worker or the fetcher can be blocked publishing to a full queue.
        // Disconnect before joining either, including on early LIMIT.
        drop(self.events.take());
        self.scan_ready.take();
        self.finish_fetch();
        let mut error = None;
        // The lane handle owns this stage's worker admissions. Dropping it
        // waits for all queued/running workers, then returns the persistent
        // lane set to the process-wide registry for the next join.
        drop(self.workers.take());
        if let Some(fetcher) = self.fetcher.take() {
            match fetcher.completion.recv() {
                Ok(source) => {
                    self.source = source;
                    if self.source.is_none() {
                        error.get_or_insert_with(|| {
                            ExecError::internal("hash join probe fetcher lost its source")
                        });
                    }
                }
                Err(_) => {
                    error.get_or_insert_with(|| {
                        ExecError::internal("hash join probe fetcher exited without completion")
                    });
                }
            }
        }
        self.recycles.clear();
        self.finished = true;
        error.map_or(Ok(()), Err)
    }

    pub fn collisions(&self) -> u64 {
        self.collisions
    }

    pub fn is_finished(&self) -> bool {
        self.finished
    }

    /// Returns the probe child after the fetcher has been joined by `close`.
    pub fn take_source(&mut self) -> Option<Box<dyn Executor>> {
        self.source.take()
    }
}

impl Drop for ProbeStage {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

impl ProbeFetcher {
    /// Go `fetchProbeSideChunks`, run by the fetcher goroutine, with
    /// `handleProbeSideFetcherPanic` at its exit.
    fn run(self, mut held: GiveBack<Box<dyn Executor>>) {
        let source = held.get_mut().as_mut();
        let result =
            tidb_driver_error::panic_recovery::recover_worker_panic(|| self.fetch_probe_side_chunks(source));
        match result {
            Ok(true) => self.report_done(),
            Ok(false) => {}
            Err(error) => self.report_error(error),
        }
        self.finished.store(true, Ordering::SeqCst);
        // Go closes every worker's probeResultCh, then the goroutine ends
        // and the probe child is free again.
        let Self { inputs, .. } = self;
        drop(inputs);
        drop(held);
    }

    /// Returns whether the probe child reached its end.
    fn fetch_probe_side_chunks(&self, source: &mut dyn Executor) -> Result<bool, ExecError> {
        loop {
            if self.is_closed() {
                return Ok(false);
            }
            let request = select_biased! {
                recv(self.close) -> _ => return Ok(false),
                recv(self.requests) -> request => match request {
                    Ok(request) => request,
                    Err(_) => return Ok(false),
                },
            };
            match self.fetch_one(source, request)? {
                FetchResult::Chunk { worker_id, chunk } => {
                    if !self.send_input(worker_id, chunk)? {
                        return Ok(false);
                    }
                }
                FetchResult::Eof => return Ok(true),
                FetchResult::Closed => return Ok(false),
            }
        }
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    fn fetch_one(
        &self,
        source: &mut dyn Executor,
        mut request: FetchRequest,
    ) -> Result<FetchResult, ExecError> {
        if self.is_closed() {
            return Ok(FetchResult::Closed);
        }
        let result = tidb_driver_error::panic_recovery::recover_worker_panic(|| {
            if self.is_closed() {
                return Ok(FetchResult::Closed);
            }
            self.memory.check()?;
            if self.limit_fetch_size {
                request
                    .chunk
                    .set_required_rows(request.required_rows as isize, self.max_chunk_size);
            }
            let fetched = source.next(&mut request.chunk);
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/ConsumeRandomPanic");
            fetched?;
            crate::trigger_intest(2)?;
            self.memory.check()?;
            if self.is_closed() {
                Ok(FetchResult::Closed)
            } else if request.chunk.num_rows() == 0 {
                Ok(FetchResult::Eof)
            } else {
                Ok(FetchResult::Chunk {
                    worker_id: request.worker_id,
                    chunk: request.chunk,
                })
            }
        });
        result
    }

    fn report_done(&self) {
        let _ = self.events.send(ProbeWorkerEvent::FetcherDone);
    }

    fn report_error(&self, error: ExecError) {
        let _ = self.events.send(ProbeWorkerEvent::FetcherError { error });
    }

    fn send_input(&self, worker_id: usize, chunk: Chunk) -> Result<bool, ExecError> {
        let Some(input) = self.inputs.get(worker_id) else {
            return Ok(false);
        };
        select_biased! {
            recv(self.close) -> _ => Ok(false),
            recv(self.killed) -> _ => {
                self.memory.check()?;
                Err(ExecError::internal("probe kill event without a kill reason"))
            },
            // A worker drops its input while unwinding, before its recovered
            // error reaches the result channel. Stop fetching and let that
            // worker report the original error instead of racing it with a
            // secondary channel-disconnection error.
            send(input, chunk) -> result => Ok(result.is_ok()),
        }
    }
}

#[cfg(test)]
mod fetch_progress;
