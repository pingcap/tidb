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

//! Go `pkg/executor/join/hash_join_base.go`: what the hash joins
//! share.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tidb_chunk::chunk::Chunk;
use tidb_driver_error::ExecError;
use tidb_executor_internal_exec::Executor;
use tidb_goruntime::chan::{bounded, Receiver, Sender};
use tidb_goruntime::goroutine::GiveBack;
use tidb_goruntime::select_biased;
use tidb_goruntime::wait_group::WaitGroup;
use tidb_memory::Tracker;
use tidb_variable::mem_quota::StatementMemory;

use crate::hash_join_v2::{issue59377_intest, trigger_intest};

/// Go `hashjoinWorkerResult`: joined rows, and where their chunk goes back.
pub(crate) struct HashJoinWorkerResult {
    pub(crate) chk: Chunk,
    pub(crate) src: Sender<Chunk>,
}

/// Go `hashJoinCtxBase`: what the goroutines of one run of a join share.
#[derive(Clone)]
pub(crate) struct HashJoinCtxBase {
    /// Go `joinResultCh`, closed once every goroutine has dropped its context.
    pub(crate) join_result_ch: Sender<Result<HashJoinWorkerResult, ExecError>>,
    /// Go `closeCh`.
    pub(crate) close_ch: Receiver<()>,
    /// Go `finished`: the join needs no more rows.
    pub(crate) finished: Arc<AtomicBool>,
}

impl HashJoinCtxBase {
    /// Go `joinResultCh <- &hashjoinWorkerResult{err: err}`.
    pub(crate) fn send_error(&self, error: ExecError) {
        let _ = self.join_result_ch.send(Err(error));
    }
}

/// The goroutines of a join being read, as its consumer sees them.
pub(crate) struct HashJoinRun {
    /// Go `closeCh`.
    close_ch: Sender<()>,
    finished: Arc<AtomicBool>,
    join_result_ch: Receiver<Result<HashJoinWorkerResult, ExecError>>,
    /// Go `ProbeSideTupleFetcher.requiredRows`.
    pub(crate) required_rows: Arc<AtomicUsize>,
    /// Go `waiterWg`.
    pub(crate) waiter_wg: Arc<WaitGroup>,
    /// The children on their way back.
    children: (Sender<(usize, Box<dyn Executor>)>, Receiver<(usize, Box<dyn Executor>)>),
}

impl HashJoinRun {
    /// Go `initializeForProbe`'s channels for `concurrency` workers.
    pub(crate) fn new(concurrency: usize, required_rows: usize) -> (HashJoinCtxBase, Self) {
        let (close_tx, close_ch) = bounded(0);
        let (join_result_tx, join_result_ch) = bounded(concurrency + 1);
        let finished = Arc::new(AtomicBool::new(false));
        let base = HashJoinCtxBase { join_result_ch: join_result_tx, close_ch, finished: Arc::clone(&finished) };
        let run = Self {
            close_ch: close_tx,
            finished,
            join_result_ch,
            required_rows: Arc::new(AtomicUsize::new(required_rows)),
            waiter_wg: Arc::new(WaitGroup::new()),
            children: bounded(2),
        };
        (base, run)
    }

    /// Lends a child to a goroutine, which gives it back when it ends.
    pub(crate) fn lend_child(
        &self,
        children: &mut [Option<Box<dyn Executor>>; 2],
        index: usize,
    ) -> Result<GiveBack<Box<dyn Executor>>, ExecError> {
        let child = children[index].take().ok_or_else(|| ExecError::internal("a hash join has lost a child"))?;
        let back = self.children.0.clone();
        Ok(GiveBack::new(child, move |child| {
            let _ = back.send((index, child));
        }))
    }

    /// Go `Next` of a prepared join.
    pub(crate) fn next(&self, req: &mut Chunk) -> Result<(), ExecError> {
        self.required_rows.store(req.required_rows(), Ordering::SeqCst);
        match self.join_result_ch.recv() {
            Err(_) => Ok(()),
            Ok(Err(error)) => {
                self.finished.store(true, Ordering::SeqCst);
                Err(error)
            }
            Ok(Ok(HashJoinWorkerResult { mut chk, src })) => {
                req.swap_columns(&mut chk);
                let _ = src.send(chk);
                Ok(())
            }
        }
    }

    /// Go `Close` of a prepared join: ends the goroutines and takes back the
    /// children they were lent.
    pub(crate) fn close(self, lent: &mut [Option<Box<dyn Executor>>; 2]) {
        let Self { close_ch, finished, join_result_ch, waiter_wg, children, .. } = self;
        drop(close_ch);
        finished.store(true, Ordering::SeqCst);
        drop(join_result_ch);
        waiter_wg.wait();
        while let Ok((index, child)) = children.1.try_recv() {
            lent[index] = Some(child);
        }
    }
}

/// Go `wg.Add(1)`, with the `wg.Done()` its end brings.
pub(crate) fn added(wg: &Arc<WaitGroup>) -> GiveBack<Arc<WaitGroup>> {
    wg.add(1);
    GiveBack::new(Arc::clone(wg), |wg| wg.done())
}

/// Go `WaitGroupWrapper.RunWithRecover(exec, recoverFn)`: `exec` on a
/// goroutine `wg` waits for. A panic is logged and is an error to `on_end`,
/// which runs once `exec` has let go of all it held.
pub(crate) fn run_with_recover(
    wg: &Arc<WaitGroup>,
    exec: impl FnOnce() -> Result<(), ExecError> + Send + 'static,
    on_end: impl FnOnce(Result<(), ExecError>) + Send + 'static,
) {
    let done = added(wg);
    let span = tidb_tracing::current_span();
    drop(tidb_goruntime::goroutine::spawn(move || {
        let _done = done;
        let _span = tidb_tracing::with_thread_span(span);
        on_end(tidb_driver_error::panic_recovery::recover_and_log(tidb_logutil::log_wait_group_panic, exec));
    }));
}

/// Go `probeChkResource`: an empty chunk for the probe side's rows, and the
/// worker they are for.
pub(crate) struct ProbeChkResource {
    pub(crate) chk: Chunk,
    pub(crate) dest: usize,
}

/// Go `probeSideTupleFetcherBase`: reads the probe side for every worker. Its
/// end closes the workers' `probe_result_chs`.
pub(crate) struct ProbeSideTupleFetcherBase {
    pub(crate) hash_join_ctx: HashJoinCtxBase,
    /// Go `ProbeSideExec`, which the join has back when the fetcher ends.
    pub(crate) probe_side_exec: GiveBack<Box<dyn Executor>>,
    pub(crate) probe_chk_resource_ch: Receiver<ProbeChkResource>,
    pub(crate) probe_result_chs: Vec<Sender<Chunk>>,
    /// Go `requiredRows`: how many rows the join's parent wants.
    pub(crate) required_rows: Arc<AtomicUsize>,
    /// Go `buildFinished`: disconnected when the build side is built, after
    /// its error if it has one.
    pub(crate) build_finished: Receiver<ExecError>,
    /// Go `buildSuccess`: the build side was built, and the fetcher knows.
    pub(crate) build_success: Arc<AtomicBool>,
    pub(crate) memory: StatementMemory,
}

/// Go `probeWorkerBase`'s channels for one worker.
pub(crate) struct ProbeWorkerChannels {
    pub(crate) probe_chk_resource_ch: Sender<ProbeChkResource>,
    pub(crate) probe_result_ch: Receiver<Chunk>,
}

impl ProbeSideTupleFetcherBase {
    /// Go `initializeForProbeBase` and `probeWorkerBase.initializeForProbe`.
    pub(crate) fn initialize_for_probe(
        concurrency: usize,
        hash_join_ctx: HashJoinCtxBase,
        probe_side_exec: GiveBack<Box<dyn Executor>>,
        required_rows: Arc<AtomicUsize>,
        build_finished: Receiver<ExecError>,
        memory: StatementMemory,
    ) -> (Self, Vec<ProbeWorkerChannels>) {
        let (resource_tx, probe_chk_resource_ch) = bounded(concurrency);
        let mut probe_result_chs = Vec::with_capacity(concurrency);
        let workers = (0..concurrency)
            .map(|dest| {
                let (probe_tx, probe_result_ch) = bounded(1);
                probe_result_chs.push(probe_tx);
                let chk = probe_side_exec.get().new_first_chunk();
                let _ = resource_tx.send(ProbeChkResource { chk, dest });
                ProbeWorkerChannels { probe_chk_resource_ch: resource_tx.clone(), probe_result_ch }
            })
            .collect();
        let fetcher = Self {
            hash_join_ctx,
            probe_side_exec,
            probe_chk_resource_ch,
            probe_result_chs,
            required_rows,
            build_finished,
            build_success: Arc::default(),
            memory,
        };
        (fetcher, workers)
    }

    /// Go `wait4BuildSide`; whether to skip the probe.
    fn wait4_build_side(
        &self,
        is_build_empty: &impl Fn() -> bool,
        check_spill: &impl Fn() -> bool,
        can_skip_if_build_empty: bool,
        need_scan_after_probe_done: bool,
    ) -> Result<bool, ExecError> {
        let skip_probe = select_biased! {
            // The join is closed.
            recv(self.hash_join_ctx.close_ch) -> _ => true,
            recv(self.build_finished) -> error => {
                if let Ok(error) = error {
                    return Err(error);
                }
                self.build_success.store(true, Ordering::SeqCst);
                // A build side that is empty because it was spilled is not
                // empty.
                can_skip_if_build_empty && is_build_empty() && !check_spill()
            },
        };
        // The rows of the hash table are still scanned without the probe.
        if skip_probe && !need_scan_after_probe_done {
            self.hash_join_ctx.finished.store(true, Ordering::SeqCst);
        }
        Ok(skip_probe)
    }

    /// Go `getProbeSideResource`.
    fn get_probe_side_resource(
        &self,
        should_limit_probe_fetch_size: bool,
        max_chunk_size: usize,
    ) -> Option<ProbeChkResource> {
        if self.hash_join_ctx.finished.load(Ordering::SeqCst) {
            return None;
        }
        let mut resource = select_biased! {
            recv(self.hash_join_ctx.close_ch) -> _ => None,
            recv(self.probe_chk_resource_ch) -> resource => resource.ok(),
        }?;
        if should_limit_probe_fetch_size {
            let required = self.required_rows.load(Ordering::SeqCst);
            resource.chk.set_required_rows(isize::try_from(required).unwrap_or(isize::MAX), max_chunk_size);
        }
        Some(resource)
    }

    /// Go `fetchProbeSideChunks`: gives the probe side's chunks to the
    /// workers. The first one is read before the build side is waited for.
    pub(crate) fn fetch_probe_side_chunks(
        mut self,
        max_chunk_size: usize,
        is_build_empty: impl Fn() -> bool,
        check_spill: impl Fn() -> bool,
        can_skip_if_build_empty: bool,
        need_scan_after_probe_done: bool,
        should_limit_probe_fetch_size: bool,
    ) -> Result<(), ExecError> {
        let mut has_waited_for_build = false;
        while let Some(ProbeChkResource { mut chk, dest }) =
            self.get_probe_side_resource(should_limit_probe_fetch_size, max_chunk_size)
        {
            let fetched = self.probe_side_exec.get_mut().next(&mut chk);
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/ConsumeRandomPanic");
            fetched?;
            self.memory.check()?;
            trigger_intest(2)?;
            if !has_waited_for_build {
                tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/join/issue30289", |value| {
                    if value.bool() {
                        chk.reset();
                    }
                });
                if self.wait4_build_side(
                    &is_build_empty,
                    &check_spill,
                    can_skip_if_build_empty,
                    need_scan_after_probe_done,
                )? {
                    return Ok(());
                }
                has_waited_for_build = true;
            }
            if chk.num_rows() == 0 || self.probe_result_chs[dest].send(chk).is_err() {
                return Ok(());
            }
        }
        Ok(())
    }
}

/// The joined rows of a worker: Go's `joinResult` on its way through
/// `joinResultCh` and back through `joinChkResourceCh`.
pub(crate) struct ProbeWorkerOutput {
    pub(crate) base: HashJoinCtxBase,
    pub(crate) memory: StatementMemory,
    /// Go `joinChkResourceCh`.
    join_chk_resource_ch: (Sender<Chunk>, Receiver<Chunk>),
    /// Go `joinResult.chk`, while the worker has it.
    join_chk: Option<Chunk>,
    /// Go `waitTime`: how long the worker waited for its parent.
    pub(crate) wait_time: Duration,
}

impl ProbeWorkerOutput {
    /// A worker's output through `base`, with its first chunk.
    pub(crate) fn new(base: HashJoinCtxBase, memory: StatementMemory, join_chk: Chunk) -> Self {
        Self {
            base,
            memory,
            join_chk_resource_ch: bounded(1),
            join_chk: Some(join_chk),
            wait_time: Duration::ZERO,
        }
    }

    /// The chunk joined rows go to.
    pub(crate) fn chk(&mut self) -> &mut Chunk {
        self.join_chk.as_mut().expect("a worker joins rows into a chunk")
    }

    /// Go `getNewJoinResult`; false when the join is closed.
    pub(crate) fn get_new_join_result(&mut self) -> bool {
        if self.join_chk.is_none() {
            self.join_chk = select_biased! {
                recv(self.base.close_ch) -> _ => None,
                recv(self.join_chk_resource_ch.1) -> chk => chk.ok(),
            };
        }
        self.join_chk.is_some()
    }

    /// Go `joinResultCh <- joinResult`.
    pub(crate) fn send(&mut self) -> bool {
        let Some(chk) = self.join_chk.take() else {
            return false;
        };
        self.base
            .join_result_ch
            .send(Ok(HashJoinWorkerResult { chk, src: self.join_chk_resource_ch.0.clone() }))
            .is_ok()
    }

    /// Go's last send of a worker: what its chunk still holds.
    pub(crate) fn send_rest(&mut self) {
        if self.join_chk.as_ref().is_some_and(|chk| chk.num_rows() > 0) {
            self.send();
        }
    }

    /// Go `sendingResult`.
    pub(crate) fn sending_result(&mut self) -> bool {
        let start = Instant::now();
        let ok = self.send() && self.get_new_join_result();
        self.wait_time += start.elapsed();
        ok
    }

    /// Go `sendingResultAndCheckSignal`, when the chunk is full; false when
    /// the join is closed.
    pub(crate) fn sending_result_and_check_signal(&mut self) -> Result<bool, ExecError> {
        if !self.chk().is_full() {
            return Ok(true);
        }
        if !self.sending_result() {
            return Ok(false);
        }
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/executor/join/killedBeforeSendingResultSignalCheck",
            |value| {
                if value.bool() {
                    self.memory.sql_killer().send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);
                }
            },
        );
        self.memory.check()?;
        Ok(true)
    }
}

/// Where [`fetch_build_side_rows`] gets its chunks and leaves them.
pub(crate) trait BuildSideRows {
    type Error: From<ExecError>;

    /// Go `checkAndSpillRowTableIfNeeded`, which v1 calls without a helper.
    fn check_and_spill_row_table_if_needed(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Go `hashJoinCtx.finished`: the join needs no more rows.
    fn finished(&self) -> bool {
        false
    }

    /// Go `ChunkAllocPool.Alloc`.
    fn alloc(&mut self, build_side_exec: &dyn Executor) -> Result<Chunk, Self::Error>;

    /// Go `chkCh <- chk`.
    fn send(&mut self, chunk: Chunk) -> Result<(), Self::Error>;
}

/// Go `buildWorkerBase.fetchBuildSideRows`: hands every chunk of the build
/// side to `rows`.
pub(crate) fn fetch_build_side_rows<R: BuildSideRows>(
    build_side_exec: &mut dyn Executor,
    memory: &StatementMemory,
    tracker: &Arc<Tracker>,
    rows: &mut R,
) -> Result<(), R::Error> {
    let mut injected = Ok(());
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/join/issue30289", |value| {
        if value.bool() {
            injected = Err(ExecError::internal("issue30289 build return error"));
        }
    });
    injected?;
    let mut stop = false;
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/join/issue42662_1", |value| {
        if value.bool() {
            if memory.session_tracker().session_id.load(std::sync::atomic::Ordering::SeqCst) != 0 {
                // consume 170MB memory, this sql should be tracked into MemoryTop1Tracker
                let _ = tracker.consume(170 * 1024 * 1024);
            }
            stop = true;
        }
    });
    if stop {
        return Ok(());
    }
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/join/issue51998", |value| {
        if value.bool() {
            tidb_goruntime::proc::sleep(std::time::Duration::from_secs(2));
        }
    });
    loop {
        rows.check_and_spill_row_table_if_needed()?;
        issue59377_intest()?;
        trigger_intest(2)?;
        if rows.finished() {
            return Ok(());
        }
        let mut chunk = rows.alloc(build_side_exec)?;
        let mut fetched = build_side_exec.next(&mut chunk);
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/join/issue51998", |value| {
            if value.bool() {
                fetched = Err(ExecError::internal("issue51998 build return error"));
            }
        });
        fetched?;
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/errorFetchBuildSideRowsMockOOMPanic");
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/ConsumeRandomPanic");
        if chunk.num_rows() == 0 {
            return Ok(());
        }
        rows.send(chunk)?;
    }
}

#[cfg(test)]
mod progress;
