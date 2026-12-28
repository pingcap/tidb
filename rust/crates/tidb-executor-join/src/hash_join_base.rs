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

//! Go `pkg/executor/join/hash_join_base.go`: what the hash joins share. The
//! version 2 join takes its build side's rows from here; its probe side is in
//! `probe_stage.rs`.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_driver_error::ExecError;
use tidb_executor_internal_exec::Executor;
use tidb_goruntime::chan::{bounded, Receiver, Sender};
use tidb_goruntime::goroutine::GiveBack;
use tidb_goruntime::select_biased;
use tidb_goruntime::wait_group::WaitGroup;
use tidb_memory::Tracker;
use tidb_variable::mem_quota::StatementMemory;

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

/// Go `WaitGroupWrapper.RunWithRecover(exec, recoverFn)`: `exec` on a
/// goroutine `wg` waits for. A panic is logged and is an error to `on_end`,
/// which runs once `exec` has let go of all it held.
pub(crate) fn run_with_recover(
    wg: &Arc<WaitGroup>,
    exec: impl FnOnce() -> Result<(), ExecError> + Send + 'static,
    on_end: impl FnOnce(Result<(), ExecError>) + Send + 'static,
) {
    wg.add(1);
    let done = GiveBack::new(Arc::clone(wg), |wg| wg.done());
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
            memory,
        };
        (fetcher, workers)
    }

    /// Go `wait4BuildSide`; whether to skip the probe.
    fn wait4_build_side(
        &self,
        is_build_empty: &impl Fn() -> bool,
        can_skip_if_build_empty: bool,
    ) -> Result<bool, ExecError> {
        let skip_probe = select_biased! {
            // The join is closed.
            recv(self.hash_join_ctx.close_ch) -> _ => true,
            recv(self.build_finished) -> error => match error {
                Ok(error) => return Err(error),
                Err(_) => can_skip_if_build_empty && is_build_empty(),
            },
        };
        if skip_probe {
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
        can_skip_if_build_empty: bool,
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
            crate::trigger_intest(2)?;
            if !has_waited_for_build {
                tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/join/issue30289", |value| {
                    if value.bool() {
                        chk.reset();
                    }
                });
                if self.wait4_build_side(&is_build_empty, can_skip_if_build_empty)? {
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
        crate::issue59377_intest()?;
        crate::trigger_intest(2)?;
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
