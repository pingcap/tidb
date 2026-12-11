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

//! Go `unionexec.UnionExec` (`pkg/executor/unionexec/union.go`).

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use tidb_goruntime::goroutine::GoHandle;

use crossbeam_channel::{bounded, select_biased, Receiver, Sender};
use tidb_goruntime::goroutine::GiveBack;

use crate::{ExecError, Executor, ExecutorMeta};
use tidb_chunk::chunk::Chunk;
use tidb_datatype::FieldType;
use tidb_expr::schema::Schema;

/// Go `UnionExec`: pulls all its children's output. Its `resultPuller`
/// workers take children from `childIDChan` one at a time, each filling its
/// own result chunk, which `Next` swaps into the parent's chunk; so the rows
/// of different children interleave, and a child never sees the parent's
/// chunk.
pub struct UnionExec {
    meta: ExecutorMeta,
    /// A child is `None` while a puller holds it: Go's `resultPuller` takes
    /// a child ID from `childIDChan` and is then the only one to call that
    /// child, until `Close` has waited for every puller.
    children: Vec<Option<Box<dyn Executor>>>,
    /// Go `childIDChan`, carrying the child itself; `Close` takes back the
    /// children no puller reached.
    child_ids: Option<Receiver<(usize, Box<dyn Executor>)>>,
    /// The children the pullers give back.
    child_back: Option<Receiver<(usize, Box<dyn Executor>)>>,
    concurrency: usize,

    stop_fetch_data: Arc<AtomicBool>,
    /// Go `finished`: closing it (dropping the sender) stops the workers.
    finished: Option<Sender<()>>,
    finished_rx: Option<Receiver<()>>,
    resource_pools: Vec<Sender<Chunk>>,
    result_pool: Option<Receiver<UnionWorkerResult>>,
    workers: Vec<GoHandle<()>>,
    initialized: bool,
    /// Go `mu.maxOpenedChildID`.
    max_opened_child_id: Arc<Mutex<i64>>,
    /// Go `childInFlightForTest`.
    child_in_flight_for_test: Arc<std::sync::atomic::AtomicI32>,
}

/// Go `unionWorkerResult`.
struct UnionWorkerResult {
    chk: Option<Chunk>,
    err: Option<ExecError>,
    src: usize,
}

impl UnionExec {
    /// Go `buildUnionAll`: `Concurrency` is `UnionConcurrency()`.
    pub fn new(meta: ExecutorMeta, children: Vec<Box<dyn Executor>>, concurrency: usize) -> Self {
        Self {
            meta,
            children: children.into_iter().map(Some).collect(),
            child_ids: None,
            child_back: None,
            concurrency,
            stop_fetch_data: Arc::new(AtomicBool::new(false)),
            finished: None,
            finished_rx: None,
            resource_pools: Vec::new(),
            result_pool: None,
            workers: Vec::new(),
            initialized: false,
            max_opened_child_id: Arc::new(Mutex::new(-1)),
            child_in_flight_for_test: Arc::default(),
        }
    }

    fn initialize(&mut self) -> Result<(), ExecError> {
        if self.concurrency > self.children.len() {
            self.concurrency = self.children.len();
        }
        let Some(finished) = self.finished_rx.clone() else {
            return Err(ExecError::internal("UnionExec.Next before Open"));
        };
        let (result_tx, result_rx) = bounded(self.concurrency);
        self.result_pool = Some(result_rx);
        // Go's `NewFirstChunk(e.Children(0))`, before a puller takes child 0.
        let firsts: Vec<Chunk> = {
            let child = self.children[0]
                .as_deref()
                .expect("the union owns its children before the pullers start");
            (0..self.concurrency)
                .map(|_| tidb_executor_internal_exec::new_first_chunk(child))
                .collect()
        };
        let (child_id_tx, child_id_rx) = bounded(self.children.len());
        for (child_id, child) in self.children.iter_mut().enumerate() {
            let child = child
                .take()
                .expect("the union owns its children before the pullers start");
            child_id_tx
                .send((child_id, child))
                .expect("childIDChan holds every child");
        }
        drop(child_id_tx);
        let (child_back_tx, child_back_rx) = bounded(self.children.len());
        self.child_ids = Some(child_id_rx.clone());
        self.child_back = Some(child_back_rx);
        for (worker_id, first) in firsts.into_iter().enumerate() {
            let (resource_tx, resource_rx) = bounded(1);
            resource_tx
                .send(first)
                .expect("a fresh resource pool has room");
            self.resource_pools.push(resource_tx.clone());
            let puller = ResultPuller {
                worker_id,
                child_back: child_back_tx.clone(),
                child_ids: child_id_rx.clone(),
                resource_pool: (resource_tx, resource_rx),
                result_pool: result_tx.clone(),
                finished: finished.clone(),
                stop_fetch_data: Arc::clone(&self.stop_fetch_data),
                max_opened_child_id: Arc::clone(&self.max_opened_child_id),
                concurrency: self.concurrency,
                child_in_flight_for_test: Arc::clone(&self.child_in_flight_for_test),
            };
            // Go's `go e.resultPuller(ctx, i)` inherits the statement's
            // profiler labels.
            let spawned = tidb_goruntime::goroutine::go(move || puller.run());
            match spawned {
                Ok(handle) => self.workers.push(handle),
                Err(error) => {
                    self.stop_fetch_data.store(true, Ordering::SeqCst);
                    return Err(ExecError::internal(format!(
                        "union thread creation failure: {error}"
                    )));
                }
            }
        }
        Ok(())
    }
}

/// Go `resultPuller`'s state: one worker of the union.
struct ResultPuller {
    worker_id: usize,
    child_back: Sender<(usize, Box<dyn Executor>)>,
    child_ids: Receiver<(usize, Box<dyn Executor>)>,
    resource_pool: (Sender<Chunk>, Receiver<Chunk>),
    result_pool: Sender<UnionWorkerResult>,
    finished: Receiver<()>,
    stop_fetch_data: Arc<AtomicBool>,
    max_opened_child_id: Arc<Mutex<i64>>,
    concurrency: usize,
    child_in_flight_for_test: Arc<std::sync::atomic::AtomicI32>,
}

const ISSUE21441: &str = "github.com/pingcap/tidb/pkg/executor/unionexec/issue21441";

impl ResultPuller {
    /// Go `resultPuller`, its recovered panic sent as the worker's error.
    fn run(self) {
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| self.pull())) {
            let message = payload
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| payload.downcast_ref::<&str>().copied())
                .unwrap_or("resultPuller panicked");
            self.stop_fetch_data.store(true, Ordering::SeqCst);
            let _ = self.send_result(UnionWorkerResult {
                chk: None,
                err: Some(ExecError::internal(message.to_owned())),
                src: self.worker_id,
            });
        }
    }

    fn pull(&self) {
        tidb_failpoint::eval(
            "github.com/pingcap/tidb/pkg/executor/unionexec/pauseUnionExecResultPuller",
        );
        for (child_id, child) in &self.child_ids {
            {
                let mut max_opened = self
                    .max_opened_child_id
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                *max_opened = (*max_opened).max(child_id as i64);
            }
            // The puller's hold on the child: however the puller leaves it,
            // the child goes back to the union.
            let child_back = self.child_back.clone();
            let mut child = GiveBack::new(child, move |child| {
                let _ = child_back.send((child_id, child));
            });
            let child = child.get_mut();
            if let Err(err) = child.open() {
                self.stop_fetch_data.store(true, Ordering::SeqCst);
                let result = UnionWorkerResult {
                    chk: None,
                    err: Some(err),
                    src: self.worker_id,
                };
                if !self.send_result(result) {
                    return;
                }
            }
            tidb_failpoint::inject(ISSUE21441, |_| {
                self.child_in_flight_for_test.fetch_add(1, Ordering::SeqCst);
            });
            loop {
                if self.stop_fetch_data.load(Ordering::SeqCst) {
                    return;
                }
                let mut chk = select_biased! {
                    recv(self.finished) -> _ => return,
                    recv(self.resource_pool.1) -> chk => match chk {
                        Ok(chk) => chk,
                        Err(_) => return,
                    },
                };
                let err = child.next(&mut chk).err();
                if err.is_none() && chk.num_rows() == 0 {
                    let _ = self.resource_pool.0.send(chk);
                    break;
                }
                let failed = err.is_some();
                tidb_failpoint::inject(ISSUE21441, |_| {
                    if self.child_in_flight_for_test.load(Ordering::SeqCst) as usize
                        > self.concurrency
                    {
                        panic!("the count of child in flight is larger than e.concurrency unexpectedly");
                    }
                });
                if !self.send_result(UnionWorkerResult {
                    chk: Some(chk),
                    err,
                    src: self.worker_id,
                }) {
                    return;
                }
                if failed {
                    self.stop_fetch_data.store(true, Ordering::SeqCst);
                    return;
                }
            }
            tidb_failpoint::inject(ISSUE21441, |_| {
                self.child_in_flight_for_test.fetch_sub(1, Ordering::SeqCst);
            });
        }
    }

    /// Go `sendResult`.
    fn send_result(&self, result: UnionWorkerResult) -> bool {
        select_biased! {
            recv(self.finished) -> _ => false,
            send(self.result_pool, result) -> sent => sent.is_ok(),
        }
    }
}

impl Executor for UnionExec {
    fn open(&mut self) -> Result<(), ExecError> {
        self.stop_fetch_data.store(false, Ordering::SeqCst);
        self.initialized = false;
        let (finished, finished_rx) = bounded(0);
        self.finished = Some(finished);
        self.finished_rx = Some(finished_rx);
        *self
            .max_opened_child_id
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = -1;
        Ok(())
    }

    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        req.grow_and_reset(self.meta.max_chunk_size());
        if !self.initialized {
            self.initialize()?;
            self.initialized = true;
        }
        // Go's `resultPool` closes once every worker is done
        // (`waitAllFinished`): here, once the workers drop their senders.
        let Some(result) = self.result_pool.as_ref().and_then(|pool| pool.recv().ok()) else {
            return Ok(());
        };
        if let Some(err) = result.err {
            return Err(err);
        }
        let Some(mut chk) = result.chk else {
            return Ok(());
        };
        if chk.num_cols() != req.num_cols() {
            return Err(ExecError::internal(format!(
                "Internal error: UnionExec chunk column count mismatch, req: {}, result: {}",
                req.num_cols(),
                chk.num_cols()
            )));
        }
        req.swap_columns(&mut chk);
        let _ = self.resource_pools[result.src].send(chk);
        Ok(())
    }

    fn close(&mut self) -> Result<(), ExecError> {
        if let Some(finished) = self.finished.take() {
            self.stop_fetch_data.store(true, Ordering::SeqCst);
            drop(finished);
            for worker in self.workers.drain(..) {
                let _ = worker.join();
            }
        }
        self.finished_rx = None;
        self.result_pool = None;
        self.resource_pools.clear();
        // Every worker has exited: each child is back, or still queued.
        for receiver in [self.child_back.take(), self.child_ids.take()]
            .into_iter()
            .flatten()
        {
            while let Ok((child_id, child)) = receiver.try_recv() {
                self.children[child_id] = Some(child);
            }
        }
        let max_opened = *self
            .max_opened_child_id
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut first_err = None;
        for child in self
            .children
            .iter_mut()
            .take(usize::try_from(max_opened + 1).unwrap_or(0))
        {
            let child = child
                .as_mut()
                .expect("every puller has given its child back");
            if let Err(err) = child.close() {
                first_err.get_or_insert(err);
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    fn schema(&self) -> &Schema {
        self.meta.schema()
    }

    fn ret_field_types(&self) -> &[FieldType] {
        self.meta.ret_field_types()
    }

    fn init_cap(&self) -> usize {
        self.meta.init_cap()
    }

    fn max_chunk_size(&self) -> usize {
        self.meta.max_chunk_size()
    }

    fn new_chunk(&self) -> Chunk {
        self.meta.new_chunk()
    }
}
