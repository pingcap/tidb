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

use super::*;
use crate::HashJoinCtxV2;
use std::sync::mpsc;
use std::time::Duration;
use tidb_datatype::{FieldType, FieldTypeCode};
use tidb_expr::{column::Column, schema::Schema};
use tidb_goruntime::{chan, proc};

const STACK: usize = 2 * 1024 * 1024;

struct WaitingSource {
    meta: ExecutorMeta,
    started: chan::Sender<()>,
    lock: mpsc::Receiver<()>,
    released: Arc<AtomicBool>,
    fail: bool,
}

impl Executor for WaitingSource {
    fn open(&mut self) -> Result<(), ExecError> {
        Ok(())
    }

    fn next(&mut self, chunk: &mut Chunk) -> Result<(), ExecError> {
        chunk.reset();
        self.started.send(()).unwrap();
        // The timeout breaks the deadlock when close holds the worker.
        let ok = self.lock.recv_timeout(Duration::from_secs(3)).is_ok();
        self.released.store(ok, Ordering::Release);
        if self.fail {
            return Err(ExecError::internal("injected child error"));
        }
        Ok(())
    }

    fn close(&mut self) -> Result<(), ExecError> {
        Ok(())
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

fn waiting_stage(
    fail: bool,
    run: impl Fn(usize, ProbeWorkerV2, &StatementMemory) + Send + Sync + 'static,
) -> (
    ProbeStage,
    ExecutorMeta,
    chan::Receiver<()>,
    mpsc::Sender<()>,
    Arc<AtomicBool>,
) {
    let meta = || {
        let col = Column::new(1, FieldType::new(FieldTypeCode::LongLong));
        ExecutorMeta::new(Schema::new(vec![col]), 1, 32, 32)
    };
    let (started, fetching) = chan::bounded(1);
    let (release, lock) = mpsc::channel();
    let released = Arc::new(AtomicBool::new(false));
    let mut source: Option<Box<dyn Executor>> = Some(Box::new(WaitingSource {
        meta: meta(),
        started,
        lock,
        released: Arc::clone(&released),
        fail,
    }));
    let mut build = HashJoinV2Exec::new(
        HashJoinCtxV2::new(1, JoinType::LeftOuter, true),
        &[0],
        &[false],
    );
    // The build finished with empty partitions. A left outer join still
    // has to fetch its preserved probe side.
    build.hash_table_context.hash_table = crate::hash_table_v2::HashTableV2::new_for_test(
        vec![crate::join_row_table::RowTable::default(); build.ctx.partition_number],
    );
    let memory = StatementMemory::default();
    // The child either fails or returns EOF before producing any input.
    let stage = ProbeStage::new(&mut source, &meta(), &build, memory, run).unwrap();
    assert!(source.is_none());
    (stage, meta(), fetching, release, released)
}

#[test]
fn fetch_progress_during_close() {
    proc::spawn(STACK, || {
        let (mut stage, _, fetching, release, released) = waiting_stage(false, |_, _, _| {});
        let killed = stage.memory.sql_killer().get_kill_event_chan();
        let (worker_id, chunk) = stage.resources.pop_front().unwrap();
        let request = FetchRequest {
            worker_id,
            chunk,
            required_rows: 1,
        };
        assert!(stage.request_fetch(request, &killed).unwrap());
        fetching.recv().unwrap();

        // Close must let the lock holder run on the same SQL worker.
        let commit = proc::spawn_local(STACK, move || release.send(()).is_ok()).unwrap();
        stage.close().unwrap();
        assert!(
            released.load(Ordering::Acquire),
            "the fetcher wait blocked the commit"
        );
        assert!(commit.join().unwrap());
        stage.close().unwrap();
        assert!(stage.take_source().is_some());
        assert!(stage.take_source().is_none());
    })
    .unwrap()
    .join()
    .unwrap();
}

#[test]
fn probe_event_progress_while_fetching() {
    probe_event_wait(false, false);
}

#[test]
fn probe_event_kill_and_reset_beat_a_concurrent_child_error() {
    probe_event_wait(true, false);
    probe_event_wait(true, true);
}

fn probe_event_wait(kill: bool, reset: bool) {
    proc::spawn(STACK, move || {
        let (mut stage, meta, fetching, release, released) = waiting_stage(true, |_, _, _| {});
        let memory = stage.memory.clone();
        let commit = proc::spawn_local(STACK, move || {
            fetching.recv().unwrap();
            if kill {
                memory.sql_killer().send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);
                if reset {
                    memory.sql_killer().reset();
                }
            }
            release.send(()).is_ok()
        })
        .unwrap();
        let error = stage.next(&mut meta.new_chunk()).unwrap_err();
        assert!(
            released.load(Ordering::Acquire),
            "the probe event wait blocked the commit"
        );
        assert!(commit.join().unwrap());
        if reset {
            assert!(matches!(error, ExecError::Internal(msg) if msg == "probe kill event without a kill reason"));
        } else if kill {
            assert!(matches!(error, ExecError::Killed(_)));
        } else {
            assert!(matches!(error, ExecError::Internal(msg) if msg == "injected child error"));
        }
        assert!(stage.is_finished());
        stage.close().unwrap();
        assert!(stage.take_source().is_some());
    })
    .unwrap()
    .join()
    .unwrap();
}

#[test]
fn probe_event_close_releases_a_sender_on_a_full_queue() {
    let (mut stage, _, _, _, _) = waiting_stage(false, |_, _, _| {});
    let (events, rx) = chan::bounded(1);
    stage.events = rx;
    assert!(events.send(ProbeWorkerEvent::FetcherDone).is_ok());
    let (stop, closed) = chan::bounded::<()>(0);
    stage.close_signal = Some(stop);
    let (done, stopped) = mpsc::channel();
    std::thread::spawn(move || {
        done.send(tidb_goruntime::select_biased! {
            recv(closed) -> _ => true,
            send(events, ProbeWorkerEvent::FetcherDone) -> _ => false,
        })
            .unwrap();
    });
    stage.close().unwrap();
    assert!(stopped.recv_timeout(Duration::from_secs(3)).unwrap());
    stage.close().unwrap();
}

#[test]
fn probe_event_sender_disconnect_is_an_error() {
    let (mut stage, meta, _, _, _) = waiting_stage(false, |_, _, _| {});
    let (events, rx) = chan::bounded(1);
    stage.events = rx;
    drop(events);
    stage.resources.clear();
    let result = stage.next(&mut meta.new_chunk());
    assert!(
        matches!(result, Err(ExecError::Internal(msg)) if msg == "probe workers exited without completion")
    );
    assert!(stage.is_finished());
}

// The worker never gets input. Only its real queue waits and terminal
// publication run. No probe or post-probe scan should be needed.
struct NoInput;

use crate::base_join_probe::ProbeError;
use tidb_sqlkiller::SqlKiller;

impl crate::ProbeV2 for NoInput {
    fn set_chunk_for_probe(&mut self, _: Chunk) -> Result<(), ProbeError> {
        unreachable!()
    }
    fn set_restored_chunk_for_probe(&mut self, _: Chunk) -> Result<(), ProbeError> {
        unreachable!()
    }
    fn spill_remaining_probe_chunks(&mut self) -> Result<(), ProbeError> {
        Ok(())
    }
    fn is_current_chunk_probe_done(&self) -> bool {
        unreachable!()
    }
    fn take_probe_chunk(&mut self) -> Option<Chunk> {
        unreachable!()
    }
    fn probe(&mut self, _: &mut Chunk, _: &SqlKiller) -> Result<(), ProbeError> {
        unreachable!()
    }
    fn need_scan_row_table(&self) -> bool {
        unreachable!()
    }
    fn init_for_scan_row_table(&mut self) {
        unreachable!()
    }
    fn is_scan_row_table_done(&self) -> bool {
        unreachable!()
    }
    fn scan_row_table(&mut self, _: &mut Chunk, _: &SqlKiller) -> Result<(), ProbeError> {
        unreachable!()
    }
    fn reset_probe(&mut self) {
        unreachable!()
    }
    fn reset_probe_collision(&mut self) {
        unreachable!()
    }
    fn get_probe_collision(&self) -> u64 {
        unreachable!()
    }
    fn take_joined_rows(&mut self) -> i64 {
        unreachable!()
    }
}

#[test]
fn probe_event_idle_worker_wakes_reader_on_kill() {
    proc::spawn(STACK, || {
        let (mut stage, meta, fetching, release, released) =
            waiting_stage(true, |_, worker, memory| worker.run(&mut NoInput, memory));
        let memory = stage.memory.clone();
        // The worker takes its output buffer before waiting for input.
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while !stage.recycles[0].is_empty() {
            assert!(std::time::Instant::now() < deadline);
            proc::yield_now();
        }
        let kill = proc::spawn_local(STACK, move || {
            fetching.recv().unwrap();
            memory
                .sql_killer()
                .send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);
        })
        .unwrap();
        // next would close the stage and wait for the blocked child. Check
        // the reader first, then let the child finish and close explicitly.
        let result = stage.next_inner(&mut meta.new_chunk());
        kill.join().unwrap();
        assert!(matches!(result, Err(ExecError::Killed(_))));
        release.send(()).unwrap();
        stage.close().unwrap();
        assert!(
            released.load(Ordering::Acquire),
            "reader needed the child to wake it"
        );
    })
    .unwrap()
    .join()
    .unwrap();
}
