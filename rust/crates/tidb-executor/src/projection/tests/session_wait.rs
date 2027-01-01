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
use std::{sync::mpsc, time::Duration};
use tidb_goruntime::proc;

#[test]
fn waiting_for_a_projection_slot_releases_the_sql_worker() {
    check_projection_wait(true);
}

#[test]
fn waiting_for_projection_evaluation_releases_the_sql_worker() {
    check_projection_wait(false);
}

// Supply exactly one output slot. Hold either the slot or its result until
// a sibling on the very same SQL worker runs. The other receive is ready.
fn check_projection_wait(hold_slot: bool) {
    let (finished, completion) = mpsc::channel();
    proc::spawn(2 * 1024 * 1024, move || {
        let (source, _) = NumberSource::new(1, 1);
        let mut exec = ProjectionExec::new(
            BaseExecutorV2::new(Schema::new(vec![Column::new(3, long())]), 8, 1, 1024),
            vec![int_const(7)],
            source,
            NoColumns,
        )
        .with_workers(1);
        exec.open().unwrap();
        let child_ch = bounded(1);
        child_ch.0.send(exec.child.take().unwrap()).unwrap();
        let (publish, output_ch) = tidb_goruntime::chan::bounded(1);
        exec.parallel = Some(ParallelProjection {
            finish_ch: None,
            output_ch,
            fetcher_input_ch: bounded(1),
            fetcher_output_ch: bounded(1),
            worker_chs: Vec::new(),
            threads: Vec::new(),
            child_ch,
        });
        let slot = ProjectionOutput::new();
        let mut row = exec.new_chunk();
        row.append_int64(0, 7);
        let pending_row = if hold_slot {
            slot.done.0.send(Ok(row)).unwrap();
            None
        } else {
            publish.send(Arc::clone(&slot)).unwrap();
            Some(row)
        };
        let (signal, gate) = mpsc::channel();
        let producer = std::thread::spawn(move || {
            let ran = gate.recv_timeout(Duration::from_secs(3)).is_ok();
            if let Some(row) = pending_row {
                slot.done.0.send(Ok(row)).unwrap();
            } else {
                publish.send(slot).unwrap();
            }
            ran
        });
        let sibling = proc::spawn_local(256 * 1024, move || {
            let _ = signal.send(());
        })
        .unwrap();
        let mut chunk = exec.new_chunk();
        exec.next(&mut chunk).unwrap();
        assert_eq!(chunk.num_rows(), 1);
        assert_eq!(chunk.get_row(0).get_int64(0), 7);
        exec.close().unwrap();
        sibling.join().unwrap();
        finished.send(producer.join().unwrap()).unwrap();
    })
    .unwrap();
    assert!(
        completion.recv_timeout(Duration::from_secs(10)).unwrap(),
        "sibling session stalled"
    );
}
