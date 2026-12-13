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

use super::tests::{eq_on, join_of, NoColumns};
use super::*;
use std::sync::mpsc;
use std::time::Duration;
use tidb_goruntime::proc;

const STACK: usize = 2 * 1024 * 1024;

fn prepared() -> JoinExec<NoColumns> {
    let rows = vec![vec![Datum::Int(1)]];
    let mut join = join_of(JoinKind::Inner, vec![eq_on(0, 0, 1)], rows.clone(), rows, 1);
    join.open().unwrap();
    join.build_table().unwrap();
    join.ensure_parallel_probe_pipeline();
    join
}

fn batch(join: &JoinExec<NoColumns>, value: i64) -> ParallelProbeBatch {
    let mut output = join.new_chunk();
    output.append_int64(0, value);
    output.append_int64(1, value);
    ParallelProbeBatch {
        inputs: vec![join.new_chunk()],
        outputs: vec![output],
        matched_build_rows: vec![],
        condition_evals: 1,
        build_buf_rows: 0,
    }
}

#[test]
fn legacy_probe_progress_and_order() {
    proc::spawn(STACK, || {
        let mut join = prepared();
        let first = batch(&join, 10);
        let second = batch(&join, 20);
        let pipeline = join.parallel_probe.as_mut().unwrap();
        pipeline.in_flight = 2;
        let tx = pipeline.result_tx.clone();
        assert!(tx.send((1, Ok(second))).is_ok());
        join.collect_parallel_probe_results(false).unwrap();
        assert!(join
            .hash
            .as_ref()
            .unwrap()
            .parallel_probe_pending
            .is_empty());

        // The earlier batch is waiting for another session on our SQL
        // worker. Its timeout breaks the deadlock on a blocking receiver.
        let (release, wait) = mpsc::channel();
        let task = std::thread::spawn(move || {
            let released = wait.recv_timeout(Duration::from_secs(3)).is_ok();
            assert!(tx.send((0, Ok(first))).is_ok());
            released
        });
        let commit = proc::spawn_local(STACK, move || release.send(()).is_ok()).unwrap();
        join.collect_parallel_probe_results(true).unwrap();
        assert!(task.join().unwrap(), "legacy probe blocked the commit");
        assert!(commit.join().unwrap());
        let values: Vec<_> = join
            .hash
            .as_ref()
            .unwrap()
            .parallel_probe_pending
            .iter()
            .map(|chunk| chunk.get_row(0).get_int64(0))
            .collect();
        assert_eq!(values, [10, 20]);
        assert_eq!(join.parallel_probe.as_ref().unwrap().in_flight, 0);
        join.close().unwrap();
    })
    .unwrap()
    .join()
    .unwrap();
}

#[test]
fn legacy_probe_error_and_late_result() {
    let mut join = prepared();
    let pipeline = join.parallel_probe.as_mut().unwrap();
    pipeline.in_flight = 1;
    let tx = pipeline.result_tx.clone();
    assert!(tx
        .send((0, Err(ExecError::internal("probe failure"))))
        .is_ok());
    let error = join.collect_parallel_probe_results(true).unwrap_err();
    assert!(matches!(error, ExecError::Internal(msg) if msg == "probe failure"));
    join.close().unwrap();
    join.open_self();
    assert!(tx.send((1, Ok(batch(&join, 20)))).is_err());
}
