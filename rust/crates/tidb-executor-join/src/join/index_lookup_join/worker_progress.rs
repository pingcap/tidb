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

use super::{sync_channel, ExecError, TaskDone};
use std::time::Duration;
use tidb_goruntime::proc;

const STACK: usize = 2 * 1024 * 1024;

// A worker thread doing the lookup can need a lock held by a transaction
// on the waiting session's own SQL worker. Model the lock release with a
// message. The timeout only breaks the deadlock on a broken implementation.
fn check_wait(wait_for_outer: bool) {
    proc::spawn(STACK, move || {
        let (result_tx, result_rx) = sync_channel::<TaskDone>(1);
        let (done_tx, done_rx) = sync_channel(1);
        let (release, locked) = std::sync::mpsc::channel();
        let task = if wait_for_outer {
            Some(done_rx)
        } else {
            result_tx.send(done_rx).unwrap();
            None
        };
        let producer = std::thread::spawn(move || {
            let released = locked.recv_timeout(Duration::from_secs(3)).is_ok();
            if let Some(task) = task {
                result_tx.send(task).unwrap();
            }
            done_tx
                .send(Err(ExecError::internal("lookup failed")))
                .unwrap();
            released
        });
        // spawn_local queues the commit on this worker. It can run only
        // when the reader yields at result_ch.recv() or done.recv().
        let commit = proc::spawn_local(STACK, move || release.send(()).is_ok()).unwrap();
        let done = result_rx.recv().unwrap();
        assert!(matches!(done.recv(), Ok(Err(_))));
        assert!(result_rx.recv().is_err());
        assert!(
            producer.join().unwrap(),
            "the reader blocked the commit's SQL worker"
        );
        assert!(commit.join().unwrap());
    })
    .unwrap()
    .join()
    .unwrap();
}

#[test]
fn outer_result_wait_allows_commit() {
    check_wait(true);
}

#[test]
fn inner_done_wait_allows_commit() {
    check_wait(false);
}
