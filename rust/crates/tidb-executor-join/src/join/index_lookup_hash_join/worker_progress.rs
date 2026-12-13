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

use super::{sync_channel, ExecError, HashJoinResult, SyncSender, NUM_RES_CHK_HOLD};
use std::time::Duration;
use tidb_goruntime::proc;

const STACK: usize = 2 * 1024 * 1024;

// The producer needs a lock release from a sibling on the reader's SQL
// worker. An external timeout breaks the cycle on the old implementation.
fn receive_after_commit<T: Send + 'static>(
    capacity: usize,
    send: impl FnOnce(SyncSender<T>) + Send + 'static,
) -> T {
    proc::spawn(STACK, move || {
        let (tx, rx) = sync_channel(capacity);
        let (commit, release) = std::sync::mpsc::channel();
        let producer = std::thread::spawn(move || {
            let released = release.recv_timeout(Duration::from_secs(3)).is_ok();
            send(tx);
            released
        });
        let holder = proc::spawn_local(STACK, move || commit.send(())).unwrap();
        let value = rx.recv().unwrap();
        assert!(rx.recv().is_err());
        assert!(
            producer.join().unwrap(),
            "the reader blocked the lock holder"
        );
        holder.join().unwrap().unwrap();
        value
    })
    .unwrap()
    .join()
    .unwrap()
}

fn send_error(tx: SyncSender<HashJoinResult>) {
    tx.send(Err(ExecError::internal("lookup failed"))).unwrap();
}

#[test]
fn unordered_result_wait_allows_commit() {
    assert!(receive_after_commit(1, send_error).is_err());
}

#[test]
fn ordered_task_wait_allows_commit() {
    let task = receive_after_commit(1, |tx| {
        let (sender, results) = sync_channel(NUM_RES_CHK_HOLD);
        send_error(sender);
        tx.send(results).unwrap();
    });
    assert!(matches!(task.recv(), Ok(Err(_))));
    assert!(task.recv().is_err());
}

#[test]
fn ordered_result_wait_allows_commit() {
    assert!(receive_after_commit(NUM_RES_CHK_HOLD, send_error).is_err());
}
