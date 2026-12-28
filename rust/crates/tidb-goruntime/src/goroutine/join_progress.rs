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

use super::go;
use crate::proc;
use std::sync::mpsc::channel;
use std::time::Duration;

const STACK: usize = 2 * 1024 * 1024;

#[test]
fn joining_a_lookup_lets_its_lock_holder_run() {
    let (result, released) = proc::spawn(STACK, || {
        let (commit, release) = crate::chan::bounded(1);
        // An external timeout breaks the cycle on a blocking implementation.
        let lookup = go(move || release.recv_timeout(Duration::from_secs(3))).unwrap();
        let holder = proc::spawn_local(STACK, move || commit.send(42)).unwrap();
        (lookup.join().unwrap(), holder.join().unwrap())
    })
    .unwrap()
    .join()
    .unwrap();
    assert_eq!(result, Ok(42));
    released.unwrap();
}

/// An executor's workers are goroutines, not threads: 256 sessions of a join
/// with a dozen each started and ended threads past the idle cache for every
/// statement.
#[test]
fn a_goroutine_of_a_goroutine_takes_no_thread() {
    proc::spawn(STACK, || {
        let workers: Vec<_> = (0..64)
            .map(|_| {
                go(|| {
                    proc::sleep(Duration::from_millis(1));
                    (proc::is_goroutine(), std::thread::current().name().map(str::to_owned))
                })
                .unwrap()
            })
            .collect();
        for worker in workers {
            let (is_goroutine, thread) = worker.join().unwrap();
            assert!(is_goroutine, "ran on {thread:?}");
        }
    })
    .unwrap()
    .join()
    .unwrap();
}

#[test]
fn a_session_receives_the_panic_payload() {
    proc::spawn(STACK, || {
        let task = go(|| -> () { std::panic::panic_any(42_u32) }).unwrap();
        assert_eq!(task.join().unwrap_err().downcast_ref::<u32>(), Some(&42));
    })
    .unwrap()
    .join()
    .unwrap();
}

#[test]
fn dropping_the_handle_does_not_cancel_the_job() {
    let (start, wait) = channel();
    let (done, finished) = channel();
    let handle = go(move || {
        wait.recv().unwrap();
        done.send(42).unwrap();
    })
    .unwrap();
    drop(handle);
    start.send(()).unwrap();
    assert_eq!(finished.recv_timeout(Duration::from_secs(3)), Ok(42));
}

#[test]
fn plain_thread_join_with_exhausted_tokio_budget() {
    // Joining blocks this runtime's only thread. It cannot replenish the
    // enclosing task's budget until join returns. Watch from another thread.
    let (send, received) = channel();
    let runtime = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        rt.block_on(async {
            tokio::spawn(async move {
                let job = go(|| 42).unwrap();
                while tokio::task::coop::has_budget_remaining() {
                    tokio::task::coop::consume_budget().await;
                }
                send.send(job.join().unwrap()).unwrap();
            })
            .await
            .unwrap();
        });
    });
    assert_eq!(received.recv_timeout(Duration::from_secs(5)), Ok(42));
    runtime.join().unwrap();
}
