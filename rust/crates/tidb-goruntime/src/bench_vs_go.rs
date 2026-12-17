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

//! The runtime's primitives measured the way Go's `testing.B` measures its
//! own (`docs/goroutine-runtime-execplan.md` holds the Go side), so one
//! machine compares the two. Run with
//! `cargo test --release -p tidb-goruntime bench_vs_go -- --ignored --nocapture --test-threads=1`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use crate::chan::bounded;
use crate::proc;
use crate::wait_group::WaitGroup;

const STACK: usize = 256 * 1024;

fn rounds() -> u32 {
    std::env::var("ROUNDS").ok().and_then(|v| v.parse().ok()).unwrap_or(2_000_000)
}

fn report(name: &str, elapsed: std::time::Duration, ops: u32) {
    println!("bench_vs_go {name:<26} {:>9.1} ns/op", elapsed.as_nanos() as f64 / f64::from(ops));
}

/// Go `BenchmarkSamePPingPong`: an unbuffered round between two goroutines
/// on one worker.
#[test]
#[ignore = "a benchmark"]
fn bench_vs_go_same_worker_ping_pong() {
    let n = rounds();
    let elapsed = proc::spawn(STACK, move || {
        let (a_tx, a_rx) = bounded::<u32>(0);
        let (b_tx, b_rx) = bounded::<u32>(0);
        let peer = proc::spawn_local(STACK, move || {
            while let Ok(value) = a_rx.recv() {
                b_tx.send(value).unwrap();
            }
        })
        .unwrap();
        let started = Instant::now();
        for i in 0..n {
            a_tx.send(i).unwrap();
            b_rx.recv().unwrap();
        }
        let elapsed = started.elapsed();
        drop(a_tx);
        peer.join().unwrap();
        elapsed
    })
    .unwrap()
    .join()
    .unwrap();
    report("same-worker ping-pong", elapsed, n);
}

/// Go `BenchmarkSamePYield`: two goroutines on one worker each yielding
/// once per op.
#[test]
#[ignore = "a benchmark"]
fn bench_vs_go_same_worker_yield() {
    let n = rounds();
    let elapsed = proc::spawn(STACK, move || {
        let other = proc::spawn_local(STACK, move || {
            for _ in 0..n {
                proc::yield_now();
            }
        })
        .unwrap();
        let started = Instant::now();
        for _ in 0..n {
            proc::yield_now();
        }
        other.join().unwrap();
        started.elapsed()
    })
    .unwrap()
    .join()
    .unwrap();
    report("same-worker yield pair", elapsed, n);
}

/// Go `BenchmarkUncontendedSendRecv`.
#[test]
#[ignore = "a benchmark"]
fn bench_vs_go_uncontended_send_recv() {
    let n = rounds();
    let elapsed = proc::spawn(STACK, move || {
        let (tx, rx) = bounded::<u32>(1024);
        let started = Instant::now();
        for i in 0..n {
            tx.send(i).unwrap();
            rx.recv().unwrap();
        }
        started.elapsed()
    })
    .unwrap()
    .join()
    .unwrap();
    report("uncontended send+recv", elapsed, n);
}

/// Go `BenchmarkSpawnJoin`: `go` an empty goroutine and wait for it, from a
/// goroutine, by join handle and by wait group.
#[test]
#[ignore = "a benchmark"]
fn bench_vs_go_spawn_join() {
    let n = rounds() / 4;
    let (by_join, by_group, local) = proc::spawn(STACK, move || {
        let started = Instant::now();
        for _ in 0..n {
            proc::go(STACK, || ()).unwrap().join().unwrap();
        }
        let by_join = started.elapsed();
        let group = Arc::new(WaitGroup::new());
        let started = Instant::now();
        for _ in 0..n {
            group.add(1);
            let done = Arc::clone(&group);
            drop(proc::go(STACK, move || done.done()).unwrap());
            group.wait();
        }
        let by_group = started.elapsed();
        let started = Instant::now();
        for _ in 0..n {
            proc::spawn_local(STACK, || ()).unwrap().join().unwrap();
        }
        (by_join, by_group, started.elapsed())
    })
    .unwrap()
    .join()
    .unwrap();
    report("go+join", by_join, n);
    report("go+WaitGroup", by_group, n);
    report("spawn_local+join", local, n);
}

/// Go `BenchmarkMutexContended`: every worker's goroutine takes one
/// `sync.Mutex` in a loop.
#[test]
#[ignore = "a benchmark"]
fn bench_vs_go_mutex_contended() {
    let n = rounds();
    let procs = u32::try_from(proc::gomaxprocs()).unwrap_or(1).max(1);
    let per = n / procs;
    let mutex = Arc::new(crate::sync::Mutex::new(0u64));
    let ready = Arc::new(AtomicU64::new(0));
    let started = Instant::now();
    let handles: Vec<_> = (0..procs)
        .map(|_| {
            let mutex = Arc::clone(&mutex);
            let ready = Arc::clone(&ready);
            proc::spawn(STACK, move || {
                ready.fetch_add(1, Ordering::Relaxed);
                for _ in 0..per {
                    *mutex.lock().unwrap() += 1;
                }
            })
            .unwrap()
        })
        .collect();
    for handle in handles {
        handle.join().unwrap();
    }
    report("mutex contended", started.elapsed(), per * procs);
    assert_eq!(*mutex.lock().unwrap(), u64::from(per * procs));
}

/// Go `BenchmarkCrossPPingPong`: an unbuffered round between goroutines on
/// two different workers (each hand-off wakes the other thread when it has
/// parked).
#[test]
#[ignore = "a benchmark"]
fn bench_vs_go_cross_worker_ping_pong() {
    let n = rounds() / 20;
    let (a_tx, a_rx) = bounded::<u32>(0);
    let (b_tx, b_rx) = bounded::<u32>(0);
    // A connection's goroutine and one `spawn` places: worker 0 hosts
    // connections, so the two land on different workers.
    let peer = proc::spawn_connection(STACK, move || {
        let name = std::thread::current().name().map(str::to_owned);
        while let Ok(value) = a_rx.recv() {
            b_tx.send(value).unwrap();
        }
        name
    })
    .unwrap();
    let (elapsed, name) = proc::spawn(STACK, move || {
        let started = Instant::now();
        for i in 0..n {
            a_tx.send(i).unwrap();
            b_rx.recv().unwrap();
        }
        (started.elapsed(), std::thread::current().name().map(str::to_owned))
    })
    .unwrap()
    .join()
    .unwrap();
    let peer_name = peer.join().unwrap();
    assert_ne!(name, peer_name, "the two goroutines shared a worker");
    report("cross-worker ping-pong", elapsed, n);
}
