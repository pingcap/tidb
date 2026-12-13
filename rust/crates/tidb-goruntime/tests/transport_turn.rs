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

//! A transport task woken by I/O should run before the next CPU slice.
use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tidb_goruntime::proc;
use tokio::io::{unix::AsyncFd, Interest};

const STACK: usize = 256 * 1024;

// Use a fresh process to avoid interference from other tests on the same
// worker or a coincidental periodic I/O poll during the first slice.
#[test]
fn transport_reads_before_the_next_cpu_slice() {
    proc::spawn(STACK, || {
        let (reader, mut writer) = UnixStream::pair().unwrap();
        reader.set_nonblocking(true).unwrap();
        let slices = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&slices);
        let (registered, ready) = tokio::sync::oneshot::channel();
        let transport = proc::worker_reactor().unwrap().spawn(async move {
            let fd = AsyncFd::with_interest(reader, Interest::READABLE).unwrap();
            registered.send(()).unwrap();
            let guard = fd.readable().await.unwrap();
            let mut byte = [0];
            guard.get_inner().read_exact(&mut byte).unwrap();
            assert_eq!(&byte, b"x");
            observed.load(Ordering::SeqCst)
        });
        // On this single-threaded reactor the transport reaches its read
        // wait before the worker can resume the test goroutine.
        proc::block_on(ready).unwrap();
        let busy = proc::spawn_local(STACK, move || {
            writer.write_all(b"x").unwrap();
            for slice in 1..=3 {
                slices.store(slice, Ordering::SeqCst);
                let start = Instant::now();
                while start.elapsed() < Duration::from_millis(2) {
                    std::hint::spin_loop();
                }
                proc::yield_now();
            }
        })
        .unwrap();
        let read_at = proc::block_on(transport).unwrap();
        busy.join().unwrap();
        assert_eq!(read_at, 1);
    })
    .unwrap()
    .join()
    .unwrap();
}
