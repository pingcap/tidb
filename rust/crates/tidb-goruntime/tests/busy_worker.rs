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

//! Reactor progress while a CPU-bound statement keeps its worker runnable.
use std::cell::Cell;
use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::rc::Rc;
use std::time::{Duration, Instant};

use tidb_goruntime::proc::{self, Fd, Interest};

const STACK: usize = 256 * 1024;

#[test]
fn socket_and_timer_progress_before_busy_peer_finishes() {
    proc::spawn(STACK, || {
        let (mut reader, mut writer) = UnixStream::pair().unwrap();
        reader.set_nonblocking(true).unwrap();
        let fd = Fd::new(reader.as_raw_fd());
        let turns = Rc::new(Cell::new(0));
        let completed = Rc::clone(&turns);
        const SLICES: usize = 16;
        // spawn_local cannot start until this goroutine suspends in wait_io.
        let busy = proc::spawn_local(STACK, move || {
            writer.write_all(b"x").unwrap();
            for turn in 1..=SLICES {
                let start = Instant::now();
                while start.elapsed() < Duration::from_millis(2) {
                    std::hint::spin_loop();
                }
                completed.set(turn);
                proc::yield_now();
            }
        })
        .unwrap();
        let mut byte = [0];
        fd.wait_io(Interest::Read, None, None, || reader.read_exact(&mut byte))
            .unwrap();
        let read_at = turns.get();
        proc::sleep(Duration::from_millis(1));
        let timer_at = turns.get();
        busy.join().unwrap();
        assert_eq!(&byte, b"x");
        assert!(read_at < SLICES, "socket delivered after {read_at} slices");
        assert!(timer_at < SLICES, "timer delivered after {timer_at} slices");
    })
    .unwrap()
    .join()
    .unwrap();
}
