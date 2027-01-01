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

use std::{sync::mpsc, time::Duration};
use tidb_goruntime::{chan, proc};

const STACK: usize = 256 * 1024;

#[test]
fn last_receiver_wakes_parked_sender() {
    let (tx, rx) = mpsc::channel();
    proc::spawn(STACK, move || {
        let (sender, receiver) = chan::bounded(1);
        sender.send(1).unwrap();
        let last = receiver.clone();
        drop(receiver);
        proc::spawn_local(STACK, move || drop(last)).unwrap();
        tx.send(sender.send(2).unwrap_err().0).unwrap();
    })
    .unwrap();
    assert_eq!(rx.recv_timeout(Duration::from_secs(3)).unwrap(), 2);
}

#[test]
fn concurrent_producers_close_after_buffer_drains() {
    let (tx, rx) = mpsc::channel();
    proc::spawn(STACK, move || {
        let (sender, receiver) = chan::bounded(1);
        sender.send(7).unwrap();
        let other = sender.clone();
        let (release, wait) = mpsc::channel();
        let thread = std::thread::spawn(move || {
            wait.recv().unwrap();
            drop(other);
        });
        proc::spawn_local(STACK, move || {
            release.send(()).unwrap();
            drop(sender);
        })
        .unwrap();
        assert_eq!(receiver.recv().unwrap(), 7);
        assert!(receiver.recv().is_err());
        thread.join().unwrap();
        tx.send(()).unwrap();
    })
    .unwrap();
    rx.recv_timeout(Duration::from_secs(3)).unwrap();
}
