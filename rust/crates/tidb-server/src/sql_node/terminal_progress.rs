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
use std::panic::{catch_unwind, AssertUnwindSafe};
use tidb_goruntime::{chan, proc};

const STACK: usize = 2 * 1024 * 1024;

struct WaitOnDrop(chan::Receiver<()>);

impl Drop for WaitOnDrop {
    fn drop(&mut self) {
        self.0.recv().unwrap();
    }
}

#[test]
fn normal_disconnect_during_sibling_unwind_keeps_admission_open() {
    let (tx, rx) = mpsc::unbounded();
    proc::spawn(STACK, move || {
        let (done, wait) = chan::bounded(1);
        let sibling = proc::spawn_local(STACK, move || {
            WorkerTerminalGuard::run(1, tx.into(), || {});
            done.send(()).unwrap();
        })
        .unwrap();
        // The sibling cannot run until this session suspends in its
        // destructor. This panic is handled inside the connection.
        assert!(catch_unwind(AssertUnwindSafe(move || {
            let _wait = WaitOnDrop(wait);
            panic!("caught session error");
        }))
        .is_err());
        sibling.join().unwrap();
    })
    .unwrap()
    .join()
    .unwrap();
    let event = rx.try_recv().expect("connection must report its exit");
    assert_eq!(event.index, 1);
    assert_eq!(
        event.kind,
        WorkerTerminalKind::Returned,
        "normal disconnect stopped admission"
    );
    assert!(matches!(
        rx.try_recv(),
        Err(mpsc::TryRecvError::Disconnected)
    ));
}

#[test]
fn connection_unwind_still_stops_admission() {
    let (tx, rx) = mpsc::unbounded();
    let worker = proc::spawn(STACK, move || {
        WorkerTerminalGuard::run(2, tx.into(), || panic!("uncaught connection error"));
    })
    .unwrap();
    assert!(worker.join().is_err());
    assert!(matches!(
        poll_terminal(&rx),
        Err(SqlNodeError::WorkerTerminated {
            index: 2,
            panicked: true
        })
    ));
}
