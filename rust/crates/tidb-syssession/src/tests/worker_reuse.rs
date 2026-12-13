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
        let _ = self.0.recv(); // Propagate a sibling failure via join after unwinding.
    }
}

#[test]
fn sibling_unwind_preserves_system_session_reuse() {
    proc::spawn(STACK, || {
        let (done, wait) = chan::bounded(1);
        let sibling = proc::spawn_local(STACK, move || {
            let pool = AdvancedSessionPool::new(1, || Ok(Arc::new(MockContext::new())));
            let first = pool.get().unwrap();
            first.execute(&BackgroundContext, "SELECT 1").unwrap();
            pool.put(&first);
            let second = pool.get().unwrap();
            let same = Arc::ptr_eq(&first.internal, &second.internal);
            let reusable = !second.is_avoid_reuse();
            let rollbacks = first.internal.context().rollbacks.load(Ordering::SeqCst);
            second.close();
            pool.close();
            done.send(()).unwrap();
            (same, reusable, rollbacks)
        })
        .unwrap();
        // The sibling runs only when this worker suspends in Drop.
        let panic = catch_unwind(AssertUnwindSafe(move || {
            let _wait = WaitOnDrop(wait);
            panic!("caught in another session");
        }));
        assert!(panic.is_err());
        let (same, reusable, rollbacks) = sibling.join().unwrap();
        assert!(same, "healthy session discarded");
        assert!(reusable, "pool rollback disqualified a healthy context");
        assert_eq!(rollbacks, 1);
    })
    .unwrap()
    .join()
    .unwrap();
}

#[test]
fn operation_error_returns_normally_but_unwind_disqualifies_context() {
    let session = Session::new_for_test(Arc::new(MockContext::new())).unwrap();
    let expected = SysSessionError::new("ordinary error");
    let error: Result<()> = session.with_session_context(|_| Err(expected.clone()));
    assert_eq!(error, Err(expected));
    assert!(!session.is_avoid_reuse());
    let panic = catch_unwind(AssertUnwindSafe(|| {
        let _: Result<()> = session.with_session_context(|_| panic!("operation failed"));
    }));
    assert!(panic.is_err());
    assert!(session.is_avoid_reuse());
    assert_eq!(session.internal.state.lock().unwrap().in_use, 0);
}
