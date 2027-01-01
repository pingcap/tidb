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

//! Go `pkg/util/wait_group_wrapper.go`.

use std::any::Any;
use std::collections::HashSet;
use std::sync::{Arc, PoisonError};

use tidb_goruntime::sync::{Mutex, MutexGuard};
use tidb_goruntime::wait_group::WaitGroup;

/// Go `WaitGroupWrapper`: a wait group that starts the goroutines it waits
/// for.
#[derive(Clone, Debug, Default)]
pub struct WaitGroupWrapper {
    wg: Arc<WaitGroup>,
}

/// Go `defer w.Done()`.
struct Done(Arc<WaitGroup>);

impl Drop for Done {
    fn drop(&mut self) {
        self.0.done();
    }
}

impl WaitGroupWrapper {
    /// Go `Run`: `exec` on a goroutine this group waits for.
    pub fn run(&self, exec: impl FnOnce() + Send + 'static) {
        self.wg.add(1);
        let done = Done(Arc::clone(&self.wg));
        drop(tidb_goruntime::go::spawn(move || {
            let _done = done;
            exec();
        }));
    }

    /// Go `Wait`.
    #[track_caller]
    pub fn wait(&self) {
        self.wg.wait();
    }
}

/// Go `WaitGroupEnhancedWrapper`: a wait group whose goroutines have names,
/// each logged as it starts and exits. (Go's `exitedCheck`, the goroutine
/// that reports the ones still running at shutdown, is not here.)
#[derive(Clone, Debug)]
pub struct WaitGroupEnhancedWrapper {
    wg: WaitGroupWrapper,
    source: &'static str,
    register_process: Arc<Mutex<HashSet<&'static str>>>,
}

/// Go `defer w.onExit(label)`.
struct OnExit(WaitGroupEnhancedWrapper, &'static str);

impl Drop for OnExit {
    fn drop(&mut self) {
        self.0.processes().remove(self.1);
        self.0.log("background process exited", self.1);
    }
}

impl WaitGroupEnhancedWrapper {
    /// Go `NewWaitGroupEnhancedWrapper(source, nil, false)`.
    #[must_use]
    pub fn new(source: &'static str) -> Self {
        Self { wg: WaitGroupWrapper::default(), source, register_process: Arc::default() }
    }

    /// Go `RunWithRecover`: `exec` on a goroutine this group waits for;
    /// `recover_fn` takes its panic.
    ///
    /// # Panics
    ///
    /// Panics when a goroutine of the name `label` runs already.
    pub fn run_with_recover(
        &self,
        exec: impl FnOnce() + Send + 'static,
        recover_fn: impl FnOnce(Box<dyn Any + Send>) + Send + 'static,
        label: &'static str,
    ) {
        assert!(
            self.processes().insert(label),
            "WaitGroupEnhancedWrapper received duplicated source process {} {label}",
            self.source
        );
        self.log("background process started", label);
        let on_exit = OnExit(self.clone(), label);
        self.wg.run(move || {
            let _on_exit = on_exit;
            if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(exec)) {
                tidb_logutil::bg_logger().info(
                    "WaitGroupEnhancedWrapper exec panic recovered",
                    &[tidb_log::Field::string("process", label)],
                );
                recover_fn(panic);
            }
        });
    }

    /// Go `Wait`.
    #[track_caller]
    pub fn wait(&self) {
        self.wg.wait();
    }

    fn processes(&self) -> MutexGuard<'_, HashSet<&'static str>> {
        self.register_process.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn log(&self, message: &str, label: &str) {
        tidb_logutil::bg_logger().info(
            message,
            &[tidb_log::Field::string("source", self.source), tidb_log::Field::string("process", label)],
        );
    }
}
