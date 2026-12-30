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

use std::sync::Arc;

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
