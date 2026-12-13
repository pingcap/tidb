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

use super::Signals;
use std::sync::Arc;

/// One guard per half, shared by all its clones. The crossbeam handle
/// must be declared before the guard on both halves: field drop order
/// then guarantees disconnection is visible before the last wakeup.
pub(super) struct Endpoint<const SENDER: bool> {
    pub(super) signals: Arc<Signals>,
}

impl<const SENDER: bool> Drop for Endpoint<SENDER> {
    fn drop(&mut self) {
        if SENDER {
            self.signals.readable.notify_waiters();
        } else {
            self.signals.writable.notify_waiters();
        }
    }
}
