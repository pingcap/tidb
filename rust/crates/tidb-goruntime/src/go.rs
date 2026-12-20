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

//! Go's `go f()` for the background loops the port first started as OS
//! threads (owner campaigns, watchers, reloaders, workers), with
//! `std::thread::Builder`'s shape so a call site changes only its path.
//!
//! A goroutine waits through the runtime's primitives ([`crate::sync`],
//! [`crate::chan`], [`crate::proc::sleep`]), which suspend it instead of its
//! worker thread (`scripts/go-blocking-audit.py` keeps production code on
//! them); Go's background goroutines share the Ps the same way.

use std::io;

use crate::proc::{self, JoinHandle};

/// A background goroutine's stack: reserved address space, committed as
/// touched: the 32 MiB every thread gets here (`tidb-worker-stack`), since
/// a loop may run internal SQL.
pub const DEFAULT_STACK: usize = 32 << 20;

/// `std::thread::Builder` for a goroutine.
#[derive(Clone, Debug)]
pub struct Builder {
    stack_size: usize,
}

impl Default for Builder {
    fn default() -> Self {
        Self { stack_size: DEFAULT_STACK }
    }
}

impl Builder {
    /// A goroutine with [`DEFAULT_STACK`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Go's goroutines have no names; the name stays at the call site as
    /// what the loop is.
    pub fn name(self, _name: String) -> Self {
        self
    }

    /// The goroutine's stack size.
    pub fn stack_size(mut self, bytes: usize) -> Self {
        self.stack_size = bytes;
        self
    }

    /// Starts `f` on a goroutine.
    #[track_caller]
    pub fn spawn<F, T>(self, f: F) -> io::Result<JoinHandle<T>>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        proc::go(self.stack_size, f)
    }
}

/// `std::thread::spawn` for a goroutine.
///
/// # Panics
///
/// When the goroutine cannot be started, as `std::thread::spawn` panics.
#[track_caller]
pub fn spawn<F, T>(f: F) -> JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    Builder::new().spawn(f).expect("failed to start a goroutine")
}
