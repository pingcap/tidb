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

//! hyper's runtime hooks on the goroutine runtime, for a server whose
//! connections are goroutines (Go `net/http.Server` runs a goroutine per
//! connection and per HTTP/2 stream).

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use tidb_goruntime::proc::{self, WorkerSleep};

/// The stack of a goroutine an executor starts (reserved, committed as
/// touched): a handler's call tree.
const TASK_STACK: usize = 8 << 20;

/// hyper's executor: each future it starts (an HTTP/2 stream, a connection's
/// background work) is a goroutine.
#[derive(Clone, Copy, Debug, Default)]
pub struct GoExecutor;

impl<F> hyper::rt::Executor<F> for GoExecutor
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    fn execute(&self, future: F) {
        let started = proc::go(TASK_STACK, move || {
            proc::block_on(future);
        });
        if let Err(error) = started {
            panic!("start a goroutine for hyper: {error}");
        }
    }
}

/// hyper's timer: the goroutine runtime's timers.
#[derive(Clone, Copy, Debug, Default)]
pub struct GoTimer;

impl hyper::rt::Timer for GoTimer {
    fn sleep(&self, duration: Duration) -> Pin<Box<dyn hyper::rt::Sleep>> {
        Box::pin(GoSleep(std::sync::Mutex::new(Box::pin(WorkerSleep::new(duration)))))
    }

    fn sleep_until(&self, deadline: Instant) -> Pin<Box<dyn hyper::rt::Sleep>> {
        Box::pin(GoSleep(std::sync::Mutex::new(Box::pin(WorkerSleep::until(deadline)))))
    }
}

/// hyper's sleeps are `Sync`; the lock is never contended (only the owner
/// polls it, through `&mut`).
struct GoSleep(std::sync::Mutex<Pin<Box<WorkerSleep>>>);

impl Future for GoSleep {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let sleep = self.get_mut().0.get_mut().unwrap_or_else(std::sync::PoisonError::into_inner);
        sleep.as_mut().poll(cx)
    }
}

impl hyper::rt::Sleep for GoSleep {}
