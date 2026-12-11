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

//! Go `pkg/sessiontxn/failpoint.go`'s counters: what the providers' test
//! failpoints count into the session (`sctx.SetValue`) for tests to read.
//! Go keeps them as session values; here the session holds one
//! [`TsoCounters`] and lends it through [`crate::TxnContext`].

use std::sync::atomic::{AtomicU64, Ordering};

/// Go `BreakPointBeforeExecutorFirstRun`: the stop point where the session
/// stops before the executor's first run. Only for tests.
pub const BREAK_POINT_BEFORE_EXECUTOR_FIRST_RUN: &str = "beforeExecutorFirstRun";

/// Go `BreakPointOnStmtRetryAfterLockError`: the stop point where the
/// session stops after `OnStmtRetry` when a lock error happens. Only for
/// tests.
pub const BREAK_POINT_ON_STMT_RETRY_AFTER_LOCK_ERROR: &str = "lockErrorAndThenOnStmtRetryCalled";

/// Go `TsoRequestCount`, `TsoWaitCount`, `TsoUseConstantCount` and
/// `CallOnStmtRetryCount`.
#[derive(Debug, Default)]
pub struct TsoCounters {
    tso_request_count: AtomicU64,
    tso_wait_count: AtomicU64,
    tso_use_constant_count: AtomicU64,
    call_on_stmt_retry_count: AtomicU64,
}

impl TsoCounters {
    /// Go `TsoRequestCountInc`: "there is a tso cmd request".
    pub fn tso_request_count_inc(&self) {
        self.tso_request_count.fetch_add(1, Ordering::Relaxed);
    }

    /// Go `TsoWaitCountInc`: "there is a waiting tso operation".
    pub fn tso_wait_count_inc(&self) {
        self.tso_wait_count.fetch_add(1, Ordering::Relaxed);
    }

    /// Go `TsoUseConstantCountInc`.
    pub fn tso_use_constant_count_inc(&self) {
        self.tso_use_constant_count.fetch_add(1, Ordering::Relaxed);
    }

    /// Go `OnStmtRetryCountInc`.
    pub fn on_stmt_retry_count_inc(&self) {
        self.call_on_stmt_retry_count
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Go `TsoRequestCount`'s count.
    #[must_use]
    pub fn tso_request_count(&self) -> u64 {
        self.tso_request_count.load(Ordering::Relaxed)
    }

    /// Go `TsoWaitCount`'s count.
    #[must_use]
    pub fn tso_wait_count(&self) -> u64 {
        self.tso_wait_count.load(Ordering::Relaxed)
    }

    /// Go `TsoUseConstantCount`'s count.
    #[must_use]
    pub fn tso_use_constant_count(&self) -> u64 {
        self.tso_use_constant_count.load(Ordering::Relaxed)
    }

    /// Go `CallOnStmtRetryCount`'s count.
    #[must_use]
    pub fn call_on_stmt_retry_count(&self) -> u64 {
        self.call_on_stmt_retry_count.load(Ordering::Relaxed)
    }

    /// Go `resetAllTsoCounter` (`sctx.SetValue(..., 0)` for each).
    pub fn reset(&self) {
        for counter in [
            &self.tso_request_count,
            &self.tso_wait_count,
            &self.tso_use_constant_count,
            &self.call_on_stmt_retry_count,
        ] {
            counter.store(0, Ordering::Relaxed);
        }
    }
}
