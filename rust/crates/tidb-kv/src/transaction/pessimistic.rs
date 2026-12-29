// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! TiDB lock errors and statement contracts over client-rust.
use std::time::Duration;

/// Wait budget for one locking statement, in client-go's exact encoding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LockWaitTime {
    /// `SELECT ... FOR UPDATE NOWAIT`: fail the statement rather than queue.
    NoWait,
    /// Wait as long as the surrounding call allows.
    AlwaysWait,
    /// Wait at most this long, then fail with a lock-wait timeout.
    Timeout(Duration),
}

impl Default for LockWaitTime {
    fn default() -> Self {
        Self::Timeout(Duration::from_secs(
            tidb_vardef::defaults::DEF_INNODB_LOCK_WAIT_TIMEOUT as u64,
        ))
    }
}

impl LockWaitTime {
    /// The `lockWaitTime` milliseconds a `LockCtx` carries (client-go
    /// `LockNoWait` is -1; always waiting is unbounded here).
    #[must_use]
    pub fn lock_wait_time(self) -> i64 {
        match self {
            Self::NoWait => -1,
            Self::AlwaysWait => i64::MAX,
            Self::Timeout(timeout) => i64::try_from(timeout.as_millis()).unwrap_or(i64::MAX),
        }
    }
}
