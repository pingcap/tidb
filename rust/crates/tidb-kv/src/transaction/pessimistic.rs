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
use std::collections::BTreeMap;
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

/// Locks one statement acquired, and the timestamp they were acquired under.
#[derive(Clone, Debug, PartialEq)]
pub struct AcquiredLocks {
    /// Statement timestamp every lock in this batch carries.
    pub for_update_ts: u64,
    /// Row values TiKV returned with the locks — Go `LockCtx.Values`, filled
    /// when the request carried `return_values`
    /// (`pkg/executor/point_get.go:614 InitReturnValues(1)`; the response
    /// lands in `TxnCtx.SetPessimisticLockCache`, and the executor's own
    /// `get` then reads from that cache instead of storage). Empty unless
    /// the `LockCtx` asked for them (`InitReturnValues`). A key maps to `None` when TiKV reports it absent.
    pub values: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    /// client-go `LockCtx.Stats` of the call, which Go hands the statement
    /// through `util.LockKeysDetailCtxKey`.
    pub lock_keys_detail: Option<tikv_client::util::LockKeysDetails>,
}
