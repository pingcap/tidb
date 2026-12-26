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

//! The running state of a transaction, from `pkg/session/txninfo/txn_info.go`.

use std::sync::LazyLock;

use tidb_metrics::session::{TXN_STATE_ENTERING_COUNT, TXN_STATE_SECONDS};
use tikv_client::metrics::{ShardedCounter, ShardedHistogram};

/// Go `txninfo.TxnRunningState`: the current state of a transaction.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum TxnRunningState {
    /// Waiting for the user's next statement.
    #[default]
    Idle,
    /// Executing a statement.
    Running,
    /// Trying to acquire a lock.
    LockAcquiring,
    /// (At least trying to be) committing.
    Committing,
    /// Rolling back.
    RollingBack,
}

/// Go `TxnRunningStateStrs`: the names of the states, in their order.
pub const TXN_RUNNING_STATE_STRS: [&str; 5] = ["Idle", "Running", "LockWaiting", "Committing", "RollingBack"];

/// The states' metric labels, in their order.
const LABELS: [&str; 5] = ["idle", "executing_sql", "acquiring_lock", "committing", "rolling_back"];

static TXN_DURATION_HISTOGRAM_FOR_STATE: LazyLock<[[ShardedHistogram; 2]; 5]> = LazyLock::new(|| {
    LABELS.map(|state| ["false", "true"].map(|has_lock| TXN_STATE_SECONDS.with_label_values(&[state, has_lock])))
});

static TXN_STATUS_ENTERING_COUNTER_FOR_STATE: LazyLock<[ShardedCounter; 5]> =
    LazyLock::new(|| LABELS.map(|state| TXN_STATE_ENTERING_COUNT.with_label_values(&[state])));

/// Go `txninfo.TxnDurationHistogram`: the observer of the time spent in
/// `state`, by whether the transaction had waited for a lock.
pub fn txn_duration_histogram(state: TxnRunningState, has_lock: bool) -> &'static ShardedHistogram {
    &TXN_DURATION_HISTOGRAM_FOR_STATE[state as usize][usize::from(has_lock)]
}

/// Go `txninfo.TxnStatusEnteringCounter`: the counter of transactions
/// entering `state`.
pub fn txn_status_entering_counter(state: TxnRunningState) -> &'static ShardedCounter {
    &TXN_STATUS_ENTERING_COUNTER_FOR_STATE[state as usize]
}
