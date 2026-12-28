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

//! Go `pkg/session/metrics` (`metrics.go`): the series `InitMetricsVars`
//! binds once from `pkg/metrics` families, so a statement or transaction
//! observes a bound child instead of resolving its labels (a shared lock and
//! a reference count) on every call.
//!
//! Go's plain aliases of unlabelled families (`TelemetryIndexMerge =
//! metrics.TelemetryIndexMergeUsage`, the partition counters, ...) are the
//! families themselves here, and the CTE usage children live with their
//! family (`tidb_metrics::telemetry`). `SessionExecuteCompileDuration*` and
//! `SessionExecuteParseDuration*` bind families this node does not declare.

use std::sync::LazyLock;

use prometheus::{Counter, Histogram};
use tikv_client::metrics::ShardedHistogram;
use tidb_metrics::session::{NON_TRANSACTIONAL_DML_COUNT, SESSION_RETRY, STATEMENT_PER_TRANSACTION, TRANSACTION_DURATION};
use tidb_metrics::telemetry::TELEMETRY_ACCOUNT_LOCK_CNT;

// Go `pkg/metrics` label values.
const LBL_PESSIMISTIC: &str = "pessimistic";
const LBL_OPTIMISTIC: &str = "optimistic";
const LBL_OK: &str = tidb_metrics::server::labels::OK;
const LBL_ERROR: &str = tidb_metrics::server::labels::ERROR;
const LBL_COMMIT: &str = "commit";
const LBL_ABORT: &str = "abort";
const LBL_INTERNAL: &str = "internal";
const LBL_GENERAL: &str = "general";

macro_rules! bind {
    ($(#[$doc:meta])* $name:ident: $ty:ty = $family:ident[$($label:expr),+]) => {
        $(#[$doc])*
        pub static $name: LazyLock<$ty> = LazyLock::new(|| $family.with_label_values(&[$($label),+]));
    };
}

bind!(/// Go `NonTransactionalDeleteCount`.
    NON_TRANSACTIONAL_DELETE_COUNT: Counter = NON_TRANSACTIONAL_DML_COUNT["delete"]);
bind!(/// Go `NonTransactionalInsertCount`.
    NON_TRANSACTIONAL_INSERT_COUNT: Counter = NON_TRANSACTIONAL_DML_COUNT["insert"]);
bind!(/// Go `NonTransactionalUpdateCount`.
    NON_TRANSACTIONAL_UPDATE_COUNT: Counter = NON_TRANSACTIONAL_DML_COUNT["update"]);

bind!(/// Go `StatementPerTransactionPessimisticOKInternal`.
    STATEMENT_PER_TRANSACTION_PESSIMISTIC_OK_INTERNAL: ShardedHistogram = STATEMENT_PER_TRANSACTION[LBL_PESSIMISTIC, LBL_OK, LBL_INTERNAL]);
bind!(/// Go `StatementPerTransactionPessimisticOKGeneral`.
    STATEMENT_PER_TRANSACTION_PESSIMISTIC_OK_GENERAL: ShardedHistogram = STATEMENT_PER_TRANSACTION[LBL_PESSIMISTIC, LBL_OK, LBL_GENERAL]);
bind!(/// Go `StatementPerTransactionPessimisticErrorInternal`.
    STATEMENT_PER_TRANSACTION_PESSIMISTIC_ERROR_INTERNAL: ShardedHistogram = STATEMENT_PER_TRANSACTION[LBL_PESSIMISTIC, LBL_ERROR, LBL_INTERNAL]);
bind!(/// Go `StatementPerTransactionPessimisticErrorGeneral`.
    STATEMENT_PER_TRANSACTION_PESSIMISTIC_ERROR_GENERAL: ShardedHistogram = STATEMENT_PER_TRANSACTION[LBL_PESSIMISTIC, LBL_ERROR, LBL_GENERAL]);
bind!(/// Go `StatementPerTransactionOptimisticOKInternal`.
    STATEMENT_PER_TRANSACTION_OPTIMISTIC_OK_INTERNAL: ShardedHistogram = STATEMENT_PER_TRANSACTION[LBL_OPTIMISTIC, LBL_OK, LBL_INTERNAL]);
bind!(/// Go `StatementPerTransactionOptimisticOKGeneral`.
    STATEMENT_PER_TRANSACTION_OPTIMISTIC_OK_GENERAL: ShardedHistogram = STATEMENT_PER_TRANSACTION[LBL_OPTIMISTIC, LBL_OK, LBL_GENERAL]);
bind!(/// Go `StatementPerTransactionOptimisticErrorInternal`.
    STATEMENT_PER_TRANSACTION_OPTIMISTIC_ERROR_INTERNAL: ShardedHistogram = STATEMENT_PER_TRANSACTION[LBL_OPTIMISTIC, LBL_ERROR, LBL_INTERNAL]);
bind!(/// Go `StatementPerTransactionOptimisticErrorGeneral`.
    STATEMENT_PER_TRANSACTION_OPTIMISTIC_ERROR_GENERAL: ShardedHistogram = STATEMENT_PER_TRANSACTION[LBL_OPTIMISTIC, LBL_ERROR, LBL_GENERAL]);
bind!(/// Go `TransactionDurationPessimisticCommitInternal`.
    TRANSACTION_DURATION_PESSIMISTIC_COMMIT_INTERNAL: ShardedHistogram = TRANSACTION_DURATION[LBL_PESSIMISTIC, LBL_COMMIT, LBL_INTERNAL]);
bind!(/// Go `TransactionDurationPessimisticCommitGeneral`.
    TRANSACTION_DURATION_PESSIMISTIC_COMMIT_GENERAL: ShardedHistogram = TRANSACTION_DURATION[LBL_PESSIMISTIC, LBL_COMMIT, LBL_GENERAL]);
bind!(/// Go `TransactionDurationPessimisticAbortInternal`.
    TRANSACTION_DURATION_PESSIMISTIC_ABORT_INTERNAL: ShardedHistogram = TRANSACTION_DURATION[LBL_PESSIMISTIC, LBL_ABORT, LBL_INTERNAL]);
bind!(/// Go `TransactionDurationPessimisticAbortGeneral`.
    TRANSACTION_DURATION_PESSIMISTIC_ABORT_GENERAL: ShardedHistogram = TRANSACTION_DURATION[LBL_PESSIMISTIC, LBL_ABORT, LBL_GENERAL]);
bind!(/// Go `TransactionDurationOptimisticCommitInternal`.
    TRANSACTION_DURATION_OPTIMISTIC_COMMIT_INTERNAL: ShardedHistogram = TRANSACTION_DURATION[LBL_OPTIMISTIC, LBL_COMMIT, LBL_INTERNAL]);
bind!(/// Go `TransactionDurationOptimisticCommitGeneral`.
    TRANSACTION_DURATION_OPTIMISTIC_COMMIT_GENERAL: ShardedHistogram = TRANSACTION_DURATION[LBL_OPTIMISTIC, LBL_COMMIT, LBL_GENERAL]);
bind!(/// Go `TransactionDurationOptimisticAbortInternal`.
    TRANSACTION_DURATION_OPTIMISTIC_ABORT_INTERNAL: ShardedHistogram = TRANSACTION_DURATION[LBL_OPTIMISTIC, LBL_ABORT, LBL_INTERNAL]);
bind!(/// Go `TransactionDurationOptimisticAbortGeneral`.
    TRANSACTION_DURATION_OPTIMISTIC_ABORT_GENERAL: ShardedHistogram = TRANSACTION_DURATION[LBL_OPTIMISTIC, LBL_ABORT, LBL_GENERAL]);
bind!(/// Go `TransactionRetryInternal`.
    TRANSACTION_RETRY_INTERNAL: Histogram = SESSION_RETRY[LBL_INTERNAL]);
bind!(/// Go `TransactionRetryGeneral`.
    TRANSACTION_RETRY_GENERAL: Histogram = SESSION_RETRY[LBL_GENERAL]);

bind!(/// Go `TelemetryLockUserUsage`.
    TELEMETRY_LOCK_USER_USAGE: Counter = TELEMETRY_ACCOUNT_LOCK_CNT["lockUser"]);
bind!(/// Go `TelemetryUnlockUserUsage`.
    TELEMETRY_UNLOCK_USER_USAGE: Counter = TELEMETRY_ACCOUNT_LOCK_CNT["unlockUser"]);
bind!(/// Go `TelemetryCreateOrAlterUserUsage`.
    TELEMETRY_CREATE_OR_ALTER_USER_USAGE: Counter = TELEMETRY_ACCOUNT_LOCK_CNT["createOrAlterUser"]);
