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


/// Typed error identity used by executor/server mapping and receipts.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TransactionCause {
    /// The session's schema lease check refused the commit: the schema the
    /// transaction was planned against changed, or the lease vouching for it
    /// ran out (client-go `checkSchemaValid`; Go `ErrInfoSchemaChanged` /
    /// `ErrInfoSchemaExpired`).
    SchemaLease {
        /// The Go error: `ErrInfoSchemaChanged` (8028) or
        /// `ErrInfoSchemaExpired` (8027).
        error: tidb_terror::TerrorError,
    },
    /// Insert assertion observed an existing encoded key.
    AlreadyExists {
        /// Exact encoded existing key.
        key: Vec<u8>,
        /// The value this transaction staged for `key` (client-go
        /// `ErrKeyExist.Value`; TiDB's `SelectValueHistory` read when the
        /// engine leaves it empty), which names the duplicated row.
        value: Vec<u8>,
        /// TiKV diagnostic detail.
        detail: String,
    },
    /// A mutation assertion failed, independently of duplicate-key checking.
    AssertionFailed {
        /// Exact encoded assertion key.
        key: Vec<u8>,
        /// Wire assertion enum, including unrecognized values from the store.
        assertion: i32,
        /// Timestamp of the transaction whose assertion failed.
        start_ts: u64,
        /// Existing version's transaction start timestamp.
        existing_start_ts: u64,
        /// Existing version's commit timestamp.
        existing_commit_ts: u64,
        /// TiKV diagnostic detail.
        detail: String,
    },
    /// TiKV reported an optimistic write conflict.
    WriteConflict {
        /// TiKV conflict diagnostic.
        detail: String,
        /// Go `newWriteConflictError`'s arguments, when TiKV returned the
        /// conflict's fields; the session's commit rewrites their table-ID
        /// fields before the client sees them.
        args: Option<Box<crate::driver::transaction_error::WriteConflictArgs>>,
    },
    /// TiKV confirmed that shared-lock ownership was lost during an upgrade.
    /// The key is rendered under the source redaction policy at classification.
    SharedLockLost {
        /// Transaction start timestamp.
        start_ts: u64,
        /// Redacted encoded key text used by the source error message.
        key: String,
    },
    /// A lock prevented a determinate mutation result.
    Lock {
        /// Exact encoded locked key.
        key: Vec<u8>,
        /// Lock recovery diagnostic.
        detail: String,
    },
    /// Region routing or a definitive region response failed.
    Region {
        /// Region recovery diagnostic.
        detail: String,
    },
    /// A client-go-compatible backoff budget returned its effective
    /// longest-sleep category, or reached the excluded-only cap.
    BackoffExhausted {
        /// Exact backoff category whose source error must reach SQL mapping.
        terminal: tikv_client::retry::RetryTerminal,
        /// Operator/backoff diagnostic retained on the cause. SQL conversion
        /// selects the pinned client-go source sentinel from `kind`.
        detail: String,
    },
    /// Physical transport or local completion failed.
    Transport {
        /// Physical transport diagnostic.
        detail: String,
    },
    /// PD timestamp allocation failed.
    Timestamp {
        /// PD timestamp diagnostic.
        detail: String,
    },
    /// A response violated the bounded transaction contract.
    InvalidResponse {
        /// Exact bounded-contract violation.
        detail: String,
    },
}

impl TransactionCause {
    /// The key this cause names, when the cause carries one: the duplicate
    /// consumers match retained per-key hints against it.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        match self {
            Self::AlreadyExists { key, .. } | Self::AssertionFailed { key, .. } => key,
            _ => &[],
        }
    }
}

impl std::fmt::Display for TransactionCause {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AlreadyExists { detail, .. }
            | Self::AssertionFailed { detail, .. }
            | Self::WriteConflict { detail, .. }
            | Self::Lock { detail, .. }
            | Self::Region { detail }
            | Self::BackoffExhausted { detail, .. }
            | Self::Transport { detail }
            | Self::Timestamp { detail }
            | Self::InvalidResponse { detail } => formatter.write_str(detail),
            Self::SchemaLease { error } => formatter.write_str(error.message()),
            Self::SharedLockLost { start_ts, key } => write!(
                formatter,
                "Shared lock was lost during lock upgrade; transaction cannot continue, txnStartTS={start_ts}, key={key}"
            ),
        }
    }
}

/// Truthful terminal classification at the normal-2PC publication boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OptimisticTransactionState {
    /// No write command was published.
    ReadOnly,
    /// The primary commit response was confirmed and secondaries were attempted.
    Committed,
    /// No primary attempt may have committed and every possibly-prewritten key was rolled back.
    RolledBack,
    /// Pre-primary cleanup did not confirm rollback of every possibly prewritten key.
    CleanupFailed,
    /// A primary Commit was published but its outcome could not be determined.
    Undetermined,
}

/// What a transaction attempt did, for its caller.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OptimisticTransactionReceipt {
    /// Shared process authority identity that opened this transaction.
    pub authority_id: u64,
    /// Real PD start timestamp used by reads and prewrites.
    pub start_ts: u64,
    /// Commit timestamp, zero until the commit phase begins. Allocated by PD
    /// for a two-phase commit, and derived from the prewrite responses for
    /// async commit and 1PC.
    pub commit_ts: u64,
    /// Lexicographically smallest encoded mutation key.
    pub primary_key: Vec<u8>,
    /// Number of immutable mutations admitted by the transaction.
    pub mutation_count: usize,
    /// Source-shaped lock TTL including size and elapsed read time.
    pub lock_ttl_ms: u64,
}

impl OptimisticTransactionReceipt {
    /// Starts one transaction's receipt from the facts known at Prewrite: who
    /// opened it, at which timestamp, under which primary key, and how many
    /// mutations it admitted.
    #[must_use]
    pub fn new(
        authority_id: u64,
        start_ts: u64,
        primary_key: Vec<u8>,
        mutation_count: usize,
    ) -> Self {
        Self {
            authority_id,
            start_ts,
            commit_ts: 0,
            primary_key,
            mutation_count,
            lock_ttl_ms: 0,
        }
    }
}

/// Explicit zero-write completion for missing or unchanged point UPDATE.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadOnlyTransaction {
    /// Shared process authority identity that served this transaction.
    pub authority_id: u64,
    /// Real PD snapshot timestamp used by this transaction.
    pub start_ts: u64,
    /// No Prewrite, Commit, or BatchRollback was published.
    pub state: OptimisticTransactionState,
}
