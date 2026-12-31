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

//! The commit-time schema lease check.
//!
//! client-go `twoPhaseCommitter.checkSchemaValid` (`2pc.go:2149-2168`): a
//! transaction carries the session's `SchemaLeaseChecker` (Go
//! `kv.SchemaChecker`, set by `SetOptionsBeforeCommit`,
//! `pkg/sessiontxn/isolation/base.go:560-616`), and the committer asks it
//! whether the schema the transaction was planned against is still the one
//! in force at the timestamp the commit will carry. A transaction with no
//! checker commits unchecked -- Go: "Schema check is not mandatory since MDL
//! is introduced".
//!
//! The checker itself lives above this crate (it needs the domain's schema
//! validator); this crate only knows when to ask and what to do with the
//! answer: the three client-go call sites, in [`super::coordinator`].


/// Go `domain.ErrInfoSchemaChanged` (8028) or `ErrInfoSchemaExpired` (8027).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SchemaLeaseError {
    /// The Go error, as the checker raises it.
    pub error: tidb_terror::TerrorError,
}

impl std::fmt::Display for SchemaLeaseError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.error.fmt(formatter)
    }
}

impl std::error::Error for SchemaLeaseError {}

/// client-go `transaction.SchemaLeaseChecker`.
pub trait SchemaLeaseChecker: Send + Sync {
    /// Go `CheckBySchemaVer`: whether a transaction that started at the
    /// schema version `start_schema_ver` may commit at `txn_ts`.
    ///
    /// # Errors
    ///
    /// Go `ErrInfoSchemaChanged` or `ErrInfoSchemaExpired`.
    fn check_by_schema_ver(&self, txn_ts: u64, start_schema_ver: i64) -> Result<(), SchemaLeaseError>;
}
