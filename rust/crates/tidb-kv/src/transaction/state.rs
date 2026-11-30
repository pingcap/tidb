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
