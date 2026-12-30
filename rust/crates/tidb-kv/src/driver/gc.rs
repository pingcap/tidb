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

//! What Go's PD client answers about garbage collection:
//! `github.com/tikv/pd/client/clients/gc`.

/// Go `gc.AdvanceTxnSafePointResult`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AdvanceTxnSafePointResult {
    /// Go `OldTxnSafePoint`.
    pub old_txn_safe_point: u64,
    /// Go `Target`.
    pub target: u64,
    /// Go `NewTxnSafePoint`.
    pub new_txn_safe_point: u64,
    /// Go `BlockerDescription`.
    pub blocker_description: String,
}

/// Go `gc.AdvanceGCSafePointResult`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AdvanceGcSafePointResult {
    /// Go `OldGCSafePoint`.
    pub old_gc_safe_point: u64,
    /// Go `Target`.
    pub target: u64,
    /// Go `NewGCSafePoint`.
    pub new_gc_safe_point: u64,
}

/// Go `gc.GCBarrierInfo`, the TTL never expiring.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GcBarrierInfo {
    /// Go `BarrierID`.
    pub barrier_id: String,
    /// Go `BarrierTS`.
    pub barrier_ts: u64,
}

/// Go `gc.GCState`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GcState {
    /// Go `KeyspaceID`.
    pub keyspace_id: u32,
    /// Go `IsKeyspaceLevelGC`: whether the keyspace collects garbage by itself.
    pub is_keyspace_level_gc: bool,
    /// Go `TxnSafePoint`.
    pub txn_safe_point: u64,
    /// Go `GCSafePoint`.
    pub gc_safe_point: u64,
    /// Go `gcBarriers`, unexported there, so JSON leaves it out; `None` when
    /// it was not read (`HasGCBarriers() == false`).
    pub gc_barriers: Option<Vec<GcBarrierInfo>>,
}
