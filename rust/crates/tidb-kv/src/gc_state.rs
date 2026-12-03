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

//! The read path's GC safe-point check as TiDB sees it: client-go's
//! `KVStore.CheckVisibility`, answered by the node's store (client-rust's
//! `KvStore`, which keeps the txn safe point current as client-go's
//! `runTxnSafePointUpdater` does), and its two failures carried to SQL as
//! `pkg/store/driver/error` maps them.
//!
//! # Why the check is after the read, not before it
//!
//! client-go calls `CheckVisibility` *after* a Get or Scan returns
//! (`txnkv/txnsnapshot/snapshot.go:325,773` and `scan.go:287`), not before the
//! snapshot is opened. Checking first would prove nothing: GC can advance while
//! the RPC is in flight. Checking after means every value handed to the caller
//! was either read above the safe point known at that moment, or rejected.
//! Callers must not "optimize" it into a pre-check.

use std::sync::Arc;

/// client-go `KVStore.CheckVisibility` as the transactions opened over a store
/// hold it: `Ok` while a start ts is above the store's txn safe point, else
/// client-go's `ErrTxnAbortedByGC` or `ErrPDServerTimeout` (which
/// `pkg/store/driver/error.ToTiDBErr` maps to 9006 / 9001). It keeps the
/// store, and so its safe-point updater, alive.
pub type StoreVisibility = Arc<dyn Fn(u64) -> Result<(), tikv_client::Error> + Send + Sync>;
