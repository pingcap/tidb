// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.

//! Transactional related functionality.
//!
//! Using the [`TransactionClient`](client::Client) you can utilize TiKV's transactional interface.
//!
//! This interface offers SQL-like transactions on top of the raw interface.
//!
//! **Warning:** It is not advisable to use both raw and transactional functionality in the same keyspace.

pub use buffer::{
    BatchBufferGetter, BatchSnapshotBufferGetter, BufferBatchGetter, BufferSnapshotBatchGetter,
};
pub use client::Client;
pub use client::ProtoLockInfo;
pub use kv_snapshot::KvSnapshot;
pub(crate) use lock::HasLocks;
pub use priority::Priority;
pub use snapshot::Snapshot;
pub use snapshot::SnapshotIterator;
pub use snapshot::SnapshotVisibilityValidator;
pub use snapshot::{DEFAULT_SCAN_BATCH_SIZE, GET_MAX_BACKOFF_MS};
pub use snapshot_stats::SnapshotPoolTaskDetails;
pub use snapshot_stats::SnapshotRpcCommand;
pub use snapshot_stats::SnapshotRuntimeStats;
pub use snapshot_stats::SnapshotScanDetail;
pub use snapshot_stats::SnapshotTimeDetail;
pub(crate) use snapshot_stats::SnapshotReadHook;
pub(crate) use transaction::PrewriteAmbiguityHook;
pub use snapshot_stats::{PointReadScanDetail, PointResponseStats};
pub use sync_client::{in_runtime_unless_goroutine, set_blocking_bridge, BlockingBridge, SyncTransactionClient};
pub(crate) use sync_client::{block_on_bridge, block_on_bridged, run_sync};
pub use sync_snapshot::SyncSnapshot;
pub use sync_snapshot::SyncSnapshotIterator;
pub use sync_transaction::{SyncKvSnapshot, SyncTransaction, SyncUnionStore};
pub use union_store::UnionStore;
pub use transaction::BinlogExecutor;
pub use transaction::BinlogWriteResult;
pub use transaction::CheckLevel;
#[doc(hidden)]
pub use transaction::HeartbeatOption;
pub use transaction::KvFilter;
pub use transaction::LifecycleHooks;
pub use transaction::Mutation;
pub use transaction::MutationAssertion;
pub use transaction::MutationFlags;
pub use transaction::MutationOptions;
pub use transaction::PipelinedTxnOptions;
pub use transaction::PrewriteEncounterLockPolicy;
pub use transaction::RelatedSchemaChange;
pub use transaction::RequestSource;
pub use transaction::SchemaLeaseChecker;
pub use transaction::SchemaVersion;
pub use transaction::SnapshotRequestType;
pub use transaction::SnapshotResourceGroupTagger;
pub use transaction::Transaction;
pub use transaction::TxnInfo;
pub use transaction::TransactionOptions;
pub use transaction::TransactionResourceGroupTagger;
pub use transaction::COMMIT_MAX_BACKOFF;
#[doc(hidden)]
pub use transaction::DEFAULT_LOCK_TTL;
pub use transaction::MANAGED_LOCK_TTL;
pub use transaction::MAX_PIPELINED_TXN_TTL;
pub use transaction::MAX_TXN_TIME_USE;
#[doc(hidden)]
pub use transaction::PESSIMISTIC_LOCK_MAX_BACKOFF;
pub use transaction::PREWRITE_MAX_BACKOFF;
#[doc(hidden)]
pub use transaction::PRE_SPLIT_DETECT_THRESHOLD;
#[doc(hidden)]
pub use transaction::PRE_SPLIT_SIZE_THRESHOLD;
#[doc(hidden)]
pub use transaction::TTL_FACTOR;

#[allow(dead_code)]
mod art;
mod buffer;
mod client;
pub mod gc;
mod kv_snapshot;
pub(crate) mod latch;
// client-go `txnkv/txnlock/lock_resolver.go` lives at its Go path.
pub(crate) use crate::txnkv::txnlock::lock_resolver as lock;
pub mod lowering;
mod priority;
pub mod range_task;
#[allow(dead_code)]
mod rbt;
pub(crate) mod requests;
pub use crate::txnkv::txnlock::lock::extract_lock_from_key_error;
pub use crate::txnkv::txnlock::lock::extract_locks_from_key_error;
pub(crate) use lock::reject_shared_locks;
pub(crate) use lock::resolve_locks_for_read_with_context_result;
pub(crate) use lock::resolve_locks_with_context;
pub(crate) use lock::resolve_locks_with_context_result;
pub use lock::Lock;
pub use lock::LockResolver;
pub(crate) use lock::ReadLockContext;
pub(crate) use lock::ReadLockHintsInRequest;
pub use lock::ResolveLocksContext;
pub use lock::ResolveLocksOptions;
pub(crate) use lock::ResolveLocksResult;
pub use lock::ResolvingLock;
pub use lock::ResolvingLocksGuard;
pub use lock::ASYNC_RESOLVE_LOCK_SEMAPHORE_LIMIT;
pub use lock::RESOLVED_CACHE_SIZE;
pub use crate::txnkv::txnlock::lock_resolver::TxnStatus;
#[doc(hidden)]
pub mod arena;
mod snapshot;
mod snapshot_stats;
mod sync_client;
mod sync_snapshot;
mod sync_transaction;
mod union_store;
mod txn_file;
mod txn_request;
pub use txn_file::{
    build_txn_file_max_backoff_ms, close_txn_file_idle_connections, is_request_source_use_txn_file,
    set_build_txn_file_max_backoff_ms,
};
#[allow(clippy::module_inception)]
mod transaction;
#[allow(dead_code)]
pub mod unionstore;
