// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.

#![recursion_limit = "256"]
// The parity layer deliberately retains source-shaped constructors, state
// tables, and compatibility probes. Nightly Clippy changes frequently add
// style-only diagnostics for those stable interfaces; keep this explicit
// baseline so `-D warnings` still rejects every unclassified lint category.

#![allow(
    clippy::almost_complete_range,
    clippy::await_holding_lock,
    clippy::chunks_exact_to_as_chunks,
    clippy::cloned_ref_to_slice_refs,
    clippy::enum_variant_names,
    clippy::int_plus_one,
    clippy::iter_overeager_cloned,
    clippy::len_zero,
    clippy::manual_checked_ops,
    clippy::manual_is_multiple_of,
    clippy::needless_lifetimes,
    clippy::needless_update,
    clippy::obfuscated_if_else,
    clippy::question_mark,
    clippy::redundant_field_names,
    clippy::should_implement_trait,
    clippy::too_many_arguments,
    clippy::type_complexity,
    clippy::unnecessary_cast,
    clippy::unnecessary_lazy_evaluations,
    clippy::unnecessary_map_or,
    clippy::unnecessary_unwrap,
    clippy::useless_conversion
)]

//! This crate provides an easy-to-use client for [TiKV](https://github.com/tikv/tikv), a
//! distributed, transactional key-value database written in Rust.
//!
//! This crate lets you connect to a TiKV cluster and use either a transactional or raw (simple
//! get/put style without transactional consistency guarantees) API to access and update your data.
//!
//! The TiKV Rust client supports several levels of abstraction. The most convenient way to use the
//! client is via [`RawClient`] and [`TransactionClient`]. This gives a very high-level API which
//! mostly abstracts over the distributed nature of the store and has sensible defaults for all
//! protocols. This interface can be configured, primarily when creating the client or transaction
//! objects via the [`Config`] and [`TransactionOptions`] structs. Using some options, you can take
//! over parts of the protocols (such as retrying failed messages) yourself.
//!
//! The lowest level of abstraction is to create and send gRPC messages directly to TiKV (and PD)
//! nodes. The `tikv-client-store` and `tikv-client-pd` crates make this easier than using the
//! protobuf definitions and a gRPC library directly, but give you the same level of control.
//!
//! In between these levels of abstraction, you can send and receive individual messages to the TiKV
//! cluster, but take advantage of library code for common operations such as resolving data to
//! regions and thus nodes in the cluster, or retrying failed messages. This can be useful for
//! testing a TiKV cluster or for some advanced use cases. See the [`request`] module for
//! this API, and [`raw::lowering`] and [`transaction::lowering`] for
//! convenience methods for creating request objects.
//!
//! ## Choosing an API
//!
//! This crate offers both [raw](RawClient) and
//! [transactional](Transaction) APIs. You should choose just one for your system.
//!
//! The consequence of supporting transactions is increased overhead of coordination with the
//! placement driver and TiKV, and additional code complexity.
//!
//! *While it is possible to use both APIs at the same time, doing so is unsafe and unsupported.*
//!
//! ### Transactional
//!
//! The [transactional](Transaction) API supports **transactions** via multi-version
//! concurrency control (MVCC).
//!
//! Best when you mostly do complex sets of actions, actions which may require a rollback,
//! operations affecting multiple keys or values, or operations that depend on strong consistency.
//!
//!
//! ### Raw
//!
//! The [raw](RawClient) API has reduced coordination overhead, but lacks any
//! transactional abilities.
//!
//! Best when you mostly do single value changes, and have very limited cross-value
//! requirements. You will not be able to use transactions with this API.
//!
//! ## Usage
//!
//! The general flow of using the client crate is to create either a raw or transaction client
//! object (which can be configured) then send commands using the client object, or use it to create
//! transactions objects. In the latter case, the transaction is built up using various commands and
//! then committed (or rolled back).
//!
//! ### Examples
//!
//! Raw mode:
//!
//! ```rust,no_run
//! # use tikv_client::{RawClient, Result};
//! # use futures::prelude::*;
//! # fn main() -> Result<()> {
//! # futures::executor::block_on(async {
//! let client = RawClient::new(vec!["127.0.0.1:2379"]).await?;
//! client.put("key".to_owned(), "value".to_owned()).await?;
//! let value = client.get("key".to_owned()).await?;
//! # Ok(())
//! # })}
//! ```
//!
//! Transactional mode:
//!
//! ```rust,no_run
//! # use tikv_client::{TransactionClient, Result};
//! # use futures::prelude::*;
//! # fn main() -> Result<()> {
//! # futures::executor::block_on(async {
//! let txn_client = TransactionClient::new(vec!["127.0.0.1:2379"]).await?;
//! let mut txn = txn_client.begin_optimistic().await?;
//! txn.put("key".to_owned(), "value".to_owned()).await?;
//! let value = txn.get("key".to_owned()).await?;
//! txn.commit().await?;
//! # Ok(())
//! # })}
//! ```

#![allow(clippy::field_reassign_with_default)]
#![allow(clippy::result_large_err)]

// Tests run on jemalloc, as TiDB's binaries do.
#[cfg(test)]
#[global_allocator]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// A nextest test process closes the pipe descriptors it inherited before
/// `main` (TiDB's `tidb-jemalloc` does the same for its test binaries).
/// nextest spawns tests from several threads, and on macOS std makes a
/// child's stdout/stderr pipe with `pipe()` and sets `FD_CLOEXEC` afterwards,
/// so a test spawned in between inherits another test's pipe ends and holds
/// them: nextest then sees no EOF on that test's output and reports LEAK.
#[cfg(all(test, unix))]
mod close_inherited_pipes {
    extern "C" fn close_inherited_pipes() {
        if std::env::var_os("NEXTEST_RUN_ID").is_none() {
            return;
        }
        // SAFETY: no preconditions.
        let limit = unsafe { libc::getdtablesize() }.clamp(3, 4096);
        for fd in 3..limit {
            // SAFETY: a zeroed stat is a valid output buffer; an unused
            // descriptor fails with EBADF.
            let mut stat: libc::stat = unsafe { std::mem::zeroed() };
            if unsafe { libc::fstat(fd, &mut stat) } == 0
                && (stat.st_mode & libc::S_IFMT) == libc::S_IFIFO
            {
                // SAFETY: nothing has used the descriptor: `main` has not
                // started.
                unsafe { libc::close(fd) };
            }
        }
    }

    #[used]
    #[cfg_attr(target_os = "macos", link_section = "__DATA,__mod_init_func")]
    #[cfg_attr(not(target_os = "macos"), link_section = ".init_array")]
    static CLOSE_INHERITED_PIPES: extern "C" fn() = close_inherited_pipes;

    const PROBE: &str = "TIKV_CLIENT_INHERITED_FD";

    /// The child half: the inherited descriptor is gone when a test runs.
    #[test]
    fn inherited_descriptor_is_closed_in_the_child() {
        let Some(fd) = std::env::var(PROBE).ok().and_then(|fd| fd.parse::<i32>().ok()) else {
            return;
        };
        // SAFETY: F_GETFD only reads the descriptor's flags.
        assert_eq!(unsafe { libc::fcntl(fd, libc::F_GETFD) }, -1, "fd {fd} survived");
    }

    /// A test process spawned with another process's pipe end (no
    /// `FD_CLOEXEC`) closes it at start.
    #[test]
    fn a_test_process_closes_a_pipe_it_inherited() {
        if std::env::var_os(PROBE).is_some() {
            return;
        }
        let mut fds = [0; 2];
        // SAFETY: a two-slot buffer for the pipe's ends.
        assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "close_inherited_pipes::inherited_descriptor_is_closed_in_the_child",
                "--nocapture",
            ])
            .env(PROBE, fds[1].to_string())
            .env("NEXTEST_RUN_ID", "inherited-pipe-probe")
            .status()
            .unwrap();
        // SAFETY: this process owns both ends.
        unsafe {
            libc::close(fds[0]);
            libc::close(fds[1]);
        }
        assert!(status.success(), "the child kept the inherited pipe: {status}");
    }
}

pub mod async_util;
pub mod backoff;
pub mod context;
pub mod error;
pub mod go;
pub mod interceptor;
pub mod io_runtime;
#[doc(hidden)]
pub mod intest;
#[doc(hidden)]
pub mod israce;
#[doc(hidden)]
pub mod logutil;
pub mod metrics;
#[doc(hidden)]
pub mod raw;
pub mod redact;
pub mod request;
pub mod retry;
pub mod tikv;
pub mod trace;
pub mod traffic;
#[doc(hidden)]
pub mod transaction;
pub mod txnkv;

mod common;
mod compat;
pub mod config;
pub mod kv;
mod locate;
pub mod oracle;
mod pd;
// client-go consumes kvproto as a separate public module. Re-export the shared
// workspace crate's exact type identity: public mock/test-support APIs expose
// these wire types, and downstream crates must be able to name them to
// implement traits such as `CoprocessorHandler`.
pub mod proto;
mod region;
mod region_cache;
mod region_request;
mod resource_control;
mod stats;
mod store;
pub use store::connection_thread;
#[doc(hidden)]
pub use store::raw_batch_streams_opened;
pub use pd::home as pd_home;
mod timestamp;
pub mod util;

#[doc(hidden)]
pub mod mock;
#[cfg(test)]
mod proptests;
pub mod testutils;

#[doc(inline)]
pub use common::security::SecurityManager;
pub use common::tls;
#[doc(inline)]
pub use common::Error;
#[doc(inline)]
pub use common::ProtoKeyError;
#[doc(inline)]
pub use common::ProtoRegionError;
#[doc(inline)]
pub use common::Result;
#[doc(inline)]
pub use config::Config;
#[doc(inline)]
pub use io_runtime::IoRuntime;
#[doc(inline)]
pub use config::RawApiVersion;
#[doc(inline)]
pub use config::TxnLocalLatches;
#[doc(inline)]
pub use proto::kvrpcpb::RequestOrigin;
#[doc(inline)]
pub use region_cache::{
    change_pd_region_meta_circuit_breaker_settings, set_region_cache_ttl_secs,
    set_region_cache_ttl_with_jitter, PdRegionMetaCircuitBreakerSettings, RegionCache,
    TiFlashComputeStoreCache, TiFlashLabelFilter, TiFlashRpcContextUnavailableDetail,
    TiFlashRpcContextUnavailableReason, TiFlashSelectionError,
};
#[doc(inline)]
pub use store::{get_default_request_origin, set_default_request_origin};
#[doc(inline)]
pub use util::RuDetails;

#[doc(inline)]
pub use crate::backoff::Backoff;
#[doc(inline)]
pub use crate::interceptor::{
    chain_rpc_interceptors, get_rpc_interceptor_from_ctx, new_rpc_interceptor,
    new_rpc_interceptor_with_passthrough, with_rpc_interceptor, MockInterceptorManager,
    RpcDispatchResult,
    RpcInterceptor, RpcInterceptorChain, RpcInterceptorHandle, RpcNext, RpcNextBlocking,
};
#[doc(inline)]
pub use crate::kv::codec;
#[doc(inline)]
pub use crate::kv::AccessLocationType;
#[doc(inline)]
pub use crate::kv::BatchGetOptions;
#[doc(inline)]
pub use crate::kv::BoundRange;
#[doc(inline)]
pub use crate::kv::DeadlockError;
#[doc(inline)]
pub use crate::kv::FlagsOp;
#[doc(inline)]
pub use crate::kv::GetOption;
#[doc(inline)]
pub use crate::kv::GetOptions;
#[doc(inline)]
pub use crate::kv::IntoOwnedRange;
#[doc(inline)]
pub use crate::kv::Key;
#[doc(inline)]
pub use crate::kv::KeyFlags;
#[doc(inline)]
pub use crate::kv::KeyRange;
#[doc(inline)]
pub use crate::kv::KvPair;
#[doc(inline)]
pub use crate::kv::LockContext;
#[doc(inline)]
pub use crate::kv::ReturnedValue;
#[doc(inline)]
pub use crate::kv::Value;
#[doc(inline)]
pub use crate::kv::ValueEntry;
#[doc(inline)]
pub use crate::kv::Variables;
#[doc(inline)]
pub use crate::kv::{
    ReplicaReadAdjuster, ReplicaReadAdjustment, ReplicaReadConfig, ReplicaReadSelectorOption,
    ReplicaReadType,
};
#[doc(inline)]
pub use crate::pd::backoff as pd_backoff;
/// Shared PD request batch collection and completion.
pub use crate::pd::batch as pd_batch;
pub use crate::pd::circuitbreaker as pd_circuitbreaker;
/// PD's HTTP API client (`github.com/tikv/pd/client/http`).
pub use crate::pd::http as pd_http;
/// pd-client's keyspace GC configuration.
pub use crate::pd::keyspace as pd_keyspace;
/// pd-client's meta storage client interface (`clients/metastorage`).
pub use crate::pd::metastorage as pd_metastorage;
pub use crate::pd::metrics as pd_metrics;
#[doc(inline)]
pub use crate::pd::opt as pd_options;
pub use crate::pd::region_service as pd_region_service;
/// pd-client's resource group controller (`resource_group/controller`).
pub use crate::pd::resource_group as pd_resource_group;
/// pd-client's resource manager options and settings paths.
pub use crate::pd::resource_manager_client as pd_resource_manager;
#[doc(inline)]
pub use crate::pd::service_discovery as pd_service_discovery;
pub use crate::pd::tso_batch as pd_tso_batch;
#[doc(inline)]
pub use crate::pd::{grpc_error_text, LeaderUpdate, PdClient};
#[doc(inline)]
pub use crate::pd::{get_store_liveness_timeout, set_store_liveness_timeout};
#[doc(inline)]
pub use crate::pd::{
    Cluster, CodecPdClient, PdRegionCodec, PdRpcClient, RegionScanOptions, RetryClient,
    RetryClientTrait,
};
#[doc(inline)]
pub use crate::raw::lowering as raw_lowering;
#[doc(inline)]
pub use crate::raw::Client as RawClient;
#[doc(inline)]
pub use crate::raw::ColumnFamily;
#[doc(inline)]
pub use crate::raw::RawChecksum;
pub use crate::raw::MAX_RAW_KV_SCAN_LIMIT;
#[doc(inline)]
pub use crate::region::{RegionId, RegionVerId, RegionWithLeader, RegionWithLeaderData, StoreId};
#[doc(inline)]
pub use crate::region_request::{
    load_shutting_down, store_shutting_down, SendReqOptions, SentRequest, AttemptAdmission, AttemptCapacity, AttemptToken,
    RegionRequestRuntimeStats, ReplicaAccessInfo, ReplicaAccessStats, RequestAttemptLimiter, RequestErrorStats, RequestReadType, RpcCanceller, RpcRuntimeStats,
};
#[doc(inline)]
pub use crate::request::RetryOptions;
#[doc(inline)]
pub use crate::resource_control::{
    disable_resource_control, enable_resource_control, resource_control_enabled, set_resource_control_interceptor,
    unset_resource_control_interceptor, RequestInfo as ResourceControlRequestInfo, ResourceControlContextProvider,
    RequestWaitResult, ResourceGroupController, ResourceGroupControllerHandle,
    ResponseInfo as ResourceControlResponseInfo, ResponseWaitResult, StoreResourceControl,
};
#[doc(inline)]
pub use crate::store::CommandType;
pub use crate::store::EndpointType;
pub use crate::store::StoreAddr;
#[doc(inline)]
pub use crate::timestamp::Timestamp;
#[doc(inline)]
pub use crate::timestamp::TimestampExt;
#[doc(inline)]
pub use crate::transaction::lowering as transaction_lowering;
#[doc(inline)]
pub use crate::transaction::CheckLevel;
#[doc(inline)]
pub use crate::transaction::Client as TransactionClient;
#[doc(inline)]
pub use crate::transaction::{CommitCost, KvSnapshot, ScanContext};
#[doc(inline)]
pub use crate::transaction::Priority;
#[doc(inline)]
pub use crate::transaction::ProtoLockInfo;
#[doc(inline)]
pub use crate::transaction::Snapshot;
pub use crate::transaction::SnapshotIterator;
#[doc(inline)]
pub use crate::transaction::SnapshotPoolTaskDetails;
#[doc(inline)]
pub use crate::transaction::SnapshotRequestType;
#[doc(inline)]
pub use crate::transaction::SnapshotResourceGroupTagger;
#[doc(inline)]
pub use crate::transaction::SnapshotRpcCommand;
#[doc(inline)]
pub use crate::transaction::SnapshotRuntimeStats;
#[doc(inline)]
#[doc(inline)]
pub use crate::transaction::SnapshotVisibilityValidator;
#[doc(inline)]
pub use crate::transaction::SyncSnapshot;
pub use crate::transaction::SyncSnapshotIterator;
#[doc(inline)]
pub use crate::transaction::SyncKvSnapshot;
pub use crate::transaction::SyncUnionStore;
pub use crate::transaction::UnionStore;
pub use crate::transaction::SyncTransaction;
#[doc(inline)]
pub use crate::transaction::SyncTransactionClient;
pub use crate::transaction::{set_blocking_bridge, BlockingBridge};
#[doc(inline)]
pub use crate::transaction::Transaction;
#[doc(inline)]
pub use crate::transaction::TransactionOptions;
pub use crate::transaction::TransactionResourceGroupTagger;
pub use crate::transaction::COMMIT_MAX_BACKOFF;
pub use crate::transaction::MANAGED_LOCK_TTL;
pub use crate::transaction::MAX_PIPELINED_TXN_TTL;
pub use crate::transaction::PREWRITE_MAX_BACKOFF;
pub use crate::transaction::{
    build_txn_file_max_backoff_ms, close_txn_file_idle_connections, is_request_source_use_txn_file,
    set_build_txn_file_max_backoff_ms,
};
pub use crate::transaction::{extract_lock_from_key_error, extract_locks_from_key_error};
pub use crate::transaction::{
    BinlogExecutor, BinlogWriteResult, KvFilter, LifecycleHooks, MutationAssertion, MutationFlags,
    MutationOptions, PipelinedTxnOptions, PrewriteEncounterLockPolicy, RelatedSchemaChange,
    SchemaLeaseChecker, SchemaVersion,
};
#[doc(inline)]
pub use crate::transaction::{PointReadScanDetail, PointResponseStats};
pub use crate::transaction::{DEFAULT_SCAN_BATCH_SIZE, GET_MAX_BACKOFF_MS};
pub use crate::util::RequestSource;

/// Go `pd/client/errs`, including checksum TSO leader-change retry classification.
pub use crate::pd::errs as pd_errs;
