//! Command identity and classification shared by TiKV RPC transport paths.
//!
//! This is the typed representation and batch request/response correlation
//! used by the client-go-compatible transport. Request context cloning and
//! streaming dispatch are integrated by the adjacent request and client
//! modules.

use crate::proto::{coprocessor, kvrpcpb, tikvpb};
use crate::stats::{BatchStreamMetrics, BatchStreamRequestCounter, BatchStreamTailKind};
use crate::{Error, Result};
use std::any::Any;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;

use super::batch::BatchRequestTelemetry;

/// The concrete TiKV RPC request or response kind.
///
/// Numeric values deliberately match client-go's `CmdType` declarations,
/// including its continued Go `iota` offsets between command groups.
#[allow(dead_code)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[repr(u16)]
pub enum CommandType {
    Get = 1,
    Scan = 2,
    Prewrite = 3,
    Commit = 4,
    Cleanup = 5,
    BatchGet = 6,
    BatchRollback = 7,
    ScanLock = 8,
    ResolveLock = 9,
    Gc = 10,
    DeleteRange = 11,
    PessimisticLock = 12,
    PessimisticRollback = 13,
    TxnHeartBeat = 14,
    CheckTxnStatus = 15,
    CheckSecondaryLocks = 16,
    FlashbackToVersion = 17,
    PrepareFlashbackToVersion = 18,
    Flush = 19,
    BufferBatchGet = 20,

    RawGet = 276,
    RawBatchGet = 277,
    RawPut = 278,
    RawBatchPut = 279,
    RawDelete = 280,
    RawBatchDelete = 281,
    RawDeleteRange = 282,
    RawScan = 283,
    RawGetKeyTtl = 284,
    RawCompareAndSwap = 285,
    RawChecksum = 286,

    UnsafeDestroyRange = 287,
    RegisterLockObserver = 288,
    CheckLockObserver = 289,
    RemoveLockObserver = 290,
    PhysicalScanLock = 291,
    StoreSafeTs = 292,
    LockWaitInfo = 293,
    GetHealthFeedback = 294,
    BroadcastTxnStatus = 295,

    Coprocessor = 552,
    CoprocessorStream = 553,
    BatchCoprocessor = 554,
    DispatchMppTask = 555,
    EstablishMppConnection = 556,
    CancelMppTask = 557,
    IsMppAlive = 558,

    MvccGetByKey = 1071,
    MvccGetByStartTs = 1072,
    SplitRegion = 1073,

    DebugGetRegionProperties = 2098,
    Compact = 2099,
    GetTiFlashSystemTable = 2100,

    Empty = 3125,
}

#[allow(dead_code)]
impl CommandType {
    /// Native spelling of client-go's `CmdGetKeyTTL = CmdRawGetKeyTTL` alias.
    pub const GET_KEY_TTL: Self = Self::RawGetKeyTtl;

    /// client-go `isReadReqForBusy`: whether TiKV's read path serves the
    /// command, so that a `ServerIsBusy` answer tells of the store's read
    /// health. A write refused by write flow control tells nothing of it.
    pub(crate) fn is_served_by_read_path(self) -> bool {
        matches!(
            self,
            Self::Get
                | Self::BatchGet
                | Self::Scan
                | Self::BufferBatchGet
                | Self::RawGet
                | Self::RawBatchGet
                | Self::RawScan
                | Self::RawGetKeyTtl
                | Self::RawChecksum
                | Self::ScanLock
                | Self::Coprocessor
                | Self::CoprocessorStream
                | Self::BatchCoprocessor
        )
    }

    /// Maps the stable Rust transport label back to client-go's dynamic
    /// command identity. Native-only or currently unsupported commands remain
    /// `None` and are reported as `Unknown`, matching `CmdType.String`'s
    /// fallback.
    ///
    /// Inlined, so that a constant label leaves a constant command.
    #[inline(always)]
    pub fn from_request_label(label: &str) -> Option<Self> {
        match label {
            "kv_get" => Some(Self::Get),
            "kv_scan" => Some(Self::Scan),
            "kv_prewrite" => Some(Self::Prewrite),
            "kv_commit" => Some(Self::Commit),
            "kv_cleanup" => Some(Self::Cleanup),
            "kv_batch_get" => Some(Self::BatchGet),
            "kv_batch_rollback" => Some(Self::BatchRollback),
            "kv_scan_lock" => Some(Self::ScanLock),
            "kv_resolve_lock" => Some(Self::ResolveLock),
            "kv_gc" => Some(Self::Gc),
            "kv_delete_range" => Some(Self::DeleteRange),
            "kv_pessimistic_lock" => Some(Self::PessimisticLock),
            "kv_pessimistic_rollback" => Some(Self::PessimisticRollback),
            "kv_txn_heart_beat" => Some(Self::TxnHeartBeat),
            "kv_check_txn_status" => Some(Self::CheckTxnStatus),
            "kv_check_secondary_locks_request" => Some(Self::CheckSecondaryLocks),
            "kv_flashback_to_version" => Some(Self::FlashbackToVersion),
            "kv_prepare_flashback_to_version" => Some(Self::PrepareFlashbackToVersion),
            "kv_flush" => Some(Self::Flush),
            "kv_buffer_batch_get" => Some(Self::BufferBatchGet),
            "raw_get" => Some(Self::RawGet),
            "raw_batch_get" => Some(Self::RawBatchGet),
            "raw_put" => Some(Self::RawPut),
            "raw_batch_put" => Some(Self::RawBatchPut),
            "raw_delete" => Some(Self::RawDelete),
            "raw_batch_delete" => Some(Self::RawBatchDelete),
            "raw_delete_range" => Some(Self::RawDeleteRange),
            "raw_scan" => Some(Self::RawScan),
            "raw_get_key_ttl" => Some(Self::RawGetKeyTtl),
            "raw_compare_and_swap" => Some(Self::RawCompareAndSwap),
            "raw_checksum" => Some(Self::RawChecksum),
            "unsafe_destroy_range" => Some(Self::UnsafeDestroyRange),
            "register_lock_observer" => Some(Self::RegisterLockObserver),
            "check_lock_observer" => Some(Self::CheckLockObserver),
            "remove_lock_observer" => Some(Self::RemoveLockObserver),
            "physical_scan_lock" => Some(Self::PhysicalScanLock),
            "store_safe_ts" => Some(Self::StoreSafeTs),
            "get_lock_wait_info" => Some(Self::LockWaitInfo),
            "get_health_feedback" => Some(Self::GetHealthFeedback),
            "broadcast_txn_status" => Some(Self::BroadcastTxnStatus),
            "coprocessor" => Some(Self::Coprocessor),
            "coprocessor_stream" => Some(Self::CoprocessorStream),
            "batch_coprocessor" => Some(Self::BatchCoprocessor),
            "dispatch_mpp_task" => Some(Self::DispatchMppTask),
            "establish_mpp_connection" => Some(Self::EstablishMppConnection),
            "cancel_mpp_task" => Some(Self::CancelMppTask),
            "is_alive" => Some(Self::IsMppAlive),
            "mvcc_get_by_key" => Some(Self::MvccGetByKey),
            "mvcc_get_by_start_ts" => Some(Self::MvccGetByStartTs),
            "split_region" => Some(Self::SplitRegion),
            "debug_get_region_properties" => Some(Self::DebugGetRegionProperties),
            "compact" => Some(Self::Compact),
            "get_tiflash_system_table" => Some(Self::GetTiFlashSystemTable),
            "empty" => Some(Self::Empty),
            _ => None,
        }
    }

    /// client-go's `CmdType.String()` result.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Get => "Get",
            Self::Scan => "Scan",
            Self::Prewrite => "Prewrite",
            Self::Commit => "Commit",
            Self::Cleanup => "Cleanup",
            Self::BatchGet => "BatchGet",
            Self::BatchRollback => "BatchRollback",
            Self::ScanLock => "ScanLock",
            Self::ResolveLock => "ResolveLock",
            Self::Gc => "GC",
            Self::DeleteRange => "DeleteRange",
            Self::PessimisticLock => "PessimisticLock",
            Self::PessimisticRollback => "PessimisticRollback",
            Self::TxnHeartBeat => "TxnHeartBeat",
            Self::CheckTxnStatus => "CheckTxnStatus",
            Self::CheckSecondaryLocks => "CheckSecondaryLocks",
            Self::FlashbackToVersion => "FlashbackToVersion",
            Self::PrepareFlashbackToVersion => "PrepareFlashbackToVersion",
            Self::Flush => "Flush",
            Self::BufferBatchGet => "BufferBatchGet",
            Self::RawGet => "RawGet",
            Self::RawBatchGet => "RawBatchGet",
            Self::RawPut => "RawPut",
            Self::RawBatchPut => "RawBatchPut",
            Self::RawDelete => "RawDelete",
            Self::RawBatchDelete => "RawBatchDelete",
            Self::RawDeleteRange => "RawDeleteRange",
            Self::RawScan => "RawScan",
            Self::RawGetKeyTtl => "RawGetKeyTTL",
            Self::RawCompareAndSwap => "RawCompareAndSwap",
            Self::RawChecksum => "RawChecksum",
            Self::UnsafeDestroyRange => "UnsafeDestroyRange",
            Self::RegisterLockObserver => "RegisterLockObserver",
            Self::CheckLockObserver => "CheckLockObserver",
            Self::RemoveLockObserver => "RemoveLockObserver",
            Self::PhysicalScanLock => "PhysicalScanLock",
            Self::StoreSafeTs => "StoreSafeTS",
            Self::LockWaitInfo => "LockWaitInfo",
            Self::GetHealthFeedback => "GetHealthFeedback",
            Self::BroadcastTxnStatus => "BroadcastTxnStatus",
            Self::Coprocessor => "Cop",
            Self::CoprocessorStream => "CopStream",
            Self::BatchCoprocessor => "BatchCop",
            Self::DispatchMppTask => "DispatchMPPTask",
            Self::EstablishMppConnection => "EstablishMPPConnection",
            Self::CancelMppTask => "CancelMPPTask",
            Self::IsMppAlive => "MPPAlive",
            Self::MvccGetByKey => "MvccGetByKey",
            Self::MvccGetByStartTs => "MvccGetByStartTS",
            Self::SplitRegion => "SplitRegion",
            Self::DebugGetRegionProperties => "DebugGetRegionProperties",
            Self::Compact => "Compact",
            Self::GetTiFlashSystemTable => "GetTiFlashSystemTable",
            Self::Empty => "Unknown",
        }
    }

    /// Whether client-go treats this as a debug service call.
    pub const fn is_debug(self) -> bool {
        matches!(self, Self::DebugGetRegionProperties)
    }

    /// Whether client-go permits query-kill interruption for this command.
    pub const fn is_interruptible(self) -> bool {
        !matches!(
            self,
            Self::PessimisticRollback | Self::BatchRollback | Self::Commit
        )
    }

    /// Whether this is a Green-GC protocol RPC.
    pub const fn is_green_gc(self) -> bool {
        matches!(
            self,
            Self::RegisterLockObserver
                | Self::CheckLockObserver
                | Self::RemoveLockObserver
                | Self::PhysicalScanLock
        )
    }

    /// Whether client-go classifies this command as a transactional write.
    pub const fn is_txn_write(self) -> bool {
        matches!(
            self,
            Self::PessimisticLock
                | Self::Prewrite
                | Self::Commit
                | Self::BatchRollback
                | Self::PessimisticRollback
                | Self::CheckTxnStatus
                | Self::CheckSecondaryLocks
                | Self::Cleanup
                | Self::TxnHeartBeat
                | Self::ResolveLock
                | Self::FlashbackToVersion
                | Self::PrepareFlashbackToVersion
                | Self::Flush
        )
    }

    /// Whether client-go classifies this command as a raw write.
    pub const fn is_raw_write(self) -> bool {
        matches!(self, Self::RawPut | Self::RawBatchPut | Self::RawDelete)
    }
}

/// An owned request that client-go can encode as a `BatchCommands` entry.
///
/// This exactly covers the `ToBatchCommandsRequest` switch in
/// `tikvrpc/tikvrpc.go`. Commands absent from that switch (for example
/// `RawChecksum`, diagnostics, and streaming calls) intentionally have no
/// variant here.
#[allow(dead_code)]
pub enum BatchCommandRequest {
    Get(kvrpcpb::GetRequest),
    Scan(kvrpcpb::ScanRequest),
    Prewrite(kvrpcpb::PrewriteRequest),
    Commit(kvrpcpb::CommitRequest),
    Cleanup(kvrpcpb::CleanupRequest),
    BatchGet(kvrpcpb::BatchGetRequest),
    BatchRollback(kvrpcpb::BatchRollbackRequest),
    ScanLock(kvrpcpb::ScanLockRequest),
    ResolveLock(kvrpcpb::ResolveLockRequest),
    Gc(kvrpcpb::GcRequest),
    DeleteRange(kvrpcpb::DeleteRangeRequest),
    RawGet(kvrpcpb::RawGetRequest),
    RawBatchGet(kvrpcpb::RawBatchGetRequest),
    RawPut(kvrpcpb::RawPutRequest),
    RawBatchPut(kvrpcpb::RawBatchPutRequest),
    RawDelete(kvrpcpb::RawDeleteRequest),
    RawBatchDelete(kvrpcpb::RawBatchDeleteRequest),
    RawDeleteRange(kvrpcpb::RawDeleteRangeRequest),
    RawScan(kvrpcpb::RawScanRequest),
    Coprocessor(coprocessor::Request),
    PessimisticLock(kvrpcpb::PessimisticLockRequest),
    PessimisticRollback(kvrpcpb::PessimisticRollbackRequest),
    Empty(tikvpb::BatchCommandsEmptyRequest),
    CheckTxnStatus(kvrpcpb::CheckTxnStatusRequest),
    CheckSecondaryLocks(kvrpcpb::CheckSecondaryLocksRequest),
    TxnHeartBeat(kvrpcpb::TxnHeartBeatRequest),
    FlashbackToVersion(kvrpcpb::FlashbackToVersionRequest),
    PrepareFlashbackToVersion(kvrpcpb::PrepareFlashbackToVersionRequest),
    Flush(kvrpcpb::FlushRequest),
    BufferBatchGet(kvrpcpb::BufferBatchGetRequest),
    GetHealthFeedback(kvrpcpb::GetHealthFeedbackRequest),
    BroadcastTxnStatus(kvrpcpb::BroadcastTxnStatusRequest),
}

/// Monotonic `BatchCommands` request-ID allocator.
///
/// Client-go's batch builder increments from zero before it publishes an
/// entry, so zero is never a valid in-flight request ID.
#[derive(Debug, Default)]
pub(crate) struct BatchRequestIdAllocator(AtomicU64);

impl BatchRequestIdAllocator {
    pub(crate) fn next(&self) -> u64 {
        self.0.fetch_add(1, Ordering::Relaxed) + 1
    }
}

/// The outcome of matching one source `BatchCommands` response ID.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum BatchResponseDisposition {
    /// The response was routed to an interested caller.
    Delivered,
    /// The request was tracked but its caller cancelled after send. The entry
    /// is retired, just as client-go's receive loop does.
    Cancelled,
    /// No request was tracked for this ID (for example after an ambiguous
    /// send failure or a duplicate response).
    Outdated,
}

/// The native protobuf message passed from the receive loop to the waiting RPC.
pub(crate) type BatchResponsePayload = Box<dyn Any + Send>;

pub(crate) struct BatchPendingResponse {
    forwarded_host: String,
    sender: oneshot::Sender<Result<BatchResponsePayload>>,
    telemetry: Arc<BatchRequestTelemetry>,
    stream_metrics: Option<Arc<BatchStreamMetricLabels>>,
}

/// The stream identity that owns one published response slot. Keeping it with
/// the slot lets every retirement path—including pool close—emit the same
/// source counter labels without guessing from a later stream failure.
#[derive(Clone)]
pub(crate) struct BatchStreamMetricLabels {
    pub(crate) connection_index: usize,
    pub(crate) progress: Arc<BatchStreamProgress>,
    /// The owning stream's observers and counters.
    pub(crate) metrics: Arc<BatchStreamMetrics>,
}

impl BatchStreamMetricLabels {
    #[cfg(test)]
    pub(crate) fn new(target: String, connection_index: usize, forwarded: bool) -> Self {
        Self {
            connection_index,
            progress: Arc::new(BatchStreamProgress::default()),
            metrics: Arc::new(BatchStreamMetrics::new(
                &target,
                connection_index,
                forwarded,
            )),
        }
    }

    fn increment(&self, counter: BatchStreamRequestCounter) {
        self.metrics.increment(counter, 1);
    }

    fn observe_cancelled_entry_tail(&self, telemetry: &BatchRequestTelemetry) {
        if let Some(duration) = telemetry.cancelled_response_tail() {
            self.metrics
                .observe_tail(BatchStreamTailKind::CancelledEntry, duration);
        }
    }
}

/// Per-stream response watermark used by the source slow-request diagnostic.
/// A later response ID confirms that TiKV has received every earlier request
/// on the same ordered BatchCommands stream.
#[derive(Default)]
pub(crate) struct BatchStreamProgress {
    max_response_id: AtomicU64,
}

impl BatchStreamProgress {
    pub(crate) fn observe_response_ids(&self, ids: &[u64]) {
        let Some(max_id) = ids.iter().copied().max() else {
            return;
        };
        let mut observed = self.max_response_id.load(Ordering::Acquire);
        while observed < max_id {
            match self.max_response_id.compare_exchange_weak(
                observed,
                max_id,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(current) => observed = current,
            }
        }
    }

    pub(crate) fn max_response_id(&self) -> u64 {
        self.max_response_id.load(Ordering::Acquire)
    }

    pub(crate) fn reset(&self) {
        self.max_response_id.store(0, Ordering::Release);
    }
}

struct PendingShard {
    entries: Mutex<HashMap<u64, BatchPendingResponse>>,
    /// client-go `batchCommandsClient.sent`: number of currently pending
    /// entries on this pooled BatchCommands connection, kept exact under the
    /// shard lock and read lock-free by `len_for_connection`.
    count: AtomicUsize,
}

impl PendingShard {
    fn new() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            count: AtomicUsize::new(0),
        }
    }
}

/// Pending batch responses keyed by source `BatchCommands` request ID, sharded
/// per pooled connection (`connection_index`) to mirror client-go's per-
/// `batchCommandsClient` `batched` map and `sent` counter.
#[allow(dead_code)]
pub(crate) struct BatchPendingResponses {
    shards: Box<[PendingShard]>,
    unassigned: Mutex<HashMap<u64, BatchPendingResponse>>,
    has_unassigned: AtomicBool,
    closed: AtomicBool,
}

impl BatchPendingResponses {
    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self::with_connections(4)
    }

    pub(crate) fn with_connections(connection_count: usize) -> Self {
        let shards = (0..connection_count.max(1))
            .map(|_| PendingShard::new())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            shards,
            unassigned: Mutex::new(HashMap::new()),
            has_unassigned: AtomicBool::new(false),
            closed: AtomicBool::new(false),
        }
    }

    #[cfg(test)]
    /// Number of published entries not yet retired by a response or an
    /// explicit send/stream failure. This is client-go's batch-client `sent`
    /// counter expressed without its transient negative-value race.
    pub(crate) fn len(&self) -> usize {
        let sharded: usize = self
            .shards
            .iter()
            .map(|shard| shard.count.load(Ordering::Acquire))
            .sum();
        if !self.has_unassigned.load(Ordering::Acquire) {
            return sharded;
        }
        sharded + self.unassigned.lock().unwrap().len()
    }

    /// Number of requests published through one pooled BatchCommands client.
    /// client-go applies `MaxConcurrencyRequestLimit` independently to every
    /// `batchCommandsClient`, not to the address-wide pending map.
    pub(crate) fn len_for_connection(&self, connection_index: usize) -> usize {
        if let Some(shard) = self.shards.get(connection_index) {
            return shard.count.load(Ordering::Acquire);
        }
        if !self.has_unassigned.load(Ordering::Acquire) {
            return 0;
        }
        self.unassigned
            .lock()
            .unwrap()
            .values()
            .filter(|entry| {
                entry
                    .stream_metrics
                    .as_ref()
                    .is_some_and(|metrics| metrics.connection_index == connection_index)
            })
            .count()
    }

    /// Mirrors `inspectPendingBatchRequests` for every pooled
    /// `batchCommandsClient`: count old pending entries per connection and
    /// identify whether the stream has confirmed each one reached TiKV. An
    /// entry belongs to a client once it is published on that client's
    /// stream (client-go's `c.batched`); unpublished entries are not counted.
    pub(crate) fn inspect(
        &self,
        now: crate::util::monotonic::Instant,
    ) -> std::collections::BTreeMap<usize, PendingBatchRequestStats> {
        const SLOW_THRESHOLD: std::time::Duration = std::time::Duration::from_secs(30);
        const HANG_THRESHOLD: std::time::Duration = std::time::Duration::from_secs(90);

        let mut by_connection = std::collections::BTreeMap::new();
        let mut visit = |entries: &HashMap<u64, BatchPendingResponse>| {
            for (id, entry) in entries.iter() {
                let Some(connection_index) = entry
                    .stream_metrics
                    .as_ref()
                    .map(|metrics| metrics.connection_index)
                else {
                    continue;
                };
                let stats: &mut PendingBatchRequestStats =
                    by_connection.entry(connection_index).or_default();
                let wait = entry.telemetry.wait_duration(now);
                if wait < SLOW_THRESHOLD {
                    continue;
                }
                stats.slow_count += 1;
                let unconfirmed = entry
                    .stream_metrics
                    .as_ref()
                    .map_or(true, |metrics| metrics.progress.max_response_id() < *id);
                if unconfirmed {
                    stats.slow_unconfirmed_count += 1;
                }
                if wait >= HANG_THRESHOLD {
                    stats.hanging_count += 1;
                    if unconfirmed {
                        stats.hanging_unconfirmed_count += 1;
                    }
                }
                if stats.oldest_wait.is_none_or(|oldest| wait > oldest) {
                    stats.oldest_id = Some(*id);
                    stats.oldest_wait = Some(wait);
                    stats.oldest_received_by_tikv = !unconfirmed;
                    // client-go `entry.canceled`: the caller stopped waiting.
                    stats.oldest_canceled = entry.sender.is_closed();
                    stats.oldest_progress = entry.telemetry.progress(now);
                }
            }
        };
        for shard in self.shards.iter() {
            if shard.count.load(Ordering::Acquire) == 0 {
                continue;
            }
            let entries = shard.entries.lock().unwrap();
            visit(&entries);
        }
        if self.has_unassigned.load(Ordering::Acquire) {
            let entries = self.unassigned.lock().unwrap();
            visit(&entries);
        }
        by_connection.retain(|_, stats| stats.slow_count != 0);
        by_connection
    }

    #[cfg(test)]
    pub(crate) fn register(
        &self,
        id: u64,
        forwarded_host: impl Into<String>,
    ) -> oneshot::Receiver<Result<BatchResponsePayload>> {
        assert_ne!(id, 0, "batch request ID zero is reserved");
        let (sender, receiver) = oneshot::channel();
        self.register_sender_with_telemetry(
            id,
            forwarded_host,
            sender,
            Arc::new(BatchRequestTelemetry::new(0, crate::util::monotonic::Instant::now())),
            None,
        );
        receiver
    }

    #[cfg(test)]
    /// Publication with the caller-owned batch timing state.
    pub(crate) fn register_sender_with_telemetry(
        &self,
        id: u64,
        forwarded_host: impl Into<String>,
        sender: oneshot::Sender<Result<BatchResponsePayload>>,
        telemetry: Arc<BatchRequestTelemetry>,
        stream_metrics: Option<BatchStreamMetricLabels>,
    ) {
        assert_ne!(id, 0, "batch request ID zero is reserved");
        let entry = BatchPendingResponse {
            forwarded_host: forwarded_host.into(),
            sender,
            telemetry,
            stream_metrics: stream_metrics.map(Arc::new),
        };
        if let Some(shard) = entry
            .stream_metrics
            .as_ref()
            .and_then(|metrics| self.shards.get(metrics.connection_index))
        {
            let mut entries = shard.entries.lock().unwrap();
            let previous = entries.insert(id, entry);
            assert!(
                previous.is_none(),
                "batch request ID must be unique while pending"
            );
            shard.count.store(entries.len(), Ordering::Release);
            return;
        }
        let mut entries = self.unassigned.lock().unwrap();
        let previous = entries.insert(id, entry);
        assert!(
            previous.is_none(),
            "batch request ID must be unique while pending"
        );
        self.has_unassigned.store(true, Ordering::Release);
    }

    /// Registers an entire batch for one pooled connection under a single shard
    /// lock. Returns `false` (and immediately fails every item with
    /// `"batch client closed"`) if `fail_all` has already closed this table,
    /// preventing a TOCTOU race between `BatchCommandsStream::publish` and
    /// `close_now()` from orphaning pending entries.
    pub(crate) fn register_batch_for_connection<I>(
        &self,
        connection_index: usize,
        forwarded_host: &str,
        stream_metrics: &Arc<BatchStreamMetricLabels>,
        items: I,
    ) -> bool
    where
        I: IntoIterator<
            Item = (
                u64,
                oneshot::Sender<Result<BatchResponsePayload>>,
                Arc<BatchRequestTelemetry>,
            ),
        >,
    {
        if let Some(shard) = self.shards.get(connection_index) {
            let mut entries = shard.entries.lock().unwrap();
            if self.closed.load(Ordering::Acquire) {
                drop(entries);
                for (_, sender, telemetry) in items {
                    let error = Error::StringError("batch client closed".to_owned());
                    telemetry.complete(Some(&error));
                    let _ = sender.send(Err(error));
                }
                return false;
            }
            for (id, sender, telemetry) in items {
                assert_ne!(id, 0, "batch request ID zero is reserved");
                let previous = entries.insert(
                    id,
                    BatchPendingResponse {
                        forwarded_host: forwarded_host.to_owned(),
                        sender,
                        telemetry,
                        stream_metrics: Some(Arc::clone(stream_metrics)),
                    },
                );
                assert!(
                    previous.is_none(),
                    "batch request ID must be unique while pending"
                );
            }
            shard.count.store(entries.len(), Ordering::Release);
            return true;
        }
        let mut entries = self.unassigned.lock().unwrap();
        if self.closed.load(Ordering::Acquire) {
            drop(entries);
            for (_, sender, telemetry) in items {
                let error = Error::StringError("batch client closed".to_owned());
                telemetry.complete(Some(&error));
                let _ = sender.send(Err(error));
            }
            return false;
        }
        for (id, sender, telemetry) in items {
            assert_ne!(id, 0, "batch request ID zero is reserved");
            let previous = entries.insert(
                id,
                BatchPendingResponse {
                    forwarded_host: forwarded_host.to_owned(),
                    sender,
                    telemetry,
                    stream_metrics: Some(Arc::clone(stream_metrics)),
                },
            );
            assert!(
                previous.is_none(),
                "batch request ID must be unique while pending"
            );
        }
        if !entries.is_empty() {
            self.has_unassigned.store(true, Ordering::Release);
        }
        true
    }

    #[cfg(test)]
    /// Marks every group entry sent after the outbound stream accepts its
    /// protobuf envelope.
    pub(crate) fn mark_sent(&self, ids: &[u64], now: crate::util::monotonic::Instant) {
        for shard in self.shards.iter() {
            if shard.count.load(Ordering::Acquire) == 0 {
                continue;
            }
            let entries = shard.entries.lock().unwrap();
            for id in ids {
                if let Some(entry) = entries.get(id) {
                    entry.telemetry.mark_sent(now);
                }
            }
        }
        if self.has_unassigned.load(Ordering::Acquire) {
            let entries = self.unassigned.lock().unwrap();
            for id in ids {
                if let Some(entry) = entries.get(id) {
                    entry.telemetry.mark_sent(now);
                }
            }
        }
    }

    #[cfg(test)]
    fn take_any(&self, id: u64) -> Option<BatchPendingResponse> {
        {
            let mut entries = self.unassigned.lock().unwrap();
            if let Some(entry) = entries.remove(&id) {
                if entries.is_empty() {
                    self.has_unassigned.store(false, Ordering::Release);
                }
                return Some(entry);
            }
        }
        for shard in self.shards.iter() {
            let mut entries = shard.entries.lock().unwrap();
            if let Some(entry) = entries.remove(&id) {
                shard.count.store(entries.len(), Ordering::Release);
                return Some(entry);
            }
        }
        None
    }

    pub(crate) fn take_for_connection(
        &self,
        connection_index: usize,
        id: u64,
    ) -> Option<BatchPendingResponse> {
        if let Some(shard) = self.shards.get(connection_index) {
            let mut entries = shard.entries.lock().unwrap();
            if let Some(entry) = entries.remove(&id) {
                shard.count.store(entries.len(), Ordering::Release);
                return Some(entry);
            }
        }
        if self.has_unassigned.load(Ordering::Acquire) {
            let mut entries = self.unassigned.lock().unwrap();
            if let Some(entry) = entries.remove(&id) {
                if entries.is_empty() {
                    self.has_unassigned.store(false, Ordering::Release);
                }
                return Some(entry);
            }
        }
        None
    }

    /// Removes all matching IDs for one connection under a single shard lock.
    pub(crate) fn take_batch_for_connection(
        &self,
        connection_index: usize,
        ids: &[u64],
    ) -> Vec<Option<BatchPendingResponse>> {
        let mut out = Vec::with_capacity(ids.len());
        let mut missing_any = false;
        if let Some(shard) = self.shards.get(connection_index) {
            let mut entries = shard.entries.lock().unwrap();
            for &id in ids {
                let entry = entries.remove(&id);
                if entry.is_none() {
                    missing_any = true;
                }
                out.push(entry);
            }
            shard.count.store(entries.len(), Ordering::Release);
        } else {
            out.resize_with(ids.len(), || None);
            missing_any = true;
        }
        if missing_any && self.has_unassigned.load(Ordering::Acquire) {
            let mut entries = self.unassigned.lock().unwrap();
            for (slot, &id) in out.iter_mut().zip(ids.iter()) {
                if slot.is_none() {
                    *slot = entries.remove(&id);
                }
            }
            if entries.is_empty() {
                self.has_unassigned.store(false, Ordering::Release);
            }
        }
        out
    }

    pub(crate) fn deliver_entry(
        entry: Option<BatchPendingResponse>,
        response: Result<BatchCommandResponse>,
        received_at: crate::util::monotonic::Instant,
        observe: impl FnOnce(&BatchRequestTelemetry),
        cancelled: impl FnOnce(&BatchRequestTelemetry, Option<BatchResponsePayload>),
    ) -> BatchResponseDisposition {
        match entry {
            Some(entry) => {
                entry.telemetry.mark_received(received_at);
                observe(&entry.telemetry);
                if let Some(metrics) = entry.stream_metrics.as_ref() {
                    metrics.increment(BatchStreamRequestCounter::Completed);
                    metrics.increment(BatchStreamRequestCounter::Retired);
                }
                match response {
                    Ok(response) => match entry.sender.send(Ok(response.into_any())) {
                        Ok(()) => {
                            entry.telemetry.complete_at(None, received_at);
                            BatchResponseDisposition::Delivered
                        }
                        Err(returned) => {
                            if let Some(metrics) = entry.stream_metrics.as_ref() {
                                metrics.observe_cancelled_entry_tail(&entry.telemetry);
                            }
                            cancelled(&entry.telemetry, returned.ok());
                            entry.telemetry.complete_at(
                                Some(&Error::StringError(
                                    "batch request cancelled".to_owned(),
                                )),
                                received_at,
                            );
                            BatchResponseDisposition::Cancelled
                        }
                    },
                    Err(error) => {
                        entry.telemetry.complete_at(Some(&error), received_at);
                        if entry.sender.send(Err(error)).is_ok() {
                            BatchResponseDisposition::Delivered
                        } else {
                            if let Some(metrics) = entry.stream_metrics.as_ref() {
                                metrics.observe_cancelled_entry_tail(&entry.telemetry);
                            }
                            cancelled(&entry.telemetry, None);
                            BatchResponseDisposition::Cancelled
                        }
                    }
                }
            }
            None => BatchResponseDisposition::Outdated,
        }
    }

    #[cfg(test)]
    /// Completes an entry exactly once. A dropped receiver is a cancelled
    /// request, not an outdated response.
    pub(crate) fn complete(
        &self,
        id: u64,
        response: BatchCommandResponse,
    ) -> BatchResponseDisposition {
        self.complete_result(id, Ok(response))
    }

    #[cfg(test)]
    /// The response conversion can fail for one item while the batch stream
    /// remains usable, so each ID is retired with its own result.
    pub(crate) fn complete_result(
        &self,
        id: u64,
        response: Result<BatchCommandResponse>,
    ) -> BatchResponseDisposition {
        self.complete_result_observed(id, response, |_| {}, |_, _| {})
    }

    #[cfg(test)]
    /// [`Self::complete_result`], first showing the retired entry to
    /// `observe` (client-go's receive loop logs on `entry.ctx` there).
    /// `cancelled` sees the entry and, for a successful response, the
    /// response its caller no longer waits for (client-go logs both).
    pub(crate) fn complete_result_observed(
        &self,
        id: u64,
        response: Result<BatchCommandResponse>,
        observe: impl FnOnce(&BatchRequestTelemetry),
        cancelled: impl FnOnce(&BatchRequestTelemetry, Option<BatchResponsePayload>),
    ) -> BatchResponseDisposition {
        let entry = self.take_any(id);
        Self::deliver_entry(entry, response, crate::util::monotonic::Instant::now(), observe, cancelled)
    }

    fn retire_failed_entries<F>(retired: Vec<BatchPendingResponse>, mut error: F) -> usize
    where
        F: FnMut() -> Error,
    {
        let count = retired.len();
        for entry in retired {
            if let Some(metrics) = entry.stream_metrics.as_ref() {
                metrics.increment(BatchStreamRequestCounter::Retired);
            }
            let error = error();
            entry.telemetry.complete(Some(&error));
            let _ = entry.sender.send(Err(error));
        }
        count
    }

    #[cold]
    #[inline(never)]
    pub(crate) fn fail_ids_for_connection<F>(
        &self,
        connection_index: usize,
        ids: &[u64],
        error: F,
    ) -> usize
    where
        F: FnMut() -> Error,
    {
        let retired = if let Some(shard) = self.shards.get(connection_index) {
            let mut entries = shard.entries.lock().unwrap();
            let retired = ids
                .iter()
                .filter_map(|id| entries.remove(id))
                .collect::<Vec<_>>();
            shard.count.store(entries.len(), Ordering::Release);
            retired
        } else {
            let mut entries = self.unassigned.lock().unwrap();
            let retired = ids
                .iter()
                .filter_map(|id| entries.remove(id))
                .collect::<Vec<_>>();
            if entries.is_empty() {
                self.has_unassigned.store(false, Ordering::Release);
            }
            retired
        };
        Self::retire_failed_entries(retired, error)
    }

    /// Retires only IDs from the failed send. This cannot become a generic
    /// fail-all: a send may be ambiguous and a later TiKV response is then
    /// correctly treated as outdated.
    pub(crate) fn fail_ids<F>(&self, ids: &[u64], error: F) -> usize
    where
        F: FnMut() -> Error,
    {
        let mut retired = Vec::new();
        for shard in self.shards.iter() {
            let mut entries = shard.entries.lock().unwrap();
            if !entries.is_empty() {
                for id in ids {
                    if let Some(entry) = entries.remove(id) {
                        retired.push(entry);
                    }
                }
                shard.count.store(entries.len(), Ordering::Release);
            }
        }
        {
            let mut entries = self.unassigned.lock().unwrap();
            if !entries.is_empty() {
                for id in ids {
                    if let Some(entry) = entries.remove(id) {
                        retired.push(entry);
                    }
                }
                self.has_unassigned
                    .store(!entries.is_empty(), Ordering::Release);
            }
        }
        Self::retire_failed_entries(retired, error)
    }

    /// Retires only the requests assigned to a single pooled connection's
    /// failed direct or forwarding stream, leaving sibling connections intact.
    #[cold]
    #[inline(never)]
    pub(crate) fn fail_for_host_on_connection<F>(
        &self,
        connection_index: usize,
        forwarded_host: &str,
        error: F,
    ) -> usize
    where
        F: FnMut() -> Error,
    {
        let mut retired = Vec::new();
        if let Some(shard) = self.shards.get(connection_index) {
            let mut entries = shard.entries.lock().unwrap();
            let ids = entries
                .iter()
                .filter_map(|(id, entry)| (entry.forwarded_host == forwarded_host).then_some(*id))
                .collect::<Vec<_>>();
            for id in ids {
                if let Some(entry) = entries.remove(&id) {
                    retired.push(entry);
                }
            }
            shard.count.store(entries.len(), Ordering::Release);
        } else {
            let mut entries = self.unassigned.lock().unwrap();
            let ids = entries
                .iter()
                .filter_map(|(id, entry)| {
                    let same_conn = entry
                        .stream_metrics
                        .as_ref()
                        .is_none_or(|m| m.connection_index == connection_index);
                    (same_conn && entry.forwarded_host == forwarded_host).then_some(*id)
                })
                .collect::<Vec<_>>();
            for id in ids {
                if let Some(entry) = entries.remove(&id) {
                    retired.push(entry);
                }
            }
            self.has_unassigned
                .store(!entries.is_empty(), Ordering::Release);
        }
        Self::retire_failed_entries(retired, error)
    }

    #[cfg(test)]
    /// Retires only the requests assigned to a failed direct or forwarding
    /// stream. Other forwarding hosts can still return responses.
    pub(crate) fn fail_for_host<F>(&self, forwarded_host: &str, error: F) -> usize
    where
        F: FnMut() -> Error,
    {
        let mut retired = Vec::new();
        let mut drain_matching = |entries: &mut HashMap<u64, BatchPendingResponse>| {
            let ids = entries
                .iter()
                .filter_map(|(id, entry)| (entry.forwarded_host == forwarded_host).then_some(*id))
                .collect::<Vec<_>>();
            for id in ids {
                if let Some(entry) = entries.remove(&id) {
                    retired.push(entry);
                }
            }
        };
        for shard in self.shards.iter() {
            let mut entries = shard.entries.lock().unwrap();
            if !entries.is_empty() {
                drain_matching(&mut entries);
                shard.count.store(entries.len(), Ordering::Release);
            }
        }
        {
            let mut entries = self.unassigned.lock().unwrap();
            if !entries.is_empty() {
                drain_matching(&mut entries);
                self.has_unassigned
                    .store(!entries.is_empty(), Ordering::Release);
            }
        }
        Self::retire_failed_entries(retired, error)
    }

    /// Retires every published entry during explicit client shutdown. Stream
    /// failures stay host-scoped; only a source `Close` tears down the whole
    /// connection pool.
    pub(crate) fn fail_all<F>(&self, error: F) -> usize
    where
        F: FnMut() -> Error,
    {
        self.closed.store(true, Ordering::Release);
        let mut retired = Vec::new();
        for shard in self.shards.iter() {
            let mut entries = shard.entries.lock().unwrap();
            if !entries.is_empty() {
                retired.extend(entries.drain().map(|(_, entry)| entry));
                shard.count.store(0, Ordering::Release);
            }
        }
        {
            let mut entries = self.unassigned.lock().unwrap();
            if !entries.is_empty() {
                retired.extend(entries.drain().map(|(_, entry)| entry));
                self.has_unassigned.store(false, Ordering::Release);
            }
        }
        Self::retire_failed_entries(retired, error)
    }
}

/// Source diagnostic summary for BatchCommands entries still awaiting a
/// response. It intentionally does not alter request completion or retries.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct PendingBatchRequestStats {
    pub(crate) oldest_id: Option<u64>,
    pub(crate) oldest_wait: Option<std::time::Duration>,
    /// client-go `batchRequestReceivedByTiKV(stats.oldestEntry)`.
    pub(crate) oldest_received_by_tikv: bool,
    /// client-go `stats.oldestEntry.canceled`.
    pub(crate) oldest_canceled: bool,
    /// client-go `writeBatchCommandsEntryProgress(nil, stats.oldestEntry, checkTime)`.
    pub(crate) oldest_progress: String,
    pub(crate) slow_count: usize,
    pub(crate) slow_unconfirmed_count: usize,
    pub(crate) hanging_count: usize,
    pub(crate) hanging_unconfirmed_count: usize,
}

impl BatchCommandRequest {
    /// Converts an already-contextualized physical request into precisely the
    /// subset client-go admits through `ToBatchCommandsRequest`: the typed
    /// copy the batch path made before it encoded at submit
    /// ([`EncodedBatchCommand::from_store_request`]), kept to prove the two
    /// write the same bytes.
    #[cfg(test)]
    pub(crate) fn from_store_request(
        request: &dyn super::Request,
        patch: Option<&super::ResourceControlPatch>,
    ) -> Option<Self> {
        let request = request.as_any();
        // client-go `ToBatchCommandsRequest` switches on the request's type
        // once; here the type is read once and each arm's copy is made in a
        // function of its own. Inlined, the arms' copies each kept a stack
        // slot in the caller (29 requests of 300-630 bytes: 15 KB of stack
        // in every dispatch, most of the page faults of a client goroutine
        // on a new stack).
        let type_id = std::any::Any::type_id(request);
        macro_rules! contextual_request_variant {
            ($($variant:ident($type:ty)),+ $(,)?) => {
                $(if type_id == std::any::TypeId::of::<$type>() {
                    #[inline(never)]
                    fn convert(
                        request: &$type,
                        patch: Option<&super::ResourceControlPatch>,
                    ) -> BatchCommandRequest {
                        let mut request = request.clone();
                        if let Some(patch) = patch {
                            super::Request::apply_resource_control_patch(&mut request, patch);
                        }
                        super::request::fill_context_default_request_origin(&mut request.context);
                        BatchCommandRequest::$variant(request)
                    }
                    return request.downcast_ref::<$type>().map(|request| convert(request, patch));
                })+
            };
        }
        contextual_request_variant!(
            Get(kvrpcpb::GetRequest),
            Scan(kvrpcpb::ScanRequest),
            Prewrite(kvrpcpb::PrewriteRequest),
            Commit(kvrpcpb::CommitRequest),
            Cleanup(kvrpcpb::CleanupRequest),
            BatchGet(kvrpcpb::BatchGetRequest),
            BatchRollback(kvrpcpb::BatchRollbackRequest),
            ScanLock(kvrpcpb::ScanLockRequest),
            ResolveLock(kvrpcpb::ResolveLockRequest),
            Gc(kvrpcpb::GcRequest),
            DeleteRange(kvrpcpb::DeleteRangeRequest),
            RawGet(kvrpcpb::RawGetRequest),
            RawBatchGet(kvrpcpb::RawBatchGetRequest),
            RawPut(kvrpcpb::RawPutRequest),
            RawBatchPut(kvrpcpb::RawBatchPutRequest),
            RawDelete(kvrpcpb::RawDeleteRequest),
            RawBatchDelete(kvrpcpb::RawBatchDeleteRequest),
            RawDeleteRange(kvrpcpb::RawDeleteRangeRequest),
            RawScan(kvrpcpb::RawScanRequest),
            Coprocessor(coprocessor::Request),
            PessimisticLock(kvrpcpb::PessimisticLockRequest),
            PessimisticRollback(kvrpcpb::PessimisticRollbackRequest),
            CheckTxnStatus(kvrpcpb::CheckTxnStatusRequest),
            CheckSecondaryLocks(kvrpcpb::CheckSecondaryLocksRequest),
            TxnHeartBeat(kvrpcpb::TxnHeartBeatRequest),
            FlashbackToVersion(kvrpcpb::FlashbackToVersionRequest),
            PrepareFlashbackToVersion(kvrpcpb::PrepareFlashbackToVersionRequest),
            Flush(kvrpcpb::FlushRequest),
            BufferBatchGet(kvrpcpb::BufferBatchGetRequest)
        );
        if let Some(request) = request.downcast_ref::<tikvpb::BatchCommandsEmptyRequest>() {
            return Some(Self::Empty(request.clone()));
        }
        if let Some(request) = request.downcast_ref::<kvrpcpb::GetHealthFeedbackRequest>() {
            return Some(Self::GetHealthFeedback(request.clone()));
        }
        if let Some(request) = request.downcast_ref::<kvrpcpb::BroadcastTxnStatusRequest>() {
            return Some(Self::BroadcastTxnStatus(request.clone()));
        }
        None
    }

    #[cfg(test)]
    /// The source `CmdType` paired with this concrete request payload.
    pub const fn command_type(&self) -> CommandType {
        match self {
            Self::Get(_) => CommandType::Get,
            Self::Scan(_) => CommandType::Scan,
            Self::Prewrite(_) => CommandType::Prewrite,
            Self::Commit(_) => CommandType::Commit,
            Self::Cleanup(_) => CommandType::Cleanup,
            Self::BatchGet(_) => CommandType::BatchGet,
            Self::BatchRollback(_) => CommandType::BatchRollback,
            Self::ScanLock(_) => CommandType::ScanLock,
            Self::ResolveLock(_) => CommandType::ResolveLock,
            Self::Gc(_) => CommandType::Gc,
            Self::DeleteRange(_) => CommandType::DeleteRange,
            Self::RawGet(_) => CommandType::RawGet,
            Self::RawBatchGet(_) => CommandType::RawBatchGet,
            Self::RawPut(_) => CommandType::RawPut,
            Self::RawBatchPut(_) => CommandType::RawBatchPut,
            Self::RawDelete(_) => CommandType::RawDelete,
            Self::RawBatchDelete(_) => CommandType::RawBatchDelete,
            Self::RawDeleteRange(_) => CommandType::RawDeleteRange,
            Self::RawScan(_) => CommandType::RawScan,
            Self::Coprocessor(_) => CommandType::Coprocessor,
            Self::PessimisticLock(_) => CommandType::PessimisticLock,
            Self::PessimisticRollback(_) => CommandType::PessimisticRollback,
            Self::Empty(_) => CommandType::Empty,
            Self::CheckTxnStatus(_) => CommandType::CheckTxnStatus,
            Self::CheckSecondaryLocks(_) => CommandType::CheckSecondaryLocks,
            Self::TxnHeartBeat(_) => CommandType::TxnHeartBeat,
            Self::FlashbackToVersion(_) => CommandType::FlashbackToVersion,
            Self::PrepareFlashbackToVersion(_) => CommandType::PrepareFlashbackToVersion,
            Self::Flush(_) => CommandType::Flush,
            Self::BufferBatchGet(_) => CommandType::BufferBatchGet,
            Self::GetHealthFeedback(_) => CommandType::GetHealthFeedback,
            Self::BroadcastTxnStatus(_) => CommandType::BroadcastTxnStatus,
        }
    }

    /// Source batch request-stage metrics are labeled by the store peer in
    /// the request context, not by the pooled transport target.
    pub(crate) fn store_id(&self) -> u64 {
        macro_rules! contextual_store_id {
            ($($variant:ident),+ $(,)?) => {
                match self {
                    $(Self::$variant(request) => request
                        .context
                        .as_ref()
                        .and_then(|context| context.peer.as_ref())
                        .map_or(0, |peer| peer.store_id),)+
                    Self::Empty(_) => 0,
                }
            };
        }
        contextual_store_id!(
            Get,
            Scan,
            Prewrite,
            Commit,
            Cleanup,
            BatchGet,
            BatchRollback,
            ScanLock,
            ResolveLock,
            Gc,
            DeleteRange,
            RawGet,
            RawBatchGet,
            RawPut,
            RawBatchPut,
            RawDelete,
            RawBatchDelete,
            RawDeleteRange,
            RawScan,
            Coprocessor,
            PessimisticLock,
            PessimisticRollback,
            CheckTxnStatus,
            CheckSecondaryLocks,
            TxnHeartBeat,
            FlashbackToVersion,
            PrepareFlashbackToVersion,
            Flush,
            BufferBatchGet,
            GetHealthFeedback,
            BroadcastTxnStatus,
        )
    }

    /// Encode this request as the generated `BatchCommandsRequest` oneof.
    pub fn into_proto(self) -> tikvpb::batch_commands_request::Request {
        use tikvpb::batch_commands_request::request::Cmd;

        let cmd = match self {
            Self::Get(request) => Cmd::Get(request),
            Self::Scan(request) => Cmd::Scan(request),
            Self::Prewrite(request) => Cmd::Prewrite(request),
            Self::Commit(request) => Cmd::Commit(request),
            Self::Cleanup(request) => Cmd::Cleanup(request),
            Self::BatchGet(request) => Cmd::BatchGet(request),
            Self::BatchRollback(request) => Cmd::BatchRollback(request),
            Self::ScanLock(request) => Cmd::ScanLock(request),
            Self::ResolveLock(request) => Cmd::ResolveLock(request),
            Self::Gc(request) => Cmd::Gc(request),
            Self::DeleteRange(request) => Cmd::DeleteRange(request),
            Self::RawGet(request) => Cmd::RawGet(request),
            Self::RawBatchGet(request) => Cmd::RawBatchGet(request),
            Self::RawPut(request) => Cmd::RawPut(request),
            Self::RawBatchPut(request) => Cmd::RawBatchPut(request),
            Self::RawDelete(request) => Cmd::RawDelete(request),
            Self::RawBatchDelete(request) => Cmd::RawBatchDelete(request),
            Self::RawDeleteRange(request) => Cmd::RawDeleteRange(request),
            Self::RawScan(request) => Cmd::RawScan(request),
            Self::Coprocessor(request) => Cmd::Coprocessor(request),
            Self::PessimisticLock(request) => Cmd::PessimisticLock(request),
            Self::PessimisticRollback(request) => Cmd::PessimisticRollback(request),
            Self::Empty(request) => Cmd::Empty(request),
            Self::CheckTxnStatus(request) => Cmd::CheckTxnStatus(request),
            Self::CheckSecondaryLocks(request) => Cmd::CheckSecondaryLocks(request),
            Self::TxnHeartBeat(request) => Cmd::TxnHeartBeat(request),
            Self::FlashbackToVersion(request) => Cmd::FlashbackToVersion(request),
            Self::PrepareFlashbackToVersion(request) => Cmd::PrepareFlashbackToVersion(request),
            Self::Flush(request) => Cmd::Flush(request),
            Self::BufferBatchGet(request) => Cmd::BufferBatchGet(request),
            Self::GetHealthFeedback(request) => Cmd::GetHealthFeedback(request),
            Self::BroadcastTxnStatus(request) => Cmd::BroadcastTxnStatus(request),
        };
        tikvpb::batch_commands_request::Request { cmd: Some(cmd) }
    }
}

/// An owned response decoded from a `BatchCommands` entry.
///
/// This is the native equivalent of client-go's dynamic `Response` returned
/// by `FromBatchCommandsResponse`. It covers exactly the response alternatives
/// that the source accepts from batch transport.
#[allow(dead_code)]
pub enum BatchCommandResponse {
    Get(kvrpcpb::GetResponse),
    Scan(kvrpcpb::ScanResponse),
    Prewrite(kvrpcpb::PrewriteResponse),
    Commit(kvrpcpb::CommitResponse),
    Cleanup(kvrpcpb::CleanupResponse),
    BatchGet(kvrpcpb::BatchGetResponse),
    BatchRollback(kvrpcpb::BatchRollbackResponse),
    ScanLock(kvrpcpb::ScanLockResponse),
    ResolveLock(kvrpcpb::ResolveLockResponse),
    Gc(kvrpcpb::GcResponse),
    DeleteRange(kvrpcpb::DeleteRangeResponse),
    RawGet(kvrpcpb::RawGetResponse),
    RawBatchGet(kvrpcpb::RawBatchGetResponse),
    RawPut(kvrpcpb::RawPutResponse),
    RawBatchPut(kvrpcpb::RawBatchPutResponse),
    RawDelete(kvrpcpb::RawDeleteResponse),
    RawBatchDelete(kvrpcpb::RawBatchDeleteResponse),
    RawDeleteRange(kvrpcpb::RawDeleteRangeResponse),
    RawScan(kvrpcpb::RawScanResponse),
    Coprocessor(coprocessor::Response),
    PessimisticLock(kvrpcpb::PessimisticLockResponse),
    PessimisticRollback(kvrpcpb::PessimisticRollbackResponse),
    Empty(tikvpb::BatchCommandsEmptyResponse),
    CheckTxnStatus(kvrpcpb::CheckTxnStatusResponse),
    CheckSecondaryLocks(kvrpcpb::CheckSecondaryLocksResponse),
    TxnHeartBeat(kvrpcpb::TxnHeartBeatResponse),
    FlashbackToVersion(kvrpcpb::FlashbackToVersionResponse),
    PrepareFlashbackToVersion(kvrpcpb::PrepareFlashbackToVersionResponse),
    Flush(kvrpcpb::FlushResponse),
    BufferBatchGet(kvrpcpb::BufferBatchGetResponse),
    GetHealthFeedback(kvrpcpb::GetHealthFeedbackResponse),
    BroadcastTxnStatus(kvrpcpb::BroadcastTxnStatusResponse),
}

impl BatchCommandResponse {
    /// Erases a successfully correlated batch response into the same native
    /// response carrier used by the existing unary physical dispatch path.
    pub(crate) fn into_any(self) -> BatchResponsePayload {
        macro_rules! response_variant {
            ($($variant:ident),+ $(,)?) => {
                match self { $(Self::$variant(response) => Box::new(response),)+ }
            };
        }
        response_variant!(
            Get,
            Scan,
            Prewrite,
            Commit,
            Cleanup,
            BatchGet,
            BatchRollback,
            ScanLock,
            ResolveLock,
            Gc,
            DeleteRange,
            RawGet,
            RawBatchGet,
            RawPut,
            RawBatchPut,
            RawDelete,
            RawBatchDelete,
            RawDeleteRange,
            RawScan,
            Coprocessor,
            PessimisticLock,
            PessimisticRollback,
            Empty,
            CheckTxnStatus,
            CheckSecondaryLocks,
            TxnHeartBeat,
            FlashbackToVersion,
            PrepareFlashbackToVersion,
            Flush,
            BufferBatchGet,
            GetHealthFeedback,
            BroadcastTxnStatus
        )
    }

    /// Go's `%T` of `BatchCommandsResponse_Response.GetCmd()`, as client-go's
    /// batch receive loop logs it: `<nil>` for an absent command.
    pub(crate) fn go_cmd_type(
        cmd: Option<&tikvpb::batch_commands_response::response::Cmd>,
    ) -> &'static str {
        use tikvpb::batch_commands_response::response::Cmd;

        let Some(cmd) = cmd else {
            return "<nil>";
        };
        match cmd {
            Cmd::Get(_) => "*tikvpb.BatchCommandsResponse_Response_Get",
            Cmd::Scan(_) => "*tikvpb.BatchCommandsResponse_Response_Scan",
            Cmd::Prewrite(_) => "*tikvpb.BatchCommandsResponse_Response_Prewrite",
            Cmd::Commit(_) => "*tikvpb.BatchCommandsResponse_Response_Commit",
            Cmd::Import(_) => "*tikvpb.BatchCommandsResponse_Response_Import",
            Cmd::Cleanup(_) => "*tikvpb.BatchCommandsResponse_Response_Cleanup",
            Cmd::BatchGet(_) => "*tikvpb.BatchCommandsResponse_Response_BatchGet",
            Cmd::BatchRollback(_) => "*tikvpb.BatchCommandsResponse_Response_BatchRollback",
            Cmd::ScanLock(_) => "*tikvpb.BatchCommandsResponse_Response_ScanLock",
            Cmd::ResolveLock(_) => "*tikvpb.BatchCommandsResponse_Response_ResolveLock",
            Cmd::Gc(_) => "*tikvpb.BatchCommandsResponse_Response_GC",
            Cmd::DeleteRange(_) => "*tikvpb.BatchCommandsResponse_Response_DeleteRange",
            Cmd::RawGet(_) => "*tikvpb.BatchCommandsResponse_Response_RawGet",
            Cmd::RawBatchGet(_) => "*tikvpb.BatchCommandsResponse_Response_RawBatchGet",
            Cmd::RawPut(_) => "*tikvpb.BatchCommandsResponse_Response_RawPut",
            Cmd::RawBatchPut(_) => "*tikvpb.BatchCommandsResponse_Response_RawBatchPut",
            Cmd::RawDelete(_) => "*tikvpb.BatchCommandsResponse_Response_RawDelete",
            Cmd::RawBatchDelete(_) => "*tikvpb.BatchCommandsResponse_Response_RawBatchDelete",
            Cmd::RawScan(_) => "*tikvpb.BatchCommandsResponse_Response_RawScan",
            Cmd::RawDeleteRange(_) => "*tikvpb.BatchCommandsResponse_Response_RawDeleteRange",
            Cmd::RawBatchScan(_) => "*tikvpb.BatchCommandsResponse_Response_RawBatchScan",
            Cmd::Coprocessor(_) => "*tikvpb.BatchCommandsResponse_Response_Coprocessor",
            Cmd::PessimisticLock(_) => "*tikvpb.BatchCommandsResponse_Response_PessimisticLock",
            Cmd::PessimisticRollback(_) => {
                "*tikvpb.BatchCommandsResponse_Response_PessimisticRollback"
            }
            Cmd::CheckTxnStatus(_) => "*tikvpb.BatchCommandsResponse_Response_CheckTxnStatus",
            Cmd::TxnHeartBeat(_) => "*tikvpb.BatchCommandsResponse_Response_TxnHeartBeat",
            Cmd::CheckSecondaryLocks(_) => {
                "*tikvpb.BatchCommandsResponse_Response_CheckSecondaryLocks"
            }
            Cmd::RawCoprocessor(_) => "*tikvpb.BatchCommandsResponse_Response_RawCoprocessor",
            Cmd::FlashbackToVersion(_) => {
                "*tikvpb.BatchCommandsResponse_Response_FlashbackToVersion"
            }
            Cmd::PrepareFlashbackToVersion(_) => {
                "*tikvpb.BatchCommandsResponse_Response_PrepareFlashbackToVersion"
            }
            Cmd::Flush(_) => "*tikvpb.BatchCommandsResponse_Response_Flush",
            Cmd::BufferBatchGet(_) => "*tikvpb.BatchCommandsResponse_Response_BufferBatchGet",
            Cmd::GetHealthFeedback(_) => "*tikvpb.BatchCommandsResponse_Response_GetHealthFeedback",
            Cmd::BroadcastTxnStatus(_) => {
                "*tikvpb.BatchCommandsResponse_Response_BroadcastTxnStatus"
            }
            Cmd::Empty(_) => "*tikvpb.BatchCommandsResponse_Response_Empty",
        }
    }

    /// Decode one generated response entry, rejecting an absent command as
    /// client-go's `FromBatchCommandsResponse` does.
    pub fn from_proto(response: tikvpb::batch_commands_response::Response) -> Result<Self> {
        use tikvpb::batch_commands_response::response::Cmd;

        match response.cmd {
            Some(Cmd::Get(response)) => Ok(Self::Get(response)),
            Some(Cmd::Scan(response)) => Ok(Self::Scan(response)),
            Some(Cmd::Prewrite(response)) => Ok(Self::Prewrite(response)),
            Some(Cmd::Commit(response)) => Ok(Self::Commit(response)),
            Some(Cmd::Cleanup(response)) => Ok(Self::Cleanup(response)),
            Some(Cmd::BatchGet(response)) => Ok(Self::BatchGet(response)),
            Some(Cmd::BatchRollback(response)) => Ok(Self::BatchRollback(response)),
            Some(Cmd::ScanLock(response)) => Ok(Self::ScanLock(response)),
            Some(Cmd::ResolveLock(response)) => Ok(Self::ResolveLock(response)),
            Some(Cmd::Gc(response)) => Ok(Self::Gc(response)),
            Some(Cmd::DeleteRange(response)) => Ok(Self::DeleteRange(response)),
            Some(Cmd::RawGet(response)) => Ok(Self::RawGet(response)),
            Some(Cmd::RawBatchGet(response)) => Ok(Self::RawBatchGet(response)),
            Some(Cmd::RawPut(response)) => Ok(Self::RawPut(response)),
            Some(Cmd::RawBatchPut(response)) => Ok(Self::RawBatchPut(response)),
            Some(Cmd::RawDelete(response)) => Ok(Self::RawDelete(response)),
            Some(Cmd::RawBatchDelete(response)) => Ok(Self::RawBatchDelete(response)),
            Some(Cmd::RawDeleteRange(response)) => Ok(Self::RawDeleteRange(response)),
            Some(Cmd::RawScan(response)) => Ok(Self::RawScan(response)),
            Some(Cmd::Coprocessor(response)) => Ok(Self::Coprocessor(response)),
            Some(Cmd::PessimisticLock(response)) => Ok(Self::PessimisticLock(response)),
            Some(Cmd::PessimisticRollback(response)) => Ok(Self::PessimisticRollback(response)),
            Some(Cmd::Empty(response)) => Ok(Self::Empty(response)),
            Some(Cmd::CheckTxnStatus(response)) => Ok(Self::CheckTxnStatus(response)),
            Some(Cmd::CheckSecondaryLocks(response)) => Ok(Self::CheckSecondaryLocks(response)),
            Some(Cmd::TxnHeartBeat(response)) => Ok(Self::TxnHeartBeat(response)),
            Some(Cmd::FlashbackToVersion(response)) => Ok(Self::FlashbackToVersion(response)),
            Some(Cmd::PrepareFlashbackToVersion(response)) => {
                Ok(Self::PrepareFlashbackToVersion(response))
            }
            Some(Cmd::Flush(response)) => Ok(Self::Flush(response)),
            Some(Cmd::BufferBatchGet(response)) => Ok(Self::BufferBatchGet(response)),
            Some(Cmd::GetHealthFeedback(response)) => Ok(Self::GetHealthFeedback(response)),
            Some(Cmd::BroadcastTxnStatus(response)) => Ok(Self::BroadcastTxnStatus(response)),
            None => Err(Error::StringError("Unknown command response".to_owned())),
            // These generated alternatives are absent from client-go's
            // `ToBatchCommandsRequest` switch. Its response conversion
            // reaches `panic("unreachable")` if a peer sends one for a
            // request it could not have encoded.
            Some(Cmd::Import(_) | Cmd::RawBatchScan(_) | Cmd::RawCoprocessor(_)) => {
                unreachable!("unexpected batch response command")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every command is told apart here, so a new one does not compile until
    /// it is.
    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestIsReadReqForBusyCoversAllCmdTypes() {
        use CommandType::*;
        fn is_read(command: CommandType) -> bool {
            match command {
                Get | BatchGet | Scan | BufferBatchGet | RawGet | RawBatchGet | RawScan | RawGetKeyTtl
                | RawChecksum | ScanLock | Coprocessor | CoprocessorStream | BatchCoprocessor => true,
                Prewrite | Commit | Cleanup | BatchRollback | ResolveLock | Gc | DeleteRange
                | PessimisticLock | PessimisticRollback | TxnHeartBeat | CheckTxnStatus
                | CheckSecondaryLocks | FlashbackToVersion | PrepareFlashbackToVersion | Flush | RawPut
                | RawBatchPut | RawDelete | RawBatchDelete | RawDeleteRange | RawCompareAndSwap
                | UnsafeDestroyRange | RegisterLockObserver | CheckLockObserver | RemoveLockObserver
                | PhysicalScanLock | StoreSafeTs | LockWaitInfo | GetHealthFeedback | BroadcastTxnStatus
                | DispatchMppTask | EstablishMppConnection | CancelMppTask | IsMppAlive | MvccGetByKey
                | MvccGetByStartTs | SplitRegion | DebugGetRegionProperties | Compact
                | GetTiFlashSystemTable | Empty => false,
            }
        }
        for command in [
            Get, Scan, Prewrite, Commit, Cleanup, BatchGet, BatchRollback, ScanLock, ResolveLock, Gc,
            DeleteRange, PessimisticLock, PessimisticRollback, TxnHeartBeat, CheckTxnStatus,
            CheckSecondaryLocks, FlashbackToVersion, PrepareFlashbackToVersion, Flush, BufferBatchGet,
            RawGet, RawBatchGet, RawPut, RawBatchPut, RawDelete, RawBatchDelete, RawDeleteRange, RawScan,
            RawGetKeyTtl, RawCompareAndSwap, RawChecksum, UnsafeDestroyRange, RegisterLockObserver,
            CheckLockObserver, RemoveLockObserver, PhysicalScanLock, StoreSafeTs, LockWaitInfo,
            GetHealthFeedback, BroadcastTxnStatus, Coprocessor, CoprocessorStream, BatchCoprocessor,
            DispatchMppTask, EstablishMppConnection, CancelMppTask, IsMppAlive, MvccGetByKey,
            MvccGetByStartTs, SplitRegion, DebugGetRegionProperties, Compact, GetTiFlashSystemTable, Empty,
        ] {
            assert_eq!(command.is_served_by_read_path(), is_read(command), "{command:?}");
        }
    }

    #[test]
    fn source_command_values_and_names_are_stable() {
        assert_eq!(CommandType::Get as u16, 1);
        assert_eq!(CommandType::BufferBatchGet as u16, 20);
        assert_eq!(CommandType::RawGet as u16, 276);
        assert_eq!(CommandType::RawChecksum as u16, 286);
        assert_eq!(CommandType::Coprocessor as u16, 552);
        assert_eq!(CommandType::MvccGetByKey as u16, 1071);
        assert_eq!(CommandType::DebugGetRegionProperties as u16, 2098);
        assert_eq!(CommandType::Empty as u16, 3125);
        assert_eq!(CommandType::Gc.name(), "GC");
        assert_eq!(CommandType::RawGetKeyTtl.name(), "RawGetKeyTTL");
        assert_eq!(CommandType::GET_KEY_TTL, CommandType::RawGetKeyTtl);
        assert_eq!(CommandType::MvccGetByStartTs.name(), "MvccGetByStartTS");
        assert_eq!(CommandType::Empty.name(), "Unknown");
    }

    #[test]
    fn source_command_classifications_match() {
        assert!(CommandType::DebugGetRegionProperties.is_debug());
        assert!(!CommandType::Get.is_debug());
        assert!(!CommandType::Commit.is_interruptible());
        assert!(!CommandType::PessimisticRollback.is_interruptible());
        assert!(CommandType::Get.is_interruptible());
        assert!(CommandType::PhysicalScanLock.is_green_gc());
        assert!(!CommandType::Get.is_green_gc());
        assert!(CommandType::Flush.is_txn_write());
        assert!(!CommandType::ScanLock.is_txn_write());
        assert!(CommandType::RawPut.is_raw_write());
        assert!(!CommandType::RawBatchDelete.is_raw_write());
    }

    #[test]
    fn batch_command_encoding_retains_source_oneof_and_identity() {
        let get = BatchCommandRequest::Get(kvrpcpb::GetRequest {
            key: b"key".to_vec(),
            ..Default::default()
        });
        assert_eq!(get.command_type(), CommandType::Get);
        assert!(matches!(
            get.into_proto().cmd,
            Some(tikvpb::batch_commands_request::request::Cmd::Get(request))
                if request.key == b"key"
        ));

        let raw_put = BatchCommandRequest::RawPut(kvrpcpb::RawPutRequest {
            key: b"key".to_vec(),
            value: b"value".to_vec(),
            ..Default::default()
        });
        assert_eq!(raw_put.command_type(), CommandType::RawPut);
        assert!(matches!(
            raw_put.into_proto().cmd,
            Some(tikvpb::batch_commands_request::request::Cmd::RawPut(request))
                if request.key == b"key" && request.value == b"value"
        ));

        let empty = BatchCommandRequest::Empty(tikvpb::BatchCommandsEmptyRequest {
            test_id: 7,
            delay_time: 11,
        });
        assert_eq!(empty.command_type(), CommandType::Empty);
        assert!(matches!(
            empty.into_proto().cmd,
            Some(tikvpb::batch_commands_request::request::Cmd::Empty(request))
                if request.test_id == 7 && request.delay_time == 11
        ));
    }

    #[test]
    fn batch_command_bridge_accepts_only_source_batchable_requests() {
        let get = kvrpcpb::GetRequest {
            key: b"key".to_vec(),
            ..Default::default()
        };
        assert!(matches!(
            BatchCommandRequest::from_store_request(&get, None),
            Some(BatchCommandRequest::Get(request)) if request.key == b"key"
        ));

        let empty = tikvpb::BatchCommandsEmptyRequest {
            test_id: 7,
            delay_time: 11,
        };
        assert!(matches!(
            BatchCommandRequest::from_store_request(&empty, None),
            Some(BatchCommandRequest::Empty(request))
                if request.test_id == 7 && request.delay_time == 11
        ));

        // client-go's ToBatchCommandsRequest switch deliberately excludes
        // RawChecksum even though it is an ordinary physical RPC.
        let checksum = kvrpcpb::RawChecksumRequest::default();
        assert!(BatchCommandRequest::from_store_request(&checksum, None).is_none());

        let response = BatchCommandResponse::Get(kvrpcpb::GetResponse {
            value: b"value".to_vec(),
            ..Default::default()
        })
        .into_any();
        assert_eq!(
            response
                .downcast::<kvrpcpb::GetResponse>()
                .expect("typed response carrier")
                .value,
            b"value"
        );
    }

    #[test]
    fn batch_command_response_decoding_preserves_known_oneofs() {
        let response = tikvpb::batch_commands_response::Response {
            cmd: Some(tikvpb::batch_commands_response::response::Cmd::RawGet(
                kvrpcpb::RawGetResponse {
                    value: b"value".to_vec(),
                    ..Default::default()
                },
            )),
        };
        assert!(matches!(
            BatchCommandResponse::from_proto(response),
            Ok(BatchCommandResponse::RawGet(response)) if response.value == b"value"
        ));

        let empty = tikvpb::batch_commands_response::Response {
            cmd: Some(tikvpb::batch_commands_response::response::Cmd::Empty(
                tikvpb::BatchCommandsEmptyResponse { test_id: 7 },
            )),
        };
        assert!(matches!(
            BatchCommandResponse::from_proto(empty),
            Ok(BatchCommandResponse::Empty(response)) if response.test_id == 7
        ));
    }

    #[test]
    fn batch_request_ids_start_at_one_and_increase_monotonically() {
        let allocator = BatchRequestIdAllocator::default();
        assert_eq!(allocator.next(), 1);
        assert_eq!(allocator.next(), 2);
        assert_eq!(allocator.next(), 3);
    }

    #[tokio::test]
    async fn a_completed_batch_delivers_a_pointer_to_the_native_response() {
        let pending = BatchPendingResponses::new();
        let receiver = pending.register(1, "");
        let response = BatchCommandResponse::Get(kvrpcpb::GetResponse {
            value: vec![7; 256],
            ..Default::default()
        });
        assert_eq!(
            pending.complete(1, response),
            BatchResponseDisposition::Delivered
        );
        let received = receiver.await.unwrap().unwrap();
        assert_eq!(
            std::mem::size_of_val(&received),
            std::mem::size_of::<Box<dyn Any + Send>>(),
            "batch completion carried the whole response enum",
        );
        let get = received.downcast::<kvrpcpb::GetResponse>().unwrap();
        assert_eq!(get.value, vec![7; 256]);
    }

    #[tokio::test]
    async fn batch_pending_responses_match_ids_once_and_ignore_outdated_responses() {
        let pending = BatchPendingResponses::new();
        let receiver = pending.register(7, "");
        assert_eq!(
            pending.complete(
                7,
                BatchCommandResponse::Empty(tikvpb::BatchCommandsEmptyResponse { test_id: 7 })
            ),
            BatchResponseDisposition::Delivered
        );
        assert!(
            matches!(receiver.await, Ok(Ok(response)) if response.downcast_ref::<tikvpb::BatchCommandsEmptyResponse>().unwrap().test_id == 7)
        );
        assert_eq!(
            pending.complete(
                7,
                BatchCommandResponse::Empty(tikvpb::BatchCommandsEmptyResponse { test_id: 7 })
            ),
            BatchResponseDisposition::Outdated
        );
    }

    #[tokio::test]
    async fn batch_pending_responses_retire_cancelled_and_failed_stream_entries() {
        let pending = BatchPendingResponses::new();
        let cancelled = pending.register(1, "");
        let direct = pending.register(2, "");
        let mut forwarded = pending.register(3, "store-2");
        drop(cancelled);

        assert_eq!(
            pending.complete(
                1,
                BatchCommandResponse::Empty(tikvpb::BatchCommandsEmptyResponse { test_id: 1 })
            ),
            BatchResponseDisposition::Cancelled
        );
        pending.fail_for_host("", || Error::StringError("direct stream failed".to_owned()));
        assert!(
            matches!(direct.await, Ok(Err(Error::StringError(message))) if message == "direct stream failed")
        );
        assert!(matches!(
            forwarded.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        pending.fail_ids(&[3], || Error::StringError("send failed".to_owned()));
        assert!(
            matches!(forwarded.await, Ok(Err(Error::StringError(message))) if message == "send failed")
        );
    }

    fn owned_empty_command_bytes(test_id: u64) -> Vec<u8> {
        prost::Message::encode_to_vec(
            &BatchCommandRequest::Empty(tikvpb::BatchCommandsEmptyRequest {
                test_id,
                delay_time: 11,
            })
            .into_proto(),
        )
    }

    #[test]
    fn source_test_encoded_batch_cmd_size_and_marshal_to() {
        let request = BatchCommandRequest::Empty(tikvpb::BatchCommandsEmptyRequest {
            test_id: 7,
            delay_time: 11,
        })
        .into_proto();
        let size = prost::Message::encoded_len(&request);
        let bytes = prost::Message::encode_to_vec(&request);
        assert_eq!(bytes.len(), size);
    }

    #[test]
    fn source_test_encode_request_cmd_basic() {
        let first = BatchCommandRequest::Get(kvrpcpb::GetRequest {
            key: b"test-key".to_vec(),
            ..Default::default()
        })
        .into_proto();
        let second = BatchCommandRequest::Get(kvrpcpb::GetRequest {
            key: b"test-key".to_vec(),
            ..Default::default()
        })
        .into_proto();
        assert_eq!(
            prost::Message::encode_to_vec(&first),
            prost::Message::encode_to_vec(&second)
        );
    }

    #[test]
    fn source_test_encode_request_cmd_pool_reuse() {
        let empty = owned_empty_command_bytes(7);
        let get = prost::Message::encode_to_vec(
            &BatchCommandRequest::Get(kvrpcpb::GetRequest {
                key: b"test-key".to_vec(),
                ..Default::default()
            })
            .into_proto(),
        );
        assert!(!empty.is_empty());
        assert!(!get.is_empty());
        assert_ne!(empty, get);
    }

    #[test]
    fn source_test_encode_request_cmd_after_pool_return() {
        let original = owned_empty_command_bytes(7);
        let retained = original.clone();
        drop(original);
        assert_eq!(retained, owned_empty_command_bytes(7));
    }

    #[test]
    fn source_test_reuse_request_data_basic() {
        let request = tikvpb::BatchCommandsEmptyRequest {
            test_id: 7,
            delay_time: 11,
        };
        let first = BatchCommandRequest::from_store_request(&request, None)
            .unwrap()
            .into_proto();
        let second = BatchCommandRequest::from_store_request(&request, None)
            .unwrap()
            .into_proto();
        assert_eq!(
            prost::Message::encode_to_vec(&first),
            prost::Message::encode_to_vec(&second)
        );
    }

    #[test]
    fn source_test_reuse_request_data_double_return() {
        let mut owner = Some(owned_empty_command_bytes(7));
        let returned = owner.take().unwrap();
        assert!(owner.take().is_none());
        assert_eq!(returned, owned_empty_command_bytes(7));
    }

    #[test]
    fn source_test_encoded_msg_data_pool_concurrent_safety() {
        let handles = (0..50)
            .map(|thread_id| {
                std::thread::spawn(move || {
                    for request_id in 0..100 {
                        let test_id = thread_id * 100 + request_id;
                        assert_eq!(
                            owned_empty_command_bytes(test_id),
                            owned_empty_command_bytes(test_id)
                        );
                    }
                    100
                })
            })
            .collect::<Vec<_>>();
        assert_eq!(
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .sum::<usize>(),
            5_000
        );
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_tikvrpc_TestBatchResponse() {
        let response = tikvpb::batch_commands_response::Response { cmd: None };
        assert!(matches!(
            BatchCommandResponse::from_proto(response),
            Err(Error::StringError(message)) if message == "Unknown command response"
        ));
    }

    #[tokio::test]
    async fn sharded_pending_responses_track_exact_per_connection_counts() {
        let pending = BatchPendingResponses::with_connections(2);
        let labels0 = Arc::new(BatchStreamMetricLabels::new("s1".to_owned(), 0, false));
        let labels1 = Arc::new(BatchStreamMetricLabels::new("s1".to_owned(), 1, true));
        let labels_overflow = Arc::new(BatchStreamMetricLabels::new("s1".to_owned(), 5, false));

        let (tx1, _rx1) = oneshot::channel();
        let (tx2, _rx2) = oneshot::channel();
        let (tx3, _rx3) = oneshot::channel();
        let (tx4, _rx4) = oneshot::channel();
        let now = crate::util::monotonic::Instant::now();

        pending.register_batch_for_connection(
            0,
            "",
            &labels0,
            [
                (1, tx1, Arc::new(BatchRequestTelemetry::new(1, now))),
                (2, tx2, Arc::new(BatchRequestTelemetry::new(1, now))),
            ],
        );
        pending.register_batch_for_connection(
            1,
            "fwd-1",
            &labels1,
            [(3, tx3, Arc::new(BatchRequestTelemetry::new(1, now)))],
        );
        pending.register_batch_for_connection(
            5,
            "",
            &labels_overflow,
            [(4, tx4, Arc::new(BatchRequestTelemetry::new(1, now)))],
        );

        assert_eq!(pending.len_for_connection(0), 2);
        assert_eq!(pending.len_for_connection(1), 1);
        assert_eq!(pending.len_for_connection(5), 1);
        assert_eq!(pending.len(), 4);

        let batch = pending.take_batch_for_connection(0, &[1, 99]);
        assert!(batch[0].is_some());
        assert!(batch[1].is_none());
        assert_eq!(pending.len_for_connection(0), 1);
        assert_eq!(pending.len(), 3);

        assert_eq!(
            pending.fail_ids_for_connection(0, &[2], || Error::StringError("send failed".to_owned())),
            1
        );
        assert_eq!(pending.len_for_connection(0), 0);
        assert_eq!(pending.len(), 2);

        assert_eq!(
            pending.fail_for_host("fwd-1", || Error::StringError("fwd failed".to_owned())),
            1
        );
        assert_eq!(pending.len_for_connection(1), 0);
        assert_eq!(pending.len(), 1);

        assert!(pending.take_for_connection(5, 4).is_some());
        assert_eq!(pending.len_for_connection(5), 0);
        assert_eq!(pending.len(), 0);
    }

    #[test]
    fn fail_for_host_on_connection_isolates_sibling_connections() {
        let pending = BatchPendingResponses::with_connections(4);
        let labels0 = Arc::new(BatchStreamMetricLabels::new("127.0.0.1:20160".to_owned(), 0, false));
        let labels1 = Arc::new(BatchStreamMetricLabels::new("127.0.0.1:20160".to_owned(), 1, false));
        let now = crate::util::monotonic::Instant::now();
        let (tx0, mut rx0) = oneshot::channel();
        let (tx1, mut rx1) = oneshot::channel();
        pending.register_batch_for_connection(
            0,
            "",
            &labels0,
            [(1, tx0, Arc::new(BatchRequestTelemetry::new(0, now)))],
        );
        pending.register_batch_for_connection(
            1,
            "",
            &labels1,
            [(2, tx1, Arc::new(BatchRequestTelemetry::new(0, now)))],
        );
        assert_eq!(
            pending.fail_for_host_on_connection(0, "", || {
                Error::StringError("conn 0 broken".to_owned())
            }),
            1
        );
        assert!(rx0.try_recv().expect("conn 0 retired").is_err());
        assert!(
            matches!(rx1.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
            "healthy sibling connection 1 must remain pending"
        );
        assert!(pending.take_for_connection(1, 2).is_some());
    }
}

/// One `BatchCommandsRequest.requests` element, encoded when it is submitted:
/// client-go's `ToBatchCommandsRequest` wraps the caller's request pointer,
/// so the batch loop never copies it, and neither does this encoding, which
/// is written from the caller's borrowed request. The bytes are the whole
/// repeated field (key 1, length, the `Request` message, whose one `cmd`
/// field is the command's own encoding).
pub struct EncodedBatchCommand {
    framed: Vec<u8>,
    store_id: u64,
}

impl std::fmt::Debug for EncodedBatchCommand {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncodedBatchCommand")
            .field("len", &self.framed.len())
            .field("store_id", &self.store_id)
            .finish()
    }
}

impl From<BatchCommandRequest> for EncodedBatchCommand {
    /// An owned typed command (the loop's own empty requests, tests).
    fn from(request: BatchCommandRequest) -> Self {
        let store_id = request.store_id();
        let element = request.into_proto();
        let mut framed = Vec::with_capacity(prost::encoding::message::encoded_len(1, &element));
        prost::encoding::message::encode(1, &element, &mut framed);
        Self { framed, store_id }
    }
}

impl EncodedBatchCommand {
    /// The store the request's context names, which labels its stage metrics.
    pub(crate) fn store_id(&self) -> u64 {
        self.store_id
    }

    /// The encoded repeated-field bytes.
    pub(crate) fn framed(&self) -> &[u8] {
        &self.framed
    }

    /// client-go `ToBatchCommandsRequest` over `request`, with the
    /// resource-control interceptor's `patch` and the default request origin
    /// applied to what is sent (client-go's `tikvrpc.Request` carries them in
    /// the same context): `None` when the command has no batch form.
    pub(crate) fn from_store_request(
        request: &dyn super::Request,
        patch: Option<&super::ResourceControlPatch>,
    ) -> Option<Self> {
        let any = request.as_any();
        let type_id = std::any::Any::type_id(any);
        macro_rules! contextual {
            ($($tag:literal => $type:ty),+ $(,)?) => {
                $(if type_id == std::any::TypeId::of::<$type>() {
                    #[inline(never)]
                    fn encode(
                        request: &$type,
                        patch: Option<&super::ResourceControlPatch>,
                    ) -> EncodedBatchCommand {
                        encode_contextual($tag, request, request.context.as_ref(), patch, |request, patch| {
                            let mut owned = request.clone();
                            if let Some(patch) = patch {
                                super::Request::apply_resource_control_patch(&mut owned, patch);
                            }
                            super::request::fill_context_default_request_origin(&mut owned.context);
                            owned
                        })
                    }
                    return any.downcast_ref::<$type>().map(|request| encode(request, patch));
                })+
            };
        }
        contextual!(
            1 => kvrpcpb::GetRequest,
            2 => kvrpcpb::ScanRequest,
            3 => kvrpcpb::PrewriteRequest,
            4 => kvrpcpb::CommitRequest,
            6 => kvrpcpb::CleanupRequest,
            7 => kvrpcpb::BatchGetRequest,
            8 => kvrpcpb::BatchRollbackRequest,
            9 => kvrpcpb::ScanLockRequest,
            10 => kvrpcpb::ResolveLockRequest,
            11 => kvrpcpb::GcRequest,
            12 => kvrpcpb::DeleteRangeRequest,
            13 => kvrpcpb::RawGetRequest,
            14 => kvrpcpb::RawBatchGetRequest,
            15 => kvrpcpb::RawPutRequest,
            16 => kvrpcpb::RawBatchPutRequest,
            17 => kvrpcpb::RawDeleteRequest,
            18 => kvrpcpb::RawBatchDeleteRequest,
            19 => kvrpcpb::RawScanRequest,
            20 => kvrpcpb::RawDeleteRangeRequest,
            22 => coprocessor::Request,
            23 => kvrpcpb::PessimisticLockRequest,
            24 => kvrpcpb::PessimisticRollbackRequest,
            25 => kvrpcpb::CheckTxnStatusRequest,
            26 => kvrpcpb::TxnHeartBeatRequest,
            33 => kvrpcpb::CheckSecondaryLocksRequest,
            35 => kvrpcpb::FlashbackToVersionRequest,
            36 => kvrpcpb::PrepareFlashbackToVersionRequest,
            37 => kvrpcpb::FlushRequest,
            38 => kvrpcpb::BufferBatchGetRequest
        );
        macro_rules! plain {
            ($($tag:literal => $type:ty),+ $(,)?) => {
                $(if let Some(request) = any.downcast_ref::<$type>() {
                    return Some(EncodedBatchCommand { framed: encode_element($tag, request), store_id: 0 });
                })+
            };
        }
        plain!(
            255 => tikvpb::BatchCommandsEmptyRequest,
            39 => kvrpcpb::GetHealthFeedbackRequest,
            40 => kvrpcpb::BroadcastTxnStatusRequest
        );
        None
    }
}

/// The repeated-field bytes of the `Request` element whose `cmd` is field
/// `tag` holding `message`.
fn encode_element<M: prost::Message>(tag: u32, message: &M) -> Vec<u8> {
    use prost::encoding::{encode_key, encode_varint, encoded_len_varint, key_len, WireType};
    let payload_len = message.encoded_len();
    let element_len = key_len(tag) + encoded_len_varint(payload_len as u64) + payload_len;
    let mut framed =
        Vec::with_capacity(key_len(1) + encoded_len_varint(element_len as u64) + element_len);
    encode_key(1, WireType::LengthDelimited, &mut framed);
    encode_varint(element_len as u64, &mut framed);
    encode_key(tag, WireType::LengthDelimited, &mut framed);
    encode_varint(payload_len as u64, &mut framed);
    message.encode_raw(&mut framed);
    framed
}

/// [`encode_element`] of a request whose `context` (field 1) TiKV receives
/// with the resource-control `patch` and the default request origin applied.
/// A context they leave unchanged is written as the request holds it; a
/// changed one is the request's only context: the context alone is copied
/// and patched, written as field 1, and followed by the request's own
/// encoding without its context field (TiKV's rust-protobuf replaces a
/// repeated singular message rather than merging it, so a second context
/// field would lose the first). When the request's encoding does not start
/// with its context field, `owned` makes the patched copy and it is encoded.
fn encode_contextual<M: prost::Message>(
    tag: u32,
    request: &M,
    context: Option<&kvrpcpb::Context>,
    patch: Option<&super::ResourceControlPatch>,
    owned: impl FnOnce(&M, Option<&super::ResourceControlPatch>) -> M,
) -> EncodedBatchCommand {
    use prost::encoding::{encode_key, encode_varint, encoded_len_varint, key_len, WireType};
    let store_id = context
        .and_then(|context| context.peer.as_ref())
        .map_or(0, |peer| peer.store_id);
    let origin_unset = |context: &kvrpcpb::Context| {
        context.request_origin == kvrpcpb::RequestOrigin::Unknown as i32
            && super::request::get_default_request_origin() != kvrpcpb::RequestOrigin::Unknown
    };
    let rewrite = patch.is_some() || context.is_none_or(origin_unset);
    if !rewrite {
        return EncodedBatchCommand { framed: encode_element(tag, request), store_id };
    }
    let mut sent = context.cloned().unwrap_or_default();
    if let Some(patch) = patch {
        let resource_control = sent
            .resource_control_context
            .get_or_insert_with(kvrpcpb::ResourceControlContext::default);
        resource_control.penalty = patch.penalty.clone().map(Box::new);
        if resource_control.override_priority == 0 {
            resource_control.override_priority = patch.priority;
        }
    }
    super::request::fill_default_request_origin(&mut sent);
    let old_context_len = context.map_or(0, prost::Message::encoded_len);
    let old_field_len = context.map_or(0, |_| {
        key_len(1) + encoded_len_varint(old_context_len as u64) + old_context_len
    });
    let full_len = request.encoded_len();
    let new_field_len = prost::encoding::message::encoded_len(1, &sent);
    let payload_len = new_field_len + full_len - old_field_len;
    let element_len = key_len(tag) + encoded_len_varint(payload_len as u64) + payload_len;
    let mut framed = Vec::with_capacity(
        key_len(1) + encoded_len_varint(element_len as u64) + element_len + old_field_len,
    );
    encode_key(1, WireType::LengthDelimited, &mut framed);
    encode_varint(element_len as u64, &mut framed);
    encode_key(tag, WireType::LengthDelimited, &mut framed);
    encode_varint(payload_len as u64, &mut framed);
    prost::encoding::message::encode(1, &sent, &mut framed);
    let start = framed.len();
    request.encode_raw(&mut framed);
    if context.is_some() {
        // Field 1, length-delimited, is the single key byte 0x0a.
        let mut written = &framed[start..];
        let leads_with_context = written.first() == Some(&0x0a) && {
            written = &written[1..];
            prost::encoding::decode_varint(&mut written).ok() == Some(old_context_len as u64)
        };
        if !leads_with_context {
            return EncodedBatchCommand {
                framed: encode_element(tag, &owned(request, patch)),
                store_id,
            };
        }
        framed.drain(start..start + old_field_len);
    }
    EncodedBatchCommand { framed, store_id }
}
