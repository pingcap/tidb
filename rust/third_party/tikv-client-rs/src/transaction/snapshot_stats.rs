// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Runtime statistics collected for snapshot reads.

use std::any::Any;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use crate::util::sync::Mutex;
use std::time::Duration;

use futures::future::BoxFuture;

use crate::interceptor::{RpcDispatchResult, RpcInterceptor, RpcNext};
use crate::proto::kvrpcpb;
use crate::request::{ApiV2Codec, KeyMode};
use crate::store::Request;
use crate::util::format_duration;

/// Snapshot RPC commands that contribute to [`SnapshotRuntimeStats`].
///
/// This is the native counterpart of client-go's `tikvrpc.CmdType` values
/// observed by `SnapshotRuntimeStats.GetCmdRPCCount`.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum SnapshotRpcCommand {
    Get,
    BatchGet,
    BufferBatchGet,
    Scan,
}

impl fmt::Display for SnapshotRpcCommand {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Get => "Get",
            Self::BatchGet => "BatchGet",
            Self::BufferBatchGet => "BufferBatchGet",
            Self::Scan => "Scan",
        })
    }
}

#[derive(Clone, Default)]
struct RpcRuntimeStat {
    count: u64,
    duration: Duration,
}

/// client-go `SnapshotRuntimeStats.rpcStats`, one slot per command in the
/// commands' order: a map over four keys would allocate for every snapshot.
#[derive(Clone, Default)]
struct RpcStats([Option<RpcRuntimeStat>; 4]);

impl RpcStats {
    const COMMANDS: [SnapshotRpcCommand; 4] = [
        SnapshotRpcCommand::Get,
        SnapshotRpcCommand::BatchGet,
        SnapshotRpcCommand::BufferBatchGet,
        SnapshotRpcCommand::Scan,
    ];

    fn get(&self, command: SnapshotRpcCommand) -> Option<&RpcRuntimeStat> {
        self.0[command as usize].as_ref()
    }

    fn entry(&mut self, command: SnapshotRpcCommand) -> &mut RpcRuntimeStat {
        self.0[command as usize].get_or_insert_with(RpcRuntimeStat::default)
    }

    fn iter(&self) -> impl Iterator<Item = (SnapshotRpcCommand, &RpcRuntimeStat)> {
        Self::COMMANDS
            .into_iter()
            .zip(&self.0)
            .filter_map(|(command, stat)| stat.as_ref().map(|stat| (command, stat)))
    }
}

#[derive(Clone, Default)]
struct BackoffRuntimeStat {
    count: u64,
    duration: Duration,
}

#[derive(Clone, Default)]
struct SnapshotRuntimeStatsInner {
    rpc: RpcStats,
    scan_detail: SnapshotScanDetail,
    point_response: PointResponseCoverage,
    time_detail: SnapshotTimeDetail,
    resolve_lock_duration: Duration,
    backoff: BTreeMap<&'static str, BackoffRuntimeStat>,
    read_pool_task_details: SnapshotPoolTaskDetails,
}

#[derive(Clone, Copy, Default)]
struct PointResponseCoverage {
    payload_bytes: u64,
    seen_response: bool,
    missing_scan_detail: bool,
}

impl PointResponseCoverage {
    fn record_response(&mut self, scan_detail: Option<&kvrpcpb::ScanDetailV2>, payload_bytes: u64) {
        self.payload_bytes = self.payload_bytes.wrapping_add(payload_bytes);
        self.seen_response = true;
        self.missing_scan_detail |= scan_detail.is_none();
    }

    fn merge(&mut self, other: Self) {
        self.payload_bytes = self.payload_bytes.wrapping_add(other.payload_bytes);
        self.seen_response |= other.seen_response;
        self.missing_scan_detail |= other.missing_scan_detail;
    }
}

/// Point-read storage work reported by TiKV scan details.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PointReadScanDetail {
    /// Total number of MVCC versions encountered by storage.
    pub total_keys: i64,
    /// Same semantics as `ScanDetail::total_keys_size`.
    pub total_keys_size: i64,
    /// Number of user keys processed by storage.
    pub processed_keys: i64,
    /// Total size of processed user keys and values.
    pub processed_keys_size: i64,
}

/// Value snapshot of Get, BatchGet, and BufferBatchGet response statistics.
///
/// Its zero value is valid but has no response coverage. Use
/// [`Self::record_response`] and [`Self::merge`] to populate the values and
/// coverage state. Copies are independent; callers must synchronize shared
/// reads and writes.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PointResponseStats {
    /// Aggregated point-read work reported by ScanDetailV2 records.
    pub scan_detail: PointReadScanDetail,
    /// Logical successful-response payload bytes. Get contributes value bytes;
    /// batch reads contribute key and value bytes for successful pairs.
    pub payload_bytes: u64,
    seen_response: bool,
    missing_scan_detail: bool,
    invalid: bool,
}

impl PointResponseStats {
    /// Whether this snapshot has not been invalidated.
    pub fn is_valid(self) -> bool {
        !self.invalid
    }

    /// Whether every observed response included ScanDetailV2.
    pub fn scan_detail_complete(self) -> bool {
        self.is_valid() && self.seen_response && !self.missing_scan_detail
    }

    /// Whether at least one response was observed and its payload was accounted for.
    pub fn payload_complete(self) -> bool {
        self.is_valid() && self.seen_response
    }

    /// Mark this snapshot invalid. Further records or merges cannot restore it.
    pub fn invalidate(&mut self) {
        self.invalid = true;
    }

    /// Record one recognized response, including empty and key-error responses.
    pub fn record_response(
        &mut self,
        scan_detail: Option<&kvrpcpb::ScanDetailV2>,
        payload_bytes: u64,
    ) {
        if !self.is_valid() {
            return;
        }
        self.seen_response = true;
        self.missing_scan_detail |= scan_detail.is_none();
        self.payload_bytes = self.payload_bytes.wrapping_add(payload_bytes);
        if let Some(detail) = scan_detail {
            self.scan_detail.total_keys = self
                .scan_detail
                .total_keys
                .wrapping_add(detail.total_versions as i64);
            self.scan_detail.total_keys_size = self
                .scan_detail
                .total_keys_size
                .wrapping_add(detail.total_versions_size as i64);
            self.scan_detail.processed_keys = self
                .scan_detail
                .processed_keys
                .wrapping_add(detail.processed_versions as i64);
            self.scan_detail.processed_keys_size = self
                .scan_detail
                .processed_keys_size
                .wrapping_add(detail.processed_versions_size as i64);
        }
    }

    /// Add another snapshot while preserving coverage and invalidation state.
    pub fn merge(&mut self, other: Self) {
        if !self.is_valid() || !other.is_valid() {
            self.invalidate();
            return;
        }
        self.scan_detail.total_keys = self
            .scan_detail
            .total_keys
            .wrapping_add(other.scan_detail.total_keys);
        self.scan_detail.total_keys_size = self
            .scan_detail
            .total_keys_size
            .wrapping_add(other.scan_detail.total_keys_size);
        self.scan_detail.processed_keys = self
            .scan_detail
            .processed_keys
            .wrapping_add(other.scan_detail.processed_keys);
        self.scan_detail.processed_keys_size = self
            .scan_detail
            .processed_keys_size
            .wrapping_add(other.scan_detail.processed_keys_size);
        self.payload_bytes = self.payload_bytes.wrapping_add(other.payload_bytes);
        self.seen_response |= other.seen_response;
        self.missing_scan_detail |= other.missing_scan_detail;
    }
}

/// Aggregated TiKV MVCC/RocksDB scan details returned with snapshot reads.
///
/// Fields retain client-go's `util.ScanDetail` meaning and accumulate across
/// every physical response attached to a snapshot collector.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SnapshotScanDetail {
    pub total_keys: u64,
    pub total_keys_size: u64,
    pub processed_keys: u64,
    pub processed_keys_size: u64,
    pub rocksdb_delete_skipped_count: u64,
    pub rocksdb_key_skipped_count: u64,
    pub rocksdb_block_cache_hit_count: u64,
    pub rocksdb_block_read_count: u64,
    pub rocksdb_block_read_byte: u64,
    pub rocksdb_block_read_duration: Duration,
    pub get_snapshot_duration: Duration,
    pub read_index_propose_wait_duration: Duration,
    pub read_index_confirm_wait_duration: Duration,
    pub read_pool_schedule_wait_duration: Duration,
    pub ia_cache_hit_count: u64,
    pub ia_remote_read_segment_count: u64,
    pub ia_remote_read_segment_bytes: u64,
    pub ia_remote_read_segment_duration: Duration,
}

impl SnapshotScanDetail {
    fn merge_from_pb(&mut self, detail: &kvrpcpb::ScanDetailV2) {
        self.total_keys += detail.total_versions;
        self.total_keys_size += detail.total_versions_size;
        self.processed_keys += detail.processed_versions;
        self.processed_keys_size += detail.processed_versions_size;
        self.rocksdb_delete_skipped_count += detail.rocksdb_delete_skipped_count;
        self.rocksdb_key_skipped_count += detail.rocksdb_key_skipped_count;
        self.rocksdb_block_cache_hit_count += detail.rocksdb_block_cache_hit_count;
        self.rocksdb_block_read_count += detail.rocksdb_block_read_count;
        self.rocksdb_block_read_byte += detail.rocksdb_block_read_byte;
        self.rocksdb_block_read_duration += Duration::from_nanos(detail.rocksdb_block_read_nanos);
        self.get_snapshot_duration += Duration::from_nanos(detail.get_snapshot_nanos);
        self.read_index_propose_wait_duration +=
            Duration::from_nanos(detail.read_index_propose_wait_nanos);
        self.read_index_confirm_wait_duration +=
            Duration::from_nanos(detail.read_index_confirm_wait_nanos);
        self.read_pool_schedule_wait_duration +=
            Duration::from_nanos(detail.read_pool_schedule_wait_nanos);
        self.ia_cache_hit_count += detail.ia_cache_hit_count;
        self.ia_remote_read_segment_count += detail.ia_remote_read_segment_count;
        self.ia_remote_read_segment_bytes += detail.ia_remote_read_segment_bytes;
        self.ia_remote_read_segment_duration +=
            Duration::from_nanos(detail.ia_remote_read_segment_nanos);
    }

    fn merge(&mut self, other: &Self) {
        self.total_keys += other.total_keys;
        self.total_keys_size += other.total_keys_size;
        self.processed_keys += other.processed_keys;
        self.processed_keys_size += other.processed_keys_size;
        self.rocksdb_delete_skipped_count += other.rocksdb_delete_skipped_count;
        self.rocksdb_key_skipped_count += other.rocksdb_key_skipped_count;
        self.rocksdb_block_cache_hit_count += other.rocksdb_block_cache_hit_count;
        self.rocksdb_block_read_count += other.rocksdb_block_read_count;
        self.rocksdb_block_read_byte += other.rocksdb_block_read_byte;
        self.rocksdb_block_read_duration += other.rocksdb_block_read_duration;
        self.get_snapshot_duration += other.get_snapshot_duration;
        self.read_index_propose_wait_duration += other.read_index_propose_wait_duration;
        self.read_index_confirm_wait_duration += other.read_index_confirm_wait_duration;
        self.read_pool_schedule_wait_duration += other.read_pool_schedule_wait_duration;
        self.ia_cache_hit_count += other.ia_cache_hit_count;
        self.ia_remote_read_segment_count += other.ia_remote_read_segment_count;
        self.ia_remote_read_segment_bytes += other.ia_remote_read_segment_bytes;
        self.ia_remote_read_segment_duration += other.ia_remote_read_segment_duration;
    }
}

/// Aggregated TiKV execution-time details returned with snapshot reads.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SnapshotTimeDetail {
    pub process_time: Duration,
    pub suspend_time: Duration,
    pub wait_time: Duration,
    pub kv_read_wall_time: Duration,
    pub kv_grpc_process_time: Duration,
    pub kv_grpc_wait_time: Duration,
    pub total_rpc_wall_time: Duration,
}

impl SnapshotTimeDetail {
    fn merge_from_pb(
        &mut self,
        time_detail_v2: Option<&kvrpcpb::TimeDetailV2>,
        time_detail: Option<&kvrpcpb::TimeDetail>,
    ) {
        if let Some(detail) = time_detail_v2 {
            self.wait_time += Duration::from_nanos(detail.wait_wall_time_ns);
            self.process_time += Duration::from_nanos(detail.process_wall_time_ns);
            self.suspend_time += Duration::from_nanos(detail.process_suspend_wall_time_ns);
            self.kv_read_wall_time += Duration::from_nanos(detail.kv_read_wall_time_ns);
            self.kv_grpc_process_time += Duration::from_nanos(detail.kv_grpc_process_time_ns);
            self.kv_grpc_wait_time += Duration::from_nanos(detail.kv_grpc_wait_time_ns);
            self.total_rpc_wall_time += Duration::from_nanos(detail.total_rpc_wall_time_ns);
        } else if let Some(detail) = time_detail {
            self.wait_time += Duration::from_millis(detail.wait_wall_time_ms);
            self.process_time += Duration::from_millis(detail.process_wall_time_ms);
            self.kv_read_wall_time += Duration::from_millis(detail.kv_read_wall_time_ms);
            self.total_rpc_wall_time += Duration::from_nanos(detail.total_rpc_wall_time_ns);
        }
    }

    fn merge(&mut self, other: &Self) {
        self.process_time += other.process_time;
        self.suspend_time += other.suspend_time;
        self.wait_time += other.wait_time;
        self.kv_read_wall_time += other.kv_read_wall_time;
        self.kv_grpc_process_time += other.kv_grpc_process_time;
        self.kv_grpc_wait_time += other.kv_grpc_wait_time;
        self.total_rpc_wall_time += other.total_rpc_wall_time;
    }
}

/// Aggregated scheduling and execution details reported by TiKV read-pool
/// tasks: client-go's `util.PoolTaskDetails`, which the snapshot shares.
pub type SnapshotPoolTaskDetails = crate::util::PoolTaskDetails;

/// Runtime statistics collected for a snapshot's physical TiKV read RPCs.
///
/// Attach this to a [`crate::Snapshot`] with
/// [`crate::Snapshot::set_runtime_stats`]. The collector is shared so callers
/// can inspect it while a snapshot is active; [`Self::clone`] creates an
/// independent point-in-time copy, matching client-go's runtime-stats clone
/// contract.
#[derive(Default)]
pub struct SnapshotRuntimeStats {
    inner: Mutex<SnapshotRuntimeStatsInner>,
    region_request_stats: Arc<crate::RegionRequestRuntimeStats>,
}

impl Clone for SnapshotRuntimeStats {
    fn clone(&self) -> Self {
        Self {
            inner: Mutex::new(
                self.inner
                    .lock()
                    .expect("snapshot stats lock poisoned")
                    .clone(),
            ),
            region_request_stats: Arc::new((*self.region_request_stats).clone()),
        }
    }
}

impl SnapshotRuntimeStats {
    /// Create an empty snapshot runtime-stat collector.
    pub fn new() -> Self {
        Self::default()
    }

    /// Return the number of completed physical RPCs for `command`.
    pub fn rpc_count(&self, command: SnapshotRpcCommand) -> u64 {
        self.inner
            .lock()
            .expect("snapshot stats lock poisoned")
            .rpc
            .get(command)
            .map_or(0, |stat| stat.count)
    }

    /// Return the cumulative transport duration for completed physical RPCs
    /// for `command`.
    pub fn rpc_duration(&self, command: SnapshotRpcCommand) -> Duration {
        self.inner
            .lock()
            .expect("snapshot stats lock poisoned")
            .rpc
            .get(command)
            .map_or(Duration::ZERO, |stat| stat.duration)
    }

    /// Return a point-in-time copy of the accumulated TiKV scan detail.
    pub fn scan_detail(&self) -> SnapshotScanDetail {
        self.inner
            .lock()
            .expect("snapshot stats lock poisoned")
            .scan_detail
            .clone()
    }

    /// Return a point-in-time copy of point-read response statistics.
    pub fn point_response_stats(&self) -> PointResponseStats {
        let inner = self.inner.lock().expect("snapshot stats lock poisoned");
        PointResponseStats {
            scan_detail: PointReadScanDetail {
                total_keys: inner.scan_detail.total_keys as i64,
                total_keys_size: inner.scan_detail.total_keys_size as i64,
                processed_keys: inner.scan_detail.processed_keys as i64,
                processed_keys_size: inner.scan_detail.processed_keys_size as i64,
            },
            payload_bytes: inner.point_response.payload_bytes,
            seen_response: inner.point_response.seen_response,
            missing_scan_detail: inner.point_response.missing_scan_detail,
            invalid: false,
        }
    }

    /// Return a point-in-time copy of the accumulated TiKV execution times.
    pub fn time_detail(&self) -> SnapshotTimeDetail {
        self.inner
            .lock()
            .expect("snapshot stats lock poisoned")
            .time_detail
            .clone()
    }

    /// Return a point-in-time copy of TiKV read-pool task details, if any.
    pub fn read_pool_task_details(&self) -> Option<SnapshotPoolTaskDetails> {
        let detail = self
            .inner
            .lock()
            .expect("snapshot stats lock poisoned")
            .read_pool_task_details
            .clone();
        (!detail.is_empty()).then_some(detail)
    }

    /// Return time spent resolving locks encountered by this snapshot's reads.
    pub fn resolve_lock_duration(&self) -> Duration {
        self.inner
            .lock()
            .expect("snapshot stats lock poisoned")
            .resolve_lock_duration
    }

    /// Return the number of completed snapshot backoff sleeps for a
    /// client-go retry class such as `regionMiss` or `txnLockFast`.
    pub fn backoff_count(&self, retry_type: &str) -> u64 {
        self.inner
            .lock()
            .expect("snapshot stats lock poisoned")
            .backoff
            .get(retry_type)
            .map_or(0, |stat| stat.count)
    }

    /// Return the scheduled sleep accumulated for a client-go retry class.
    pub fn backoff_duration(&self, retry_type: &str) -> Duration {
        self.inner
            .lock()
            .expect("snapshot stats lock poisoned")
            .backoff
            .get(retry_type)
            .map_or(Duration::ZERO, |stat| stat.duration)
    }

    /// Return bounded region- and transport-error counts collected by the
    /// physical region sender.
    pub fn request_error_stats(&self) -> crate::RequestErrorStats {
        self.region_request_stats.error_stats()
    }

    /// Return the first failed replica attempts and their peer-level overflow
    /// counts for this snapshot.
    pub fn replica_access_stats(&self) -> crate::ReplicaAccessStats {
        self.region_request_stats.replica_access_stats()
    }

    /// Merge another collector into this one, matching client-go's
    /// `SnapshotRuntimeStats.Merge` ownership model.
    pub fn merge(&self, other: &Self) {
        let other_region_request_stats = (*other.region_request_stats).clone();
        let other = other
            .inner
            .lock()
            .expect("snapshot stats lock poisoned")
            .clone();
        let mut inner = self.inner.lock().expect("snapshot stats lock poisoned");
        for (command, stat) in other.rpc.iter() {
            let merged = inner.rpc.entry(command);
            merged.count += stat.count;
            merged.duration += stat.duration;
        }
        inner.scan_detail.merge(&other.scan_detail);
        inner.point_response.merge(other.point_response);
        inner.time_detail.merge(&other.time_detail);
        inner
            .read_pool_task_details
            .merge(&other.read_pool_task_details);
        inner.resolve_lock_duration += other.resolve_lock_duration;
        for (retry_type, stat) in other.backoff {
            let merged = inner.backoff.entry(retry_type).or_default();
            merged.count += stat.count;
            merged.duration += stat.duration;
        }
        drop(inner);
        self.region_request_stats.merge(&other_region_request_stats);
    }

    pub(crate) fn region_request_runtime_stats(&self) -> Arc<crate::RegionRequestRuntimeStats> {
        Arc::clone(&self.region_request_stats)
    }

    pub(crate) fn interceptor(self: &Arc<Self>) -> Arc<dyn RpcInterceptor> {
        Arc::new(SnapshotRuntimeStatsInterceptor {
            stats: Arc::clone(self),
        })
    }

    fn record_rpc(&self, command: SnapshotRpcCommand, duration: Duration) {
        let mut inner = self.inner.lock().expect("snapshot stats lock poisoned");
        let stat = inner.rpc.entry(command);
        stat.count += 1;
        stat.duration += duration;
    }

    #[cfg(test)]
    fn record_exec_detail(&self, detail: &kvrpcpb::ExecDetailsV2) {
        let mut inner = self.inner.lock().expect("snapshot stats lock poisoned");
        Self::merge_exec_detail(&mut inner, detail);
    }

    fn record_point_response(&self, detail: Option<&kvrpcpb::ExecDetailsV2>, payload_bytes: u64) {
        let mut inner = self.inner.lock().expect("snapshot stats lock poisoned");
        let scan_detail = detail.and_then(|detail| detail.scan_detail_v2.as_ref());
        inner
            .point_response
            .record_response(scan_detail, payload_bytes);
        if let Some(detail) = detail {
            Self::merge_exec_detail(&mut inner, detail);
        }
    }

    fn merge_exec_detail(inner: &mut SnapshotRuntimeStatsInner, detail: &kvrpcpb::ExecDetailsV2) {
        if let Some(scan_detail) = &detail.scan_detail_v2 {
            inner.scan_detail.merge_from_pb(scan_detail);
        }
        inner
            .time_detail
            .merge_from_pb(detail.time_detail_v2.as_ref(), detail.time_detail.as_ref());
        if let Some(detail) = detail.read_pool_task_details.as_ref() {
            inner.read_pool_task_details.merge_from_pb(Some(detail));
        }
    }

    pub(crate) fn record_resolve_lock(&self, duration: Duration) {
        self.inner
            .lock()
            .expect("snapshot stats lock poisoned")
            .resolve_lock_duration += duration;
    }

    pub(crate) fn record_backoff(&self, retry_type: &'static str, duration: Duration) {
        self.record_backoff_totals(retry_type, 1, duration);
    }

    pub(crate) fn record_backoff_totals(
        &self,
        retry_type: &'static str,
        count: u64,
        duration: Duration,
    ) {
        let mut inner = self.inner.lock().expect("snapshot stats lock poisoned");
        let stat = inner.backoff.entry(retry_type).or_default();
        stat.count += count;
        stat.duration += duration;
    }
}

/// The read-SLI interceptor: stateless, so one handle serves every chain.
pub(crate) fn snapshot_read_sli_interceptor() -> Arc<dyn RpcInterceptor> {
    static INTERCEPTOR: std::sync::LazyLock<Arc<dyn RpcInterceptor>> =
        std::sync::LazyLock::new(|| Arc::new(SnapshotReadSliInterceptor));
    Arc::clone(&INTERCEPTOR)
}

struct SnapshotReadSliInterceptor;

impl RpcInterceptor for SnapshotReadSliInterceptor {
    fn name(&self) -> &str {
        "snapshot-read-sli"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn wrap<'a>(
        &'a self,
        _: &'a str,
        _: &'a dyn Request,
        next: RpcNext<'a>,
    ) -> BoxFuture<'a, RpcDispatchResult> {
        Box::pin(async move {
            let result = next().await;
            if let Ok(response) = &result {
                observe_snapshot_read_sli(response.as_ref());
            }
            result
        })
    }
}

impl fmt::Display for SnapshotRuntimeStats {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = self.inner.lock().expect("snapshot stats lock poisoned");
        let request_errors = self.region_request_stats.error_stats();
        let mut output = String::new();
        for (index, (command, stat)) in inner.rpc.iter().enumerate() {
            let separator = if index == 0 { "" } else { "," };
            output.push_str(&format!(
                "{separator}{command}:{{num_rpc:{}, total_time:{}}}",
                stat.count,
                format_duration(stat.duration)
            ));
        }
        if request_errors.distinct_error_count() > 0 {
            output.push_str(", rpc_errors:");
            output.push_str(&request_errors.to_string());
        }
        for (retry_type, stat) in &inner.backoff {
            if !output.is_empty() {
                output.push(',');
            }
            output.push_str(&format!(
                "{retry_type}_backoff:{{num:{}, total_time:{}}}",
                stat.count,
                format_duration(stat.duration)
            ));
        }
        if let Some(detail) = format_time_detail(&inner.time_detail) {
            output.push_str(", ");
            output.push_str(&detail);
        }
        if !inner.resolve_lock_duration.is_zero() {
            output.push_str(", ");
            output.push_str("resolve_lock_time:");
            output.push_str(&format_duration(inner.resolve_lock_duration));
        }
        if let Some(detail) = format_scan_detail(&inner.scan_detail) {
            output.push_str(", ");
            output.push_str(&detail);
        }
        if !inner.read_pool_task_details.is_empty() {
            if !output.is_empty() {
                output.push_str(", ");
            }
            output.push_str("read_pool:");
            output.push_str(&inner.read_pool_task_details.to_string());
        }
        formatter.write_str(&output)?;
        Ok(())
    }
}

fn format_time_detail(detail: &SnapshotTimeDetail) -> Option<String> {
    let mut fields = Vec::new();
    for (name, duration) in [
        ("total_process_time", detail.process_time),
        ("total_suspend_time", detail.suspend_time),
        ("total_wait_time", detail.wait_time),
        ("total_kv_read_wall_time", detail.kv_read_wall_time),
        ("tikv_grpc_process_time", detail.kv_grpc_process_time),
        ("tikv_grpc_wait_time", detail.kv_grpc_wait_time),
        ("tikv_wall_time", detail.total_rpc_wall_time),
    ] {
        if !duration.is_zero() {
            fields.push(format!("{name}: {}", format_duration(duration)));
        }
    }
    (!fields.is_empty()).then(|| format!("time_detail: {{{}}}", fields.join(", ")))
}

fn format_scan_detail(detail: &SnapshotScanDetail) -> Option<String> {
    if detail.total_keys == 0
        && detail.processed_keys == 0
        && detail.processed_keys_size == 0
        && detail.rocksdb_delete_skipped_count == 0
        && detail.rocksdb_key_skipped_count == 0
        && detail.rocksdb_block_cache_hit_count == 0
        && detail.rocksdb_block_read_count == 0
        && detail.rocksdb_block_read_byte == 0
        && detail.rocksdb_block_read_duration.is_zero()
        && detail.get_snapshot_duration.is_zero()
        && detail.ia_cache_hit_count == 0
        && detail.ia_remote_read_segment_count == 0
        && detail.ia_remote_read_segment_bytes == 0
        && detail.ia_remote_read_segment_duration.is_zero()
    {
        return None;
    }
    let mut fields = Vec::new();
    if detail.processed_keys > 0 {
        fields.push(format!("total_process_keys: {}", detail.processed_keys));
    }
    if detail.processed_keys_size > 0 {
        fields.push(format!(
            "total_process_keys_size: {}",
            detail.processed_keys_size
        ));
    }
    if detail.total_keys > 0 {
        fields.push(format!("total_keys: {}", detail.total_keys));
    }
    if !detail.get_snapshot_duration.is_zero() {
        fields.push(format!(
            "get_snapshot_time: {}",
            format_duration(detail.get_snapshot_duration)
        ));
    }
    if detail.ia_cache_hit_count > 0
        || detail.ia_remote_read_segment_count > 0
        || detail.ia_remote_read_segment_bytes > 0
        || !detail.ia_remote_read_segment_duration.is_zero()
    {
        let mut ia = Vec::new();
        if detail.ia_cache_hit_count > 0 {
            ia.push(format!("cache_hit_count: {}", detail.ia_cache_hit_count));
        }
        if detail.ia_remote_read_segment_count > 0 {
            ia.push(format!(
                "remote_read_segment_count: {}",
                detail.ia_remote_read_segment_count
            ));
        }
        if detail.ia_remote_read_segment_bytes > 0 {
            ia.push(format!(
                "remote_read_segment_bytes: {}",
                format_bytes(detail.ia_remote_read_segment_bytes)
            ));
        }
        if !detail.ia_remote_read_segment_duration.is_zero() {
            ia.push(format!(
                "remote_read_segment_wait_time: {}",
                format_duration(detail.ia_remote_read_segment_duration)
            ));
        }
        fields.push(format!("ia: {{{}}}", ia.join(", ")));
    }
    let mut rocksdb = Vec::new();
    if detail.rocksdb_delete_skipped_count > 0 {
        rocksdb.push(format!(
            "delete_skipped_count: {}",
            detail.rocksdb_delete_skipped_count
        ));
    }
    if detail.rocksdb_key_skipped_count > 0 {
        rocksdb.push(format!(
            "key_skipped_count: {}",
            detail.rocksdb_key_skipped_count
        ));
    }
    let mut block = Vec::new();
    if detail.rocksdb_block_cache_hit_count > 0 {
        block.push(format!(
            "cache_hit_count: {}",
            detail.rocksdb_block_cache_hit_count
        ));
    }
    if detail.rocksdb_block_read_count > 0 {
        block.push(format!("read_count: {}", detail.rocksdb_block_read_count));
    }
    if detail.rocksdb_block_read_byte > 0 {
        block.push(format!(
            "read_byte: {}",
            format_bytes(detail.rocksdb_block_read_byte)
        ));
    }
    if !detail.rocksdb_block_read_duration.is_zero() {
        block.push(format!(
            "read_time: {}",
            format_duration(detail.rocksdb_block_read_duration)
        ));
    }
    rocksdb.push(format!("block: {{{}}}", block.join(", ")));
    fields.push(format!("rocksdb: {{{}}}", rocksdb.join(", ")));
    Some(format!("scan_detail: {{{}}}", fields.join(", ")))
}

fn format_bytes(bytes: u64) -> String {
    const KIB: u64 = 1 << 10;
    const MIB: u64 = 1 << 20;
    const GIB: u64 = 1 << 30;
    if bytes <= KIB {
        return format!("{bytes} Bytes");
    }
    let (unit, suffix) = if bytes > GIB {
        (GIB, "GB")
    } else if bytes > MIB {
        (MIB, "MB")
    } else {
        (KIB, "KB")
    };
    let precision = if bytes.is_multiple_of(unit) {
        0
    } else if bytes < unit * 10 {
        2
    } else {
        1
    };
    if precision == 0 {
        return format!("{} {suffix}", bytes / unit);
    }
    let scale = 10_u64.pow(precision);
    let scaled = (bytes % unit * scale + unit / 2) / unit;
    let whole = bytes / unit + scaled / scale;
    let fraction = scaled % scale;
    if precision == 1 {
        format!("{whole}.{fraction} {suffix}")
    } else {
        format!("{whole}.{fraction:02} {suffix}")
    }
}

struct SnapshotRuntimeStatsInterceptor {
    stats: Arc<SnapshotRuntimeStats>,
}

impl RpcInterceptor for SnapshotRuntimeStatsInterceptor {
    fn name(&self) -> &str {
        "snapshot-runtime-stats"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn wrap<'a>(
        &'a self,
        _: &'a str,
        request: &'a dyn Request,
        next: RpcNext<'a>,
    ) -> BoxFuture<'a, RpcDispatchResult> {
        let command = snapshot_rpc_command(request);
        let stats = Arc::clone(&self.stats);
        Box::pin(async move {
            let started = command.map(|_| crate::util::monotonic::Instant::now());
            let result = next().await;
            if let (Some(command), Some(started)) = (command, started) {
                stats.record_rpc(command, started.elapsed());
            }
            if let Ok(response) = &result {
                if let Some((detail, payload_bytes)) =
                    snapshot_point_response(request, response.as_ref())
                {
                    stats.record_point_response(detail, payload_bytes);
                }
            }
            result
        })
    }
}

fn observe_snapshot_read_sli(response: &dyn Any) {
    let (read_keys, detail) =
        if let Some(response) = response.downcast_ref::<kvrpcpb::GetResponse>() {
            (
                response.value.len() as u64,
                response.exec_details_v2.as_deref(),
            )
        } else if let Some(response) = response.downcast_ref::<kvrpcpb::BatchGetResponse>() {
            (
                response.pairs.len() as u64,
                response.exec_details_v2.as_deref(),
            )
        } else if let Some(response) = response.downcast_ref::<kvrpcpb::BufferBatchGetResponse>() {
            (
                response.pairs.len() as u64,
                response.exec_details_v2.as_deref(),
            )
        } else {
            return;
        };
    let Some(detail) = detail else {
        return;
    };
    let read_time = if let Some(time) = detail.time_detail_v2.as_ref() {
        time.kv_read_wall_time_ns as f64 / 1_000_000_000.0
    } else {
        detail
            .time_detail
            .as_ref()
            .map_or(0.0, |time| time.kv_read_wall_time_ms as f64 / 1_000.0)
    };
    let read_size = detail
        .scan_detail_v2
        .as_ref()
        .map_or(0.0, |scan| scan.processed_versions_size as f64);
    crate::stats::observe_snapshot_read_sli(read_keys, read_time, read_size);
}

fn snapshot_point_response<'a>(
    request: &dyn Request,
    response: &'a dyn Any,
) -> Option<(Option<&'a kvrpcpb::ExecDetailsV2>, u64)> {
    if let Some(response) = response.downcast_ref::<kvrpcpb::GetResponse>() {
        if response.region_error.is_some() {
            return None;
        }
        let payload_bytes = if response.error.is_none() {
            response.value.len() as u64
        } else {
            0
        };
        Some((response.exec_details_v2.as_deref(), payload_bytes))
    } else if let Some(response) = response.downcast_ref::<kvrpcpb::BatchGetResponse>() {
        if response.region_error.is_some() {
            return None;
        }
        let payload_bytes = if response.error.is_none() {
            response.pairs.iter().try_fold(0_u64, |payload, pair| {
                if pair.error.is_some() {
                    return Some(payload);
                }
                let key_len = logical_point_key_len(request, &pair.key)?;
                Some(payload.wrapping_add(key_len as u64 + pair.value.len() as u64))
            })?
        } else {
            0
        };
        Some((response.exec_details_v2.as_deref(), payload_bytes))
    } else if let Some(response) = response.downcast_ref::<kvrpcpb::BufferBatchGetResponse>() {
        if response.region_error.is_some() {
            return None;
        }
        let payload_bytes = if response.error.is_none() {
            response.pairs.iter().try_fold(0_u64, |payload, pair| {
                if pair.error.is_some() {
                    return Some(payload);
                }
                let key_len = logical_point_key_len(request, &pair.key)?;
                Some(payload.wrapping_add(key_len as u64 + pair.value.len() as u64))
            })?
        } else {
            0
        };
        Some((response.exec_details_v2.as_deref(), payload_bytes))
    } else {
        None
    }
}

fn logical_point_key_len(request: &dyn Request, key: &[u8]) -> Option<usize> {
    if key.is_empty() {
        return Some(0);
    }
    let Some(context) = request.tikv_context() else {
        return Some(key.len());
    };
    if context.api_version != kvrpcpb::ApiVersion::V2 as i32 {
        return Some(key.len());
    }
    let keyspace_id = match context.keyspace.as_ref()? {
        kvrpcpb::context::Keyspace::KeyspaceId(keyspace_id) => *keyspace_id,
        kvrpcpb::context::Keyspace::KeyspaceIdentity(_) => return None,
    };
    let mode = match key.first()? {
        b'r' => KeyMode::Raw,
        b'x' => KeyMode::Txn,
        _ => return None,
    };
    ApiV2Codec::new(mode, keyspace_id)
        .ok()?
        .decode_key(key)
        .ok()
        .map(|key| key.len())
}

fn snapshot_rpc_command(request: &dyn Request) -> Option<SnapshotRpcCommand> {
    let request = request.as_any();
    if request.is::<kvrpcpb::GetRequest>() {
        Some(SnapshotRpcCommand::Get)
    } else if request.is::<kvrpcpb::BatchGetRequest>() {
        Some(SnapshotRpcCommand::BatchGet)
    } else if request.is::<kvrpcpb::BufferBatchGetRequest>() {
        Some(SnapshotRpcCommand::BufferBatchGet)
    } else if request.is::<kvrpcpb::ScanRequest>() {
        Some(SnapshotRpcCommand::Scan)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn point_response_stats_track_response_and_scan_detail_coverage() {
        let mut stats = PointResponseStats::default();
        assert!(stats.is_valid());
        assert!(!stats.scan_detail_complete());
        assert!(!stats.payload_complete());

        stats.record_response(Some(&kvrpcpb::ScanDetailV2::default()), 0);
        assert!(stats.scan_detail_complete());
        assert!(stats.payload_complete());
        assert_eq!(stats.scan_detail, PointReadScanDetail::default());

        stats.record_response(
            Some(&kvrpcpb::ScanDetailV2 {
                total_versions: 5,
                processed_versions: 3,
                processed_versions_size: 30,
                ..Default::default()
            }),
            7,
        );
        assert_eq!(
            stats.scan_detail,
            PointReadScanDetail {
                total_keys: 5,
                total_keys_size: 0,
                processed_keys: 3,
                processed_keys_size: 30,
            }
        );
        assert_eq!(stats.payload_bytes, 7);

        stats.record_response(None, 2);
        assert!(stats.is_valid());
        assert!(!stats.scan_detail_complete());
        assert!(stats.payload_complete());
        assert_eq!(stats.payload_bytes, 9);
        stats.record_response(Some(&kvrpcpb::ScanDetailV2::default()), 0);
        assert!(!stats.scan_detail_complete());
    }

    #[test]
    fn point_response_stats_merge_and_invalidate_like_client_go() {
        let mut complete = PointResponseStats::default();
        complete.record_response(
            Some(&kvrpcpb::ScanDetailV2 {
                total_versions: 2,
                ..Default::default()
            }),
            3,
        );
        let mut missing = PointResponseStats::default();
        missing.record_response(None, 5);
        let mut invalid = PointResponseStats::default();
        invalid.invalidate();

        for left in [PointResponseStats::default(), complete, missing, invalid] {
            for right in [PointResponseStats::default(), complete, missing, invalid] {
                let mut merged = left;
                merged.merge(right);
                let valid = left.is_valid() && right.is_valid();
                let seen = left.payload_complete() || right.payload_complete();
                let scan_complete = (left.scan_detail_complete() || !left.payload_complete())
                    && (right.scan_detail_complete() || !right.payload_complete());
                assert_eq!(merged.is_valid(), valid);
                assert_eq!(merged.payload_complete(), valid && seen);
                assert_eq!(
                    merged.scan_detail_complete(),
                    valid && seen && scan_complete
                );
                if valid {
                    assert_eq!(
                        merged.payload_bytes,
                        left.payload_bytes + right.payload_bytes
                    );
                    assert_eq!(
                        merged.scan_detail.total_keys,
                        left.scan_detail.total_keys + right.scan_detail.total_keys
                    );
                } else {
                    assert_eq!(merged.payload_bytes, left.payload_bytes);
                    assert_eq!(merged.scan_detail, left.scan_detail);
                }
            }
        }

        let mut stats = complete;
        stats.invalidate();
        let invalid_before = stats;
        stats.record_response(
            Some(&kvrpcpb::ScanDetailV2 {
                total_versions: 1,
                ..Default::default()
            }),
            1,
        );
        assert_eq!(stats, invalid_before);
    }

    #[test]
    fn point_response_payload_uses_only_successful_logical_values() {
        let get_request = kvrpcpb::GetRequest::default();
        let get = kvrpcpb::GetResponse {
            value: b"value".to_vec(),
            ..Default::default()
        };
        assert_eq!(snapshot_point_response(&get_request, &get).unwrap().1, 5);

        let get_error = kvrpcpb::GetResponse {
            value: b"ignored".to_vec(),
            error: Some(Box::new(kvrpcpb::KeyError {
                abort: "x".to_owned(),
                ..Default::default()
            })),
            ..Default::default()
        };
        assert_eq!(
            snapshot_point_response(&get_request, &get_error).unwrap().1,
            0
        );
        let get_region_error = kvrpcpb::GetResponse {
            region_error: Some(Box::new(crate::proto::errorpb::Error::default())),
            ..Default::default()
        };
        assert!(snapshot_point_response(&get_request, &get_region_error).is_none());

        let batch_request = kvrpcpb::BatchGetRequest::default();
        let batch = kvrpcpb::BatchGetResponse {
            pairs: vec![
                kvrpcpb::KvPair {
                    key: b"a".to_vec(),
                    value: b"123".to_vec(),
                    ..Default::default()
                },
                kvrpcpb::KvPair {
                    key: b"b".to_vec(),
                    value: b"ignored".to_vec(),
                    error: Some(Box::new(kvrpcpb::KeyError {
                        abort: "pair".to_owned(),
                        ..Default::default()
                    })),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        assert_eq!(
            snapshot_point_response(&batch_request, &batch).unwrap().1,
            4
        );

        let buffer_request = kvrpcpb::BufferBatchGetRequest::default();
        let buffer_batch = kvrpcpb::BufferBatchGetResponse {
            pairs: vec![kvrpcpb::KvPair {
                key: b"key".to_vec(),
                value: b"v".to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(
            snapshot_point_response(&buffer_request, &buffer_batch)
                .unwrap()
                .1,
            4
        );

        let codec = ApiV2Codec::new(KeyMode::Txn, 7).unwrap();
        let v2_request = kvrpcpb::BatchGetRequest {
            context: Some(kvrpcpb::Context {
                api_version: kvrpcpb::ApiVersion::V2 as i32,
                keyspace: Some(kvrpcpb::context::Keyspace::KeyspaceId(7)),
                ..Default::default()
            }),
            ..Default::default()
        };
        let v2_batch = kvrpcpb::BatchGetResponse {
            pairs: vec![kvrpcpb::KvPair {
                key: codec.encode_key(b"key"),
                value: b"v".to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(
            snapshot_point_response(&v2_request, &v2_batch).unwrap().1,
            4
        );
    }

    fn assert_clone_and_merge_preserve_independent_rpc_totals() {
        let stats = SnapshotRuntimeStats::new();
        stats.record_rpc(SnapshotRpcCommand::Get, Duration::from_millis(3));
        stats.record_exec_detail(&kvrpcpb::ExecDetailsV2 {
            time_detail: Some(kvrpcpb::TimeDetail {
                process_wall_time_ms: 4,
                ..Default::default()
            }),
            scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                processed_versions: 5,
                ..Default::default()
            }),
            ..Default::default()
        });
        stats.record_resolve_lock(Duration::from_millis(6));
        stats.record_backoff("regionMiss", Duration::from_millis(7));
        stats.region_request_stats.record_error("region_not_found");
        let cloned = stats.clone();
        stats.record_rpc(SnapshotRpcCommand::Get, Duration::from_millis(2));

        assert_eq!(cloned.rpc_count(SnapshotRpcCommand::Get), 1);
        assert_eq!(
            cloned.rpc_duration(SnapshotRpcCommand::Get),
            Duration::from_millis(3)
        );
        assert_eq!(cloned.time_detail().process_time, Duration::from_millis(4));
        assert_eq!(cloned.scan_detail().processed_keys, 5);
        assert_eq!(cloned.resolve_lock_duration(), Duration::from_millis(6));
        assert_eq!(cloned.backoff_count("regionMiss"), 1);
        assert_eq!(
            cloned.request_error_stats().error_count("region_not_found"),
            1
        );
        assert_eq!(
            cloned.backoff_duration("regionMiss"),
            Duration::from_millis(7)
        );

        cloned.merge(&stats);
        assert_eq!(cloned.rpc_count(SnapshotRpcCommand::Get), 3);
        assert_eq!(
            cloned.rpc_duration(SnapshotRpcCommand::Get),
            Duration::from_millis(8)
        );
        assert_eq!(cloned.time_detail().process_time, Duration::from_millis(8));
        assert_eq!(cloned.scan_detail().processed_keys, 10);
        assert_eq!(cloned.resolve_lock_duration(), Duration::from_millis(12));
        assert_eq!(cloned.backoff_count("regionMiss"), 2);
        assert_eq!(
            cloned.request_error_stats().error_count("region_not_found"),
            2
        );
        assert_eq!(
            cloned.backoff_duration("regionMiss"),
            Duration::from_millis(14)
        );
    }

    fn assert_display_matches_client_go_runtime_stat_format() {
        let stats = SnapshotRuntimeStats::new();
        stats.record_rpc(SnapshotRpcCommand::Get, Duration::from_nanos(9_412_345));
        stats.region_request_stats.record_error("region_not_found");
        stats.record_backoff("regionMiss", Duration::from_nanos(10_412_345));
        stats.record_resolve_lock(Duration::from_nanos(100_450));
        stats.record_exec_detail(&kvrpcpb::ExecDetailsV2 {
            time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                process_wall_time_ns: 5_999_000,
                ..Default::default()
            }),
            scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                total_versions: 9,
                processed_versions: 5,
                processed_versions_size: 12,
                get_snapshot_nanos: 1_234_000,
                rocksdb_delete_skipped_count: 1,
                rocksdb_block_cache_hit_count: 2,
                rocksdb_block_read_byte: 1_536,
                rocksdb_block_read_nanos: 12_345,
                ia_cache_hit_count: 3,
                ia_remote_read_segment_bytes: 1_536,
                ia_remote_read_segment_nanos: 11_001,
                read_index_propose_wait_nanos: 99,
                ..Default::default()
            }),
            ..Default::default()
        });

        assert_eq!(
            stats.to_string(),
            "Get:{num_rpc:1, total_time:9.41ms}, rpc_errors:{region_not_found:1},regionMiss_backoff:{num:1, total_time:10.4ms}, time_detail: {total_process_time: 6ms}, resolve_lock_time:100.5µs, scan_detail: {total_process_keys: 5, total_process_keys_size: 12, total_keys: 9, get_snapshot_time: 1.23ms, ia: {cache_hit_count: 3, remote_read_segment_bytes: 1.50 KB, remote_read_segment_wait_time: 11µs}, rocksdb: {delete_skipped_count: 1, block: {cache_hit_count: 2, read_byte: 1.50 KB, read_time: 12.3µs}}}"
        );
    }

    fn assert_read_pool_details_merge_clone_and_format_like_client_go() {
        let stats = SnapshotRuntimeStats::new();
        stats.record_exec_detail(&kvrpcpb::ExecDetailsV2 {
            read_pool_task_details: Some(kvrpcpb::PoolTaskDetails {
                poll_count: 2,
                dispatch_count: 1,
                ..Default::default()
            }),
            ..Default::default()
        });

        assert_eq!(
            stats.to_string(),
            "read_pool:{tasks:1, poll_count:{total:2, avg:2, max:2, min:2}, dispatch_count:{total:1, max:1, min:1}, fair_queue:{enabled:false, waited_task_slices:{total:0, max:0, min:0}}}"
        );
        let details = stats.read_pool_task_details().unwrap();
        assert_eq!(details.task_count, 1);
        assert_eq!(details.poll_count, 2);
        assert_eq!(details.dispatch_count, 1);

        let cloned = stats.clone();
        stats.record_exec_detail(&kvrpcpb::ExecDetailsV2 {
            read_pool_task_details: Some(kvrpcpb::PoolTaskDetails {
                poll_count: 4,
                dispatch_count: 3,
                ..Default::default()
            }),
            ..Default::default()
        });
        assert_eq!(cloned.read_pool_task_details().unwrap(), details);
        cloned.merge(&stats);
        let merged = cloned.read_pool_task_details().unwrap();
        assert_eq!(merged.task_count, 3);
        assert_eq!(merged.poll_count, 8);
        assert_eq!(merged.min_poll_count, 2);
        assert_eq!(merged.max_poll_count, 4);
    }

    fn assert_duration_formatting_matches_client_go_precision_rules() {
        for (duration, expected) in [
            (Duration::from_nanos(999), "999ns"),
            (Duration::from_nanos(1_000), "1µs"),
            (Duration::from_nanos(1_001), "1µs"),
            (Duration::from_nanos(9_412_345), "9.41ms"),
            (Duration::from_nanos(10_412_345), "10.4ms"),
            (Duration::from_nanos(5_999_000_000), "6s"),
        ] {
            assert_eq!(format_duration(duration), expected);
        }
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_txnkv_txnsnapshot_snapshot_test_TestSnapshotRuntimeStats() {
        assert_clone_and_merge_preserve_independent_rpc_totals();
        assert_display_matches_client_go_runtime_stat_format();
        assert_read_pool_details_merge_clone_and_format_like_client_go();
        assert_duration_formatting_matches_client_go_precision_rules();
    }
}
