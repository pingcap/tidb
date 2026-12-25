// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Source-compatible diagnostics for physical region requests.
//!
//! client-go's region sender records RPC duration in first-seen command
//! order, bounds distinct error labels, and retains a short replica access
//! trace before aggregating overflow by peer. These collectors use a mutex
//! because Rust can execute shards concurrently while sharing one request
//! owner.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicU32, Ordering};
use crate::util::sync::Mutex;
use std::time::Duration;

use crate::async_util::Cancellation;
use crate::locate::AccessMode;
use crate::proto::errorpb;
use crate::proto::metapb;
use crate::region::RegionVerId;
use crate::store::CommandType;
use crate::store::EndpointType;
use crate::util::format_duration;
use crate::Error;

const MAX_ERROR_TYPES: usize = 16;
const MAX_REPLICA_ACCESS_INFOS: usize = 5;
static SHUTTING_DOWN: AtomicU32 = AtomicU32::new(0);

/// Source-shaped diagnostics for one concrete region RPC route.
///
/// The executable route remains [`crate::store::RegionStore`]. This compact
/// view exists because retry owners need stable, source-compatible context in
/// their error strings without retaining a transport client.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RpcContext {
    pub(crate) region: RegionVerId,
    pub(crate) meta: Option<metapb::Region>,
    pub(crate) peer: Option<metapb::Peer>,
    pub(crate) access_index: usize,
    pub(crate) address: crate::store::StoreAddr,
    pub(crate) access_mode: AccessMode,
    pub(crate) endpoint_type: Option<EndpointType>,
    pub(crate) proxy_store_id: Option<u64>,
    pub(crate) proxy_address: Option<crate::store::StoreAddr>,
}

impl RpcContext {
    pub(crate) fn from_region_store(store: &crate::store::RegionStore) -> Self {
        let forwarded = !store.forwarded_host.is_empty();
        let proxy_store_id = if forwarded {
            store.physical_store_id
        } else {
            None
        };
        let endpoint_type = if forwarded {
            EndpointType::TiKv
        } else {
            store.physical_endpoint_type
        };
        Self {
            region: store.region_with_leader.ver_id(),
            meta: Some(store.region_with_leader.region.clone()),
            peer: store.target_peer.clone(),
            access_index: store.access_index,
            address: if forwarded {
                store.forwarded_host.as_str().into()
            } else {
                store.target.clone()
            },
            access_mode: if endpoint_type.is_tiflash_related() {
                AccessMode::TiFlashOnly
            } else {
                AccessMode::TiKvOnly
            },
            endpoint_type: Some(endpoint_type),
            proxy_store_id,
            proxy_address: proxy_store_id.map(|_| store.target.clone()),
        }
    }

    pub(crate) fn to_backoff_reason_string(&self) -> String {
        let peer_id = self.peer.as_ref().map_or(0, |peer| peer.id);
        let store_id = self.peer.as_ref().map_or(0, |peer| peer.store_id);
        let mut result = format!(
            "region: {}, peerID: {peer_id}, storeID: {store_id}, addr: {}, idx: {}, reqStoreType: {}, runStoreType: {}",
            self.region,
            self.address,
            self.access_index,
            self.access_mode,
            self.endpoint_type.map_or("", EndpointType::name),
        );
        self.append_proxy(&mut result);
        result
    }

    fn append_proxy(&self, result: &mut String) {
        if let Some(store_id) = self.proxy_store_id {
            result.push_str(&format!(
                ", proxy store id: {store_id}, proxy addr: {}",
                self.proxy_address.as_deref().unwrap_or_default()
            ));
        }
    }
}

impl fmt::Display for RpcContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut result = format!(
            "region ID: {}, meta: {}, peer: {}, addr: {}, idx: {}, reqStoreType: {}, runStoreType: {}",
            self.region.id,
            format_region_meta(self.meta.as_ref()),
            format_peer(self.peer.as_ref()),
            self.address,
            self.access_index,
            self.access_mode,
            self.endpoint_type.map_or("", EndpointType::name),
        );
        self.append_proxy(&mut result);
        formatter.write_str(&result)
    }
}

fn format_region_meta(region: Option<&metapb::Region>) -> String {
    region.map_or_else(|| "<nil>".to_owned(), crate::error::protobuf_text)
}

fn format_peer(peer: Option<&metapb::Peer>) -> String {
    peer.map_or_else(|| "<nil>".to_owned(), crate::error::protobuf_text)
}

pub(crate) fn rpc_context_backoff_string(context: Option<&RpcContext>) -> String {
    context.map_or_else(|| "<nil>".to_owned(), RpcContext::to_backoff_reason_string)
}

pub(crate) fn backoff_error_with_rpc_context(
    reason: impl fmt::Display,
    context: Option<&RpcContext>,
) -> String {
    format!("{reason}, ctx: {}", rpc_context_backoff_string(context))
}

pub(crate) fn backoff_error_with_rpc_context_and_advice(
    reason: impl fmt::Display,
    context: Option<&RpcContext>,
    advice: impl fmt::Display,
) -> String {
    format!(
        "{reason}, ctx: {}, {advice}",
        rpc_context_backoff_string(context)
    )
}

/// Returns the deepest transport cause, falling back to the wrapper itself.
/// `None` is Rust's native counterpart of client-go's nil error input.
pub(crate) fn request_error_message(error: Option<&Error>) -> String {
    let Some(error) = error else {
        return String::new();
    };
    let mut cause: &(dyn std::error::Error + 'static) = error;
    loop {
        // grpc-go's status error has no cause of its own.
        if let Some(status) = cause.downcast_ref::<tonic::Status>() {
            return crate::pd::grpc_error_text(status);
        }
        match cause.source() {
            Some(source) => cause = source,
            None => return cause.to_string(),
        }
    }
}

#[cfg(test)]
pub(crate) fn region_request_sender_string(
    rpc_error: Option<&Error>,
    replica_selector: Option<&str>,
) -> String {
    let rpc_error = rpc_error.map_or_else(|| "<nil>".to_owned(), ToString::to_string);
    let replica_selector = replica_selector.unwrap_or("<nil>");
    format!("{{rpcError:{rpc_error}, replicaSelector: {replica_selector}}}")
}

/// Stores whether the embedding TiDB process is shutting down.
///
/// A nonzero value makes a transport failure terminal before region/store
/// cache side effects, matching client-go's `StoreShuttingDown` contract.
pub fn store_shutting_down(value: u32) {
    SHUTTING_DOWN.store(value, Ordering::Release);
}

/// Loads the process-wide TiDB shutdown marker.
pub fn load_shutting_down() -> u32 {
    SHUTTING_DOWN.load(Ordering::Acquire)
}

/// Cancels every current and future request plan attached to this owner.
///
/// Rust futures do not need client-go's integer-keyed cancel-function map: a
/// shared cancellation root propagates to each attached plan, and dropping a
/// cancelled plan aborts its owned physical shard tasks.
#[derive(Clone, Default)]
pub struct RpcCanceller {
    cancellation: Cancellation,
}

impl RpcCanceller {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel_all(&self) {
        self.cancellation.cancel();
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }

    pub(crate) fn cancellation(&self) -> Cancellation {
        self.cancellation.child()
    }
}

/// Runtime totals for one TiKV command kind.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RpcRuntimeStats {
    pub command: CommandType,
    pub count: u32,
    pub consume: Duration,
}

/// Bounded region- and transport-error counts.
///
/// Once sixteen distinct labels exist, client-go sends every later event to
/// `other_error`, including repetitions of an already recorded label. The
/// seemingly unusual boundary is preserved exactly.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RequestErrorStats {
    errors: BTreeMap<String, usize>,
    other_error_count: usize,
}

impl RequestErrorStats {
    pub fn record(&mut self, error: impl Into<String>) {
        if self.errors.len() < MAX_ERROR_TYPES {
            *self.errors.entry(error.into()).or_default() += 1;
        } else {
            self.other_error_count += 1;
        }
    }

    pub fn error_count(&self, error: &str) -> usize {
        self.errors.get(error).copied().unwrap_or_default()
    }

    pub fn distinct_error_count(&self) -> usize {
        self.errors.len()
    }

    pub fn other_error_count(&self) -> usize {
        self.other_error_count
    }

    fn merge(&mut self, other: &Self) {
        for (error, count) in &other.errors {
            *self.errors.entry(error.clone()).or_default() += count;
        }
        self.other_error_count += other.other_error_count;
    }
}

impl fmt::Display for RequestErrorStats {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.errors.is_empty() {
            return Ok(());
        }
        formatter.write_str("{")?;
        for (index, (error, count)) in self.errors.iter().enumerate() {
            if index > 0 {
                formatter.write_str(", ")?;
            }
            write!(formatter, "{error}:{count}")?;
        }
        if self.other_error_count > 0 {
            write!(formatter, ", other_error:{}", self.other_error_count)?;
        }
        formatter.write_str("}")
    }
}

/// Read mode captured for a failed replica attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RequestReadType {
    Leader,
    ReplicaRead,
    StaleRead,
}

/// One of the first five failed replica attempts for a request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReplicaAccessInfo {
    pub peer_id: u64,
    pub store_id: u64,
    pub read_type: RequestReadType,
    pub error: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct ReplicaAccessStatsInner {
    access_infos: Vec<ReplicaAccessInfo>,
    overflow: BTreeMap<u64, RequestErrorStats>,
}

impl ReplicaAccessStatsInner {
    fn record(
        &mut self,
        stale_read: bool,
        replica_read: bool,
        peer_id: u64,
        store_id: u64,
        error: impl Into<String>,
    ) {
        let error = error.into();
        if self.access_infos.len() < MAX_REPLICA_ACCESS_INFOS {
            let read_type = if replica_read {
                RequestReadType::ReplicaRead
            } else if stale_read {
                RequestReadType::StaleRead
            } else {
                RequestReadType::Leader
            };
            self.access_infos.push(ReplicaAccessInfo {
                peer_id,
                store_id,
                read_type,
                error,
            });
        } else {
            self.overflow.entry(peer_id).or_default().record(error);
        }
    }

    fn merge(&mut self, other: Self) {
        for info in other.access_infos {
            self.record(
                info.read_type == RequestReadType::StaleRead,
                info.read_type == RequestReadType::ReplicaRead,
                info.peer_id,
                info.store_id,
                info.error,
            );
        }
        for (peer_id, errors) in other.overflow {
            self.overflow.entry(peer_id).or_default().merge(&errors);
        }
    }
}

/// Bounded trace of failed replica attempts.
#[derive(Default)]
pub struct ReplicaAccessStats {
    inner: Mutex<ReplicaAccessStatsInner>,
}

impl Clone for ReplicaAccessStats {
    fn clone(&self) -> Self {
        Self {
            inner: Mutex::new(
                self.inner
                    .lock()
                    .expect("replica access stats lock poisoned")
                    .clone(),
            ),
        }
    }
}

impl ReplicaAccessStats {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record(
        &self,
        stale_read: bool,
        replica_read: bool,
        peer_id: u64,
        store_id: u64,
        error: impl Into<String>,
    ) {
        self.inner
            .lock()
            .expect("replica access stats lock poisoned")
            .record(stale_read, replica_read, peer_id, store_id, error);
    }

    pub fn access_infos(&self) -> Vec<ReplicaAccessInfo> {
        self.inner
            .lock()
            .expect("replica access stats lock poisoned")
            .access_infos
            .clone()
    }

    pub fn overflow_error_stats(&self, peer_id: u64) -> Option<RequestErrorStats> {
        self.inner
            .lock()
            .expect("replica access stats lock poisoned")
            .overflow
            .get(&peer_id)
            .cloned()
    }
}

impl fmt::Display for ReplicaAccessStats {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = self
            .inner
            .lock()
            .expect("replica access stats lock poisoned");
        for (index, info) in inner.access_infos.iter().enumerate() {
            if index > 0 {
                formatter.write_str(", ")?;
            }
            match info.read_type {
                RequestReadType::Leader => formatter.write_str("{")?,
                RequestReadType::ReplicaRead => formatter.write_str("{replica_read, ")?,
                RequestReadType::StaleRead => formatter.write_str("{stale_read, ")?,
            }
            write!(
                formatter,
                "peer:{}, store:{}, err:{}}}",
                info.peer_id, info.store_id, info.error
            )?;
        }
        if !inner.overflow.is_empty() {
            formatter.write_str(", overflow_count:{")?;
            for (index, (peer_id, errors)) in inner.overflow.iter().enumerate() {
                if index > 0 {
                    formatter.write_str(", ")?;
                }
                write!(formatter, "{{peer:{peer_id}, error_stats:{errors}}}")?;
            }
            formatter.write_str("}")?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct RegionRequestRuntimeStatsInner {
    /// client-go `RPCStatsList`: "in most cases, only one kind of rpc
    /// request is sent at a time" -- held inline, no allocation for it.
    rpc_stats: smallvec::SmallVec<[RpcRuntimeStats; 1]>,
    errors: RequestErrorStats,
    replica_access: ReplicaAccessStatsInner,
}

/// Runtime statistics for every physical attempt owned by one region request.
#[derive(Default)]
pub struct RegionRequestRuntimeStats {
    inner: Mutex<RegionRequestRuntimeStatsInner>,
}

impl Clone for RegionRequestRuntimeStats {
    fn clone(&self) -> Self {
        Self {
            inner: Mutex::new(
                self.inner
                    .lock()
                    .expect("region request stats lock poisoned")
                    .clone(),
            ),
        }
    }
}

impl RegionRequestRuntimeStats {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_rpc(&self, command: CommandType, duration: Duration) {
        let mut inner = self
            .inner
            .lock()
            .expect("region request stats lock poisoned");
        if let Some(stats) = inner
            .rpc_stats
            .iter_mut()
            .find(|stats| stats.command == command)
        {
            stats.count += 1;
            stats.consume += duration;
        } else {
            inner.rpc_stats.push(RpcRuntimeStats {
                command,
                count: 1,
                consume: duration,
            });
        }
    }

    pub fn rpc_type_count(&self) -> usize {
        self.inner
            .lock()
            .expect("region request stats lock poisoned")
            .rpc_stats
            .len()
    }

    pub fn command_rpc_count(&self, command: CommandType) -> u32 {
        self.inner
            .lock()
            .expect("region request stats lock poisoned")
            .rpc_stats
            .iter()
            .find(|stats| stats.command == command)
            .map_or(0, |stats| stats.count)
    }

    pub fn command_rpc_duration(&self, command: CommandType) -> Duration {
        self.inner
            .lock()
            .expect("region request stats lock poisoned")
            .rpc_stats
            .iter()
            .find(|stats| stats.command == command)
            .map_or(Duration::ZERO, |stats| stats.consume)
    }

    pub fn rpc_stats(&self) -> Vec<RpcRuntimeStats> {
        self.inner
            .lock()
            .expect("region request stats lock poisoned")
            .rpc_stats
            .to_vec()
    }

    pub fn record_error(&self, error: impl Into<String>) {
        self.inner
            .lock()
            .expect("region request stats lock poisoned")
            .errors
            .record(error);
    }

    pub fn error_stats(&self) -> RequestErrorStats {
        self.inner
            .lock()
            .expect("region request stats lock poisoned")
            .errors
            .clone()
    }

    pub fn replica_access_stats(&self) -> ReplicaAccessStats {
        let inner = self
            .inner
            .lock()
            .expect("region request stats lock poisoned");
        ReplicaAccessStats {
            inner: Mutex::new(inner.replica_access.clone()),
        }
    }

    pub(crate) fn record_replica_access(
        &self,
        stale_read: bool,
        replica_read: bool,
        peer_id: u64,
        store_id: u64,
        error: impl Into<String>,
    ) {
        self.inner
            .lock()
            .expect("region request stats lock poisoned")
            .replica_access
            .record(stale_read, replica_read, peer_id, store_id, error);
    }

    pub fn merge(&self, other: &Self) {
        let other = other
            .inner
            .lock()
            .expect("region request stats lock poisoned")
            .clone();
        let mut inner = self
            .inner
            .lock()
            .expect("region request stats lock poisoned");
        for other_stats in other.rpc_stats {
            if let Some(stats) = inner
                .rpc_stats
                .iter_mut()
                .find(|stats| stats.command == other_stats.command)
            {
                stats.count += other_stats.count;
                stats.consume += other_stats.consume;
            } else {
                inner.rpc_stats.push(other_stats);
            }
        }
        inner.errors.merge(&other.errors);
        inner.replica_access.merge(other.replica_access);
    }
}

impl fmt::Display for RegionRequestRuntimeStats {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = self
            .inner
            .lock()
            .expect("region request stats lock poisoned");
        for (index, stats) in inner.rpc_stats.iter().enumerate() {
            if index > 0 {
                formatter.write_str(",")?;
            }
            write!(
                formatter,
                "{}:{{num_rpc:{}, total_time:{}}}",
                stats.command.name(),
                stats.count,
                format_duration(stats.consume)
            )?;
        }
        if !inner.errors.errors.is_empty() {
            write!(formatter, ", rpc_errors:{}", inner.errors)?;
        }
        Ok(())
    }
}

/// Classify a TiKV region error in the exact field order used by client-go.
pub(crate) fn region_error_label(error: &errorpb::Error) -> &'static str {
    if error.not_leader.is_some() {
        "not_leader"
    } else if error.region_not_found.is_some() {
        "region_not_found"
    } else if error.key_not_in_region.is_some() {
        "key_not_in_region"
    } else if error.epoch_not_match.is_some() {
        "epoch_not_match"
    } else if let Some(busy) = &error.server_is_busy {
        if busy.reason.contains("deadline is exceeded") {
            "deadline_exceeded"
        } else {
            "server_is_busy"
        }
    } else if error.stale_command.is_some() {
        "stale_command"
    } else if error.store_not_match.is_some() {
        "store_not_match"
    } else if error.raft_entry_too_large.is_some() {
        "raft_entry_too_large"
    } else if error.max_timestamp_not_synced.is_some() {
        "max_timestamp_not_synced"
    } else if error.read_index_not_ready.is_some() {
        "read_index_not_ready"
    } else if error.proposal_in_merging_mode.is_some() {
        "proposal_in_merging_mode"
    } else if error.data_is_not_ready.is_some() {
        "data_is_not_ready"
    } else if error.region_not_initialized.is_some() {
        "region_not_initialized"
    } else if error.disk_full.is_some() {
        "disk_full"
    } else if error.recovery_in_progress.is_some() {
        "recovery_in_progress"
    } else if error.flashback_in_progress.is_some() {
        "flashback_in_progress"
    } else if error.flashback_not_prepared.is_some() {
        "flashback_not_prepared"
    } else if error.is_witness.is_some() {
        "peer_is_witness"
    } else if error.message.contains("Deadline is exceeded") {
        "deadline_exceeded"
    } else if error.mismatch_peer_id.is_some() {
        "mismatch_peer_id"
    } else if error.bucket_version_not_match.is_some() {
        "bucket_version_not_match"
    } else if error.message.contains("invalid max_ts update") {
        "invalid_max_ts_update"
    } else if error.undetermined_result.is_some() {
        "undetermined_result"
    } else {
        "unknown"
    }
}

pub(crate) fn region_error_access_message(error: &errorpb::Error, label: &str) -> String {
    match error.not_leader.as_ref() {
        Some(not_leader) => match not_leader.leader.as_ref() {
            Some(leader) => format!("{label}_with_leader_{}", leader.id),
            None => format!("{label}_with_no_leader"),
        },
        None => label.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[test]
    fn source_shutdown_marker_defaults_to_running() {
        store_shutting_down(0);
        assert_eq!(load_shutting_down(), 0);
    }
    use crate::proto::errorpb;
    use crate::proto::metapb;
    use crate::region::RegionWithLeader;
    use crate::store::RegionStore;

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request_TestRegionRequestSenderString() {
        assert_eq!(
            region_request_sender_string(None, None),
            "{rpcError:<nil>, replicaSelector: <nil>}"
        );
        let error = Error::StringError("send failed".to_owned());
        assert_eq!(
            region_request_sender_string(Some(&error), Some("selector")),
            "{rpcError:send failed, replicaSelector: selector}"
        );
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request_TestRegionRequestStats() {
        let stats = RegionRequestRuntimeStats::new();
        stats.record_rpc(CommandType::Get, Duration::from_secs(1));
        stats.record_rpc(CommandType::Get, Duration::from_millis(1));
        stats.record_rpc(CommandType::Coprocessor, Duration::from_secs(2));
        stats.record_rpc(CommandType::Coprocessor, Duration::from_millis(200));
        stats.record_error("context canceled");
        stats.record_error("context canceled");
        stats.record_error("region_not_found");

        stats.merge(&RegionRequestRuntimeStats::new());
        let merged = RegionRequestRuntimeStats::new();
        merged.merge(&stats.clone());
        assert_eq!(stats.rpc_type_count(), 2);
        assert_eq!(stats.command_rpc_count(CommandType::Get), 2);
        assert_eq!(
            stats.command_rpc_duration(CommandType::Get),
            Duration::from_millis(1_001)
        );
        assert_eq!(stats.error_stats().error_count("context canceled"), 2);
        assert_eq!(
            merged.to_string(),
            "Get:{num_rpc:2, total_time:1s},Cop:{num_rpc:2, total_time:2.2s}, rpc_errors:{context canceled:2, region_not_found:1}"
        );

        for index in 0..50 {
            stats.record_error(format!("err_{index}"));
        }
        let errors = stats.error_stats();
        assert_eq!(errors.distinct_error_count(), 16);
        assert_eq!(errors.other_error_count(), 36);
        assert!(stats.to_string().contains("other_error:36"));

        let access = RegionRequestRuntimeStats::new();
        access.record_replica_access(true, false, 1, 2, "data_not_ready");
        access.record_replica_access(false, false, 3, 4, "not_leader");
        access.record_replica_access(false, true, 5, 6, "server_is_Busy");
        assert_eq!(
            access.replica_access_stats().to_string(),
            "{stale_read, peer:1, store:2, err:data_not_ready}, {peer:3, store:4, err:not_leader}, {replica_read, peer:5, store:6, err:server_is_Busy}"
        );
        for index in 0..20 {
            access.record_replica_access(false, false, 5 + index % 2, 6, "server_is_Busy");
        }
        let access = access.replica_access_stats();
        assert_eq!(
            access
                .overflow_error_stats(5)
                .unwrap()
                .error_count("server_is_Busy"),
            9
        );
        assert_eq!(
            access
                .overflow_error_stats(6)
                .unwrap()
                .error_count("server_is_Busy"),
            9
        );
        assert_eq!(
            access.to_string(),
            "{stale_read, peer:1, store:2, err:data_not_ready}, {peer:3, store:4, err:not_leader}, {replica_read, peer:5, store:6, err:server_is_Busy}, {peer:5, store:6, err:server_is_Busy}, {peer:6, store:6, err:server_is_Busy}, overflow_count:{{peer:5, error_stats:{server_is_Busy:9}}, {peer:6, error_stats:{server_is_Busy:9}}}"
        );
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request_TestGetErrMsg() {
        assert_eq!(request_error_message(None), "");
        let fallback = Error::StringError("no cause err".to_owned());
        assert_eq!(request_error_message(Some(&fallback)), "no cause err");

        let wrapped = Error::Connection {
            source: Box::new(Error::StringError("root cause".to_owned())),
            address: "tikv-1".into(),
            version: 7,
        };
        assert_eq!(request_error_message(Some(&wrapped)), "root cause");
        let status = Error::from(tonic::Status::unavailable("store went away"));
        assert_eq!(
            request_error_message(Some(&status)),
            "rpc error: code = Unavailable desc = store went away"
        );
    }

    fn source_rpc_context() -> RpcContext {
        RpcContext {
            region: RegionVerId {
                id: 100,
                conf_ver: 2,
                ver: 3,
            },
            meta: Some(metapb::Region {
                id: 100,
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 2,
                    version: 3,
                }),
                ..Default::default()
            }),
            peer: Some(metapb::Peer {
                id: 101,
                store_id: 1,
                ..Default::default()
            }),
            access_index: 4,
            address: "tikv-1".into(),
            access_mode: AccessMode::TiKvOnly,
            endpoint_type: Some(EndpointType::TiKv),
            proxy_store_id: None,
            proxy_address: None,
        }
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request_TestRPCContextString() {
        assert_eq!(rpc_context_backoff_string(None), "<nil>");

        let context = source_rpc_context();
        assert_eq!(
            context.to_string(),
            "region ID: 100, meta: id:100 region_epoch:<conf_ver:2 version:3 > , peer: id:101 store_id:1 , addr: tikv-1, idx: 4, reqStoreType: TiKvOnly, runStoreType: tikv"
        );
        assert_eq!(
            context.to_backoff_reason_string(),
            "region: { region id: 100, ver: 3, confVer: 2 }, peerID: 101, storeID: 1, addr: tikv-1, idx: 4, reqStoreType: TiKvOnly, runStoreType: tikv"
        );

        let route = RegionStore::new(
            RegionWithLeader::from(crate::region::RegionWithLeaderData {
                region: context.meta.clone().unwrap(),
                leader: context.peer.clone(),
                ..Default::default()
            }),
            Arc::new(crate::mock::MockKvClient::default()),
        )
        .with_target("tikv-1")
        .with_physical_store(1, EndpointType::TiKv)
        .with_target_peer(context.peer.clone().unwrap())
        .with_access_index(4);
        assert_eq!(RpcContext::from_region_store(&route), context);

        let with_proxy = RpcContext {
            region: RegionVerId {
                id: 200,
                conf_ver: 5,
                ver: 8,
            },
            meta: None,
            peer: None,
            access_index: 0,
            address: "tikv-1".into(),
            access_mode: AccessMode::TiKvOnly,
            endpoint_type: Some(EndpointType::TiKv),
            proxy_store_id: Some(2),
            proxy_address: Some("tikv-2".into()),
        };
        let suffix = ", proxy store id: 2, proxy addr: tikv-2";
        assert!(with_proxy.to_string().ends_with(suffix));
        assert!(with_proxy.to_backoff_reason_string().ends_with(suffix));

        let routed_proxy = RpcContext::from_region_store(
            &route
                .with_target("tikv-2")
                .with_physical_store(2, EndpointType::TiKv)
                .with_forwarded_host("tikv-1"),
        );
        assert_eq!(routed_proxy.address, "tikv-1");
        assert_eq!(routed_proxy.proxy_store_id, Some(2));
        assert_eq!(routed_proxy.proxy_address.as_deref(), Some("tikv-2"));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request_TestBackoffErrWithRPCContext() {
        let mut context = source_rpc_context();
        context.region = RegionVerId {
            id: 200,
            conf_ver: 5,
            ver: 8,
        };
        let context_string = context.to_backoff_reason_string();
        assert_eq!(
            backoff_error_with_rpc_context("reason1", Some(&context)),
            format!("reason1, ctx: {context_string}")
        );
        assert_eq!(
            backoff_error_with_rpc_context_and_advice("reason1", Some(&context), "advice1"),
            format!("reason1, ctx: {context_string}, advice1")
        );
    }

    #[test]
    fn source_region_error_labels_follow_protobuf_order_and_logging_suffixes() {
        let cases = [
            (
                errorpb::Error {
                    not_leader: Some(errorpb::NotLeader::default()),
                    ..Default::default()
                },
                "not_leader",
            ),
            (
                errorpb::Error {
                    region_not_found: Some(errorpb::RegionNotFound::default()),
                    ..Default::default()
                },
                "region_not_found",
            ),
            (
                errorpb::Error {
                    key_not_in_region: Some(errorpb::KeyNotInRegion::default()),
                    ..Default::default()
                },
                "key_not_in_region",
            ),
            (
                errorpb::Error {
                    epoch_not_match: Some(errorpb::EpochNotMatch::default()),
                    ..Default::default()
                },
                "epoch_not_match",
            ),
            (
                errorpb::Error {
                    server_is_busy: Some(errorpb::ServerIsBusy::default()),
                    ..Default::default()
                },
                "server_is_busy",
            ),
            (
                errorpb::Error {
                    stale_command: Some(errorpb::StaleCommand::default()),
                    ..Default::default()
                },
                "stale_command",
            ),
            (
                errorpb::Error {
                    store_not_match: Some(errorpb::StoreNotMatch::default()),
                    ..Default::default()
                },
                "store_not_match",
            ),
            (
                errorpb::Error {
                    raft_entry_too_large: Some(errorpb::RaftEntryTooLarge::default()),
                    ..Default::default()
                },
                "raft_entry_too_large",
            ),
            (
                errorpb::Error {
                    max_timestamp_not_synced: Some(errorpb::MaxTimestampNotSynced::default()),
                    ..Default::default()
                },
                "max_timestamp_not_synced",
            ),
            (
                errorpb::Error {
                    read_index_not_ready: Some(errorpb::ReadIndexNotReady::default()),
                    ..Default::default()
                },
                "read_index_not_ready",
            ),
            (
                errorpb::Error {
                    proposal_in_merging_mode: Some(errorpb::ProposalInMergingMode::default()),
                    ..Default::default()
                },
                "proposal_in_merging_mode",
            ),
            (
                errorpb::Error {
                    data_is_not_ready: Some(errorpb::DataIsNotReady::default()),
                    ..Default::default()
                },
                "data_is_not_ready",
            ),
            (
                errorpb::Error {
                    region_not_initialized: Some(errorpb::RegionNotInitialized::default()),
                    ..Default::default()
                },
                "region_not_initialized",
            ),
            (
                errorpb::Error {
                    disk_full: Some(errorpb::DiskFull::default()),
                    ..Default::default()
                },
                "disk_full",
            ),
            (
                errorpb::Error {
                    recovery_in_progress: Some(errorpb::RecoveryInProgress::default()),
                    ..Default::default()
                },
                "recovery_in_progress",
            ),
            (
                errorpb::Error {
                    flashback_in_progress: Some(errorpb::FlashbackInProgress::default()),
                    ..Default::default()
                },
                "flashback_in_progress",
            ),
            (
                errorpb::Error {
                    flashback_not_prepared: Some(errorpb::FlashbackNotPrepared::default()),
                    ..Default::default()
                },
                "flashback_not_prepared",
            ),
            (
                errorpb::Error {
                    is_witness: Some(errorpb::IsWitness::default()),
                    ..Default::default()
                },
                "peer_is_witness",
            ),
            (
                errorpb::Error {
                    mismatch_peer_id: Some(errorpb::MismatchPeerId::default()),
                    ..Default::default()
                },
                "mismatch_peer_id",
            ),
            (
                errorpb::Error {
                    bucket_version_not_match: Some(errorpb::BucketVersionNotMatch::default()),
                    ..Default::default()
                },
                "bucket_version_not_match",
            ),
            (
                errorpb::Error {
                    undetermined_result: Some(errorpb::UndeterminedResult::default()),
                    ..Default::default()
                },
                "undetermined_result",
            ),
            (errorpb::Error::default(), "unknown"),
        ];
        for (error, expected) in cases {
            assert_eq!(region_error_label(&error), expected);
        }

        let busy_deadline = errorpb::Error {
            server_is_busy: Some(errorpb::ServerIsBusy {
                reason: "request deadline is exceeded".to_owned(),
                ..Default::default()
            }),
            mismatch_peer_id: Some(errorpb::MismatchPeerId::default()),
            ..Default::default()
        };
        assert_eq!(region_error_label(&busy_deadline), "deadline_exceeded");
        assert_eq!(
            region_error_label(&errorpb::Error {
                message: "Deadline is exceeded".to_owned(),
                ..Default::default()
            }),
            "deadline_exceeded"
        );
        assert_eq!(
            region_error_label(&errorpb::Error {
                message: "invalid max_ts update".to_owned(),
                ..Default::default()
            }),
            "invalid_max_ts_update"
        );

        let with_leader = errorpb::Error {
            not_leader: Some(errorpb::NotLeader {
                leader: Some(metapb::Peer {
                    id: 42,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(
            region_error_access_message(&with_leader, "not_leader"),
            "not_leader_with_leader_42"
        );
        assert_eq!(
            region_error_access_message(
                &errorpb::Error {
                    not_leader: Some(errorpb::NotLeader::default()),
                    ..Default::default()
                },
                "not_leader"
            ),
            "not_leader_with_no_leader"
        );
    }
}

/// client-go `RegionRequestSender.SendReq`: sends `request` to the region its
/// context names, charging the caller's `backoffer` (client-go's `bo`),
/// within `timeout` per RPC (also TiKV's maximum execution
/// duration when the request sets none, as client-go does), choosing the replica, retrying send failures and the
/// region errors the sender handles itself (a new leader, a busy server, a
/// stale command), and applying the rest to the region cache before
/// returning them as [`Error::RegionError`] -- an epoch mismatch, a missing
/// region, a key outside it -- so the caller rebuilds its work, as client-go's
/// callers do with the response's region error.
#[cfg(test)]
pub async fn send_req<PdC, Req>(
    pd_client: std::sync::Arc<PdC>,
    keyspace: crate::request::Keyspace,
    request: Req,
    backoffer: std::sync::Arc<tokio::sync::Mutex<crate::retry::RetryBackoffer>>,
    timeout: Duration,
) -> crate::Result<Req::Response>
where
    PdC: crate::pd::PdClient,
    Req: crate::request::KvRequest + crate::request::Shardable<Shard = ()>,
    Req::Response: crate::store::HasRegionError,
{
    let sent = send_req_ctx(pd_client, keyspace, request, backoffer, timeout, SendReqOptions::default()).await;
    without_region_error(sent.result?)
}

/// client-go `tikvrpc.Request.RequestAttemptLimiter`: admits each physical
/// RPC attempt of a request, retries included, to the store it goes to.
pub trait RequestAttemptLimiter: Send + Sync {
    /// Takes capacity for one attempt to `store_id`. The sender stops
    /// waiting when the request's context ends.
    fn acquire(&self, store_id: u64) -> AttemptAdmission<'_>;
}

/// What [`RequestAttemptLimiter::acquire`] answers: at once, or after a wait.
pub enum AttemptAdmission<'a> {
    /// The capacity taken, `None` where the store has no limit; an error
    /// ends the request.
    Now(crate::Result<Option<AttemptToken>>),
    /// None is free yet.
    Wait(futures::future::BoxFuture<'a, crate::Result<Option<AttemptToken>>>),
}

/// The capacity one attempt holds (client-go's `release` function): given
/// back when dropped.
pub struct AttemptToken(std::sync::Arc<dyn AttemptCapacity>);

impl AttemptToken {
    /// The token of one unit just taken from `capacity`.
    #[must_use]
    pub fn new(capacity: std::sync::Arc<dyn AttemptCapacity>) -> Self {
        Self(capacity)
    }
}

impl Drop for AttemptToken {
    fn drop(&mut self) {
        self.0.release();
    }
}

/// Where an [`AttemptToken`] came from.
pub trait AttemptCapacity: Send + Sync {
    /// Gives one unit back.
    fn release(&self);
}

/// client-go `sendReqState.acquireRequestAttemptToken`.
pub(crate) async fn acquire_request_attempt_token(
    limiter: std::sync::Arc<dyn RequestAttemptLimiter>,
    store_id: u64,
    ctx: &crate::context::Context,
) -> crate::Result<Option<AttemptToken>> {
    if let Some(error) = ctx.err() {
        return Err(error);
    }
    match limiter.acquire(store_id) {
        AttemptAdmission::Now(admitted) => admitted,
        AttemptAdmission::Wait(admitted) => tokio::select! {
            biased;
            _ = ctx.done() => Err(ctx.err().unwrap_or(Error::ContextCanceled)),
            admitted = admitted => admitted,
        },
    }
}

/// What [`send_req_ctx`]'s caller sets on client-go's `tikvrpc.Request` and
/// `RegionRequestSender` beside `SendReqCtx`'s arguments.
#[derive(Default)]
pub struct SendReqOptions {
    /// `RegionRequestSender.Stats`: records every physical RPC, retries
    /// included.
    pub stats: Option<std::sync::Arc<RegionRequestRuntimeStats>>,
    /// `Request.PredictedReadBytes`: the read-size hint that resource control
    /// pre-charges.
    pub predicted_read_bytes: u64,
    /// `Request.RequestAttemptLimiter`: admits every physical RPC.
    pub limiter: Option<std::sync::Arc<dyn RequestAttemptLimiter>>,
    /// `Request.ReplicaReadType`, `StaleRead` and `BusyThresholdMs` with the
    /// store selector options.
    pub replica_read: crate::kv::ReplicaReadConfig,
    /// The request's source is `Request.InputRequestSource`: a read's, sent
    /// with the replica that serves it put before it.
    pub input_request_source: bool,
    /// `Request.ReadType` with `IsRetryRequest`: this request goes on with a
    /// read whose first request answered this [`SentRequest::read_type`].
    pub first_read_type: &'static str,
    /// `RegionRequestSender.readTSValidator`: checks a read's timestamp before
    /// each send.
    pub read_timestamp_validator: Option<std::sync::Arc<dyn crate::oracle::ReadTimestampValidator>>,
    /// `SendReqCtx`'s `et`: the kind of store the request goes to.
    pub endpoint_type: crate::store::EndpointType,
    /// `Request.TxnScope`, whose timestamps the validator compares with.
    pub txn_scope: std::borrow::Cow<'static, str>,
}

/// What client-go's `SendReqCtx` answers and leaves on its request.
#[derive(Debug)]
pub struct SentRequest<T> {
    /// TiKV's answer whole, a region error the sender left to its caller
    /// included. A region error the sender itself answers with, having no
    /// store to send to, is [`Error::RegionError`].
    pub result: crate::Result<T>,
    /// The address of the store that answered (`rpcCtx.Addr`), which callers
    /// report in per-store runtime statistics and TopSQL's KV-exec counter.
    /// `None` when no request reached a store (a failpoint answered).
    pub store_addr: Option<crate::store::StoreAddr>,
    /// `Request.ReadType`: the replica the first attempt read, for
    /// [`SendReqOptions::first_read_type`] of the requests that go on with
    /// this read.
    pub read_type: &'static str,
}

/// client-go `RegionRequestSender.SendReqCtx`: [`send_req`] with the caller's
/// `options`, and what the send leaves behind.
pub async fn send_req_ctx<PdC, Req>(
    pd_client: std::sync::Arc<PdC>,
    keyspace: crate::request::Keyspace,
    request: Req,
    backoffer: std::sync::Arc<tokio::sync::Mutex<crate::retry::RetryBackoffer>>,
    timeout: Duration,
    options: SendReqOptions,
) -> SentRequest<Req::Response>
where
    PdC: crate::pd::PdClient,
    Req: crate::request::KvRequest + crate::request::Shardable<Shard = ()>,
    Req::Response: crate::store::HasRegionError,
{
    #[cfg(any(test, feature = "failpoints"))]
    if let Some(result) = failpoint_send_req_result(crate::store::Request::label(&request)) {
        return SentRequest { result, store_addr: None, read_type: "" };
    }
    let caller = SendReqCaller::of(&*backoffer.lock().await);
    let plan = send_req_plan(pd_client, keyspace, request, backoffer, caller, timeout, options);
    // This sender owns the plan and backoffer for the lifetime of the call.
    sent_request(Box::pin(plan.execute_once_with_target()).await)
}

/// [`send_req_ctx`] on the caller's goroutine (Part F of the
/// go-shaped hot path plan): client-go's `SendReqCtx` loop, its sends
/// synchronous ([`crate::request::plan::RetryableMultiRegion::execute_once_with_target_blocking`]).
pub fn send_req_ctx_blocking<PdC, Req>(
    pd_client: std::sync::Arc<PdC>,
    keyspace: crate::request::Keyspace,
    request: Req,
    backoffer: std::sync::Arc<tokio::sync::Mutex<crate::retry::RetryBackoffer>>,
    timeout: Duration,
    options: SendReqOptions,
) -> SentRequest<Req::Response>
where
    PdC: crate::pd::PdClient,
    Req: crate::request::KvRequest + crate::request::Shardable<Shard = ()>,
    Req::Response: crate::store::HasRegionError,
{
    #[cfg(any(test, feature = "failpoints"))]
    if let Some(result) = failpoint_send_req_result(crate::store::Request::label(&request)) {
        return SentRequest { result, store_addr: None, read_type: "" };
    }
    let caller = SendReqCaller::of(&crate::go::block_on(backoffer.lock()));
    let plan = send_req_plan(pd_client, keyspace, request, backoffer, caller, timeout, options);
    sent_request(plan.execute_once_with_target_blocking())
}

fn sent_request<T>((responses, end): (crate::Result<Vec<crate::Result<T>>>, crate::request::plan::SendEnd)) -> SentRequest<T> {
    SentRequest {
        result: responses.and_then(only_response),
        store_addr: end.target,
        read_type: end.read_type,
    }
}

/// What a request takes from its caller's `bo.GetCtx()`.
struct SendReqCaller {
    cancellation: crate::async_util::Cancellation,
    interceptor: Option<crate::interceptor::RpcInterceptorChain>,
}

impl SendReqCaller {
    fn of(backoffer: &crate::retry::RetryBackoffer) -> Self {
        Self {
            cancellation: backoffer.cancellation().clone(),
            interceptor: backoffer.rpc_interceptor().cloned(),
        }
    }
}

/// The sender's plan for one region request.
#[allow(clippy::type_complexity)]
fn send_req_plan<PdC, Req>(
    pd_client: std::sync::Arc<PdC>,
    keyspace: crate::request::Keyspace,
    mut request: Req,
    backoffer: std::sync::Arc<tokio::sync::Mutex<crate::retry::RetryBackoffer>>,
    caller: SendReqCaller,
    timeout: Duration,
    options: SendReqOptions,
) -> crate::request::plan::RetryableMultiRegion<
    crate::request::plan::Dispatch<Req>,
    PdC,
    crate::request::plan::SenderBackoffer,
>
where
    PdC: crate::pd::PdClient,
    Req: crate::request::KvRequest + crate::request::Shardable<Shard = ()>,
    Req::Response: crate::store::HasRegionError,
{
    if crate::store::Request::max_execution_duration_ms(&request) == 0 {
        crate::store::Request::set_max_execution_duration_ms(
            &mut request,
            u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
        );
    }
    let read_timestamp = options
        .read_timestamp_validator
        .and_then(|validator| Some((validator, read_timestamp_of(&request)?)));
    let stale_read = options.replica_read.stale_read;
    let mut builder = crate::request::PlanBuilder::new(pd_client, keyspace, request)
        .request_timeout(timeout)
        .region_request_runtime_stats(options.stats)
        .predicted_read_bytes(options.predicted_read_bytes)
        .request_attempt_limiter(options.limiter)
        .endpoint_type(options.endpoint_type)
        .replica_read(options.replica_read)
        .first_read_type(options.first_read_type);
    if options.input_request_source {
        builder = builder.source_is_input();
    }
    if let Some((validator, read_timestamp)) = read_timestamp {
        builder = builder.validate_read_timestamp(Some(validator), read_timestamp, stale_read, options.txn_scope);
    }
    // client-go runs the ctx's interceptors around every RPC the sender
    // issues (`interceptor.GetRPCInterceptorFromCtx`).
    if let Some(interceptors) = caller.interceptor {
        builder = builder.rpc_interceptor(interceptors);
    }
    builder
        .retry_region_request(crate::request::plan::SenderBackoffer::new(backoffer, caller.cancellation))
        .plan()
}

/// client-go `RegionRequestSender.validateReadTS`'s `readTS`: `GetStartTS` of
/// the requests that read at a timestamp, `None` for the others.
fn read_timestamp_of<Req: crate::store::Request>(request: &Req) -> Option<u64> {
    let request = request.as_any();
    macro_rules! read_timestamp {
        ($($request:ty => $field:ident),+ $(,)?) => {
            $(if let Some(request) = request.downcast_ref::<$request>() {
                return Some(request.$field);
            })+
        };
    }
    read_timestamp!(
        crate::proto::coprocessor::Request => start_ts,
        crate::proto::kvrpcpb::GetRequest => version,
        crate::proto::kvrpcpb::BatchGetRequest => version,
        crate::proto::kvrpcpb::BufferBatchGetRequest => version,
        crate::proto::kvrpcpb::ScanRequest => version,
        crate::proto::kvrpcpb::ScanLockRequest => max_version,
    );
    None
}

/// `response`, or its region error as [`Error::RegionError`]: the answer of
/// the senders whose callers only locate their keys again after one.
pub(crate) fn without_region_error<T: crate::store::HasRegionError>(mut response: T) -> crate::Result<T> {
    match response.region_error() {
        Some(error) => Err(Error::RegionError(Box::new(error))),
        None => Ok(response),
    }
}

/// A region request goes to one region, so it has one answer.
pub(crate) fn only_response<T>(mut responses: Vec<crate::Result<T>>) -> crate::Result<T> {
    match (responses.pop(), responses.is_empty()) {
        (Some(response), true) => response,
        _ => Err(Error::StringError("a region request answered other than once".to_owned())),
    }
}

/// client-go `failpointSendReqResult`, failpoint `tikvStoreSendReqResult`,
/// for a TiKV request: an answer in place of the send, before the sender
/// retries anything. A region error comes back as the sender returns one.
#[cfg(any(test, feature = "failpoints"))]
fn failpoint_send_req_result<T>(label: &str) -> Option<crate::Result<T>> {
    let value = fail::eval("tikvStoreSendReqResult", |value| value).flatten()?;
    let region_error = |error: errorpb::Error| Some(Err(Error::RegionError(Box::new(error))));
    let not_leader = || errorpb::Error {
        not_leader: Some(errorpb::NotLeader::default()),
        ..Default::default()
    };
    let server_is_busy = || errorpb::Error {
        server_is_busy: Some(errorpb::ServerIsBusy::default()),
        ..Default::default()
    };
    match value.as_str() {
        "timeout" => Some(Err(Error::StringError("timeout".to_owned()))),
        "GCNotLeader" if label == "kv_gc" => region_error(not_leader()),
        "PessimisticLockNotLeader" if label == "kv_pessimistic_lock" => region_error(not_leader()),
        "GCServerIsBusy" if label == "kv_gc" => region_error(server_is_busy()),
        "busy" => region_error(server_is_busy()),
        _ => None,
    }
}

#[cfg(test)]
mod send_req_tests {
    use std::any::Any;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use std::sync::Arc;
    use std::time::Duration;

    use super::send_req;
    use crate::mock::{MockKvClient, MockPdClient};
    use crate::proto::{coprocessor, errorpb, kvrpcpb, metapb};
    use crate::request::Keyspace;
    use crate::Error;

    fn request_to_region1(version: u64) -> coprocessor::Request {
        coprocessor::Request {
            context: Some(kvrpcpb::Context {
                region_id: 1,
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 0,
                    version,
                }),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn client(
        answer: impl Fn(usize) -> coprocessor::Response + Send + Sync + 'static,
    ) -> (Arc<MockPdClient>, Arc<AtomicUsize>) {
        let sent = Arc::new(AtomicUsize::new(0));
        let counter = sent.clone();
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |request: &dyn Any| {
                assert!(request.downcast_ref::<coprocessor::Request>().is_some());
                let attempt = counter.fetch_add(1, AtomicOrdering::SeqCst);
                Ok(Box::new(answer(attempt)) as Box<dyn Any>)
            },
        )));
        (pd, sent)
    }

    fn region_error(error: errorpb::Error) -> coprocessor::Response {
        coprocessor::Response {
            region_error: Some(Box::new(error)),
            ..Default::default()
        }
    }

    /// client-go's `SendReqCtx` hands a coprocessor's `other_error` back with
    /// its response: rebuilding the task is the caller's.
    #[tokio::test]
    async fn a_coprocessor_other_error_stays_in_its_response() {
        let (pd, attempts) = client(|_| coprocessor::Response {
            other_error: "Request range exceeds bound".to_owned(),
            ..Default::default()
        });
        let backoffer = Arc::new(tokio::sync::Mutex::new(crate::retry::RetryBackoffer::new(
            crate::async_util::Cancellation::background(),
            1_000,
        )));
        let sent = super::send_req_ctx(
            pd,
            Keyspace::Disable,
            request_to_region1(0),
            backoffer,
            Duration::from_secs(1),
            Default::default(),
        )
        .await;
        let response = sent.result.unwrap();
        assert_eq!(response.other_error, "Request range exceeds bound");
        assert_eq!(attempts.load(AtomicOrdering::SeqCst), 1);
    }

    fn scope_of(ms: u64) -> Arc<tokio::sync::Mutex<crate::retry::RetryBackoffer>> {
        Arc::new(tokio::sync::Mutex::new(crate::retry::RetryBackoffer::new(
            crate::async_util::Cancellation::background(),
            ms,
        )))
    }

    /// client-go's `SendReqCtx` answers a region error it leaves to its caller
    /// inside the response: a store batch's children come with it.
    #[tokio::test]
    async fn a_region_error_comes_with_the_rest_of_its_response() {
        for error in [
            errorpb::Error { epoch_not_match: Some(Default::default()), ..Default::default() },
            errorpb::Error { bucket_version_not_match: Some(Default::default()), ..Default::default() },
        ] {
            let answer = coprocessor::Response {
                region_error: Some(Box::new(error.clone())),
                batch_responses: vec![coprocessor::StoreBatchTaskResponse { task_id: 7, ..Default::default() }],
                ..Default::default()
            };
            let (pd, _) = client(move |_| answer.clone());
            let sent = super::send_req_ctx(
                pd.clone(),
                Keyspace::Disable,
                request_to_region1(0),
                scope_of(1_000),
                Duration::from_secs(1),
                Default::default(),
            )
            .await;
            let response = sent.result.unwrap();
            assert_eq!(response.region_error.as_deref(), Some(&error));
            assert_eq!(response.batch_responses[0].task_id, 7);
            assert!(sent.store_addr.is_some());

            // `send_req`'s callers have no use for the rest.
            let answer = super::send_req(
                pd,
                Keyspace::Disable,
                request_to_region1(0),
                scope_of(1_000),
                Duration::from_secs(1),
            )
            .await;
            assert!(matches!(answer, Err(Error::RegionError(e)) if *e == error));
        }
    }

    /// client-go `validateReadTS`: a coprocessor request's start ts is checked
    /// before each send, a failed check sends nothing.
    #[tokio::test]
    async fn a_coprocessor_read_has_its_timestamp_checked() {
        struct Recording(std::sync::Mutex<Vec<(u64, bool, String)>>, bool);
        #[async_trait::async_trait]
        impl crate::oracle::ReadTimestampValidator for Recording {
            async fn validate_read_timestamp(
                &self,
                read_timestamp: u64,
                stale_read: bool,
                option: &crate::oracle::OracleOption,
            ) -> crate::oracle::OracleResult<()> {
                self.0.lock().unwrap().push((read_timestamp, stale_read, option.txn_scope.to_string()));
                if self.1 { Err(Box::new(std::io::Error::other("future ts"))) } else { Ok(()) }
            }
        }
        for refuses in [false, true] {
            let (pd, attempts) = client(|_| coprocessor::Response::default());
            let validator = Arc::new(Recording(Default::default(), refuses));
            let mut request = request_to_region1(0);
            request.start_ts = 42;
            let sent = super::send_req_ctx(
                pd,
                Keyspace::Disable,
                request,
                scope_of(1_000),
                Duration::from_secs(1),
                super::SendReqOptions {
                    read_timestamp_validator: Some(validator.clone()),
                    txn_scope: "global".into(),
                    ..Default::default()
                },
            )
            .await;
            assert_eq!(*validator.0.lock().unwrap(), [(42, false, "global".to_owned())]);
            assert_eq!(sent.result.is_err(), refuses);
            assert_eq!(attempts.load(AtomicOrdering::SeqCst), usize::from(!refuses));
        }
    }

    /// client-go `patchRequestSource` in `SendReqCtx`: the source names the
    /// replica that is read, and a request that goes on with a read the first.
    #[tokio::test]
    async fn the_request_source_names_the_replica_read() {
        for (first_read_type, sources) in [
            ("", ["leader_external_test", "retry_leader_leader_external_test"]),
            (
                "stale_follower",
                [
                    "retry_stale_follower_leader_external_test",
                    "retry_stale_follower_leader_external_test",
                ],
            ),
        ] {
            let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
            let record = seen.clone();
            let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
                let request = request.downcast_ref::<coprocessor::Request>().unwrap();
                let mut seen = record.lock().unwrap();
                seen.push(request.context.as_ref().unwrap().request_source.clone());
                Ok(Box::new(if seen.len() == 1 {
                    region_error(errorpb::Error { stale_command: Some(Default::default()), ..Default::default() })
                } else {
                    coprocessor::Response::default()
                }) as Box<dyn Any>)
            })));
            let mut request = request_to_region1(0);
            request.context.as_mut().unwrap().request_source = "external_test".to_owned();
            let sent = super::send_req_ctx(
                pd,
                Keyspace::Disable,
                request,
                scope_of(1_000),
                Duration::from_secs(1),
                super::SendReqOptions { input_request_source: true, first_read_type, ..Default::default() },
            )
            .await;
            sent.result.unwrap();
            assert_eq!(*seen.lock().unwrap(), sources);
            assert_eq!(sent.read_type, if first_read_type.is_empty() { "leader" } else { first_read_type });
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn coprocessor_sender_borrows_the_body_when_stamping_trace_context() {
        for trace_id in [None, Some(b"cop-trace".as_slice())] {
            let mut request = request_to_region1(0);
            request.context.as_mut().unwrap().request_origin = kvrpcpb::RequestOrigin::TiDb as i32;
            request.ranges = vec![coprocessor::KeyRange::default(); 64];
            let ranges_address = request.ranges.as_ptr().addr();
            let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
                move |request: &dyn Any| {
                    let request = request.downcast_ref::<coprocessor::Request>().unwrap();
                    assert_eq!(request.ranges.len(), 64);
                    assert_eq!(
                        request.context.as_ref().unwrap().trace_id,
                        trace_id.unwrap_or_default()
                    );
                    assert_eq!(request.ranges.as_ptr().addr(), ranges_address);
                    assert_eq!(
                        request.context.as_ref().unwrap().trace_control_flags,
                        crate::trace::TraceControlFlags::TIKV_CATEGORY_REQUEST.0,
                    );
                    Ok(Box::new(coprocessor::Response::default()))
                },
            )));
            let trace = crate::trace::TraceContext::new();
            let trace = match trace_id {
                Some(id) => trace.with_trace_id(id.to_vec()),
                None => trace,
            };
            crate::trace::with_trace_context(trace, async {
                let backoffer = Arc::new(tokio::sync::Mutex::new(crate::retry::RetryBackoffer::new(
                    crate::async_util::Cancellation::default(),
                    1000,
                )));
                send_req(pd, Keyspace::Disable, request, backoffer, Duration::from_secs(1))
                    .await
                    .unwrap();
            })
            .await;
        }
    }

    /// client-go's sender retries a busy server itself; the caller sees the
    /// answer.
    #[tokio::test]
    async fn a_coprocessor_send_reports_its_sender_spans() {
        let (pd, _) = client(|attempt| {
            if attempt == 0 {
                region_error(errorpb::Error {
                    server_is_busy: Some(errorpb::ServerIsBusy::default()),
                    ..Default::default()
                })
            } else {
                coprocessor::Response::default()
            }
        });
        let (handler, recorded) = crate::trace::client_span_testing::recorder();
        crate::trace::with_client_spans(handler, async {
            // The caller's Backoffer takes the scope it is made in as its
            // ctx, as client-go's `NewBackoffer(ctx)` does.
            let backoffer = Arc::new(tokio::sync::Mutex::new(crate::retry::RetryBackoffer::new(
                crate::async_util::Cancellation::default(),
                1_000,
            )));
            send_req(
                pd.clone(),
                Keyspace::Disable,
                request_to_region1(0),
                Arc::clone(&backoffer),
                std::time::Duration::from_secs(1),
            )
            .await
            .unwrap();
            // A second request on the same Backoffer nests under the ctx the
            // first one left on it: the finished `tikv.onRegionError`.
            send_req(
                pd,
                Keyspace::Disable,
                request_to_region1(0),
                backoffer,
                std::time::Duration::from_secs(1),
            )
            .await
            .unwrap();
        })
        .await;
        assert_eq!(
            crate::trace::client_span_testing::render_without_addresses(&recorded),
            [
                "regionRequest.SendReqCtx",
                "  - send Cop request to region 1",
                "  tikv.onRegionError",
                "    tikv.backoff.tikvServerBusy",
                "    - send Cop request to region 1",
                "    regionRequest.SendReqCtx",
                "      - send Cop request to region 1",
            ]
        );
    }

    #[tokio::test]
    async fn the_sender_retries_the_region_errors_it_owns() {
        let (pd, sent) = client(|attempt| {
            if attempt == 0 {
                region_error(errorpb::Error {
                    server_is_busy: Some(errorpb::ServerIsBusy::default()),
                    ..Default::default()
                })
            } else {
                coprocessor::Response {
                    data: b"rows".to_vec().into(),
                    ..Default::default()
                }
            }
        });
        let backoffer = Arc::new(tokio::sync::Mutex::new(crate::retry::RetryBackoffer::new(
            crate::async_util::Cancellation::default(),
            1_000,
        )));
        let response = send_req(
            pd,
            Keyspace::Disable,
            request_to_region1(0),
            Arc::clone(&backoffer),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(&response.data[..], b"rows");
        assert_eq!(sent.load(AtomicOrdering::SeqCst), 2);
        // client-go passes `bo` by pointer: the sender's sleep is the caller's.
        assert!(backoffer.lock().await.total_sleep_ms() > 0);
    }

    /// client-go sends with `s.client.SendRequest(bo.GetCtx(), ...)`; a
    /// transport that finds that ctx past its deadline (unistore's
    /// `<-ctx.Done()`) answers `ctx.Err()`. `onSendFail`'s backoff then ends
    /// with the ctx, and `SendReqCtx` answers the send's own error.
    #[tokio::test]
    async fn a_send_past_the_backoffers_deadline_answers_the_ctx_error() {
        let sent = Arc::new(AtomicUsize::new(0));
        let counter = sent.clone();
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |_request: &dyn Any| {
                counter.fetch_add(1, AtomicOrdering::SeqCst);
                std::thread::sleep(std::time::Duration::from_millis(50));
                match crate::async_util::rpc_cancellation().and_then(|ctx| ctx.err()) {
                    Some(error) => Err(error),
                    None => Ok(Box::new(coprocessor::Response::default()) as Box<dyn Any>),
                }
            },
        )));
        let scope = crate::async_util::Cancellation::default()
            .with_deadline(std::time::Instant::now() + std::time::Duration::from_millis(20));
        let error = send_req(
            pd,
            Keyspace::Disable,
            request_to_region1(0),
            Arc::new(tokio::sync::Mutex::new(crate::retry::RetryBackoffer::new(scope, 20_000))),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, Error::ContextDeadlineExceeded), "{error:?}");
        assert_eq!(sent.load(AtomicOrdering::SeqCst), 1);
    }

    /// client-go runs the ctx's interceptors (`WithRPCInterceptor` on
    /// `bo.GetCtx()`) around every RPC the sender issues, its own retries
    /// included -- how TiDB's KV-exec counter sees each one.
    #[tokio::test]
    async fn the_backoffers_interceptor_wraps_every_rpc() {
        let (pd, sent) = client(|attempt| {
            if attempt == 0 {
                region_error(errorpb::Error {
                    server_is_busy: Some(errorpb::ServerIsBusy::default()),
                    ..Default::default()
                })
            } else {
                coprocessor::Response::default()
            }
        });
        let seen = Arc::new(AtomicUsize::new(0));
        let counter = seen.clone();
        let mut interceptors = crate::interceptor::RpcInterceptorChain::new();
        interceptors.link(crate::interceptor::new_rpc_interceptor(
            "count",
            move |_target, _request, next| {
                counter.fetch_add(1, AtomicOrdering::SeqCst);
                Box::pin(next())
                    as futures::future::BoxFuture<'_, crate::interceptor::RpcDispatchResult>
            },
        ));
        let backoffer = Arc::new(tokio::sync::Mutex::new(
            crate::retry::RetryBackoffer::new(crate::async_util::Cancellation::default(), 1_000)
                .with_rpc_interceptor(interceptors),
        ));
        send_req(
            pd,
            Keyspace::Disable,
            request_to_region1(0),
            backoffer,
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(sent.load(AtomicOrdering::SeqCst), 2);
        assert_eq!(seen.load(AtomicOrdering::SeqCst), 2);
    }

    /// A limiter of one slot that counts what it admits and gets back.
    #[derive(Default)]
    struct OneSlot {
        stores: std::sync::Mutex<Vec<u64>>,
        released: AtomicUsize,
        held: std::sync::atomic::AtomicBool,
        /// Refuses every attempt with this error.
        refuse: Option<&'static str>,
        /// Never admits: the wait ends only with the request's context.
        full: bool,
    }

    struct Slot(Arc<OneSlot>);

    impl super::AttemptCapacity for Slot {
        fn release(&self) {
            assert!(self.0.held.swap(false, AtomicOrdering::SeqCst));
            self.0.released.fetch_add(1, AtomicOrdering::SeqCst);
        }
    }

    impl super::RequestAttemptLimiter for Slot {
        fn acquire(&self, store_id: u64) -> super::AttemptAdmission<'_> {
            self.0.stores.lock().unwrap().push(store_id);
            if let Some(error) = self.0.refuse {
                return super::AttemptAdmission::Now(Err(Error::StringError(error.to_owned())));
            }
            if self.0.full {
                return super::AttemptAdmission::Wait(Box::pin(std::future::pending()));
            }
            assert!(!self.0.held.swap(true, AtomicOrdering::SeqCst), "the last attempt still holds the slot");
            super::AttemptAdmission::Now(Ok(Some(super::AttemptToken::new(Arc::new(Slot(self.0.clone()))))))
        }
    }

    fn limited_send(
        blocking: bool,
        pd: Arc<MockPdClient>,
        cancellation: crate::async_util::Cancellation,
        limiter: Arc<OneSlot>,
    ) -> crate::Result<coprocessor::Response> {
        let backoffer = Arc::new(tokio::sync::Mutex::new(crate::retry::RetryBackoffer::new(cancellation, 1_000)));
        let timeout = Duration::from_secs(1);
        let request = request_to_region1(0);
        let limiter: Option<Arc<dyn super::RequestAttemptLimiter>> = Some(Arc::new(Slot(limiter)));
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let _entered = runtime.enter();
        let options = super::SendReqOptions { limiter, ..Default::default() };
        if blocking {
            super::send_req_ctx_blocking(pd, Keyspace::Disable, request, backoffer, timeout, options)
        } else {
            runtime.block_on(super::send_req_ctx(pd, Keyspace::Disable, request, backoffer, timeout, options))
        }
        .result
    }

    /// client-go `TestRequestAttemptLimiter`: every physical attempt, a retry
    /// included, takes the slot of the store it goes to and gives it back
    /// before the next.
    #[test]
    fn every_attempt_is_admitted_and_gives_its_slot_back() {
        for blocking in [false, true] {
            let (pd, sent) = client(|attempt| {
                if attempt == 0 {
                    region_error(errorpb::Error {
                        server_is_busy: Some(errorpb::ServerIsBusy::default()),
                        ..Default::default()
                    })
                } else {
                    coprocessor::Response::default()
                }
            });
            let slot = Arc::new(OneSlot::default());
            limited_send(blocking, pd, Default::default(), slot.clone()).unwrap();
            assert_eq!(sent.load(AtomicOrdering::SeqCst), 2);
            let stores = slot.stores.lock().unwrap().clone();
            assert_eq!(stores.len(), 2, "blocking {blocking}");
            assert!(stores.iter().all(|store| *store != 0));
            assert_eq!(slot.released.load(AtomicOrdering::SeqCst), 2);
        }
    }

    /// client-go `AsyncLimiterError` and `AsyncLimiterCanceled`: a request
    /// the limiter refuses, or whose context ends while it waits, sends
    /// nothing.
    #[test]
    fn a_refused_or_cancelled_attempt_sends_nothing() {
        for blocking in [false, true] {
            let (pd, sent) = client(|_| coprocessor::Response::default());
            let slot = Arc::new(OneSlot { refuse: Some("limiter rejected"), ..Default::default() });
            let error = limited_send(blocking, pd.clone(), Default::default(), slot).unwrap_err();
            assert!(matches!(&error, Error::StringError(text) if text == "limiter rejected"), "{error:?}");

            let cancellation = crate::async_util::Cancellation::default();
            let cancel = cancellation.clone();
            let slot = Arc::new(OneSlot { full: true, ..Default::default() });
            let waiting = slot.clone();
            let canceller = std::thread::spawn(move || {
                while waiting.stores.lock().unwrap().is_empty() {
                    std::thread::yield_now();
                }
                cancel.cancel();
            });
            let error = limited_send(blocking, pd, cancellation, slot.clone()).unwrap_err();
            canceller.join().unwrap();
            assert!(matches!(error, Error::ContextCanceled), "{error:?}");
            assert_eq!(sent.load(AtomicOrdering::SeqCst), 0);
            assert_eq!(slot.released.load(AtomicOrdering::SeqCst), 0);
        }
    }

    /// client-go `getRPCContext` finds no cached region at the request's
    /// epoch: the sender answers a pseudo `EpochNotMatch` without sending.
    #[tokio::test]
    async fn a_region_the_cache_no_longer_holds_is_an_epoch_mismatch() {
        let (pd, sent) = client(|_| coprocessor::Response::default());
        let error = send_req(
            pd,
            Keyspace::Disable,
            request_to_region1(5),
            std::sync::Arc::new(tokio::sync::Mutex::new(crate::retry::RetryBackoffer::new(
                crate::async_util::Cancellation::default(),
                1_000,
            ))),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&error, Error::RegionError(e) if e.epoch_not_match.is_some()),
            "{error:?}"
        );
        assert_eq!(sent.load(AtomicOrdering::SeqCst), 0);
    }

    /// client-go's `tikvStoreSendReqResult` answers in place of the send: a
    /// GC request gets the injected region error, any request the timeout,
    /// and nothing reaches the store.
    #[tokio::test]
    async fn the_send_failpoint_answers_before_the_sender() {
        let scenario = fail::FailScenario::setup();
        let gc_request = || kvrpcpb::GcRequest {
            context: request_to_region1(0).context,
            safe_point: 10,
        };
        let sent = Arc::new(AtomicUsize::new(0));
        let counter = sent.clone();
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |_: &dyn Any| {
                counter.fetch_add(1, AtomicOrdering::SeqCst);
                Ok(Box::<kvrpcpb::GcResponse>::default() as Box<dyn Any>)
            },
        )));
        let backoffer = || {
            std::sync::Arc::new(tokio::sync::Mutex::new(crate::retry::RetryBackoffer::new(
                crate::async_util::Cancellation::default(),
                1_000,
            )))
        };

        fail::cfg("tikvStoreSendReqResult", "return(GCNotLeader)").unwrap();
        let error = send_req(
            pd.clone(),
            Keyspace::Disable,
            gc_request(),
            backoffer(),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&error, Error::RegionError(e) if e.not_leader.is_some()),
            "{error:?}"
        );
        fail::cfg("tikvStoreSendReqResult", "return(GCServerIsBusy)").unwrap();
        let error = send_req(
            pd.clone(),
            Keyspace::Disable,
            gc_request(),
            backoffer(),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&error, Error::RegionError(e) if e.server_is_busy.is_some()),
            "{error:?}"
        );
        fail::cfg("tikvStoreSendReqResult", "return(timeout)").unwrap();
        let error = send_req(
            pd.clone(),
            Keyspace::Disable,
            gc_request(),
            backoffer(),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            Error::StringError("timeout".to_owned()).to_string()
        );
        assert_eq!(sent.load(AtomicOrdering::SeqCst), 0);

        fail::remove("tikvStoreSendReqResult");
        send_req(
            pd,
            Keyspace::Disable,
            gc_request(),
            backoffer(),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(sent.load(AtomicOrdering::SeqCst), 1);
        scenario.teardown();
    }

    /// An epoch mismatch from the store is the caller's to handle: it comes
    /// back after one send, for the caller to rebuild its tasks.
    #[tokio::test]
    async fn a_stores_epoch_mismatch_returns_to_the_caller() {
        let (pd, sent) = client(|_| {
            region_error(errorpb::Error {
                epoch_not_match: Some(errorpb::EpochNotMatch {
                    current_regions: vec![metapb::Region {
                        id: 1,
                        region_epoch: Some(metapb::RegionEpoch {
                            conf_ver: 0,
                            version: 1,
                        }),
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            })
        });
        let error = send_req(
            pd,
            Keyspace::Disable,
            request_to_region1(0),
            std::sync::Arc::new(tokio::sync::Mutex::new(crate::retry::RetryBackoffer::new(
                crate::async_util::Cancellation::default(),
                1_000,
            ))),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&error, Error::RegionError(e) if e.epoch_not_match.is_some()),
            "{error:?}"
        );
        assert_eq!(sent.load(AtomicOrdering::SeqCst), 1);
    }

    /// TiKV reports a split's regions with memcomparable-encoded bounds. A
    /// Cop request's epoch mismatch must reach the region cache decoded, as
    /// client-go's V1 codec decodes it in place: an encoded `[t2896, tBC)`
    /// region otherwise "contains" every raw key `t\x80\x00\xff..\xff<id>`
    /// of the reserved system tables, and their reads go to it until restart.
    #[tokio::test]
    async fn a_coprocessor_epoch_mismatch_installs_decoded_region_bounds() {
        let codec = crate::request::ApiV1Codec::new(crate::request::KeyMode::Txn);
        let (start, end) = codec.encode_region_range(b"t2896", b"tBC");
        let (pd, _) = client(move |_| {
            region_error(errorpb::Error {
                epoch_not_match: Some(errorpb::EpochNotMatch {
                    current_regions: vec![metapb::Region {
                        id: 1,
                        start_key: start.clone(),
                        end_key: end.clone(),
                        region_epoch: Some(metapb::RegionEpoch {
                            conf_ver: 0,
                            version: 1,
                        }),
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            })
        });
        send_req(
            pd.clone(),
            Keyspace::Disable,
            request_to_region1(0),
            std::sync::Arc::new(tokio::sync::Mutex::new(crate::retry::RetryBackoffer::new(
                crate::async_util::Cancellation::default(),
                1_000,
            ))),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        let installed = pd.epoch_not_match_regions();
        assert_eq!(installed.len(), 1);
        assert_eq!(installed[0].region.start_key, b"t2896");
        assert_eq!(installed[0].region.end_key, b"tBC");
    }

    #[tokio::test]
    async fn send_req_ctx_records_target_across_interceptor_modes() {
        let (pd, _) = client(move |_| coprocessor::Response::default());
        let bo = std::sync::Arc::new(tokio::sync::Mutex::new(
            crate::retry::RetryBackoffer::new(crate::async_util::Cancellation::default(), 1_000),
        ));
        let sent = super::send_req_ctx(
            pd,
            Keyspace::Disable,
            request_to_region1(0),
            bo,
            Duration::from_secs(1),
            Default::default(),
        )
        .await;
        sent.result.unwrap();
        assert!(sent.store_addr.is_some(), "expected target without interceptor");

        let invoked = Arc::new(AtomicUsize::new(0));
        let invoked_c = Arc::clone(&invoked);
        let passthrough = crate::interceptor::new_rpc_interceptor_with_passthrough(
            "noop-passthrough",
            || true,
            move |_target, _req, next| {
                invoked_c.fetch_add(1, AtomicOrdering::SeqCst);
                Box::pin(next())
            },
        );
        let mut chain = crate::interceptor::RpcInterceptorChain::new();
        chain.link(passthrough);
        let (pd, _) = client(move |_| coprocessor::Response::default());
        let backoffer =
            crate::retry::RetryBackoffer::new(crate::async_util::Cancellation::default(), 1_000)
                .with_rpc_interceptor(chain);
        let sent = super::send_req_ctx(
            pd,
            Keyspace::Disable,
            request_to_region1(0),
            Arc::new(tokio::sync::Mutex::new(backoffer)),
            Duration::from_secs(1),
            Default::default(),
        )
        .await;
        sent.result.unwrap();
        assert!(sent.store_addr.is_some(), "expected target with passthrough interceptor");
        assert_eq!(invoked.load(AtomicOrdering::SeqCst), 0);

        let (pd, _) = client(move |_| coprocessor::Response::default());
        let invoked_c = Arc::clone(&invoked);
        let mut chain = crate::interceptor::RpcInterceptorChain::new();
        chain.link(crate::interceptor::new_rpc_interceptor(
            "active-forward",
            move |_target, _req, next| {
                invoked_c.fetch_add(1, AtomicOrdering::SeqCst);
                Box::pin(next())
            },
        ));
        let backoffer =
            crate::retry::RetryBackoffer::new(crate::async_util::Cancellation::default(), 1_000)
                .with_rpc_interceptor(chain);
        let sent = super::send_req_ctx(
            pd,
            Keyspace::Disable,
            request_to_region1(0),
            Arc::new(tokio::sync::Mutex::new(backoffer)),
            Duration::from_secs(1),
            Default::default(),
        )
        .await;
        sent.result.unwrap();
        assert!(sent.store_addr.is_some(), "expected target with forwarding interceptor");
        assert_eq!(invoked.load(AtomicOrdering::SeqCst), 1);

        let (pd, attempts) = client(move |_| coprocessor::Response::default());
        let mut chain = crate::interceptor::RpcInterceptorChain::new();
        chain.link(crate::interceptor::new_rpc_interceptor(
            "active-short-circuit",
            move |_target, _req, _next| {
                Box::pin(async {
                    Ok(Box::new(coprocessor::Response::default()) as Box<dyn Any>)
                })
            },
        ));
        let backoffer =
            crate::retry::RetryBackoffer::new(crate::async_util::Cancellation::default(), 1_000)
                .with_rpc_interceptor(chain);
        let sent = super::send_req_ctx(
            pd,
            Keyspace::Disable,
            request_to_region1(0),
            Arc::new(tokio::sync::Mutex::new(backoffer)),
            Duration::from_secs(1),
            Default::default(),
        )
        .await;
        sent.result.unwrap();
        assert_eq!(sent.store_addr, None, "short-circuiting interceptor did not reach transport");
        assert_eq!(attempts.load(AtomicOrdering::SeqCst), 0);
    }

    #[tokio::test]
    async fn the_sender_retries_batch_connection_errors() {
        for message in [
            "no available connections",
            "batch client closed",
            "BatchCommands stream request channel closed",
            "BatchCommands response stream closed",
        ] {
            let sent = Arc::new(AtomicUsize::new(0));
            let counter = sent.clone();
            let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
                move |_request: &dyn Any| {
                    let attempt = counter.fetch_add(1, AtomicOrdering::SeqCst);
                    if attempt == 0 {
                        Err(crate::Error::Connection {
                            source: Box::new(crate::Error::StringError(message.to_owned())),
                            address: "store-1:20160".to_owned(),
                            version: 1,
                        })
                    } else {
                        Ok(Box::new(coprocessor::Response {
                            data: b"recovered".to_vec().into(),
                            ..Default::default()
                        }) as Box<dyn Any>)
                    }
                },
            )));
            let backoffer = Arc::new(tokio::sync::Mutex::new(
                crate::retry::RetryBackoffer::new(crate::async_util::Cancellation::default(), 1_000),
            ));
            let response = send_req(
                pd,
                Keyspace::Disable,
                request_to_region1(0),
                Arc::clone(&backoffer),
                std::time::Duration::from_secs(1),
            )
            .await
            .unwrap_or_else(|err| panic!("expected retry on {message:?}, got {err}"));
            assert_eq!(&response.data[..], b"recovered", "{message}");
            assert_eq!(sent.load(AtomicOrdering::SeqCst), 2, "{message}");
            assert!(backoffer.lock().await.total_sleep_ms() > 0, "{message}");
        }
    }
}
