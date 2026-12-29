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

//! Go `pkg/domain/serverinfo/syncer.go`: this node's
//! own `/tidb/server/info/<uuid>` entry, published under an etcd lease so
//! it disappears when the node does, plus the reads and the stale-entry
//! cleanup its peers depend on.
//!
//! # The lease IS the liveness signal
//!
//! Go stores the info with `clientv3.WithLease(session.Lease())`: the key
//! lives exactly as long as the session keeps its lease alive, so a node
//! that dies -- OOM, `kill -9`, a partition outlasting the TTL -- has its
//! entry removed BY ETCD, with no peer having to notice. That is why
//! [`Syncer::store_server_info`] refuses to run without a session: a
//! leaseless PUT would leave an immortal entry claiming a dead node is up.
//!
//! # Package completeness
//!
//! `info.go` is ported whole in [`crate::serverinfo`]; `syncer.go` here.
//!
//! The current-master status-endpoint claim is implemented in
//! [`crate::status_endpoint_claim`]. Its transport methods are optional on
//! [`EtcdOps`] so non-serving and in-memory callers remain warning-free; the
//! real server binding supplies the revision-guarded etcd operations.
//!
//! # What rides here and what does not
//!
//! The TOPOLOGY half (`/topology/tidb/<host:port>`) is here too, on its
//! OWN session: its `/info` key carries no lease at all -- Go says so in
//! as many words, because that record describes a deployment rather than
//! a process -- and the `/ttl` key beside it, refreshed under the
//! topology session's lease, is what reports the process alive.
//!
//! `SyncerRunner::start_min_start_ts_reporter` retains the boot-supplied
//! timestamp producer and publishes under the current server-info lease.
//!
//! # Testing
//!
//! Go's `syncer_test.go` runs an EMBEDDED etcd cluster
//! (`integration.NewClusterV3`), which this tier has no counterpart for.
//! The etcd surface is therefore taken through [`EtcdOps`], and the tests
//! below drive a recording fake: the key paths, the lease lifecycle, the
//! marshal round trip, and the stale-entry rule are pinned exactly; what
//! a real etcd does with a revoked lease is etcd's own behavior.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tidb_goruntime::sync::Mutex;

use tidb_gocontext::{CancelFunc, Context};
use tidb_goruntime::chan::Receiver;
use tidb_log::{Field, Value};
use tidb_logutil::{bg_logger, zap_error};
pub use tidb_util::etcd::LeaseClient;
use tidb_pd_client::KEY_OP_RETRY_INTERVAL;
use tidb_util::etcd::{
    new_session, new_session_with_metric_label, Session, NEW_SESSION_DEFAULT_RETRY_CNT,
};

use crate::serverinfo::{
    ServerInfo, TopologyInfo, KEY_OP_DEFAULT_RETRY_CNT, KEY_OP_DEFAULT_TIMEOUT, SERVER_INFORMATION_PATH,
    TOPOLOGY_INFORMATION_PATH,
    TOPOLOGY_SESSION_TTL,
};
use crate::status_endpoint_claim::{
    StatusEndpointClaim, StatusEndpointClaimCreate, StatusEndpointClaimResult,
};

use tidb_ddl_util::DDL_OWNER_KEY;

/// Go `infosync.globalInfoSyncer`'s server-info half: the syncer of the
/// process's node domain, installed as Go's `GlobalInfoSyncerInit` does.
static GLOBAL_SYNCER: tidb_goruntime::sync::RwLock<Option<Arc<Syncer>>> = tidb_goruntime::sync::RwLock::new(None);

/// Installs (or, with `None`, clears) the process's global server-info
/// syncer (Go `GlobalInfoSyncerInit` / `setGlobalInfoSyncer`).
pub fn set_global_syncer(syncer: Option<Arc<Syncer>>) {
    *GLOBAL_SYNCER.write().unwrap_or_else(std::sync::PoisonError::into_inner) = syncer;
}

/// Every server's info through the process's global syncer, the seam Go's
/// `infosync.GetAllServerInfo` reads through `getGlobalInfoSyncer()`.
///
/// # Errors
///
/// Go `getGlobalInfoSyncer`'s "infoSyncer is not initialized" before a
/// node installs one, or the syncer's own read error.
pub fn get_all_server_info_global() -> Result<HashMap<String, ServerInfo>, String> {
    let syncer = GLOBAL_SYNCER
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
        .ok_or_else(|| "infoSyncer is not initialized".to_owned())?;
    syncer.get_all_server_info()
}

/// This node's server info through the process's global syncer, the seam Go's
/// `infosync.GetServerInfo` reads.
///
/// # Errors
///
/// Go `getGlobalInfoSyncer`'s "infoSyncer is not initialized" before a node
/// installs one.
pub fn get_server_info_global() -> Result<ServerInfo, String> {
    let syncer = GLOBAL_SYNCER
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
        .ok_or_else(|| "infoSyncer is not initialized".to_owned())?;
    Ok(syncer.get_local_server_info())
}

/// Go `owner.DeleteOwnerKeyByID`: scans the election keys under `owner_path`
/// and deletes the one whose value (UUID) matches the given id.
fn delete_owner_key_by_id(etcd: &dyn EtcdOps, owner_path: &str, id: &str) {
    let entries = match etcd.get_prefix(&format!("{owner_path}/")) {
        Ok(entries) => entries,
        Err(error) => {
            bg_logger().warn(
                "failed to get owner keys for stale cleanup",
                &[tidb_log::Field::string("ownerPath", owner_path), zap_error(&error)],
            );
            return;
        }
    };
    let stale = entries.iter().find(|(_, value)| tidb_owner::split_owner_values(value).0 == id.as_bytes());
    if let Some((key, _)) = stale {
        bg_logger().info("deleting stale owner key", &[tidb_log::Field::string("key", key), tidb_log::Field::string("staleID", id)]);
        if let Err(error) = etcd.delete(key, OWNER_KEY_OP_TIMEOUT) {
            bg_logger().warn("failed to delete stale owner key", &[tidb_log::Field::string("key", key), zap_error(&error)]);
        }
    }
}

/// Go `getInfo`: the entries under `key`, retried while the read fails.
fn get_info(etcd: &dyn EtcdOps, key: &str, retry_cnt: usize) -> Result<HashMap<String, ServerInfo>, String> {
    let mut last_error = String::new();
    for _ in 0..retry_cnt {
        let entries = match etcd.get_prefix(key) {
            Ok(entries) => entries,
            Err(error) => {
                bg_logger().info("get key failed", &[tidb_log::Field::string("key", key), zap_error(&error)]);
                last_error = error;
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(200));
                continue;
            }
        };
        let mut all_info = HashMap::with_capacity(entries.len());
        for (key, value) in entries {
            let mut info = ServerInfo::default();
            if let Err(error) = info.unmarshal(&value) {
                bg_logger().info(
                    "get key failed",
                    &[tidb_log::Field::string("key", &key), Field::new("value", Value::ByteString(value)), zap_error(&error)],
                );
                return Err(error.to_string());
            }
            all_info.insert(info.static_info.id.clone(), info);
        }
        return Ok(all_info);
    }
    Err(last_error)
}

/// Go `etcd.DeleteKeyFromEtcd` and `ddl/util.DeleteKeysWithPrefixFromEtcd`,
/// which differ in `delete` and in what they log.
fn delete_with_retry(
    logger: &tidb_log::Logger,
    retry_cnt: usize,
    delete: impl Fn(&str) -> Result<(), String>,
    message: &'static str,
    key_field: &'static str,
    key: &str,
) -> Result<(), String> {
    let mut result = Ok(());
    for i in 0..retry_cnt {
        result = delete(key);
        let Err(error) = &result else {
            return result;
        };
        tidb_metrics::ddl::RETRYABLE_ERROR_COUNT.with_label_values(&[error]).inc();
        logger.warn(
            message,
            &[tidb_log::Field::string(key_field, key), zap_error(error), Field::new("retryCnt", Value::I64(i as i64))],
        );
    }
    result
}

/// Go `etcd.DeleteKeyFromEtcd`.
pub fn delete_key_from_etcd(
    etcd: &dyn EtcdOps,
    retry_cnt: usize,
    timeout: Duration,
    key: &str,
) -> Result<(), String> {
    delete_with_retry(
        &bg_logger(),
        retry_cnt,
        |key| etcd.delete(key, timeout),
        "etcd-cli delete key failed",
        "key",
        key,
    )
}

/// Go `ddl/util.DeleteKeysWithPrefixFromEtcd`.
pub fn delete_keys_with_prefix_from_etcd(
    etcd: &dyn EtcdOps,
    retry_cnt: usize,
    timeout: Duration,
    prefix: &str,
) -> Result<(), String> {
    delete_with_retry(
        &tidb_ddl_logutil::ddl_logger(),
        retry_cnt,
        |prefix| etcd.delete_prefix(prefix, timeout),
        "etcd-cli delete prefix failed",
        "prefix",
        prefix,
    )
}

/// Go `ddl/util.PutKVToEtcd`: puts `key` under `lease` unless that is `None`,
/// up to `retry_cnt` times.
pub fn put_kv_to_etcd(
    ctx: &Context,
    etcd: &dyn EtcdOps,
    retry_cnt: usize,
    key: &str,
    value: &[u8],
    lease: Option<i64>,
) -> Result<(), String> {
    let mut result = Ok(());
    for i in 0..retry_cnt {
        if let Some(error) = ctx.err() {
            return Err(error.to_string());
        }

        // Mock error for test
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/util/PutKVToEtcdError").is_some_and(|val| val.bool())
            && key.contains("all_schema_versions")
        {
            continue;
        }

        result = match lease {
            Some(lease) => etcd.put_with_lease(key, value, lease),
            None => etcd.put(key, value),
        };
        let Err(error) = &result else {
            return result;
        };
        tidb_metrics::ddl::RETRYABLE_ERROR_COUNT.with_label_values(&[error]).inc();
        log_put_kv_failed(key, value, error, i);
        tidb_goruntime::proc::sleep(KEY_OP_RETRY_INTERVAL);
    }
    result
}

/// Go `etcd.KeyOpDefaultTimeout`, what `owner/manager.go` cleans up under.
const OWNER_KEY_OP_TIMEOUT: Duration = Duration::from_secs(2);


/// The line of Go `PutKVToEtcd` and `PutKVToEtcdMono` for one failed attempt.
pub fn log_put_kv_failed(key: &str, value: &[u8], error: &str, retry_cnt: usize) {
    tidb_ddl_logutil::ddl_logger().warn(
        "etcd-cli put kv failed",
        &[
            tidb_log::Field::string("key", key),
            tidb_log::Field::string("value", String::from_utf8_lossy(value)),
            zap_error(error),
            Field::new("retryCnt", Value::I64(retry_cnt as i64)),
        ],
    );
}

/// Go `pkg/ddl/util.SessionTTL`: the server-info session's TTL, seconds.
pub const SESSION_TTL_SECONDS: i64 = tidb_ddl_util::SESSION_TTL;

/// The etcd calls this syncer makes, as a seam, beside those of its sessions.
///
/// Every method mirrors one `clientv3` call Go's syncer issues. The
/// production implementation is `tidb_pd_client::etcd::EtcdClient`; the
/// tests below use a fake.
pub trait EtcdOps: LeaseClient {
    /// Create-revision-zero transaction used to claim a numeric server ID.
    fn create_if_absent_with_lease(
        &self,
        _key: &str,
        _value: &[u8],
        _lease: i64,
    ) -> Result<bool, String> {
        Err("leased create transaction is unavailable".to_owned())
    }
    /// `KV.Put` with a lease attached.
    fn put_with_lease(&self, key: &str, value: &[u8], lease: i64) -> Result<(), String>;
    /// `KV.Range` over `[prefix, prefix+1)` -- `clientv3.WithPrefix()`.
    fn get_prefix(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>, String>;
    /// `KV.Range` over `[from, to)` with at most `limit` pairs --
    /// `clientv3.WithRange(to), clientv3.WithLimit(limit)`: the pairs in key
    /// order and the response's `More`. A client without range reads (test
    /// doubles) refuses.
    fn scan(&self, from: &[u8], to: &[u8], limit: usize) -> Result<(Vec<(Vec<u8>, Vec<u8>)>, bool), String> {
        let _ = (from, to, limit);
        Err("this etcd client has no range reads".to_owned())
    }
    /// `KV.Get` of one key: `Some(lease)` when the key exists (zero when it
    /// has no lease), `None` when it does not.
    fn get_key_lease(&self, key: &str) -> Result<Option<i64>, String> {
        let _ = key;
        Err("this etcd client cannot read a key's lease".to_owned())
    }
    /// `KV.DeleteRange` of one key, once, within `timeout`.
    fn delete(&self, key: &str, timeout: Duration) -> Result<(), String>;
    /// `KV.Put` with NO lease -- the topology `/info` key's spelling.
    fn put(&self, key: &str, value: &[u8]) -> Result<(), String>;
    /// `KV.DeleteRange` over `[prefix, prefix+1)`.
    fn delete_prefix(&self, prefix: &str, timeout: Duration) -> Result<(), String>;

    /// Atomically creates a leased status-endpoint claim, or returns the
    /// current owner and MVCC revision for a safe reattach attempt.
    fn status_claim_try_create(
        &self,
        _key: &str,
        _value: &str,
        _lease: i64,
    ) -> Result<StatusEndpointClaimCreate, String> {
        Err("status endpoint claim operations are unavailable".to_owned())
    }

    /// Reattaches a same-ID claim only when its observed revision is current.
    fn status_claim_reattach(
        &self,
        _key: &str,
        _value: &str,
        _expected_mod_revision: i64,
        _lease: i64,
    ) -> Result<bool, String> {
        Err("status endpoint claim operations are unavailable".to_owned())
    }

    /// Removes a claim only when both its owner ID and lease still match.
    fn status_claim_remove(&self, _key: &str, _value: &str, _lease: i64) -> Result<(), String> {
        Err("status endpoint claim operations are unavailable".to_owned())
    }
}

/// Go `serverInfoKeyPath`.
#[must_use]
pub fn server_info_key_path(id: &str) -> String {
    format!("{SERVER_INFORMATION_PATH}/{id}")
}

/// Go `Syncer`, the server-info half.
pub struct Syncer {
    etcd: Option<Arc<dyn EtcdOps>>,
    min_start_ts_etcd: Option<Arc<dyn EtcdOps>>,
    info: Mutex<ServerInfo>,
    server_info_path: String,
    session: Mutex<Option<Arc<Session>>>,
    /// A session of its own, with its own TTL.
    topology_session: Mutex<Option<Arc<Session>>>,
    endpoint_claim: StatusEndpointClaim,
    last_endpoint_claim: Mutex<Option<StatusEndpointClaimResult>>,
}

impl Syncer {
    /// Go `NewSyncer`. A `None` client is Go's `etcdCli == nil`: every
    /// etcd-touching method becomes a no-op and the reads answer from the
    /// local info alone, which is how a single-node deployment runs.
    #[must_use]
    pub fn new(info: ServerInfo, etcd: Option<Arc<dyn EtcdOps>>) -> Self {
        Self::new_with_status_endpoint_claim(info, etcd, true)
    }

    /// Constructs a syncer with explicit status-endpoint claim policy.
    #[must_use]
    pub fn new_with_status_endpoint_claim(
        info: ServerInfo,
        etcd: Option<Arc<dyn EtcdOps>>,
        claim_enabled: bool,
    ) -> Self {
        // Go `NewSyncer`'s `metrics.ServerInfo`.
        tidb_metrics::server::SERVER_INFO
            .with_label_values(&[
                &tidb_mysql::runtime_versions().tidb_release_version,
                &info.static_info.version_info.git_hash,
            ])
            .set(info.static_info.start_timestamp);
        Self::new_syncer(info, etcd, claim_enabled)
    }

    /// Go `newSyncer`.
    fn new_syncer(info: ServerInfo, etcd: Option<Arc<dyn EtcdOps>>, claim_enabled: bool) -> Self {
        let server_info_path = server_info_key_path(&info.static_info.id);
        let endpoint_claim = StatusEndpointClaim::new(&info, claim_enabled);
        Self {
            min_start_ts_etcd: etcd.clone(),
            etcd,
            info: Mutex::new(info),
            server_info_path,
            session: Mutex::new(None),
            topology_session: Mutex::new(None),
            endpoint_claim,
            last_endpoint_claim: Mutex::new(None),
        }
    }

    /// Go `NewCrossKSSyncer`: a virtual server participating in target schema changes.
    pub fn new_cross_ks_syncer(mut info: ServerInfo, etcd: Option<Arc<dyn EtcdOps>>, target_ks: &str) -> Self {
        info.static_info.assumed_keyspace = target_ks.to_owned();
        Self::new_syncer(info, etcd, true)
    }

    /// Go `InfoSyncer.getEtcdClientForMinStartTS`: unified GC uses the
    /// unprefixed handle; keyspace-level GC uses the domain's namespaced handle.
    pub fn with_min_start_ts_etcd(mut self, client: Option<Arc<dyn EtcdOps>>) -> Self {
        self.min_start_ts_etcd = client;
        self
    }

    /// Go storeMinStartTS: decimal TSO under the current server-info lease.
    pub fn store_min_start_ts(&self, start_ts: u64) -> Result<(), String> {
        let Some(etcd) = &self.min_start_ts_etcd else {
            return Ok(());
        };
        let key = format!(
            "/tidb/server/minstartts/{}",
            self.get_local_server_info().static_info.id
        );
        let value = start_ts.to_string();
        let lease = self
            .session_lease()
            .ok_or("server-info session is unavailable")?;
        self.put_kv(etcd.as_ref(), &key, value.as_bytes(), Some(lease))
    }

    /// Go RemoveMinStartTS, after the reporting worker has stopped.
    pub fn remove_min_start_ts(&self) {
        if let Some(etcd) = &self.min_start_ts_etcd {
            let key = format!(
                "/tidb/server/minstartts/{}",
                self.get_local_server_info().static_info.id
            );
            if let Err(error) =
                delete_key_from_etcd(etcd.as_ref(), KEY_OP_DEFAULT_RETRY_CNT, KEY_OP_DEFAULT_TIMEOUT, &key)
            {
                bg_logger().warn("remove minStartTS failed", &[zap_error(&error)]);
            }
        }
    }

    /// The etcd key this node publishes itself under.
    #[must_use]
    pub fn server_info_path(&self) -> &str {
        &self.server_info_path
    }

    /// [`put_kv_to_etcd`] with this syncer's retries, once started never
    /// given up: Go's callers pass `context.Background()` here too.
    fn put_kv(&self, etcd: &dyn EtcdOps, key: &str, value: &[u8], lease: Option<i64>) -> Result<(), String> {
        put_kv_to_etcd(&Context::background(), etcd, KEY_OP_DEFAULT_RETRY_CNT, key, value, lease)
    }

    /// Go `GetLocalServerInfo`.
    #[must_use]
    pub fn get_local_server_info(&self) -> ServerInfo {
        self.info.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// The session's lease id, once one is held.
    #[must_use]
    pub fn session_lease(&self) -> Option<i64> {
        self.session().map(|session| session.lease())
    }

    fn session(&self) -> Option<Arc<Session>> {
        self.session.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn topology_session(&self) -> Option<Arc<Session>> {
        self.topology_session.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Go `Done`: a channel that disconnects when the info syncer is no
    /// longer being refreshed.
    pub fn done(&self) -> Receiver<()> {
        self.session().map_or_else(tidb_goruntime::chan::never, |session| session.done())
    }

    /// Go `TopologyDone`: a channel that disconnects when the topology
    /// syncer is no longer being refreshed.
    pub fn topology_done(&self) -> Receiver<()> {
        self.topology_session().map_or_else(tidb_goruntime::chan::never, |session| session.done())
    }

    /// The most recent status-endpoint claim result, if a session attempted it.
    #[must_use]
    pub fn last_endpoint_claim(&self) -> Option<StatusEndpointClaimResult> {
        self.last_endpoint_claim
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Go `NewSessionAndStoreServerInfo`: clean up whatever a previous
    /// instance at this address left behind, take a session, publish.
    pub fn new_session_and_store_server_info(&self) -> Result<(), String> {
        let Some(etcd) = self.etcd.as_ref() else {
            return Ok(());
        };
        self.cleanup_stale_server_and_owner_info();
        let log_prefix = format!("[Info-syncer] {}", self.server_info_path);
        let etcd_cli = Arc::clone(etcd) as Arc<dyn LeaseClient>;
        let session = Arc::new(new_session_with_metric_label(
            &Context::background(),
            &log_prefix,
            "server-info-syncer",
            &etcd_cli,
            NEW_SESSION_DEFAULT_RETRY_CNT,
            SESSION_TTL_SECONDS,
        )?);
        *self.session.lock().unwrap_or_else(|e| e.into_inner()) = Some(Arc::clone(&session));

        // Endpoint claim attempts are best-effort; conflicts and operation
        // errors must not block server info registration.
        let claim = self.endpoint_claim.acquire(etcd.as_ref(), session.lease());
        self.endpoint_claim.report(&claim);
        *self
            .last_endpoint_claim
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(claim);

        // Release any endpoint claim that may have been created by this
        // failed registration.
        self.store_server_info().inspect_err(|_| self.cleanup_failed_registration(etcd.as_ref(), &session))
    }

    /// Go `cleanupFailedRegistration`.
    fn cleanup_failed_registration(&self, etcd: &dyn EtcdOps, session: &Session) {
        let lease = session.lease();
        if let Err(error) = self.endpoint_claim.remove(etcd, lease) {
            let mut fields = self.endpoint_claim.cleanup_fields(lease);
            fields.push(zap_error(&error));
            bg_logger().warn("failed to remove advertised status endpoint claim", &fields);
        }
        if let Err(error) = session.close() {
            let mut fields = self.endpoint_claim.cleanup_fields(lease);
            fields.push(zap_error(&error));
            bg_logger().warn("failed to revoke server info lease", &fields);
        }
    }

    /// Go `StoreServerInfo`: the marshaled info PUT under the session's
    /// lease. `Marshal` reads the server-id getter first, so the published
    /// bytes carry this node's CURRENT server id.
    pub fn store_server_info(&self) -> Result<(), String> {
        if self.etcd.is_none() {
            return Ok(());
        }
        let bytes = {
            let mut info = self.info.lock().unwrap_or_else(|e| e.into_inner());
            info.marshal().map_err(|error| error.to_string())?
        };
        self.put_server_info(&bytes)
    }

    /// `PutKVToEtcd` of the server info, under the session's lease.
    fn put_server_info(&self, bytes: &[u8]) -> Result<(), String> {
        let Some(etcd) = self.etcd.as_ref() else {
            return Ok(());
        };
        let Some(lease) = self.session_lease() else {
            return Err("[info-syncer] no session to store server info under".to_owned());
        };
        self.put_kv(etcd.as_ref(), &self.server_info_path, bytes, Some(lease))
    }

    /// Go `Restart`: a fresh session and a republish, which is what a
    /// session whose lease expired needs.
    pub fn restart(&self) -> Result<(), String> {
        self.new_session_and_store_server_info()
    }

    /// Go `UpdateServerLabel`: merge the labels into the dynamic info and
    /// republish, but ONLY when something actually changed -- an
    /// unchanged label set writes nothing, and the local info is updated
    /// only after the PUT succeeded.
    pub fn update_server_label(&self, labels: &HashMap<String, String>) -> Result<(), String> {
        if self.etcd.is_none() {
            return Ok(());
        }
        let mut candidate = self.get_local_server_info();
        let mut changed = false;
        for (key, value) in labels {
            if candidate.dynamic_info.labels.get(key) != Some(value) {
                changed = true;
                candidate
                    .dynamic_info
                    .labels
                    .insert(key.clone(), value.clone());
            }
        }
        if !changed {
            return Ok(());
        }
        let bytes = candidate.marshal().map_err(|error| error.to_string())?;
        self.put_server_info(&bytes)?;
        self.info
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .dynamic_info = candidate.dynamic_info;
        Ok(())
    }

    /// Go `GetAllServerInfo`: every peer's entry, keyed by server id.
    /// Without a client the map is this node alone, which is Go's
    /// single-node answer.
    pub fn get_all_server_info(&self) -> Result<HashMap<String, ServerInfo>, String> {
        if let Some(value) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo") {
            let res: HashMap<String, serde_json::Value> =
                serde_json::from_str(&value.string()).map_err(|error| error.to_string())?;
            let mut all = HashMap::with_capacity(res.len());
            for (key, value) in res {
                let mut info = ServerInfo::default();
                info.unmarshal(value.to_string().as_bytes()).map_err(|error| error.to_string())?;
                all.insert(key, info);
            }
            return Ok(all);
        }
        let Some(etcd) = self.etcd.as_ref() else {
            // Go builds the info anew (`getServerInfo`), so a test's change of
            // the capability shows.
            let mut info = self.get_local_server_info();
            info.static_info.affinity_table_group = affinity_table_group_capability();
            return Ok(HashMap::from([(info.static_info.id.clone(), info)]));
        };
        get_info(etcd.as_ref(), SERVER_INFORMATION_PATH, KEY_OP_DEFAULT_RETRY_CNT)
    }

    /// Live topology records used by Go infosync's component retrievers.
    pub fn topology_entries(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>, String> {
        let Some(etcd) = &self.etcd else {
            return Ok(Vec::new());
        };
        // infosync.KeyOpDefaultRetryCnt: retry transport failures, not invalid JSON.
        let mut result = etcd.get_prefix(prefix);
        for _ in 1..5 {
            if result.is_ok() {
                break;
            }
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(200));
            result = etcd.get_prefix(prefix);
        }
        result
    }

    /// Go `GetServerInfoByID`: the local info for this node's own id (no
    /// etcd read at all), otherwise the peer's entry -- and a MISSING peer
    /// is an error, not a `None`, exactly as Go's `get %s failed`.
    pub fn get_server_info_by_id(&self, id: &str) -> Result<ServerInfo, String> {
        let local = self.get_local_server_info();
        let Some(etcd) = self.etcd.as_ref() else {
            return Ok(local);
        };
        if id == local.static_info.id {
            return Ok(local);
        }
        let key = server_info_key_path(id);
        get_info(etcd.as_ref(), &key, KEY_OP_DEFAULT_RETRY_CNT)?
            .remove(id)
            .ok_or_else(|| format!("[info-syncer] get {key} failed"))
    }

    /// Go `RemoveServerInfo`: the graceful-shutdown delete. Go logs a
    /// failure and moves on -- the lease would have expired the key
    /// anyway -- so this answers `()` either way.
    pub fn remove_server_info(&self) {
        let Some(etcd) = self.etcd.as_ref() else {
            return;
        };
        if let Some(lease) = self.session_lease() {
            if let Err(error) = self.endpoint_claim.remove(etcd.as_ref(), lease) {
                let mut fields = self.endpoint_claim.cleanup_fields(lease);
                fields.push(zap_error(&error));
                bg_logger().error("failed to remove advertised status endpoint claim", &fields);
            }
        }
        let path = &self.server_info_path;
        if let Err(error) = delete_key_from_etcd(etcd.as_ref(), KEY_OP_DEFAULT_RETRY_CNT, KEY_OP_DEFAULT_TIMEOUT, path) {
            bg_logger().error("remove server info failed", &[zap_error(&error)]);
        }
    }

    /// Go `Syncer.RevokeSession`: stop renewal and revoke the server-info lease.
    /// Call after stopping the server-info loop, which can otherwise restart it.
    pub fn revoke_session(&self) {
        let Some(session) = self.session() else {
            return;
        };
        if let Err(error) = session.close() {
            bg_logger().warn(
                "revoke server info lease failed",
                &[
                    Field::new("lease", Value::I64(session.lease())),
                    tidb_log::Field::string("serverInfo", &self.get_local_server_info().to_string()),
                    zap_error(&error),
                ],
            );
        }
    }

    /// The topology session's lease, once one is held.
    #[must_use]
    pub fn topology_session_lease(&self) -> Option<i64> {
        self.topology_session().map(|session| session.lease())
    }

    /// This node's topology prefix: `/topology/tidb/<host:port>`, the host
    /// joined by Go's `net.JoinHostPort` (see [`join_host_port`]).
    #[must_use]
    pub fn topology_prefix(&self) -> String {
        let info = self.get_local_server_info();
        format!(
            "{TOPOLOGY_INFORMATION_PATH}/{}",
            tidb_go_net::join_host_port_number(&info.static_info.ip, info.static_info.port)
        )
    }

    /// Go `NewTopologySessionAndStoreServerInfo`: a session of its own,
    /// under `TopologySessionTTL` rather than the server-info TTL.
    pub fn new_topology_session_and_store_server_info(&self) -> Result<(), String> {
        let Some(etcd) = self.etcd.as_ref() else {
            return Ok(());
        };
        let log_prefix = format!("[topology-syncer] {}", self.topology_prefix());
        let etcd_cli = Arc::clone(etcd) as Arc<dyn LeaseClient>;
        let retry_cnt = NEW_SESSION_DEFAULT_RETRY_CNT;
        let session =
            new_session(&Context::background(), &log_prefix, &etcd_cli, retry_cnt, TOPOLOGY_SESSION_TTL as i64)?;
        *self.topology_session.lock().unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(session));
        self.store_topology_info()
    }

    /// Go `StoreTopologyInfo`: the `/info` key carries the topology JSON
    /// with NO LEASE -- Go says so in as many words, because the topology
    /// record describes a DEPLOYMENT and outlives one process -- and the
    /// `/ttl` key beside it, written under the topology session's lease,
    /// is what says the process is alive.
    pub fn store_topology_info(&self) -> Result<(), String> {
        let Some(etcd) = self.etcd.as_ref() else {
            return Ok(());
        };
        let prefix = self.topology_prefix();
        let topology = self.get_local_server_info().to_topology_info();
        let bytes = serde_json::to_vec(&topology).map_err(|error| error.to_string())?;
        self.put_kv(etcd.as_ref(), &format!("{prefix}/info"), &bytes, None)?;
        self.update_topology_aliveness()
    }

    /// Go `updateTopologyAliveness`: the `/ttl` key holds
    /// `time.Now().UnixNano()` as decimal text, under the topology
    /// session's lease so it vanishes with the process.
    pub fn update_topology_aliveness(&self) -> Result<(), String> {
        let Some(etcd) = self.etcd.as_ref() else {
            return Ok(());
        };
        let Some(lease) = self.topology_session_lease() else {
            return Err("[topology-syncer] no session to store the ttl under".to_owned());
        };
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|since| since.as_nanos())
            .unwrap_or_default();
        let key = format!("{}/ttl", self.topology_prefix());
        self.put_kv(etcd.as_ref(), &key, nanos.to_string().as_bytes(), Some(lease))
    }

    /// Go `GetAllTiDBTopology`: every `/info` key under the topology path
    /// -- the `/ttl` siblings are SKIPPED by suffix, which is why a
    /// prefix read alone is not the answer.
    pub fn get_all_tidb_topology(&self) -> Result<Vec<TopologyInfo>, String> {
        let Some(etcd) = self.etcd.as_ref() else {
            return Ok(Vec::new());
        };
        let mut topologies = Vec::new();
        for (key, value) in etcd.get_prefix(TOPOLOGY_INFORMATION_PATH)? {
            if !key.ends_with("/info") {
                continue;
            }
            topologies.push(
                serde_json::from_slice(&value)
                    .map_err(|error| format!("[topology-syncer] decode {key} failed: {error}"))?,
            );
        }
        Ok(topologies)
    }

    /// Go `RemoveTopologyInfo`: the WHOLE prefix goes, `/info` and `/ttl`
    /// together -- the info key has no lease to expire it.
    pub fn remove_topology_info(&self) {
        let Some(etcd) = self.etcd.as_ref() else {
            return;
        };
        let deleted = delete_keys_with_prefix_from_etcd(
            etcd.as_ref(),
            KEY_OP_DEFAULT_RETRY_CNT,
            KEY_OP_DEFAULT_TIMEOUT,
            &self.topology_prefix(),
        );
        if let Err(error) = deleted {
            bg_logger().error("remove topology info failed", &[zap_error(&error)]);
        }
    }

    /// Go `RestartTopology`.
    pub fn restart_topology(&self) -> Result<(), String> {
        self.new_topology_session_and_store_server_info()
    }

    /// Go `ServerInfoSyncLoop`, without the min-start-TS report, which
    /// [`SyncerRunner::start_min_start_ts_reporter`] runs.
    fn server_info_sync_loop(&self, exit: &Context) {
        let exit_ch = exit.done();
        tidb_util::misc::with_recover("domain", "ServerInfoSyncLoop", || {
            while exit.err().is_none() {
                let done = self.done();
                tidb_goruntime::select! {
                    recv(done) -> _ => {
                        // Recheck because select does not prioritize exit when
                        // both channels are ready.
                        if exit.err().is_some() {
                            return;
                        }
                        bg_logger().info("server info syncer need to restart", &[]);
                        match self.restart() {
                            Err(error) => bg_logger().error("server info syncer restart failed", &[zap_error(&error)]),
                            Ok(()) => bg_logger().info("server info syncer restarted", &[]),
                        }
                    }
                    recv(exit_ch) -> _ => return,
                }
            }
        });
        bg_logger().info("server info sync loop exited.", &[]);
    }

    /// Go `TopologySyncLoop`: syncs the topology information periodically.
    fn topology_sync_loop(&self, exit: &Context, refresh: std::time::Duration) {
        let (ticker, exit_ch) = (tidb_goruntime::chan::tick(refresh), exit.done());
        tidb_util::misc::with_recover("domain", "TopologySyncLoop", || {
            while exit.err().is_none() {
                let done = self.topology_done();
                tidb_goruntime::select! {
                    recv(ticker) -> _ => {
                        if let Err(error) = self.store_topology_info() {
                            bg_logger().warn("refresh topology in loop failed", &[zap_error(&error)]);
                        }
                    }
                    recv(done) -> _ => {
                        bg_logger().info("server topology syncer need to restart", &[]);
                        match self.restart_topology() {
                            Err(error) => {
                                bg_logger().warn("server topology syncer restart failed", &[zap_error(&error)]);
                            }
                            Ok(()) => bg_logger().info("server topology syncer restarted", &[]),
                        }
                    }
                    recv(exit_ch) -> _ => return,
                }
            }
        });
        bg_logger().info("topology sync loop exited.", &[]);
    }

    /// Go `cleanupStaleServerAndOwnerInfo`: an entry from a PREVIOUS
    /// instance at this same IP+Port -- one that died without cleanup -- is
    /// deleted so it stops appearing as a live peer, and so is the DDL owner
    /// election key that instance held. A member that only assumes a keyspace
    /// is no process of it, so a matching address says nothing about it.
    /// Best-effort throughout: any failure
    /// leaves startup running, since the stale entries' leases expire on
    /// their own.
    fn cleanup_stale_server_and_owner_info(&self) {
        let Some(etcd) = self.etcd.as_ref() else {
            return;
        };
        let info = self.get_local_server_info();
        if info.static_info.is_assumed() {
            return;
        }
        let all = match get_info(etcd.as_ref(), SERVER_INFORMATION_PATH, KEY_OP_DEFAULT_RETRY_CNT) {
            Ok(all) => all,
            Err(error) => {
                bg_logger().warn("failed to get all server info for stale cleanup", &[zap_error(&error)]);
                return;
            }
        };
        for (id, stale) in all {
            if id == info.static_info.id || stale.static_info.is_assumed() {
                continue;
            }
            if stale.static_info.ip != info.static_info.ip
                || stale.static_info.port != info.static_info.port
            {
                continue;
            }
            bg_logger().info(
                "found stale server info with same IP+Port, cleaning up",
                &[
                    tidb_log::Field::string("staleID", &id),
                    tidb_log::Field::string("ip", &stale.static_info.ip),
                    Field::new("port", Value::U64(stale.static_info.port as u64)),
                ],
            );
            // Delete the stale DDL owner election key whose value matches the stale UUID.
            delete_owner_key_by_id(etcd.as_ref(), DDL_OWNER_KEY, &id);
            // Delete the stale server info.
            let path = server_info_key_path(&id);
            if let Err(error) = delete_key_from_etcd(etcd.as_ref(), KEY_OP_DEFAULT_RETRY_CNT, KEY_OP_DEFAULT_TIMEOUT, &path) {
                bg_logger().warn("failed to delete stale server info", &[tidb_log::Field::string("path", &path), zap_error(&error)]);
            }
        }
    }
}

/// Go `uuid.New().String()`: the random v4 UUID published as the DDL owner ID.
///
/// # Panics
/// Panics if the operating system cannot supply secure random bytes.
#[must_use]
pub fn new_node_id() -> String {
    #[cfg(target_os = "macos")]
    let fill = |bytes: &mut [u8]| security_framework::random::SecRandom::default().copy_bytes(bytes);
    #[cfg(not(target_os = "macos"))]
    let fill = getrandom::fill;

    node_id_with_random(fill)
}

fn node_id_with_random<E: std::fmt::Debug>(
    fill: impl FnOnce(&mut [u8]) -> Result<(), E>,
) -> String {
    let mut bytes = [0; 16];
    fill(&mut bytes).expect("unable to generate a random server ID");
    uuid::Builder::from_random_bytes(bytes).into_uuid().to_string()
}

pub use tidb_stringutil::build_string_from_labels;

/// Go `affinityTableGroupCapabilityForTest`.
static AFFINITY_TABLE_GROUP_CAPABILITY_FOR_TEST: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Go `AffinityTableGroupCapability`: whether this node supports affinity
/// table groups. The feature is incomplete, so only tests can turn it on.
#[must_use]
pub fn affinity_table_group_capability() -> bool {
    tidb_intest::in_test() && AFFINITY_TABLE_GROUP_CAPABILITY_FOR_TEST.load(std::sync::atomic::Ordering::SeqCst)
}

/// Go `SetAffinityTableGroupCapabilityForTest`: the server info built
/// afterwards advertises the affinity table group capability. It returns the
/// restore function.
pub fn set_affinity_table_group_capability_for_test() -> impl Fn() + Send + Sync {
    let old = AFFINITY_TABLE_GROUP_CAPABILITY_FOR_TEST.swap(true, std::sync::atomic::Ordering::SeqCst);
    move || AFFINITY_TABLE_GROUP_CAPABILITY_FOR_TEST.store(old, std::sync::atomic::Ordering::SeqCst)
}

/// Go `getServerInfo` (`syncer.go:481`): this node's own record, read out
/// of the global config at startup.
///
/// Field for field: the ADVERTISE address is the IP a peer will use (not
/// the bind host), the DDL `lease` travels as its configured TEXT, the
/// start timestamp is whole seconds, the labels are cloned, and the
/// version pair is the build's -- `mysql.ServerVersion` and the git hash,
/// NOT the release version (`ToTopologyInfo` is where the release version
/// appears instead; see [`crate::serverinfo`]).
///
/// `Keyspace`/`AssumedKeyspace` stay empty here: keyspaces arrive with the
/// keyspace track, and Go reads them from a global the same way.
#[must_use]
pub fn server_info_from_config(
    id: &str,
    config: &tidb_config::config_tree::config::Config,
    git_hash: &str,
    server_id_getter: Option<Arc<dyn Fn() -> u64 + Send + Sync>>,
    start_timestamp: i64,
) -> ServerInfo {
    let mut info = ServerInfo {
        static_info: crate::serverinfo::StaticInfo {
            id: id.to_owned(),
            ip: config.advertise_address.clone(),
            port: config.port,
            status_port: config.status.status_port,
            lease: config.lease.clone(),
            keyspace: config.keyspace_name.clone(),
            start_timestamp,
            version_info: crate::serverinfo::VersionInfo {
                version: tidb_mysql::runtime_versions().server_version,
                git_hash: git_hash.to_owned(),
            },
            server_id_getter,
            schema_read_only: true,
            gc_affinity_groups: true,
            storage_class_interval: true,
            affinity_table_group: affinity_table_group_capability(),
            ..crate::serverinfo::StaticInfo::default()
        },
        dynamic_info: crate::serverinfo::DynamicInfo {
            labels: config.labels.clone(),
        },
    };
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/domain/serverinfo/mockServerInfo").is_some_and(|value| value.bool()) {
        info.static_info.start_timestamp = 1_282_967_700;
        info.dynamic_info.labels = [("foo".to_owned(), "bar".to_owned())].into_iter().collect();
    }
    info
}

/// The goroutines of Go `ServerInfoSyncLoop` and `TopologySyncLoop`, as one
/// owner.
///
/// Dropping the runner stops both loops and removes this node's entries --
/// Go's `RemoveServerInfo`/`RemoveTopologyInfo` on the shutdown path.
pub struct SyncerRunner {
    syncer: Arc<Syncer>,
    exit: Context,
    cancel: CancelFunc,
    threads: Vec<tidb_goruntime::proc::JoinHandle<()>>,
}

impl SyncerRunner {
    /// Takes both sessions, publishes, and starts the two refresh loops.
    ///
    /// A failure to publish is returned rather than logged: startup has
    /// nothing to keep alive if the first store never landed.
    pub fn start(syncer: Arc<Syncer>) -> Result<Self, String> {
        Self::start_with_refresh(syncer, crate::serverinfo::TOPOLOGY_TIME_TO_REFRESH)
    }

    fn start_with_refresh(syncer: Arc<Syncer>, topology_refresh: std::time::Duration) -> Result<Self, String> {
        syncer.new_session_and_store_server_info()?;
        // Go `InfoSyncer.init` and `Domain.Start`: no topology entry or loop
        // under `skip-register-to-dashboard`.
        let skip_register_to_dashboard =
            tidb_config::config_tree::config::get_global_config().skip_register_to_dashboard;
        if !skip_register_to_dashboard {
            syncer.new_topology_session_and_store_server_info()?;
        }
        let mut runner = Self::start_cross_ks(syncer)?;
        if !skip_register_to_dashboard {
            runner.go("topology-syncer", move |syncer, exit| syncer.topology_sync_loop(exit, topology_refresh))?;
        }
        Ok(runner)
    }

    /// Go `SessionManager` starts `ServerInfoSyncLoop` after registration and
    /// schema initialization. A virtual server does not publish topology.
    pub fn start_cross_ks(syncer: Arc<Syncer>) -> Result<Self, String> {
        let (exit, cancel) = Context::with_cancel(&Context::background());
        let mut runner = Self { syncer, exit, cancel, threads: Vec::with_capacity(3) };
        runner.go("server-info-syncer", |syncer, exit| syncer.server_info_sync_loop(exit))?;
        Ok(runner)
    }

    fn go(&mut self, name: &str, run: impl FnOnce(&Syncer, &Context) + Send + 'static) -> Result<(), String> {
        let (syncer, exit) = (Arc::clone(&self.syncer), self.exit.clone());
        let thread = tidb_goruntime::go::Builder::new()
            .name(name.to_owned())
            .spawn(move || run(&syncer, &exit))
            .map_err(|error| error.to_string())?;
        self.threads.push(thread);
        Ok(())
    }

    /// Installs Go's thirty-second ReportMinStartTS leg after session owners exist.
    /// The closure snapshots owners before asking storage for its current version.
    pub fn start_min_start_ts_reporter(
        &mut self,
        report: impl Fn() -> Result<u64, String> + Send + 'static,
    ) -> Result<(), String> {
        self.go("min-start-ts", move |syncer, exit| {
            while !exit.sleep(std::time::Duration::from_secs(30)) {
                if let Err(error) = report().and_then(|ts| syncer.store_min_start_ts(ts)) {
                    bg_logger().warn("update minStartTS failed", &[zap_error(&error)]);
                }
            }
        })
    }

    /// The syncer these loops refresh, for the reads a caller still wants.
    #[must_use]
    pub fn syncer(&self) -> &Arc<Syncer> {
        &self.syncer
    }
}

impl Drop for SyncerRunner {
    fn drop(&mut self) {
        self.cancel.cancel();
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
        self.syncer.remove_min_start_ts();
        self.syncer.remove_server_info();
        self.syncer.revoke_session();
        if let Some(session) = self.syncer.topology_session() {
            self.syncer.remove_topology_info();
            session.orphan();
        }
    }
}

pub use tidb_go_net::join_host_port;

/// A fixed etcd view holding the server-info entries of `members`, for a
/// syncer whose membership is not this node alone (a keyspace served by
/// other TiDB members, in tests). Writes are accepted and dropped.
pub struct StaticMembers(Vec<(String, Vec<u8>)>);

impl StaticMembers {
    /// The entries `members` would publish.
    ///
    /// # Panics
    ///
    /// A member whose info does not marshal.
    #[must_use]
    pub fn new(members: impl IntoIterator<Item = ServerInfo>) -> Self {
        Self(
            members
                .into_iter()
                .map(|mut info| {
                    let key = server_info_key_path(&info.static_info.id);
                    (key, info.marshal().expect("server info marshals"))
                })
                .collect(),
        )
    }
}

impl LeaseClient for StaticMembers {
    fn lease_grant(&self, _ttl_seconds: i64) -> Result<i64, String> {
        Ok(1)
    }

    fn lease_keep_alive_ttl(&self, _lease: i64) -> Result<i64, String> {
        Ok(60)
    }

    fn lease_revoke(&self, _lease: i64) -> Result<(), String> {
        Ok(())
    }

}

impl EtcdOps for StaticMembers {
    fn put_with_lease(&self, _key: &str, _value: &[u8], _lease: i64) -> Result<(), String> {
        Ok(())
    }

    fn get_prefix(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>, String> {
        Ok(self
            .0
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .cloned()
            .collect())
    }

    fn delete(&self, _key: &str, _timeout: Duration) -> Result<(), String> {
        Ok(())
    }

    fn put(&self, _key: &str, _value: &[u8]) -> Result<(), String> {
        Ok(())
    }

    fn delete_prefix(&self, _prefix: &str, _timeout: Duration) -> Result<(), String> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serverinfo::StaticInfo;

    use std::sync::atomic::{AtomicI64, Ordering};

    #[test]
    fn cluster_lifecycle_batch_min_start_ts_uses_replaced_lease_and_is_removed() {
        let etcd = Arc::new(FakeEtcd::default());
        let mut info = ServerInfo::default();
        info.static_info.id = "minimum".into();
        let syncer = Syncer::new_with_status_endpoint_claim(info, Some(etcd.clone()), false);
        assert!(syncer.store_min_start_ts(123).is_err());
        syncer.new_session_and_store_server_info().unwrap();
        syncer.store_min_start_ts(123).unwrap();
        let key = "/tidb/server/minstartts/minimum";
        let first = etcd.value(key).unwrap();
        assert_eq!(first, (b"123".to_vec(), syncer.session_lease().unwrap()));
        syncer.restart().unwrap();
        syncer.store_min_start_ts(456).unwrap();
        let next = etcd.value(key).unwrap();
        assert_ne!(first.1, next.1);
        assert_eq!(next, (b"456".to_vec(), syncer.session_lease().unwrap()));
        syncer.remove_min_start_ts();
        assert!(etcd.value(key).is_none());
    }

    #[derive(Default)]
    struct FakeEtcd {
        /// Leases the server no longer has.
        expired: Mutex<Vec<i64>>,
        failing_keepalives: AtomicI64,
        /// How many of the next reads, writes and grants fail.
        failures: AtomicI64,
        /// Every delete asked for, with its timeout.
        deletes: Mutex<Vec<(String, Duration)>>,
        keys: Mutex<Vec<(String, Vec<u8>, i64)>>,
        leases: Mutex<Vec<i64>>,
        revoked: Mutex<Vec<i64>>,
        keepalives: Mutex<Vec<i64>>,
        next_lease: Mutex<i64>,
    }

    impl FakeEtcd {
        fn call(&self) -> Result<(), String> {
            match self.failures.try_update(Ordering::SeqCst, Ordering::SeqCst, |left| (left > 0).then(|| left - 1)) {
                Ok(_) => Err("etcd is not ready".to_owned()),
                Err(_) => Ok(()),
            }
        }

        fn value(&self, key: &str) -> Option<(Vec<u8>, i64)> {
            self.keys
                .lock()
                .unwrap()
                .iter()
                .find(|(stored, _, _)| stored == key)
                .map(|(_, value, lease)| (value.clone(), *lease))
        }

        fn seed(&self, key: &str, info: &mut ServerInfo) {
            let bytes = info.marshal().unwrap();
            self.keys.lock().unwrap().push((key.to_owned(), bytes, 0));
        }
    }

    impl tidb_util::etcd::LeaseClient for FakeEtcd {
        fn lease_grant(&self, _ttl_seconds: i64) -> Result<i64, String> {
            self.call()?;
            let mut next = self.next_lease.lock().unwrap();
            *next += 1;
            self.leases.lock().unwrap().push(*next);
            Ok(*next)
        }
        fn lease_keep_alive_ttl(&self, lease: i64) -> Result<i64, String> {
            if self.failing_keepalives.fetch_sub(1, Ordering::SeqCst) > 0 {
                return Err("transport is closing".to_owned());
            }
            self.keepalives.lock().unwrap().push(lease);
            Ok(i64::from(!self.expired.lock().unwrap().contains(&lease)))
        }
        fn lease_revoke(&self, lease: i64) -> Result<(), String> {
            self.revoked.lock().unwrap().push(lease);
            Ok(())
        }
    }

    /// Go `etcd.DeleteKeyFromEtcd`: one delete an attempt, each within the
    /// caller's timeout, until one succeeds.
    #[test]
    fn a_key_is_deleted_in_as_many_attempts_as_asked() {
        let etcd = FakeEtcd::default();
        let attempt = ("k".to_owned(), KEY_OP_DEFAULT_TIMEOUT);
        etcd.failures.store(2, Ordering::SeqCst);
        delete_key_from_etcd(&etcd, 5, KEY_OP_DEFAULT_TIMEOUT, "k").unwrap();
        assert_eq!(*etcd.deletes.lock().unwrap(), vec![attempt.clone(); 3]);
        etcd.failures.store(9, Ordering::SeqCst);
        delete_key_from_etcd(&etcd, 5, KEY_OP_DEFAULT_TIMEOUT, "k").unwrap_err();
        assert_eq!(*etcd.deletes.lock().unwrap(), vec![attempt; 8]);
        delete_key_from_etcd(&etcd, 0, KEY_OP_DEFAULT_TIMEOUT, "k").unwrap();
    }

    /// Go `ddl/util.DeleteKeysWithPrefixFromEtcd`, which a finished DDL
    /// job's versions and a stopped server's topology are deleted with.
    #[test]
    fn a_prefix_is_deleted_in_as_many_attempts_as_asked() {
        let etcd = FakeEtcd::default();
        etcd.put("job/1/a", b"5").unwrap();
        etcd.put("job/12/a", b"6").unwrap();
        etcd.failures.store(4, Ordering::SeqCst);
        delete_keys_with_prefix_from_etcd(&etcd, 5, KEY_OP_DEFAULT_TIMEOUT, "job/1/").unwrap();
        assert_eq!((etcd.value("job/1/a"), etcd.value("job/12/a")), (None, Some((b"6".to_vec(), 0))));
        assert_eq!(*etcd.deletes.lock().unwrap(), vec![("job/1/".to_owned(), KEY_OP_DEFAULT_TIMEOUT); 5]);
        etcd.failures.store(5, Ordering::SeqCst);
        delete_keys_with_prefix_from_etcd(&etcd, 5, KEY_OP_DEFAULT_TIMEOUT, "job/12/").unwrap_err();
        assert!(etcd.value("job/12/a").is_some());
    }

    impl EtcdOps for FakeEtcd {
        fn put_with_lease(&self, key: &str, value: &[u8], lease: i64) -> Result<(), String> {
            self.call()?;
            let mut keys = self.keys.lock().unwrap();
            keys.retain(|(stored, _, _)| stored != key);
            keys.push((key.to_owned(), value.to_vec(), lease));
            Ok(())
        }

        fn get_prefix(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>, String> {
            self.call()?;
            Ok(self
                .keys
                .lock()
                .unwrap()
                .iter()
                .filter(|(key, _, _)| key.starts_with(prefix))
                .map(|(key, value, _)| (key.clone(), value.clone()))
                .collect())
        }

        fn delete(&self, key: &str, timeout: std::time::Duration) -> Result<(), String> {
            self.deletes.lock().unwrap().push((key.to_owned(), timeout));
            self.call()?;
            self.keys
                .lock()
                .unwrap()
                .retain(|(stored, _, _)| stored != key);
            Ok(())
        }

        fn put(&self, key: &str, value: &[u8]) -> Result<(), String> {
            self.put_with_lease(key, value, 0)
        }

        fn delete_prefix(&self, prefix: &str, timeout: Duration) -> Result<(), String> {
            self.deletes.lock().unwrap().push((prefix.to_owned(), timeout));
            self.call()?;
            self.keys
                .lock()
                .unwrap()
                .retain(|(stored, _, _)| !stored.starts_with(prefix));
            Ok(())
        }
    }

    /// Go `TestCrossKeyspaceSyncerPreservesServerStartTime`.
    #[test]
    fn test_cross_keyspace_syncer_preserves_server_start_time() {
        let mut info = info_at("primary", "127.0.0.1", 4000);
        info.static_info.start_timestamp = 1_282_967_700;
        let gauge = tidb_metrics::server::SERVER_INFO.with_label_values(&[
            &tidb_mysql::runtime_versions().tidb_release_version,
            &info.static_info.version_info.git_hash,
        ]);
        let _primary = Syncer::new(info.clone(), None);
        assert_eq!(gauge.get(), info.static_info.start_timestamp);

        // A process that has been running longer than the virtual runtime.
        let earlier = info.static_info.start_timestamp - 60;
        gauge.set(earlier);
        Syncer::new_cross_ks_syncer(info, None, "tenant");
        assert_eq!(gauge.get(), earlier);
    }

    fn info_at(id: &str, ip: &str, port: usize) -> ServerInfo {
        ServerInfo {
            static_info: StaticInfo {
                id: id.to_owned(),
                ip: ip.to_owned(),
                port,
                status_port: port + 6080,
                ..StaticInfo::default()
            },
            ..ServerInfo::default()
        }
    }

    /// The key is Go's `ServerInformationPath/<uuid>`, and the info is
    /// PUT under the session's lease -- never leaseless.
    #[test]
    fn a_session_publishes_the_info_under_its_lease() {
        let etcd = Arc::new(FakeEtcd::default());
        let syncer = Syncer::new(info_at("uuid-1", "10.0.0.1", 4000), Some(etcd.clone()));
        assert_eq!(syncer.server_info_path(), "/tidb/server/info/uuid-1");
        syncer.new_session_and_store_server_info().unwrap();
        let lease = syncer.session_lease().expect("a session was taken");
        let (value, stored_lease) = etcd.value("/tidb/server/info/uuid-1").expect("published");
        assert_eq!(stored_lease, lease, "the entry rides the session's lease");
        let mut decoded = ServerInfo::default();
        decoded.unmarshal(&value).unwrap();
        assert_eq!(decoded.static_info.id, "uuid-1");
        assert_eq!(decoded.static_info.port, 4000);
    }

    /// Without a session there is nothing to attach: a leaseless entry
    /// would outlive the node it claims is running, so the store refuses.
    #[test]
    fn storing_without_a_session_refuses() {
        let etcd = Arc::new(FakeEtcd::default());
        let syncer = Syncer::new(info_at("uuid-1", "10.0.0.1", 4000), Some(etcd.clone()));
        assert!(syncer.store_server_info().is_err());
        assert!(etcd.value("/tidb/server/info/uuid-1").is_none());
    }

    /// Go's stale rule: a previous instance at the SAME IP+Port is
    /// deleted at startup; a peer at another address is untouched, and so
    /// is an entry carrying this node's own id.
    #[test]
    fn startup_cleans_only_the_stale_entry_at_this_address() {
        let etcd = Arc::new(FakeEtcd::default());
        etcd.seed(
            "/tidb/server/info/old-uuid",
            &mut info_at("old-uuid", "10.0.0.1", 4000),
        );
        etcd.seed(
            "/tidb/server/info/peer",
            &mut info_at("peer", "10.0.0.2", 4000),
        );
        etcd.seed(
            "/tidb/server/info/other-port",
            &mut info_at("other-port", "10.0.0.1", 4001),
        );
        let syncer = Syncer::new(info_at("uuid-1", "10.0.0.1", 4000), Some(etcd.clone()));
        syncer.new_session_and_store_server_info().unwrap();
        assert!(etcd.value("/tidb/server/info/old-uuid").is_none());
        assert!(etcd.value("/tidb/server/info/peer").is_some());
        assert!(etcd.value("/tidb/server/info/other-port").is_some());
        assert!(etcd.value("/tidb/server/info/uuid-1").is_some());
    }

    /// Go `cleanupStaleServerAndOwnerInfo`'s two `IsAssumed` checks: an
    /// assumed member at this address stays, and an assumed member deletes
    /// nothing.
    #[test]
    fn startup_cleans_no_assumed_member_and_an_assumed_member_cleans_nothing() {
        let assumed = |id: &str| {
            let mut info = info_at(id, "10.0.0.1", 4000);
            info.static_info.assumed_keyspace = "ks1".to_owned();
            info
        };
        let etcd = Arc::new(FakeEtcd::default());
        etcd.seed("/tidb/server/info/assumed", &mut assumed("assumed"));
        etcd.seed("/tidb/server/info/old-uuid", &mut info_at("old-uuid", "10.0.0.1", 4000));
        let syncer = Syncer::new(assumed("uuid-2"), Some(etcd.clone()));
        syncer.new_session_and_store_server_info().unwrap();
        assert!(etcd.value("/tidb/server/info/old-uuid").is_some());
        let syncer = Syncer::new(info_at("uuid-1", "10.0.0.1", 4000), Some(etcd.clone()));
        syncer.new_session_and_store_server_info().unwrap();
        assert!(etcd.value("/tidb/server/info/assumed").is_some());
        assert!(etcd.value("/tidb/server/info/old-uuid").is_none());
    }

    /// `GetAllServerInfo` keys by the DECODED id, and `GetServerInfoByID`
    /// answers the local info without reading etcd while a missing peer
    /// is an error.
    #[test]
    fn reads_key_by_decoded_id_and_error_on_a_missing_peer() {
        let etcd = Arc::new(FakeEtcd::default());
        etcd.seed(
            "/tidb/server/info/peer",
            &mut info_at("peer", "10.0.0.2", 4000),
        );
        let syncer = Syncer::new(info_at("uuid-1", "10.0.0.1", 4000), Some(etcd.clone()));
        syncer.new_session_and_store_server_info().unwrap();

        let all = syncer.get_all_server_info().unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all["peer"].static_info.ip, "10.0.0.2");
        assert_eq!(all["uuid-1"].static_info.ip, "10.0.0.1");

        assert_eq!(
            syncer.get_server_info_by_id("uuid-1").unwrap().static_info.port,
            4000
        );
        assert_eq!(
            syncer.get_server_info_by_id("peer").unwrap().static_info.ip,
            "10.0.0.2"
        );
        assert!(syncer.get_server_info_by_id("absent").is_err());
    }

    /// An unchanged label set writes NOTHING; a changed one republishes
    /// and only then updates the local copy.
    #[test]
    fn a_label_update_writes_only_when_it_changes_something() {
        let etcd = Arc::new(FakeEtcd::default());
        let syncer = Syncer::new(info_at("uuid-1", "10.0.0.1", 4000), Some(etcd.clone()));
        syncer.new_session_and_store_server_info().unwrap();
        let (published, _) = etcd.value("/tidb/server/info/uuid-1").unwrap();

        syncer.update_server_label(&HashMap::new()).unwrap();
        assert_eq!(
            etcd.value("/tidb/server/info/uuid-1").unwrap().0,
            published,
            "an empty label set changes nothing"
        );

        syncer
            .update_server_label(&HashMap::from([("zone".to_owned(), "east".to_owned())]))
            .unwrap();
        let (updated, _) = etcd.value("/tidb/server/info/uuid-1").unwrap();
        assert_ne!(updated, published);
        let mut decoded = ServerInfo::default();
        decoded.unmarshal(&updated).unwrap();
        assert_eq!(decoded.dynamic_info.labels["zone"], "east");
        assert_eq!(
            syncer.get_local_server_info().dynamic_info.labels["zone"],
            "east",
            "the local copy follows the successful PUT"
        );

        // Re-applying the same value is not a change.
        let before = etcd.keys.lock().unwrap().len();
        syncer
            .update_server_label(&HashMap::from([("zone".to_owned(), "east".to_owned())]))
            .unwrap();
        assert_eq!(etcd.keys.lock().unwrap().len(), before);
    }

    /// Shutdown deletes the entry and revokes the lease; a restart takes
    /// a NEW lease and republishes under it.
    #[test]
    fn shutdown_removes_the_entry_and_restart_takes_a_new_lease() {
        let etcd = Arc::new(FakeEtcd::default());
        let syncer = Syncer::new(info_at("uuid-1", "10.0.0.1", 4000), Some(etcd.clone()));
        syncer.new_session_and_store_server_info().unwrap();
        let first = syncer.session_lease().unwrap();
        syncer.remove_server_info();
        assert!(etcd.value("/tidb/server/info/uuid-1").is_none());
        assert!(etcd.revoked.lock().unwrap().is_empty());
        syncer.revoke_session();
        assert_eq!(etcd.revoked.lock().unwrap().as_slice(), &[first]);

        syncer.restart().unwrap();
        let second = syncer.session_lease().unwrap();
        assert_ne!(second, first);
        assert_eq!(etcd.value("/tidb/server/info/uuid-1").unwrap().1, second);
    }

    /// The topology pair: `/info` carries the topology JSON with NO
    /// lease, `/ttl` carries a nanosecond timestamp UNDER the topology
    /// session's lease, and that session is distinct from the
    /// server-info one.
    #[test]
    fn topology_stores_a_leaseless_info_and_a_leased_ttl() {
        let etcd = Arc::new(FakeEtcd::default());
        let syncer = Syncer::new(info_at("uuid-1", "10.0.0.1", 4000), Some(etcd.clone()));
        syncer.new_session_and_store_server_info().unwrap();
        let info_lease = syncer.session_lease().unwrap();
        syncer.new_topology_session_and_store_server_info().unwrap();
        let topology_lease = syncer.topology_session_lease().unwrap();
        assert_ne!(
            topology_lease, info_lease,
            "the topology session is its own session"
        );

        let (info_value, stored_lease) = etcd.value("/topology/tidb/10.0.0.1:4000/info").unwrap();
        assert_eq!(
            stored_lease, 0,
            "Go stores the topology info WITHOUT a lease"
        );
        let decoded: TopologyInfo = serde_json::from_slice(&info_value).unwrap();
        // Go's TopologyInfo reports the STATUS port, not the SQL port
        // the key is addressed by.
        assert_eq!(decoded.ip, "10.0.0.1");
        assert_eq!(
            decoded.status_port, 10080,
            "the topology record carries the STATUS port"
        );

        let (ttl_value, ttl_lease) = etcd.value("/topology/tidb/10.0.0.1:4000/ttl").unwrap();
        assert_eq!(
            ttl_lease, topology_lease,
            "the ttl rides the topology lease"
        );
        let nanos: u128 = String::from_utf8(ttl_value).unwrap().parse().unwrap();
        assert!(nanos > 0, "the ttl value is a nanosecond timestamp");
    }

    /// A refresh rewrites only the `/ttl` key, and refuses outright when
    /// no topology session is held (the leaseless write would never
    /// expire).
    #[test]
    fn a_ttl_refresh_needs_its_session_and_leaves_the_info_alone() {
        let etcd = Arc::new(FakeEtcd::default());
        let syncer = Syncer::new(info_at("uuid-1", "10.0.0.1", 4000), Some(etcd.clone()));
        assert!(syncer.update_topology_aliveness().is_err());

        syncer.new_topology_session_and_store_server_info().unwrap();
        let (info_before, _) = etcd.value("/topology/tidb/10.0.0.1:4000/info").unwrap();
        let (ttl_before, _) = etcd.value("/topology/tidb/10.0.0.1:4000/ttl").unwrap();
        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(2));
        syncer.update_topology_aliveness().unwrap();
        let (info_after, _) = etcd.value("/topology/tidb/10.0.0.1:4000/info").unwrap();
        let (ttl_after, _) = etcd.value("/topology/tidb/10.0.0.1:4000/ttl").unwrap();
        assert_eq!(info_before, info_after, "a refresh does not rewrite /info");
        assert_ne!(ttl_before, ttl_after, "the refreshed ttl is a newer stamp");
    }

    /// `GetAllTiDBTopology` reads the `/info` keys ONLY -- a `/ttl`
    /// sibling under the same prefix is not a topology record.
    #[test]
    fn topology_reads_skip_the_ttl_siblings() {
        let etcd = Arc::new(FakeEtcd::default());
        let syncer = Syncer::new(info_at("uuid-1", "10.0.0.1", 4000), Some(etcd.clone()));
        syncer.new_topology_session_and_store_server_info().unwrap();
        let peer = Syncer::new(info_at("uuid-2", "10.0.0.2", 4000), Some(etcd.clone()));
        peer.new_topology_session_and_store_server_info().unwrap();

        let mut topologies = syncer.get_all_tidb_topology().unwrap();
        topologies.sort_by(|left, right| left.ip.cmp(&right.ip));
        assert_eq!(topologies.len(), 2, "two /info keys, four keys in total");
        assert_eq!(topologies[0].ip, "10.0.0.1");
        assert_eq!(topologies[1].ip, "10.0.0.2");
    }

    /// Shutdown removes the WHOLE topology prefix: the leaseless `/info`
    /// has nothing to expire it, so a surviving key would advertise a
    /// dead deployment forever. A peer's prefix is untouched.
    #[test]
    fn removing_topology_takes_the_whole_prefix() {
        let etcd = Arc::new(FakeEtcd::default());
        let syncer = Syncer::new(info_at("uuid-1", "10.0.0.1", 4000), Some(etcd.clone()));
        syncer.new_topology_session_and_store_server_info().unwrap();
        let peer = Syncer::new(info_at("uuid-2", "10.0.0.2", 4000), Some(etcd.clone()));
        peer.new_topology_session_and_store_server_info().unwrap();

        syncer.remove_topology_info();
        assert!(etcd.value("/topology/tidb/10.0.0.1:4000/info").is_none());
        assert!(etcd.value("/topology/tidb/10.0.0.1:4000/ttl").is_none());
        assert!(etcd.value("/topology/tidb/10.0.0.2:4000/info").is_some());
        assert!(etcd.value("/topology/tidb/10.0.0.2:4000/ttl").is_some());
    }

    /// Go's `net.JoinHostPort` brackets a literal IPv6 host, which is
    /// visible in the topology key itself.
    #[test]
    fn an_ipv6_host_is_bracketed_in_the_topology_key() {
        assert_eq!(join_host_port("10.0.0.1", 4000), "10.0.0.1:4000");
        assert_eq!(join_host_port("::1", 4000), "[::1]:4000");
        let etcd = Arc::new(FakeEtcd::default());
        let syncer = Syncer::new(info_at("uuid-1", "::1", 4000), Some(etcd.clone()));
        assert_eq!(syncer.topology_prefix(), "/topology/tidb/[::1]:4000");
        syncer.new_topology_session_and_store_server_info().unwrap();
        assert!(etcd.value("/topology/tidb/[::1]:4000/info").is_some());
    }

    /// The runner publishes both halves at start, keeps the server-info
    /// lease alive on its own cadence, rewrites the topology stamp on
    /// its own, and removes BOTH entries when dropped.
    #[test]
    fn the_runner_refreshes_both_halves_and_cleans_up_on_drop() {
        let etcd = Arc::new(FakeEtcd::default());
        let syncer = Arc::new(Syncer::new(
            info_at("uuid-1", "10.0.0.1", 4000),
            Some(etcd.clone()),
        ));
        let runner =
            SyncerRunner::start_with_refresh(Arc::clone(&syncer), std::time::Duration::from_millis(20)).unwrap();
        assert!(etcd.value("/tidb/server/info/uuid-1").is_some());
        assert!(etcd.value("/topology/tidb/10.0.0.1:4000/info").is_some());
        let (first_ttl, _) = etcd.value("/topology/tidb/10.0.0.1:4000/ttl").unwrap();

        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(150));
        assert!(
            !etcd.keepalives.lock().unwrap().is_empty(),
            "the server-info lease is kept alive"
        );
        let (later_ttl, topology_lease) = etcd.value("/topology/tidb/10.0.0.1:4000/ttl").unwrap();
        assert!(
            etcd.keepalives.lock().unwrap().contains(&topology_lease),
            "Go topology concurrency.Session renews its lease independently of TTL key writes"
        );
        assert_ne!(first_ttl, later_ttl, "the topology stamp is refreshed");

        drop(runner);
        assert!(etcd.value("/tidb/server/info/uuid-1").is_none());
        assert!(etcd.value("/topology/tidb/10.0.0.1:4000/info").is_none());
        assert!(etcd.value("/topology/tidb/10.0.0.1:4000/ttl").is_none());
    }

    /// Go's `Done` case: a lost lease
    /// makes the loop take a NEW session and republish, rather than
    /// leaving this node invisible to its peers.
    #[test]
    fn a_lost_lease_restarts_the_session_and_republishes() {
        let etcd = Arc::new(FakeEtcd::default());
        let syncer = Arc::new(Syncer::new(
            info_at("uuid-1", "10.0.0.1", 4000),
            Some(etcd.clone()),
        ));
        let runner = SyncerRunner::start(Arc::clone(&syncer)).unwrap();
        let first = syncer.session_lease().unwrap();

        // The lease is gone, and the entry with it -- what etcd does when
        // a session expires.
        etcd.expired.lock().unwrap().push(first);
        etcd.delete("/tidb/server/info/uuid-1", KEY_OP_DEFAULT_TIMEOUT).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let lease = loop {
            if let Some((_, lease)) = etcd.value("/tidb/server/info/uuid-1") {
                break lease;
            }
            assert!(std::time::Instant::now() < deadline, "the entry is not republished");
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(5));
        };
        assert_ne!(lease, first, "the restart takes a fresh lease");
        assert_eq!(syncer.session_lease(), Some(lease));
        drop(runner);
    }

    /// An etcd that answers no keepalive for a moment costs no session, as
    /// `clientv3` keeps trying for a whole TTL.
    #[test]
    fn a_failed_keepalive_keeps_the_session() {
        let etcd = Arc::new(FakeEtcd::default());
        etcd.failing_keepalives.store(1, Ordering::Release);
        let syncer = Syncer::new(info_at("uuid-1", "10.0.0.1", 4000), Some(etcd.clone()));
        syncer.new_session_and_store_server_info().unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while etcd.keepalives.lock().unwrap().is_empty() {
            assert!(std::time::Instant::now() < deadline);
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(5));
        }
        assert_eq!(syncer.done().try_recv(), Err(tidb_goruntime::chan::TryRecvError::Empty));
    }

    /// Go retries each read, write and session of the syncer.
    #[test]
    fn every_etcd_call_is_retried() {
        let etcd = Arc::new(FakeEtcd::default());
        let syncer = Syncer::new(info_at("uuid-1", "10.0.0.1", 4000), Some(etcd.clone()));
        etcd.failures.store(1, Ordering::Release);
        syncer.new_session_and_store_server_info().unwrap();
        assert_eq!(etcd.failures.load(Ordering::Acquire), 0);
        for call in [
            &(|| syncer.update_server_label(&HashMap::from([("zone".to_owned(), "east".to_owned())]))) as &dyn Fn() -> _,
            &|| syncer.get_all_server_info().map(drop),
            &|| syncer.new_topology_session_and_store_server_info(),
            &|| syncer.store_min_start_ts(1),
        ] {
            etcd.failures.store(1, Ordering::Release);
            call().unwrap();
            assert_eq!(etcd.failures.load(Ordering::Acquire), 0);
        }
        etcd.failures.store(1, Ordering::Release);
        syncer.remove_server_info();
        assert!(etcd.value("/tidb/server/info/uuid-1").is_none());
    }

    /// Go `getServerInfo` maps the config field for field: the record
    /// carries the ADVERTISE address (what a peer dials), not the bind
    /// host, and the DDL lease travels as its configured TEXT.
    ///
    /// The version pair is the build's `mysql.ServerVersion`; the RELEASE
    /// version appears only in `ToTopologyInfo`, which is Go's own
    /// asymmetry between the two records.
    #[test]
    fn server_info_reads_the_config_field_for_field() {
        let mut config = tidb_config::config_tree::config::Config::default();
        config.host = "0.0.0.0".to_owned();
        config.advertise_address = "10.0.0.7".to_owned();
        config.port = 4001;
        config.status.status_port = 10081;
        config.lease = "45s".to_owned();
        config.labels = HashMap::from([("zone".to_owned(), "east".to_owned())]);

        let info = server_info_from_config("uuid-9", &config, "deadbeef", None, 1_282_967_700);
        assert_eq!(info.static_info.id, "uuid-9");
        assert_eq!(
            info.static_info.ip, "10.0.0.7",
            "the record carries the advertise address, not the bind host"
        );
        assert_eq!(info.static_info.port, 4001);
        assert_eq!(info.static_info.status_port, 10081);
        assert_eq!(info.static_info.lease, "45s");
        assert_eq!(info.static_info.start_timestamp, 1_282_967_700);
        assert_eq!(info.static_info.version_info.git_hash, "deadbeef");
        assert_eq!(
            info.static_info.version_info.version,
            tidb_mysql::runtime_versions().server_version
        );
        assert_eq!(info.dynamic_info.labels["zone"], "east");
        assert!(
            info.static_info.keyspace.is_empty(),
            "keyspaces arrive with their own track"
        );

        // The topology record derived from it reports the RELEASE version
        // and the STATUS port -- a different pair from the info above.
        let topology = info.to_topology_info();
        assert_eq!(
            topology.version_info.version,
            tidb_mysql::runtime_versions().tidb_release_version
        );
        assert_eq!(topology.status_port, 10081);
        assert_eq!(topology.ip, "10.0.0.7");
    }

    #[test]
    #[should_panic(expected = "unable to generate a random server ID")]
    fn a_node_id_requires_fresh_entropy() {
        node_id_with_random(|_| Err("random source unavailable"));
    }

    /// Go's uuid v4 layout is observable through `TIDB_SERVERS_INFO.DDL_ID`
    /// and through the stale-entry match, so the shape is pinned: 36
    /// characters, dashes in the RFC 4122 positions, version nibble `4`,
    /// variant in `8..=b`, and a fresh value per call.
    #[test]
    fn a_node_id_has_gos_uuid_v4_shape() {
        let id = new_node_id();
        assert_eq!(id.len(), 36, "{id}");
        let parts: Vec<&str> = id.split('-').collect();
        assert_eq!(
            parts.iter().map(|p| p.len()).collect::<Vec<_>>(),
            [8, 4, 4, 4, 12],
            "{id}"
        );
        assert!(
            id.chars().all(|c| c == '-' || c.is_ascii_hexdigit()),
            "{id}"
        );
        assert_eq!(parts[2].as_bytes()[0], b'4', "version nibble: {id}");
        assert!(
            matches!(parts[3].as_bytes()[0], b'8' | b'9' | b'a' | b'b'),
            "variant bits: {id}"
        );
        assert_ne!(new_node_id(), id, "each call mints a fresh id");
    }

    /// Go `BuildStringFromLabels`: sorted keys, `k=v` joined by commas, and
    /// an empty map renders empty rather than leaving a separator behind.
    #[test]
    fn labels_render_in_sorted_key_order() {
        assert_eq!(build_string_from_labels(&HashMap::new()), "");
        assert_eq!(
            build_string_from_labels(&HashMap::from([("z".to_owned(), "1".to_owned())])),
            "z=1"
        );
        assert_eq!(
            build_string_from_labels(&HashMap::from([
                ("zone".to_owned(), "east".to_owned()),
                ("dc".to_owned(), "one".to_owned()),
                ("rack".to_owned(), "r2".to_owned()),
            ])),
            "dc=one,rack=r2,zone=east"
        );
    }

    /// Go capture `zzprobe/o15_serverinfo.TestCrossKSRemoveAndRevoke` and
    /// `crossks.TestManager`'s "close removes virtual server info" assertion.
    #[test]
    fn test_cross_ks_remove_and_revoke() {
        let etcd=Arc::new(FakeEtcd::default());
        let syncer=Arc::new(Syncer::new_cross_ks_syncer(info_at("virtual", "10.0.0.1",4000),Some(etcd.clone()),"target"));
        syncer.new_session_and_store_server_info().unwrap();
        let lease=syncer.session_lease().unwrap();
        assert!(etcd.value("/tidb/server/info/virtual").is_some());
        syncer.remove_server_info();
        assert!(etcd.value("/tidb/server/info/virtual").is_none());
        assert!(etcd.revoked.lock().unwrap().is_empty());
        syncer.revoke_session();
        assert_eq!(*etcd.revoked.lock().unwrap(),vec![lease]);
        syncer.restart().unwrap();
        let current=syncer.session_lease().unwrap();
        let runner=SyncerRunner::start_cross_ks(syncer.clone()).unwrap();
        assert!(syncer.topology_session_lease().is_none());
        drop(runner);
        assert!(etcd.value("/tidb/server/info/virtual").is_none());
        assert_eq!(*etcd.revoked.lock().unwrap(),vec![lease,current]);
    }

    /// Go's `etcdCli == nil` deployment: nothing is published, and the
    /// reads answer from the local info alone.
    #[test]
    fn without_a_client_every_write_is_a_noop() {
        let syncer = Syncer::new(info_at("uuid-1", "10.0.0.1", 4000), None);
        syncer.new_session_and_store_server_info().unwrap();
        assert!(syncer.session_lease().is_none());
        syncer.store_server_info().unwrap();
        assert!(syncer.done().try_recv().is_err());
        syncer.remove_server_info();
        syncer.new_topology_session_and_store_server_info().unwrap();
        syncer.update_topology_aliveness().unwrap();
        syncer.remove_topology_info();
        assert!(syncer.get_all_tidb_topology().unwrap().is_empty());
        let all = syncer.get_all_server_info().unwrap();
        assert_eq!(all.len(), 1);
        assert!(all.contains_key("uuid-1"));
        assert_eq!(
            syncer.get_server_info_by_id("anything").unwrap().static_info.id,
            "uuid-1",
            "with no client every id answers the local info"
        );
    }
    /// Go `getServerInfo`'s `mockServerInfo` (Go `TestTopology`): a fixed
    /// start time and `foo=bar` labels.
    #[test]
    fn mock_server_info_fixes_the_start_time_and_labels() {
        let _guard = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/domain/serverinfo/mockServerInfo", "return(true)");
        let config = tidb_config::config_tree::config::Config::default();
        let info = server_info_from_config("1", &config, "", None, 0);
        assert_eq!(info.static_info.start_timestamp, 1_282_967_700);
        assert_eq!(info.dynamic_info.labels, HashMap::from([("foo".to_owned(), "bar".to_owned())]));
        assert!(info.static_info.schema_read_only);
        assert!(info.static_info.gc_affinity_groups);
        assert!(info.static_info.storage_class_interval);
        assert!(!info.static_info.affinity_table_group);
    }

    /// Go `TestAssumedServerInfoSyncer`.
    #[test]
    fn test_assumed_server_info_syncer() {
        let mut config = tidb_config::config_tree::config::Config::default();
        config.keyspace_name = "SYSTEM".into();
        let info = server_info_from_config("1", &config, "", Some(Arc::new(|| 1)), 0);
        let current = Syncer::new(info.clone(), None).get_local_server_info();
        assert!(!current.static_info.is_assumed());
        assert_eq!(current.static_info.keyspace, "SYSTEM");
        assert!(current.static_info.assumed_keyspace.is_empty());
        let mut target = Syncer::new_cross_ks_syncer(info, None, "ks1").get_local_server_info();
        assert!(target.static_info.is_assumed());
        assert_eq!(target.static_info.keyspace, "SYSTEM");
        assert_eq!(target.static_info.assumed_keyspace, "ks1");
        let mut decoded = ServerInfo::default();
        decoded.unmarshal(&target.marshal().unwrap()).unwrap();
        assert_eq!(decoded.static_info.id, target.static_info.id);
        assert_eq!(decoded.static_info.keyspace, target.static_info.keyspace);
        assert_eq!(decoded.static_info.assumed_keyspace, target.static_info.assumed_keyspace);
        assert_eq!(decoded.static_info.json_server_id, 1);
    }

    /// Go `InfoSyncer.getEtcdClientForMinStartTS`, with the scope decision
    /// captured by `zzprobe/o15_store.TestKeyspaceGCNamespace`.
    #[test]
    fn test_keyspace_gc_namespace() {
        for keyspace_level in [false, true] {
            let scoped = Arc::new(FakeEtcd::default());
            let unprefixed = Arc::new(FakeEtcd::default());
            let mut info = ServerInfo::default();
            info.static_info.id = "minimum".into();
            let client: Arc<dyn EtcdOps> = if keyspace_level { scoped.clone() } else { unprefixed.clone() };
            let syncer = Syncer::new_with_status_endpoint_claim(info, Some(scoped.clone()), false)
                .with_min_start_ts_etcd(Some(client));
            syncer.new_session_and_store_server_info().unwrap();
            syncer.store_min_start_ts(123).unwrap();
            let key = "/tidb/server/minstartts/minimum";
            assert_eq!(scoped.value(key).is_some(), keyspace_level);
            assert_eq!(unprefixed.value(key).is_some(), !keyspace_level);
            assert!(scoped.value("/tidb/server/info/minimum").is_some());
            assert!(unprefixed.value("/tidb/server/info/minimum").is_none());
            syncer.remove_min_start_ts();
            assert!(scoped.value(key).is_none());
            assert!(unprefixed.value(key).is_none());
        }
    }

}
