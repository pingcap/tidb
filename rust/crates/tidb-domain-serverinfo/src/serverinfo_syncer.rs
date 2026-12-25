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
//! `info.go` is ported whole in [`crate::serverinfo`]: its six constants,
//! five types, and all six methods (`IsAssumed`, both `Clone`s,
//! `Marshal`, `Unmarshal`, `ToTopologyInfo`) with the two wire quirks the
//! model documents. `syncer.go`'s functions are ported here except three,
//! each waiting on a seam this port does not have yet -- named rather
//! than silently dropped:
//!
//! * `NewCrossKSSyncer` -- keyspaces, which arrive with their own track.
//!   `Keyspace`/`AssumedKeyspace` stay empty for the same reason.
//! * `Done`/`TopologyDone`, which are channels over a `concurrency.Session`
//!   object this port has no counterpart for; see the mapping under
//!   [`SyncerRunner`].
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
use tidb_goruntime::sync::Mutex;

use crate::serverinfo::{
    ServerInfo, TopologyInfo, SERVER_INFORMATION_PATH, TOPOLOGY_INFORMATION_PATH,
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

/// Go `owner.DeleteOwnerKeyByID`: deletes the campaign key under
/// `owner_path` whose owner ID is `id`.
fn delete_owner_key_by_id(etcd: &dyn EtcdOps, owner_path: &str, id: &str) {
    let entries = match etcd.get_prefix(&format!("{owner_path}/")) {
        Ok(entries) => entries,
        Err(error) => {
            tracing::warn!(owner_path, %error, "failed to get owner keys for stale cleanup");
            return;
        }
    };
    if let Some((key, _)) = entries
        .iter()
        .find(|(_, value)| tidb_owner::split_owner_values(value).0 == id.as_bytes())
    {
        tracing::info!(key = %key, stale_id = id, "deleting stale owner key");
        if let Err(error) = etcd.delete(key) {
            tracing::warn!(key = %key, %error, "failed to delete stale owner key");
        }
    }
}

/// Go `pkg/ddl/util.SessionTTL`: the server-info session's TTL, seconds.
pub const SESSION_TTL_SECONDS: i64 = tidb_ddl_util::SESSION_TTL;

/// The etcd calls this syncer makes, as a seam.
///
/// Every method mirrors one `clientv3` call Go's syncer issues. The
/// production implementation is `tidb_pd_client::etcd::EtcdClient`; the
/// tests below use a fake.
pub trait EtcdOps: Send + Sync {
    /// Create-revision-zero transaction used to claim a numeric server ID.
    fn create_if_absent_with_lease(
        &self,
        _key: &str,
        _value: &[u8],
        _lease: i64,
    ) -> Result<bool, String> {
        Err("leased create transaction is unavailable".to_owned())
    }
    /// Lease keepalive retaining the server's TTL-zero expiration signal.
    fn lease_keep_alive_ttl(&self, lease: i64) -> Result<i64, String> {
        self.lease_keep_alive_once(lease).map(|()| 1)
    }
    /// `Lease.LeaseGrant`, answering the granted lease id.
    fn lease_grant(&self, ttl_seconds: i64) -> Result<i64, String>;
    /// One `Lease.LeaseKeepAlive` round.
    fn lease_keep_alive_once(&self, lease: i64) -> Result<(), String>;
    /// `Lease.LeaseRevoke`.
    fn lease_revoke(&self, lease: i64) -> Result<(), String>;
    /// `KV.Put` with a lease attached.
    fn put_with_lease(&self, key: &str, value: &[u8], lease: i64) -> Result<(), String>;
    /// Go ddl/util.PutKVToEtcd: bounded attempts with the source retry interval.
    fn put_with_lease_retry(
        &self,
        key: &str,
        value: &[u8],
        lease: i64,
        retries: usize,
    ) -> Result<(), String> {
        let mut result = Ok(());
        for _ in 0..retries {
            result = self.put_with_lease(key, value, lease);
            if result.is_ok() {
                return result;
            }
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(30));
        }
        result
    }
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
    /// `KV.DeleteRange` of one key.
    fn delete(&self, key: &str) -> Result<(), String>;
    /// `KV.Put` with NO lease -- the topology `/info` key's spelling.
    fn put(&self, key: &str, value: &[u8]) -> Result<(), String>;
    /// `KV.DeleteRange` over `[prefix, prefix+1)`.
    fn delete_prefix(&self, prefix: &str) -> Result<(), String>;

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
    /// The session's lease, or `None` before `new_session_and_store_server_info`.
    session: Mutex<Option<i64>>,
    /// The TOPOLOGY session's lease: a separate session with its own TTL,
    /// exactly as Go keeps `topologySession` beside `session`.
    topology_session: Mutex<Option<i64>>,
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
        Self::new(info, etcd)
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
        etcd.put_with_lease_retry(
            &key,
            value.as_bytes(),
            lease,
            crate::serverinfo::KEY_OP_DEFAULT_RETRY_CNT,
        )
    }

    /// Go RemoveMinStartTS, after the reporting worker has stopped.
    pub fn remove_min_start_ts(&self) {
        if let Some(etcd) = &self.min_start_ts_etcd {
            let key = format!(
                "/tidb/server/minstartts/{}",
                self.get_local_server_info().static_info.id
            );
            if let Err(error) = etcd.delete(&key) {
                tracing::warn!(%error, "remove min start TS failed");
            }
        }
    }

    /// The etcd key this node publishes itself under.
    #[must_use]
    pub fn server_info_path(&self) -> &str {
        &self.server_info_path
    }

    /// Go `GetLocalServerInfo`.
    #[must_use]
    pub fn get_local_server_info(&self) -> ServerInfo {
        self.info.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// The session's lease id, once one is held.
    #[must_use]
    pub fn session_lease(&self) -> Option<i64> {
        *self.session.lock().unwrap_or_else(|e| e.into_inner())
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
        self.cleanup_stale_server_info();
        let lease = etcd.lease_grant(SESSION_TTL_SECONDS)?;
        *self.session.lock().unwrap_or_else(|e| e.into_inner()) = Some(lease);
        let claim = self.endpoint_claim.acquire(etcd.as_ref(), lease);
        self.endpoint_claim.report(&claim);
        *self
            .last_endpoint_claim
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(claim);
        if let Err(error) = self.store_server_info() {
            // Go's failed-registration path orphans and revokes the lease and
            // conditionally removes any claim created under that lease.
            let _ = self.endpoint_claim.remove(etcd.as_ref(), lease);
            let _ = etcd.lease_revoke(lease);
            return Err(error);
        }
        Ok(())
    }

    /// Go `StoreServerInfo`: the marshaled info PUT under the session's
    /// lease. `Marshal` reads the server-id getter first, so the published
    /// bytes carry this node's CURRENT server id.
    pub fn store_server_info(&self) -> Result<(), String> {
        let Some(etcd) = self.etcd.as_ref() else {
            return Ok(());
        };
        let Some(lease) = self.session_lease() else {
            return Err("[info-syncer] no session to store server info under".to_owned());
        };
        let bytes = {
            let mut info = self.info.lock().unwrap_or_else(|e| e.into_inner());
            info.marshal().map_err(|error| error.to_string())?
        };
        etcd.put_with_lease_retry(
            &self.server_info_path,
            &bytes,
            lease,
            crate::serverinfo::KEY_OP_DEFAULT_RETRY_CNT,
        )
    }

    /// Go `Restart`: a fresh session and a republish, which is what a
    /// session whose lease expired needs.
    pub fn restart(&self) -> Result<(), String> {
        self.new_session_and_store_server_info()
    }

    /// One keepalive round for the session's lease.
    pub fn keep_alive_once(&self) -> Result<(), String> {
        let Some(etcd) = self.etcd.as_ref() else {
            return Ok(());
        };
        let Some(lease) = self.session_lease() else {
            return Ok(());
        };
        etcd.lease_keep_alive_once(lease)
    }

    /// Renews the independent topology session, as Go concurrency.Session does.
    pub fn keep_topology_alive_once(&self) -> Result<(), String> {
        let Some(etcd) = self.etcd.as_ref() else {
            return Ok(());
        };
        let lease = *self
            .topology_session
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        match lease {
            Some(lease) => etcd.lease_keep_alive_once(lease),
            None => Ok(()),
        }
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
        let Some(lease) = self.session_lease() else {
            return Err("[info-syncer] no session to store server info under".to_owned());
        };
        let bytes = candidate.marshal().map_err(|error| error.to_string())?;
        self.etcd.as_ref().expect("checked above").put_with_lease(
            &self.server_info_path,
            &bytes,
            lease,
        )?;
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
            let info = self.get_local_server_info();
            return Ok(HashMap::from([(info.static_info.id.clone(), info)]));
        };
        let entries = etcd.get_prefix(SERVER_INFORMATION_PATH)?;
        decode_entries(&entries)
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
        let entries = etcd.get_prefix(&key)?;
        decode_entries(&entries)?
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
            let _ = self.endpoint_claim.remove(etcd.as_ref(), lease);
        }
        let _ = etcd.delete(&self.server_info_path);
    }

    /// Go `Syncer.RevokeSession`: stop renewal and revoke the server-info lease.
    /// Call after stopping the server-info loop, which can otherwise restart it.
    pub fn revoke_session(&self) {
        let Some(etcd) = self.etcd.as_ref() else { return; };
        if let Some(lease) = self.session_lease() {
            let _ = etcd.lease_revoke(lease);
        }
    }

    /// The topology session's lease, once one is held.
    #[must_use]
    pub fn topology_session_lease(&self) -> Option<i64> {
        *self
            .topology_session
            .lock()
            .unwrap_or_else(|e| e.into_inner())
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
        let lease = etcd.lease_grant(TOPOLOGY_SESSION_TTL as i64)?;
        *self
            .topology_session
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(lease);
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
        etcd.put(&format!("{prefix}/info"), &bytes)?;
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
        etcd.put_with_lease(
            &format!("{}/ttl", self.topology_prefix()),
            nanos.to_string().as_bytes(),
            lease,
        )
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
        let _ = etcd.delete_prefix(&self.topology_prefix());
        if let Some(lease) = self.topology_session_lease() {
            let _ = etcd.lease_revoke(lease);
        }
    }

    /// Go `RestartTopology`.
    pub fn restart_topology(&self) -> Result<(), String> {
        self.new_topology_session_and_store_server_info()
    }

    /// Go `cleanupStaleServerAndOwnerInfo`: an entry from a PREVIOUS
    /// instance at this same IP+Port -- one that died without cleanup -- is
    /// deleted so it stops appearing as a live peer, and so is the DDL owner
    /// election key that instance held. Best-effort throughout: any failure
    /// leaves startup running, since the stale entries' leases expire on
    /// their own.
    fn cleanup_stale_server_info(&self) {
        let Some(etcd) = self.etcd.as_ref() else {
            return;
        };
        let info = self.get_local_server_info();
        let Ok(entries) = etcd.get_prefix(SERVER_INFORMATION_PATH) else {
            return;
        };
        let Ok(all) = decode_entries(&entries) else {
            return;
        };
        for (id, stale) in all {
            if id == info.static_info.id {
                continue;
            }
            if stale.static_info.ip != info.static_info.ip
                || stale.static_info.port != info.static_info.port
            {
                continue;
            }
            tracing::info!(stale_id = %id, ip = %stale.static_info.ip, port = stale.static_info.port, "found stale server info with same IP+Port, cleaning up");
            // Delete the stale DDL owner election key whose value matches the stale UUID.
            delete_owner_key_by_id(etcd.as_ref(), DDL_OWNER_KEY, &id);
            // Delete the stale server info.
            let _ = etcd.delete(&server_info_key_path(&id));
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

/// How often each loop ticks. Go's own intervals are the defaults; the
/// tests below shorten them, which is the only reason this is a struct
/// rather than two constants.
#[derive(Clone, Copy, Debug)]
pub struct SyncIntervals {
    /// How often the server-info session's lease is refreshed. Go has no
    /// explicit constant: `concurrency.Session`'s keepalive runs at the
    /// lease's own cadence, so half the TTL is the port's spelling of
    /// "comfortably before it expires".
    pub keep_alive: std::time::Duration,
    /// Go `TopologyTimeToRefresh` (30s): how often the topology record and
    /// its ttl stamp are rewritten.
    pub topology_refresh: std::time::Duration,
}

impl Default for SyncIntervals {
    fn default() -> Self {
        Self {
            keep_alive: std::time::Duration::from_secs(SESSION_TTL_SECONDS as u64 / 2),
            topology_refresh: crate::serverinfo::TOPOLOGY_TIME_TO_REFRESH,
        }
    }
}

/// Go `ServerInfoSyncLoop` + `TopologySyncLoop`, as one owner.
///
/// # Go's `Done` channel, here
///
/// Go selects on `session.Done()`, which `concurrency.Session` closes when
/// its keepalive loop loses the lease, and restarts the syncer. This port
/// has no session object of its own, so the SAME event arrives as a
/// FAILING keepalive (or a failing store): the loop then takes a new
/// session and republishes, which is exactly what Go's restart does.
///
/// Dropping the runner stops both loops and removes this node's entries --
/// Go's `RemoveServerInfo`/`RemoveTopologyInfo` on the shutdown path.
pub struct SyncerRunner {
    syncer: Arc<Syncer>,
    stop: Arc<std::sync::atomic::AtomicBool>,
    threads: Vec<tidb_goruntime::proc::JoinHandle<()>>,
}

impl SyncerRunner {
    /// Takes both sessions, publishes, and starts the two refresh loops.
    ///
    /// A failure to publish is returned rather than logged: startup has
    /// nothing to keep alive if the first store never landed.
    pub fn start(syncer: Arc<Syncer>, intervals: SyncIntervals) -> Result<Self, String> {
        syncer.new_session_and_store_server_info()?;
        // Go `InfoSyncer.init` and `Domain.Start`: no topology entry or loop
        // under `skip-register-to-dashboard`.
        let skip_register_to_dashboard =
            tidb_config::config_tree::config::get_global_config().skip_register_to_dashboard;
        if !skip_register_to_dashboard {
            syncer.new_topology_session_and_store_server_info()?;
        }
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut threads = Vec::with_capacity(2);

        let keepalive_syncer = Arc::clone(&syncer);
        let keepalive_stop = Arc::clone(&stop);
        let keep_alive = intervals
            .keep_alive
            .min(std::time::Duration::from_secs(TOPOLOGY_SESSION_TTL / 3));
        threads.push(
            tidb_goruntime::go::Builder::new()
                .name("server-info-syncer".to_owned())
                .spawn(move || {
                    while !sleep_until_stopped(&keepalive_stop, keep_alive) {
                        if keepalive_syncer.keep_alive_once().is_err() {
                            // The lease is gone: Go's `Done` fired.
                            let _ = keepalive_syncer.restart();
                        }
                        if !skip_register_to_dashboard && keepalive_syncer.keep_topology_alive_once().is_err() {
                            let _ = keepalive_syncer.restart_topology();
                        }
                    }
                })
                .map_err(|error| error.to_string())?,
        );

        if skip_register_to_dashboard {
            return Ok(Self { syncer, stop, threads });
        }
        let topology_syncer = Arc::clone(&syncer);
        let topology_stop = Arc::clone(&stop);
        let topology_refresh = intervals.topology_refresh;
        threads.push(
            tidb_goruntime::go::Builder::new()
                .name("topology-syncer".to_owned())
                .spawn(move || {
                    while !sleep_until_stopped(&topology_stop, topology_refresh) {
                        if topology_syncer.store_topology_info().is_err() {
                            let _ = topology_syncer.restart_topology();
                        }
                    }
                })
                .map_err(|error| error.to_string())?,
        );

        Ok(Self {
            syncer,
            stop,
            threads,
        })
    }

    /// Go `SessionManager` starts `ServerInfoSyncLoop` after registration and
    /// schema initialization. A virtual server does not publish topology.
    pub fn start_cross_ks(syncer: Arc<Syncer>, intervals: SyncIntervals) -> Result<Self, String> {
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let keepalive_syncer = syncer.clone();
        let keepalive_stop = stop.clone();
        let thread = tidb_goruntime::go::Builder::new()
            .name("cross-ks-server-info-syncer".to_owned())
            .spawn(move || {
                while !sleep_until_stopped(&keepalive_stop, intervals.keep_alive) {
                    if keepalive_syncer.keep_alive_once().is_err() {
                        let _ = keepalive_syncer.restart();
                    }
                }
            }).map_err(|error|error.to_string())?;
        Ok(Self { syncer, stop, threads: vec![thread] })
    }

    /// Installs Go's thirty-second ReportMinStartTS leg after session owners exist.
    /// The closure snapshots owners before asking storage for its current version.
    pub fn start_min_start_ts_reporter(
        &mut self,
        report: impl Fn() -> Result<u64, String> + Send + 'static,
    ) -> Result<(), String> {
        let syncer = Arc::clone(&self.syncer);
        let stop = Arc::clone(&self.stop);
        self.threads.push(
            tidb_goruntime::go::Builder::new()
                .name("min-start-ts".into())
                .spawn(move || {
                    while !sleep_until_stopped(&stop, std::time::Duration::from_secs(30)) {
                        if let Err(error) = report().and_then(|ts| syncer.store_min_start_ts(ts)) {
                            tracing::warn!(%error, "update minStartTS failed");
                        }
                    }
                })
                .map_err(|error| error.to_string())?,
        );
        Ok(())
    }

    /// The syncer these loops refresh, for the reads a caller still wants.
    #[must_use]
    pub fn syncer(&self) -> &Arc<Syncer> {
        &self.syncer
    }
}

impl Drop for SyncerRunner {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Release);
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
        self.syncer.remove_min_start_ts();
        self.syncer.remove_server_info();
        self.syncer.revoke_session();
        if self.syncer.topology_session_lease().is_some() {
            self.syncer.remove_topology_info();
        }
    }
}

/// Sleeps in short steps so a stop is noticed promptly rather than one
/// whole interval later. Answers `true` when the loop must exit.
fn sleep_until_stopped(
    stop: &std::sync::atomic::AtomicBool,
    interval: std::time::Duration,
) -> bool {
    const STEP: std::time::Duration = std::time::Duration::from_millis(20);
    let mut slept = std::time::Duration::ZERO;
    while slept < interval {
        if stop.load(std::sync::atomic::Ordering::Acquire) {
            return true;
        }
        let step = STEP.min(interval - slept);
        tidb_goruntime::proc::sleep(step);
        slept += step;
    }
    stop.load(std::sync::atomic::Ordering::Acquire)
}

pub use tidb_go_net::join_host_port;

/// Go `getInfo`'s decode loop: each value unmarshaled into a `ServerInfo`
/// and keyed by the DECODED id, not by the key's suffix.
fn decode_entries(entries: &[(String, Vec<u8>)]) -> Result<HashMap<String, ServerInfo>, String> {
    let mut all = HashMap::with_capacity(entries.len());
    for (key, value) in entries {
        let mut info = ServerInfo::default();
        info.unmarshal(value)
            .map_err(|error| format!("[info-syncer] decode {key} failed: {error}"))?;
        all.insert(info.static_info.id.clone(), info);
    }
    Ok(all)
}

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

impl EtcdOps for StaticMembers {
    fn lease_grant(&self, _ttl_seconds: i64) -> Result<i64, String> {
        Ok(1)
    }

    fn lease_keep_alive_once(&self, _lease: i64) -> Result<(), String> {
        Ok(())
    }

    fn lease_revoke(&self, _lease: i64) -> Result<(), String> {
        Ok(())
    }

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

    fn delete(&self, _key: &str) -> Result<(), String> {
        Ok(())
    }

    fn put(&self, _key: &str, _value: &[u8]) -> Result<(), String> {
        Ok(())
    }

    fn delete_prefix(&self, _prefix: &str) -> Result<(), String> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serverinfo::StaticInfo;

    use std::sync::atomic::{AtomicBool, Ordering};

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
        fail_keepalives: AtomicBool,
        keys: Mutex<Vec<(String, Vec<u8>, i64)>>,
        leases: Mutex<Vec<i64>>,
        revoked: Mutex<Vec<i64>>,
        keepalives: Mutex<Vec<i64>>,
        next_lease: Mutex<i64>,
    }

    impl FakeEtcd {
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

    impl EtcdOps for FakeEtcd {
        fn lease_grant(&self, _ttl_seconds: i64) -> Result<i64, String> {
            let mut next = self.next_lease.lock().unwrap();
            *next += 1;
            self.leases.lock().unwrap().push(*next);
            Ok(*next)
        }

        fn lease_keep_alive_once(&self, lease: i64) -> Result<(), String> {
            if self.fail_keepalives.load(Ordering::Acquire) {
                return Err("lease not found".to_owned());
            }
            self.keepalives.lock().unwrap().push(lease);
            Ok(())
        }

        fn lease_revoke(&self, lease: i64) -> Result<(), String> {
            self.revoked.lock().unwrap().push(lease);
            Ok(())
        }

        fn put_with_lease(&self, key: &str, value: &[u8], lease: i64) -> Result<(), String> {
            let mut keys = self.keys.lock().unwrap();
            keys.retain(|(stored, _, _)| stored != key);
            keys.push((key.to_owned(), value.to_vec(), lease));
            Ok(())
        }

        fn get_prefix(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>, String> {
            Ok(self
                .keys
                .lock()
                .unwrap()
                .iter()
                .filter(|(key, _, _)| key.starts_with(prefix))
                .map(|(key, value, _)| (key.clone(), value.clone()))
                .collect())
        }

        fn delete(&self, key: &str) -> Result<(), String> {
            self.keys
                .lock()
                .unwrap()
                .retain(|(stored, _, _)| stored != key);
            Ok(())
        }

        fn put(&self, key: &str, value: &[u8]) -> Result<(), String> {
            self.put_with_lease(key, value, 0)
        }

        fn delete_prefix(&self, prefix: &str) -> Result<(), String> {
            self.keys
                .lock()
                .unwrap()
                .retain(|(stored, _, _)| !stored.starts_with(prefix));
            Ok(())
        }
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
        syncer.keep_alive_once().unwrap();
        assert_eq!(etcd.keepalives.lock().unwrap().as_slice(), &[first]);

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
        let intervals = SyncIntervals {
            keep_alive: std::time::Duration::from_millis(20),
            topology_refresh: std::time::Duration::from_millis(20),
        };
        let runner = SyncerRunner::start(Arc::clone(&syncer), intervals).unwrap();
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

    /// Go's `Done` case: a lost lease -- here, a failing keepalive --
    /// makes the loop take a NEW session and republish, rather than
    /// leaving this node invisible to its peers.
    #[test]
    fn a_lost_lease_restarts_the_session_and_republishes() {
        let etcd = Arc::new(FakeEtcd::default());
        let syncer = Arc::new(Syncer::new(
            info_at("uuid-1", "10.0.0.1", 4000),
            Some(etcd.clone()),
        ));
        let intervals = SyncIntervals {
            keep_alive: std::time::Duration::from_millis(20),
            // Long enough that only the keepalive loop acts here.
            topology_refresh: std::time::Duration::from_secs(60),
        };
        let runner = SyncerRunner::start(Arc::clone(&syncer), intervals).unwrap();
        let first = syncer.session_lease().unwrap();

        // The lease is gone, and the entry with it -- what etcd does when
        // a session expires.
        etcd.fail_keepalives.store(true, Ordering::Release);
        etcd.delete("/tidb/server/info/uuid-1").unwrap();
        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(150));
        etcd.fail_keepalives.store(false, Ordering::Release);

        let second = syncer.session_lease().expect("a new session was taken");
        assert_ne!(second, first, "the restart takes a fresh lease");
        let (_, lease) = etcd
            .value("/tidb/server/info/uuid-1")
            .expect("the entry is republished");
        assert_eq!(lease, second);
        drop(runner);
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
        let runner=SyncerRunner::start_cross_ks(syncer.clone(),SyncIntervals::default()).unwrap();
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
        syncer.keep_alive_once().unwrap();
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
        // Go master 6cc48a0c639: the GC worker deletes retired affinity groups.
        assert!(info.static_info.gc_affinity_groups);
        assert!(info.static_info.storage_class_interval);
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
