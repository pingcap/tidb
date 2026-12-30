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

//! Domain's leased numeric server identity and connection-admission lifetime.
//! Go `domain.go`: acquireServerID, proposeServerID, refreshServerIDTTL,
//! serverIDKeeper and releaseServerID. Connection IDs consume this live owner.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tidb_domain_serverinfo::serverinfo_syncer::{EtcdOps, Syncer};
use tidb_ddl_util::put_kv_to_etcd;
use tidb_globalconn::{MAX_SERVER_ID32, MAX_SERVER_ID64};
use tidb_gocontext::GoContext as _;
use tidb_gocontext::{CancelFunc, Context};
use tidb_goruntime::sync::Mutex;
use tidb_log::{Field, Value};
use tidb_logutil::{bg_logger, zap_error};
use tidb_util::etcd::{LeaseClient, Session};

const SERVER_ID_PATH: &str = "/tidb/server_id";
/// Go `refreshServerIDRetryCnt`.
const REFRESH_SERVER_ID_RETRY_CNT: usize = 3;
/// Go `acquire32BitsServerIDRetryCnt`.
const ACQUIRE_32BITS_SERVER_ID_RETRY_CNT: i64 = 3;

/// Source timing policy; tests can shorten intervals without changing production.
#[derive(Clone, Copy)]
pub struct ServerIdIntervals {
    /// Lease TTL (Go: twelve hours).
    pub ttl: Duration,
    /// Refresh the leased claim (Go: five minutes).
    pub refresh: Duration,
    /// Retry after connectivity loss (Go: ten seconds).
    pub retry: Duration,
    /// Maximum interval without a successful refresh (Go: six hours).
    pub lost_timeout: Duration,
    /// Wait between candidate collisions (Go: 300 milliseconds).
    pub collision_retry: Duration,
}
impl Default for ServerIdIntervals {
    fn default() -> Self {
        Self {
            ttl: Duration::from_secs(12 * 3600),
            refresh: Duration::from_secs(300),
            retry: Duration::from_secs(10),
            lost_timeout: Duration::from_secs(6 * 3600),
            collision_retry: Duration::from_millis(300),
        }
    }
}

type KillConnections = Arc<dyn Fn() + Send + Sync>;

/// One process identity shared by publication, connection allocation and admission.
pub struct ServerIdAuthority {
    id: AtomicU64,
    lost: AtomicBool,
    enable_32bits: bool,
    etcd: Option<Arc<dyn EtcdOps>>,
    kill_connections: Mutex<Option<KillConnections>>,
}
impl ServerIdAuthority {
    /// A nil etcd client is Go's standalone mode, with numeric identity one.
    #[must_use]
    pub fn new(etcd: Option<Arc<dyn EtcdOps>>, enable_32bits: bool) -> Arc<Self> {
        let clustered = etcd.is_some();
        Arc::new(Self {
            id: AtomicU64::new(if clustered { 0 } else { 1 }),
            lost: AtomicBool::new(clustered),
            enable_32bits,
            etcd,
            kill_connections: Mutex::new(None),
        })
    }
    /// Numeric ID read by both globalconn and server-info serialization.
    #[must_use]
    pub fn id(&self) -> u64 {
        self.id.load(Ordering::Acquire)
    }
    /// Go IsLostConnectionToPD: new sockets must be closed before authentication.
    #[must_use]
    pub fn is_lost(&self) -> bool {
        self.lost.load(Ordering::Acquire)
    }
    /// Installs the server's actual socket/query retirement callback.
    pub fn set_connection_killer(&self, kill: Option<KillConnections>) {
        *self
            .kill_connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = kill;
    }
    /// Go `onConnectionToPDLost`: kills all connections, to avoid the
    /// possibility that another TiDB instance acquires the same server ID and
    /// generates a same connection ID, which will lead to a wrong connection
    /// killed.
    fn on_connection_to_pd_lost(&self) {
        bg_logger().warn("lost connection to PD", &[]);
        self.lost.store(true, Ordering::Release);
        let kill = self
            .kill_connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(kill) = kill {
            kill();
        }
    }
}

fn server_id_field(server_id: u64) -> Field {
    Field::new("serverID", Value::U64(server_id))
}

/// Go `strconv.FormatInt(int64(session.Lease()), 16)`.
fn lease_id_field(session: &Session) -> Field {
    Field::new("lease id", Value::Str(format!("{:x}", session.lease())))
}

/// What Go's `Domain` keeps for its server ID.
struct ServerIdState {
    authority: Arc<ServerIdAuthority>,
    etcd: Arc<dyn EtcdOps>,
    syncer: Arc<Syncer>,
    session: Option<Arc<Session>>,
    last_succeed: Option<Instant>,
    policy: ServerIdIntervals,
}

impl ServerIdState {
    /// Go `retrieveServerIDSession`.
    fn retrieve_server_id_session(&mut self) -> Result<Arc<Session>, String> {
        if let Some(session) = &self.session {
            return Ok(Arc::clone(session));
        }
        let etcd_cli = Arc::clone(&self.etcd) as Arc<dyn LeaseClient>;
        let session = Session::new(&Context::background(), etcd_cli, self.policy.ttl.as_secs() as i64)
            .inspect_err(|error| {
                bg_logger().error("retrieveServerIDSession.Grant fail", &[zap_error(error)]);
            })?;
        Ok(Arc::clone(self.session.insert(Arc::new(session))))
    }

    /// Go `acquireServerID`.
    fn acquire_server_id(&mut self, ctx: &Context) -> Result<(), String> {
        self.authority.id.store(0, Ordering::Release);

        let session = self.retrieve_server_id_session()?;

        let mut conflict_cnt = 0;
        loop {
            if let Some(error) = ctx.err() {
                return Err(error.to_string());
            }
            let propose_server_id = if self.authority.enable_32bits {
                self.propose_server_id(conflict_cnt)?
            } else {
                // get a random serverID: [1, MaxServerID64]
                random_id(1, MAX_SERVER_ID64)?
            };

            let key = format!("{SERVER_ID_PATH}/{propose_server_id}");
            if !self.etcd.create_if_absent_with_lease(&key, b"0", session.lease())? {
                bg_logger().info(
                    "propose serverID exists, try again",
                    &[Field::new("proposeServerID", Value::U64(propose_server_id))],
                );
                ctx.sleep(self.policy.collision_retry);
                conflict_cnt += 1;
                continue;
            }

            self.authority.id.store(propose_server_id, Ordering::Release);
            bg_logger().info("acquireServerID", &[server_id_field(propose_server_id), lease_id_field(&session)]);
            return Ok(());
        }
    }

    /// Go `proposeServerID`: proposes a server ID by random.
    fn propose_server_id(&self, conflict_cnt: i64) -> Result<u64, String> {
        if conflict_cnt < ACQUIRE_32BITS_SERVER_ID_RETRY_CNT {
            // get existing server IDs. They contain the current TiDB's.
            let all_server_info = self.syncer.get_all_server_info()?;
            if all_server_info.len() as f32 <= 0.9 * MAX_SERVER_ID32 as f32 {
                let server_ids = all_server_info
                    .values()
                    .map(|info| {
                        info.static_info
                            .server_id_getter
                            .as_ref()
                            .map_or(info.static_info.json_server_id, |get| get())
                    })
                    .collect::<std::collections::HashSet<_>>();
                for _ in 0..15 {
                    let rand_server_id = random_id(1, MAX_SERVER_ID32)?;
                    if !server_ids.contains(&rand_server_id) {
                        return Ok(rand_server_id);
                    }
                }
            }
            bg_logger().info(
                "upgrade to 64 bits server ID due to used up",
                &[Field::new("len(allServerInfo)", Value::I64(all_server_info.len() as i64))],
            );
        } else {
            bg_logger().info(
                "upgrade to 64 bits server ID due to conflict",
                &[Field::new("conflictCnt", Value::I64(conflict_cnt))],
            );
        }

        // upgrade to 64 bits.
        random_id(MAX_SERVER_ID32 + 1, MAX_SERVER_ID64)
    }

    /// Go `refreshServerIDTTL`.
    fn refresh_server_id_ttl(&mut self) -> Result<(), String> {
        let session = self.retrieve_server_id_session()?;
        let server_id = self.authority.id();
        let key = format!("{SERVER_ID_PATH}/{server_id}");
        let (ctx, retry_cnt) = (Context::background(), REFRESH_SERVER_ID_RETRY_CNT);
        let put = put_kv_to_etcd(&ctx, self.etcd.as_ref(), retry_cnt, &key, b"0", Some(session.lease()));
        match &put {
            Err(error) => {
                bg_logger().error("refreshServerIDTTL fail", &[server_id_field(server_id), zap_error(error)]);
            }
            Ok(()) => {
                bg_logger().info("refreshServerIDTTL succeed", &[server_id_field(server_id), lease_id_field(&session)]);
            }
        }
        put
    }

    /// The `tickerKeepAlive` case of Go `serverIDKeeper`.
    fn keep_alive(&mut self) {
        if self.authority.is_lost() {
            return;
        }
        if self.refresh_server_id_ttl().is_ok() {
            self.last_succeed = Some(Instant::now());
        } else if !self.policy.lost_timeout.is_zero()
            && self.last_succeed.is_none_or(|last| last.elapsed() > self.policy.lost_timeout)
        {
            self.authority.on_connection_to_pd_lost();
        }
    }

    /// The `tickerCheckRestored` case of Go `serverIDKeeper`.
    fn check_restored(&mut self, exit: &Context) {
        if self.authority.is_lost() && self.acquire_server_id(exit).is_ok() {
            // Go `onConnectionToPDRestored`.
            bg_logger().info("restored connection to PD", &[]);
            self.authority.lost.store(false, Ordering::Release);
            self.last_succeed = Some(Instant::now());

            if let Err(error) = self.syncer.store_server_info() {
                bg_logger().error("StoreServerInfo failed", &[zap_error(&error)]);
            }
        }
    }

    /// The loop of Go `serverIDKeeper`.
    fn server_id_keeper(&mut self, exit: &Context) {
        let ticker_keep_alive = tidb_goruntime::chan::tick(self.policy.refresh);
        let ticker_check_restored = tidb_goruntime::chan::tick(self.policy.retry);
        let exit_ch = exit.done();
        while exit.err().is_none() {
            let session_done = self.session.as_ref().map_or_else(tidb_goruntime::chan::never, |session| session.done());
            tidb_goruntime::select! {
                recv(ticker_keep_alive) -> _ => self.keep_alive(),
                recv(ticker_check_restored) -> _ => self.check_restored(exit),
                recv(session_done) -> _ => {
                    // inform that TTL of `serverID` is expired.
                    //   Should be in `IsLostConnectionToPD` state, as `lostConnectionToPDTimeout` is shorter than
                    //   `serverIDTTL`. So just drop the session to restart it in `retrieve_server_id_session`.
                    bg_logger().info("serverIDSession need restart", &[]);
                    self.session = None;
                }
                recv(exit_ch) -> _ => return,
            }
        }
    }

    /// Go `releaseServerID`.
    fn release_server_id(&mut self) {
        let server_id = self.authority.id.swap(0, Ordering::AcqRel);
        if server_id == 0 {
            return;
        }
        // closing session releases attached server id and etcd lease.
        let Some(session) = self.session.take() else {
            return;
        };
        let fields = [server_id_field(server_id), Field::new("leaseID", Value::I64(session.lease()))];
        match session.close() {
            Err(error) => {
                let [server_id, lease_id] = fields;
                bg_logger().error("releaseServerID fail", &[server_id, lease_id, zap_error(&error)]);
            }
            Ok(()) => bg_logger().info("releaseServerID succeed", &fields),
        }
    }
}

impl Drop for ServerIdState {
    fn drop(&mut self) {
        self.release_server_id();
    }
}

fn random_id(min: u64, max: u64) -> Result<u64, String> {
    let range = max - min + 1;
    // Rejection sampling, preserving Go's uniform random candidate distribution.
    let bound = u64::MAX - u64::MAX % range;
    loop {
        let value = getrandom::u64().map_err(|error| error.to_string())?;
        if value < bound {
            return Ok(min + value % range);
        }
    }
}

/// Go `serverIDKeeper`'s goroutine, ended and joined on drop; the server ID
/// is released with it. Drop precedes etcd retirement.
pub struct ServerIdKeeper(Option<(CancelFunc, tidb_goruntime::proc::JoinHandle<()>)>);

impl ServerIdKeeper {
    /// Go `Domain.Init`'s global kill step and `Domain.Start`'s keeper:
    /// acquires the server ID once, then keeps it until dropped.
    pub fn start(
        authority: Arc<ServerIdAuthority>,
        syncer: Arc<Syncer>,
        policy: ServerIdIntervals,
    ) -> Result<Self, String> {
        let Some(etcd) = authority.etcd.clone() else {
            return Ok(Self(None));
        };
        let mut state = ServerIdState { authority, etcd, syncer, session: None, last_succeed: None, policy };
        let (exit, cancel) = Context::with_cancel(&Context::background());
        match state.acquire_server_id(&exit) {
            Ok(()) => {
                state.syncer.store_server_info()?;
                state.authority.lost.store(false, Ordering::Release);
            }
            // will retry in `server_id_keeper`
            Err(error) => bg_logger().error("acquire serverID failed", &[zap_error(&error)]),
        }
        let thread = tidb_goruntime::go::Builder::new()
            .name("server-id-keeper".into())
            .spawn(move || {
                while !tidb_util::misc::with_recover("domain", "serverIDKeeper", || state.server_id_keeper(&exit)) {
                    bg_logger().info("recover serverIDKeeper.", &[]);
                }
                bg_logger().info("serverIDKeeper exited.", &[]);
            })
            .map_err(|error| error.to_string())?;
        Ok(Self(Some((cancel, thread))))
    }
}

impl Drop for ServerIdKeeper {
    fn drop(&mut self) {
        if let Some((cancel, thread)) = self.0.take() {
            cancel.cancel();
            let _ = thread.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_domain_serverinfo::serverinfo::ServerInfo;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicI64, AtomicUsize};

    #[derive(Default)]
    struct Etcd {
        keys: Mutex<BTreeMap<String, (Vec<u8>, i64)>>,
        next: AtomicI64,
        fail: AtomicBool,
        /// The last lease that ends at its first keepalive.
        expired: AtomicI64,
        conflicts: AtomicUsize,
    }
    impl tidb_util::etcd::LeaseClient for Etcd {
        fn lease_grant(&self, _: i64) -> Result<i64, String> {
            Ok(self.next.fetch_add(1, Ordering::SeqCst) + 1)
        }
        fn lease_keep_alive_ttl(&self, lease: i64) -> Result<i64, String> {
            Ok(if lease <= self.expired.load(Ordering::SeqCst) { 0 } else { 43200 })
        }
        fn lease_revoke(&self, lease: i64) -> Result<(), String> {
            self.keys
                .lock()
                .unwrap()
                .retain(|_, (_, owner)| *owner != lease);
            Ok(())
        }
    }

    impl EtcdOps for Etcd {
        fn put_with_lease(&self, key: &str, value: &[u8], lease: i64) -> Result<(), String> {
            if self.fail.load(Ordering::SeqCst) {
                return Err("unavailable".into());
            }
            self.keys
                .lock()
                .unwrap()
                .insert(key.into(), (value.to_vec(), lease));
            Ok(())
        }
        fn create_if_absent_with_lease(
            &self,
            key: &str,
            value: &[u8],
            lease: i64,
        ) -> Result<bool, String> {
            if self
                .conflicts
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                return Ok(false);
            }
            let mut keys = self.keys.lock().unwrap();
            if keys.contains_key(key) {
                return Ok(false);
            }
            keys.insert(key.into(), (value.to_vec(), lease));
            Ok(true)
        }
        fn get_prefix(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>, String> {
            Ok(self
                .keys
                .lock()
                .unwrap()
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, (value, _))| (key.clone(), value.clone()))
                .collect())
        }
        fn delete(&self, key: &str, _: std::time::Duration) -> Result<(), String> {
            self.keys.lock().unwrap().remove(key);
            Ok(())
        }
        fn put(&self, key: &str, value: &[u8]) -> Result<(), String> {
            self.put_with_lease(key, value, 0)
        }
        fn delete_prefix(&self, prefix: &str, _: std::time::Duration) -> Result<(), String> {
            self.keys
                .lock()
                .unwrap()
                .retain(|key, _| !key.starts_with(prefix));
            Ok(())
        }
    }
    fn fixture(etcd: &Arc<Etcd>, name: &str) -> (Arc<ServerIdAuthority>, Arc<Syncer>) {
        let owner = ServerIdAuthority::new(Some(etcd.clone()), true);
        let mut info = ServerInfo::default();
        info.static_info.id = name.into();
        let getter = owner.clone();
        info.static_info.server_id_getter = Some(Arc::new(move || getter.id()));
        let syncer = Arc::new(Syncer::new_with_status_endpoint_claim(
            info,
            Some(etcd.clone()),
            false,
        ));
        syncer.new_session_and_store_server_info().unwrap();
        (owner, syncer)
    }
    fn policy() -> ServerIdIntervals {
        ServerIdIntervals {
            collision_retry: Duration::ZERO,
            ..Default::default()
        }
    }

    #[test]
    fn cluster_lifecycle_batch_claim_collision_fallback_and_release() {
        let etcd = Arc::new(Etcd::default());
        let (first, first_info) = fixture(&etcd, "first");
        let first_keeper = ServerIdKeeper::start(first.clone(), first_info, policy()).unwrap();
        assert!((1..=MAX_SERVER_ID32).contains(&first.id()));
        etcd.conflicts.store(3, Ordering::SeqCst);
        let (second, second_info) = fixture(&etcd, "second");
        let second_keeper =
            ServerIdKeeper::start(second.clone(), second_info.clone(), policy()).unwrap();
        assert!(second.id() > MAX_SERVER_ID32 && second.id() <= MAX_SERVER_ID64);
        assert_ne!(first.id(), second.id());
        let published: serde_json::Value =
            serde_json::from_slice(&etcd.keys.lock().unwrap()[second_info.server_info_path()].0)
                .unwrap();
        assert_eq!(published["server_id"], second.id());
        let key = format!("{SERVER_ID_PATH}/{}", second.id());
        drop(second_keeper);
        assert_eq!(second.id(), 0);
        assert!(!etcd.keys.lock().unwrap().contains_key(&key));
        assert!(!first.is_lost());
        drop(first_keeper);
    }

    fn state(etcd: &Arc<Etcd>, name: &str, policy: ServerIdIntervals) -> ServerIdState {
        let (authority, syncer) = fixture(etcd, name);
        ServerIdState { authority, etcd: etcd.clone(), syncer, session: None, last_succeed: None, policy }
    }

    #[test]
    fn cluster_lifecycle_batch_loss_kills_once_then_recovers_and_republishes() {
        let etcd = Arc::new(Etcd::default());
        let mut state = state(&etcd, "recover", policy());
        let owner = state.authority.clone();
        let kills = Arc::new(AtomicUsize::new(0));
        let observed = kills.clone();
        owner.set_connection_killer(Some(Arc::new(move || {
            observed.fetch_add(1, Ordering::SeqCst);
        })));
        state.acquire_server_id(&Context::background()).unwrap();
        owner.lost.store(false, Ordering::Release);
        // Nothing has succeeded yet, so one failure is already too old.
        etcd.fail.store(true, Ordering::SeqCst);
        state.keep_alive();
        assert!(owner.is_lost());
        state.keep_alive();
        assert_eq!(kills.load(Ordering::SeqCst), 1);
        etcd.fail.store(false, Ordering::SeqCst);
        state.check_restored(&Context::background());
        assert!(!owner.is_lost());
        let published: serde_json::Value =
            serde_json::from_slice(&etcd.keys.lock().unwrap()[state.syncer.server_info_path()].0)
                .unwrap();
        assert_eq!(published["server_id"], owner.id());
    }

    #[test]
    fn a_recent_refresh_tolerates_a_failure_and_a_stop_cancels_acquire() {
        let etcd = Arc::new(Etcd::default());
        let policy = ServerIdIntervals { lost_timeout: Duration::from_millis(200), ..policy() };
        let mut state = state(&etcd, "transient", policy);
        let owner = state.authority.clone();
        state.acquire_server_id(&Context::background()).unwrap();
        owner.lost.store(false, Ordering::Release);
        state.last_succeed = Some(Instant::now() + Duration::from_secs(60));
        etcd.fail.store(true, Ordering::SeqCst);
        state.keep_alive();
        assert!(!owner.is_lost());
        state.last_succeed = Some(Instant::now());
        tidb_goruntime::proc::sleep(policy.lost_timeout + Duration::from_millis(1));
        state.keep_alive();
        assert!(owner.is_lost());
        let (stopped, cancel) = Context::with_cancel(&Context::background());
        cancel.cancel();
        assert_eq!(state.acquire_server_id(&stopped).unwrap_err(), "context canceled");
    }

    /// Go's `sessionDone()` case: the server ID outlives its first session,
    /// under the lease of the next one.
    #[test]
    fn an_ended_session_is_replaced_on_the_next_refresh() {
        let etcd = Arc::new(Etcd::default());
        let (owner, syncer) = fixture(&etcd, "restart");
        let policy = ServerIdIntervals { refresh: Duration::from_millis(10), ..policy() };
        let first = etcd.next.load(Ordering::SeqCst) + 1;
        etcd.expired.store(first, Ordering::SeqCst);
        let keeper = ServerIdKeeper::start(owner.clone(), syncer, policy).unwrap();
        let (id, key) = (owner.id(), format!("{SERVER_ID_PATH}/{}", owner.id()));
        let lease = || etcd.keys.lock().unwrap().get(&key).map(|(_, lease)| *lease);
        let deadline = Instant::now() + Duration::from_secs(10);
        while lease().is_none_or(|lease| lease <= first) {
            assert!(Instant::now() < deadline);
            tidb_goruntime::proc::sleep(Duration::from_millis(5));
        }
        assert_eq!(owner.id(), id);
        assert!(!owner.is_lost());
        drop(keeper);
        assert_eq!(lease(), None);
    }
}
