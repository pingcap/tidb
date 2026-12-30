// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `pkg/owner`: etcd-backed owner election and its local-store stand-in.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

mod mock;

pub use mock::{MockGlobalState, MockGlobalStateSelector, MockManager, MOCK_GLOBAL_STATE_ENTRY};
pub use tidb_gocontext::Context;

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Once};
use std::time::Duration;

use tidb_gocontext::GoContext as _;
use tidb_gocontext::CancelFunc;
use tidb_goruntime::chan::Receiver;
use tidb_goruntime::proc::JoinHandle;
use tidb_goruntime::sync::Mutex;
use tidb_log::{Field, Logger, Value};
use tidb_logutil::{bg_logger, zap_error};
use tidb_metrics::owner::{
    CAMPAIGN_OWNER_TOTAL, CANCELLED, CTX_DONE, DELETED, NO_LONGER_OWNER, PUT_VALUE, SESSION_DONE, WATCHER_CLOSED,
    WATCH_OWNER_TOTAL,
};
use tidb_pd_client::{EtcdClient, EtcdKeyValue};
use tidb_pd_client::KEY_OP_RETRY_INTERVAL;
use tidb_util::etcd::{
    new_session, LeaseClient, Session, NEW_SESSION_DEFAULT_RETRY_CNT, NEW_SESSION_RETRY_UNLIMITED,
};

const KEY_OP_DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);

/// Go `WaitTimeOnForceOwner`.
pub static WAIT_TIME_ON_FORCE_OWNER_MILLIS: AtomicI64 = AtomicI64::new(5_000);
/// Go `ManagerSessionTTL`.
pub static MANAGER_SESSION_TTL: AtomicI64 = AtomicI64::new(60);

/// Owner-key operation value.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct OpType(u8);

impl OpType {
    /// Go `OpNone`.
    pub const NONE: Self = Self(0);
    /// Go `OpSyncUpgradingState`.
    pub const SYNC_UPGRADING_STATE: Self = Self(1);

    /// Constructs an operation from the byte stored in etcd.
    #[must_use]
    pub const fn from_byte(value: u8) -> Self {
        Self(value)
    }

    /// Returns the byte stored in etcd.
    #[must_use]
    pub const fn as_byte(self) -> u8 {
        self.0
    }

    /// Whether the upgrading state has been synchronized.
    pub const fn is_synced_upgrading_state(self) -> bool {
        self.0 == Self::SYNC_UPGRADING_STATE.0
    }
}

impl std::fmt::Display for OpType {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(if self.is_synced_upgrading_state() {
            "sync upgrading state"
        } else {
            "none"
        })
    }
}

/// Owner lifecycle listener.
pub trait Listener: Send + Sync + 'static {
    /// Called after this manager becomes owner.
    fn on_become_owner(&self);
    /// Called after this manager retires.
    fn on_retire_owner(&self);
}

/// Broadcasts owner lifecycle events to multiple listeners.
pub struct ListenersWrapper {
    listeners: Vec<Arc<dyn Listener>>,
}

impl ListenersWrapper {
    /// Creates a listener broadcaster.
    pub fn new(listeners: Vec<Arc<dyn Listener>>) -> Self {
        Self { listeners }
    }
}

impl Listener for ListenersWrapper {
    fn on_become_owner(&self) {
        for listener in &self.listeners {
            listener.on_become_owner();
        }
    }

    fn on_retire_owner(&self) {
        for listener in &self.listeners {
            listener.on_retire_owner();
        }
    }
}

/// The etcd calls of the election and lock recipes
/// (`clientv3/concurrency`), beside those of their session.
pub trait OwnerStore: LeaseClient {
    /// Creates a leased key if absent.
    fn create_with_lease(&self, key: &[u8], value: &[u8], lease: i64) -> Result<bool, String>;
    /// Reads a creation-revision ordered prefix.
    fn get_prefix_metadata(&self, prefix: &[u8]) -> Result<Vec<EtcdKeyValue>, String>;
    /// Reads a creation-revision ordered prefix together with the response's
    /// MVCC header revision -- Go's `WithFirstCreate` range-then-watch handoff
    /// (`pkg/owner/manager.go` `getOwnerInfo` returns `resp.Header.Revision`
    /// as the watch base).
    fn get_prefix_metadata_with_revision(
        &self,
        prefix: &[u8],
    ) -> Result<(Vec<EtcdKeyValue>, i64), String>;
    /// Deletes one key.
    fn delete(&self, key: &[u8]) -> Result<(), String>;
    /// Compare-and-swaps a leased key.
    fn compare_and_put_with_lease(
        &self,
        key: &[u8],
        expected_mod_revision: i64,
        value: &[u8],
        lease: i64,
    ) -> Result<bool, String>;
    /// Atomically retires candidates and installs one campaign key.
    fn delete_keys_and_put_with_lease(
        &self,
        delete_keys: Vec<Vec<u8>>,
        key: &[u8],
        value: &[u8],
        lease: i64,
    ) -> Result<(), String>;
    /// Watches one key from an MVCC revision.
    fn watch(&self, key: &[u8], start_revision: i64) -> Result<OwnerWatch, String>;
}

/// What a watch reports of its key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OwnerWatchEvent {
    /// The key was deleted.
    Deleted,
    /// etcd canceled the watch, with this error.
    Canceled(String),
}

/// One active owner-key watch: its events, whose channel disconnects when
/// the watcher closes, and what keeps it running.
pub struct OwnerWatch {
    events: Receiver<OwnerWatchEvent>,
    _watcher: Box<dyn std::any::Any + Send>,
}

impl OwnerWatch {
    /// A watch reporting `events` for as long as `watcher` lives.
    pub fn new(events: Receiver<OwnerWatchEvent>, watcher: impl std::any::Any + Send) -> Self {
        Self { events, _watcher: Box::new(watcher) }
    }
}

impl OwnerStore for EtcdClient {
    fn create_with_lease(&self, key: &[u8], value: &[u8], lease: i64) -> Result<bool, String> {
        EtcdClient::create_with_lease(self, key, value, lease).map_err(|error| error.to_string())
    }

    fn get_prefix_metadata(&self, prefix: &[u8]) -> Result<Vec<EtcdKeyValue>, String> {
        EtcdClient::get_prefix_metadata(self, prefix).map_err(|error| error.to_string())
    }

    fn get_prefix_metadata_with_revision(
        &self,
        prefix: &[u8],
    ) -> Result<(Vec<EtcdKeyValue>, i64), String> {
        EtcdClient::get_prefix_metadata_with_revision(self, prefix)
            .map_err(|error| error.to_string())
    }

    fn delete(&self, key: &[u8]) -> Result<(), String> {
        EtcdClient::delete(self, key).map_err(|error| error.to_string())
    }

    fn compare_and_put_with_lease(
        &self,
        key: &[u8],
        expected_mod_revision: i64,
        value: &[u8],
        lease: i64,
    ) -> Result<bool, String> {
        EtcdClient::compare_and_put_with_lease(self, key, expected_mod_revision, value, lease)
            .map_err(|error| error.to_string())
    }

    fn delete_keys_and_put_with_lease(
        &self,
        delete_keys: Vec<Vec<u8>>,
        key: &[u8],
        value: &[u8],
        lease: i64,
    ) -> Result<(), String> {
        EtcdClient::delete_keys_and_put_with_lease(self, delete_keys, key, value, lease)
            .map_err(|error| error.to_string())
    }

    fn watch(&self, key: &[u8], start_revision: i64) -> Result<OwnerWatch, String> {
        let (sender, events) = tidb_goruntime::chan::unbounded();
        let watcher = self
            .watch_key_responses(key.to_vec(), start_revision, || false, move |response| {
                if response.canceled {
                    let _ = sender.send(OwnerWatchEvent::Canceled(response.cancel_error()));
                } else if response.events.iter().any(|event| event.deleted) {
                    let _ = sender.send(OwnerWatchEvent::Deleted);
                }
            })
            .map_err(|error| error.to_string())?;
        Ok(OwnerWatch::new(events, watcher))
    }
}

/// Owner manager interface.
pub trait Manager: Send + Sync {
    /// Manager ID.
    fn id(&self) -> &str;
    /// Whether this manager is owner.
    fn is_owner(&self) -> bool;
    /// Retires this manager.
    fn retire_owner(&self);
    /// Reads the current owner ID.
    fn get_owner_id(&self, context: &Context) -> Result<String, String>;
    /// Updates the current owner's operation value.
    fn set_owner_op_value(&self, context: &Context, op: OpType) -> Result<(), String>;
    /// Starts the campaign loop. A one-element slice overrides the TTL.
    fn campaign_owner(&self, with_ttl: &[i64]) -> Result<(), String>;
    /// Cancels the campaign and closes its session.
    fn campaign_cancel(&self);
    /// Stops the campaign loop while retaining the session.
    fn break_campaign_loop(&self);
    /// Resigns and allows the campaign loop to elect again.
    fn resign_owner(&self, context: &Context) -> Result<(), String>;
    /// Closes the manager.
    fn close(&self);
    /// Sets the listener before campaigning.
    fn set_listener(&self, listener: Arc<dyn Listener>);
    /// Atomically retires older candidates and campaigns this manager.
    fn force_to_be_owner(&self, context: &Context) -> Result<(), String>;
}

/// The owner-checking subset used by DDL consumers.
pub trait DdlOwnerChecker: Send + Sync {
    /// Whether this instance is owner.
    fn is_owner(&self) -> bool;
}

impl<T: Manager + ?Sized> DdlOwnerChecker for T {
    fn is_owner(&self) -> bool {
        Manager::is_owner(self)
    }
}

/// `concurrency.Election` (and `concurrency.Mutex`, whose recipe is the same
/// one with an empty value): the session's key under `prefix/`, held by the
/// key that was created first.
struct Election {
    store: Arc<dyn OwnerStore>,
    prefix: String,
    key: String,
    lease: i64,
}

impl Election {
    /// `concurrency.NewElection`.
    fn new(store: &Arc<dyn OwnerStore>, lease: i64, prefix: &str) -> Self {
        Self {
            store: Arc::clone(store),
            prefix: format!("{prefix}/"),
            key: campaign_key(prefix, lease),
            lease,
        }
    }

    /// `Election.Campaign`: puts `val` as eligible for the election and
    /// returns once every key created earlier is gone, and whether it had to
    /// wait for one.
    fn campaign(&self, ctx: &Context, val: &[u8]) -> Result<bool, String> {
        if let Some(error) = ctx.err() {
            return Err(error.to_string());
        }
        if !self.store.create_with_lease(self.key.as_bytes(), val, self.lease)? {
            self.proclaim(val)?;
        }
        self.wait_deletes(ctx).inspect_err(|_| {
            // clean up in case of context cancel
            if ctx.err().is_some() {
                let _ = self.resign();
            }
        })
    }

    /// `Election.Proclaim` of a key that exists already.
    fn proclaim(&self, val: &[u8]) -> Result<(), String> {
        let entries = self.store.get_prefix_metadata(self.key.as_bytes())?;
        match entries.iter().find(|entry| entry.key == self.key.as_bytes()) {
            Some(entry) if entry.value == val => Ok(()),
            Some(entry)
                if self.store.compare_and_put_with_lease(&entry.key, entry.mod_revision, val, self.lease)? =>
            {
                Ok(())
            }
            _ => Err("election: not leader".to_owned()),
        }
    }

    /// `waitDeletes`: waits for the deletion of the key created last before
    /// this one, until there is none.
    fn wait_deletes(&self, ctx: &Context) -> Result<bool, String> {
        let mut leader_rev = None;
        loop {
            let (entries, revision) = self.store.get_prefix_metadata_with_revision(self.prefix.as_bytes())?;
            let own = || entries.iter().find(|entry| entry.key == self.key.as_bytes());
            let waited = leader_rev.is_some();
            let Some(own_rev) = leader_rev.or_else(|| own().map(|entry| entry.create_revision)) else {
                // Gone already: the leader's key tells that it is not this one.
                return Ok(waited);
            };
            leader_rev = Some(own_rev);
            let Some(earlier) = entries.iter().rfind(|entry| entry.create_revision < own_rev) else {
                return Ok(waited);
            };
            let watch = self.store.watch(&earlier.key, revision)?;
            let done = ctx.done();
            tidb_goruntime::select! {
                recv(watch.events) -> event => match event {
                    Ok(OwnerWatchEvent::Deleted) => {}
                    Ok(OwnerWatchEvent::Canceled(error)) => return Err(error),
                    Err(_) => return Err("lost watcher waiting for delete".to_owned()),
                },
                recv(done) -> _ => return Err(ctx.err().map(|error| error.to_string()).unwrap_or_default()),
            }
        }
    }

    /// `Mutex.Lock`, which releases its key when the wait fails.
    fn lock(&self, ctx: &Context) -> Result<(), String> {
        let waited = self.campaign(ctx, b"").inspect_err(|_| {
            let _ = self.resign();
        })?;
        // make sure the session is not expired, and the owner key still exists.
        if waited && self.store.get_prefix_metadata(self.key.as_bytes())?.is_empty() {
            return Err("mutex: session is expired".to_owned());
        }
        Ok(())
    }

    /// `Election.Resign`: lets a leader start a new election.
    fn resign(&self) -> Result<(), String> {
        self.store.delete(self.key.as_bytes())
    }
}

struct OwnerInner {
    id: String,
    key: String,
    ctx: Context,
    prompt: String,
    logger: Logger,
    etcd_cli: Arc<dyn OwnerStore>,
    elec: Mutex<Option<Arc<Election>>>,
    session_lease: AtomicI64,
    /// Go `campaignCancel` and `wg`.
    campaign: Mutex<Option<(CancelFunc, JoinHandle<()>)>>,
    listener: Mutex<Option<Arc<dyn Listener>>>,
    etcd_ses: Mutex<Option<Arc<Session>>>,
}

/// Go `ownerManager`: the etcd-backed owner manager.
#[derive(Clone)]
pub struct OwnerManager {
    inner: Arc<OwnerInner>,
}

impl OwnerManager {
    /// Go `NewOwnerManager`.
    pub fn new(
        ctx: Context,
        etcd_cli: Arc<dyn OwnerStore>,
        prompt: impl Into<String>,
        id: impl Into<String>,
        key: impl Into<String>,
    ) -> Self {
        let (id, key) = (id.into(), key.into());
        Self {
            inner: Arc::new(OwnerInner {
                logger: bg_logger().with_fields(&[tidb_log::Field::string("key", &key), tidb_log::Field::string("id", &id)]),
                id,
                key,
                ctx,
                prompt: prompt.into(),
                etcd_cli,
                elec: Mutex::new(None),
                session_lease: AtomicI64::new(0),
                campaign: Mutex::new(None),
                listener: Mutex::new(None),
                etcd_ses: Mutex::new(None),
            }),
        }
    }
}

impl OwnerInner {
    fn etcd_ses(&self) -> Option<Arc<Session>> {
        lock(&self.etcd_ses).clone()
    }

    /// Go `tryToBeOwnerOnce`.
    fn try_to_be_owner_once(&self) -> Result<(), String> {
        let lease = self.session_lease.load(Ordering::Acquire);
        let elec = Election::new(&self.etcd_cli, lease, &self.key);
        // modifications to the same key multiple times within a single
        // transaction are forbidden in etcd, so we cannot use delete by prefix
        // and put in a single txn.
        // if below campaign failed, it will resign automatically, but if resign
        // also failed, the old key might already exist
        let delete_keys = self
            .etcd_cli
            .get_prefix_metadata(elec.prefix.as_bytes())?
            .into_iter()
            .map(|kv| kv.key)
            .filter(|key| key != elec.key.as_bytes())
            .collect();
        self.etcd_cli.delete_keys_and_put_with_lease(delete_keys, elec.key.as_bytes(), self.id.as_bytes(), lease)?;
        // Campaign will wait until there is no key with smaller create-revision, either
        // current instance become owner or all the keys are deleted, in case other nodes
        // put keys in between previous get and txn, and makes current node never become
        // the owner, so we add a timeout to avoid blocking.
        let (ctx, cancel) = Context::with_timeout(&self.ctx, KEY_OP_DEFAULT_TIMEOUT);
        let campaigned = elec.campaign(&ctx, self.id.as_bytes());
        cancel.cancel();
        campaigned.map(drop)
    }

    /// Go `toBeOwner`.
    fn to_be_owner(&self, elec: Arc<Election>) {
        *lock(&self.elec) = Some(elec);
        self.logger.info("become owner", &[]);
        let listener = lock(&self.listener).clone();
        if let Some(listener) = listener {
            listener.on_become_owner();
        }
    }

    /// Go `RetireOwner`.
    fn retire_owner(&self) {
        *lock(&self.elec) = None;
        self.logger.info("retire owner", &[]);
        let listener = lock(&self.listener).clone();
        if let Some(listener) = listener {
            listener.on_retire_owner();
        }
    }

    /// Go `campaignLoop`.
    fn campaign_loop(&self, campaign_context: &Context) {
        let mut lease_not_found = false;
        loop {
            if campaign_context.err().is_some() {
                if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/owner/MockDelOwnerKey")
                    .is_some_and(|val| val.string() == "delOwnerKeyAndNotOwner")
                {
                    self.logger.info("mock break campaign and don't clear related info", &[]);
                    return;
                }
                self.logger.info("break campaign loop, context is done", &[]);
                return;
            }
            let mut etcd_ses = self.etcd_ses().filter(|session| !session.is_done());
            if etcd_ses.is_none() || lease_not_found {
                self.logger.info(
                    if lease_not_found {
                        "meet lease not found error, refresh session"
                    } else {
                        "etcd session done, refresh it"
                    },
                    &[],
                );
                if let Err(error) = self.refresh_session(NEW_SESSION_RETRY_UNLIMITED, manager_session_ttl()) {
                    self.logger.info("break campaign loop, refresh session failed", &[zap_error(&error)]);
                    return;
                }
                lease_not_found = false;
                etcd_ses = self.etcd_ses();
            }
            let Some(etcd_ses) = etcd_ses else {
                continue;
            };

            if let Err(error) = self.campaign_and_watch(campaign_context, &etcd_ses) {
                CAMPAIGN_OWNER_TOTAL.with_label_values(&[&self.prompt, &error]).inc();
                // If the etcd server turns clocks forward, the following case may occur.
                // The etcd server deletes this session's lease ID, but etcd session doesn't find it.
                // In this time if we do the campaign operation, the etcd server will return ErrLeaseNotFound.
                lease_not_found = error.contains("lease not found");
                self.logger.info("campaign and watch failed", &[zap_error(&error)]);
                // clientv3 waits for a connection where this client answers
                // at once; do not spin on an unreachable etcd.
                campaign_context.sleep(KEY_OP_RETRY_INTERVAL);
            }
        }
    }

    /// Go `campaignAndWatch`.
    fn campaign_and_watch(&self, ctx: &Context, etcd_ses: &Arc<Session>) -> Result<(), String> {
        let elec = Arc::new(Election::new(&self.etcd_cli, etcd_ses.lease(), &self.key));
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/owner/beforeElectionCampaign", &mut etcd_ses.lease());
        elec.campaign(ctx, self.id.as_bytes())?;

        let (owner_key, curr_rev) = get_owner_key_info(ctx, self.etcd_cli.as_ref(), &self.key, &self.id)?;

        self.to_be_owner(elec);

        let watched = self.watch_owner(ctx, etcd_ses, &owner_key, curr_rev);
        self.logger.info("watch owner finished", &error_field(&watched));
        self.retire_owner();

        CAMPAIGN_OWNER_TOTAL.with_label_values(&[&self.prompt, NO_LONGER_OWNER]).inc();
        self.logger.info("is not the owner", &[]);
        watched
    }

    /// Go `closeSession`.
    fn close_session(&self) {
        let session = lock(&self.etcd_ses).take();
        if let Some(Err(error)) = session.map(|session| session.close()) {
            self.logger.info("etcd session close failed", &[zap_error(&error)]);
        }
    }

    /// Go `refreshSession`. The session lives in the manager's context, so
    /// that `BreakCampaignLoop` can stop campaigning without orphaning it.
    fn refresh_session(&self, retry_cnt: u64, ttl: i64) -> Result<(), String> {
        self.close_session();
        let log_prefix = format!("[{}] {} ownerManager {}", self.prompt, self.key, self.id);
        let etcd_cli: Arc<dyn LeaseClient> = Arc::clone(&self.etcd_cli) as Arc<dyn LeaseClient>;
        let sess = new_session(&self.ctx, &log_prefix, &etcd_cli, retry_cnt, ttl)?;
        self.session_lease.store(sess.lease(), Ordering::Release);
        *lock(&self.etcd_ses) = Some(Arc::new(sess));
        Ok(())
    }

    /// Go `watchOwner`: watches the owner key since `curr_rev + 1`.
    fn watch_owner(&self, ctx: &Context, etcd_session: &Session, key: &str, curr_rev: i64) -> Result<(), String> {
        let logger = self
            .logger
            .with_fields(&[tidb_log::Field::string("ownerKey", key), Field::new("currRev", Value::I64(curr_rev))]);
        let count = |result: &str| WATCH_OWNER_TOTAL.with_label_values(&[&self.prompt, result]).inc();
        logger.info("watching owner key", &[]);
        let watch = self.etcd_cli.watch(key.as_bytes(), curr_rev + 1)?;
        let (session_done, ctx_done) = (etcd_session.done(), ctx.done());
        tidb_goruntime::select! {
            recv(watch.events) -> event => match event {
                Err(_) => {
                    count(WATCHER_CLOSED);
                    logger.info("watcher is closed, no owner", &[]);
                    Err(format!("watcher is closed, key: {key}"))
                }
                Ok(OwnerWatchEvent::Canceled(error)) => {
                    count(CANCELLED);
                    logger.info("watch canceled, no owner", &[zap_error(&error)]);
                    Err(format!("watch canceled, key: {key}"))
                }
                Ok(OwnerWatchEvent::Deleted) => {
                    count(DELETED);
                    logger.info("watch failed, owner is deleted", &[]);
                    Ok(())
                }
            },
            recv(session_done) -> _ => {
                count(SESSION_DONE);
                Ok(())
            }
            recv(ctx_done) -> _ => {
                count(CTX_DONE);
                Ok(())
            }
        }
    }
}

impl Manager for OwnerManager {
    fn id(&self) -> &str {
        &self.inner.id
    }

    fn is_owner(&self) -> bool {
        lock(&self.inner.elec).is_some()
    }

    fn retire_owner(&self) {
        self.inner.retire_owner();
    }

    fn get_owner_id(&self, context: &Context) -> Result<String, String> {
        let (owner, _) = get_owner_info(context, self.inner.etcd_cli.as_ref(), &self.inner.key)?;
        String::from_utf8(split_owner_values(&owner.value).0.to_vec())
            .map_err(|error| error.to_string())
    }

    fn set_owner_op_value(&self, context: &Context, op: OpType) -> Result<(), String> {
        let m = &self.inner;
        // owner don't change.
        let (owner, _) = get_owner_info(context, m.etcd_cli.as_ref(), &m.key)?;
        let (owner_id, curr_op) = split_owner_values(&owner.value);
        if curr_op == op {
            m.logger.info(
                "set owner op is the same as the original, so do nothing.",
                &[Field::new("op", Value::Str(op.to_string()))],
            );
            return Ok(());
        }
        if owner_id != m.id.as_bytes() {
            return Err("ownerInfoNotMatch".to_owned());
        }
        let new_owner_val = join_owner_values(owner_id, op);

        if let Some(val) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/owner/MockDelOwnerKey") {
            mock_del_owner_key(&val.string(), &owner.key, self)?;
        }

        let lease = m.session_lease.load(Ordering::Acquire);
        let put = m
            .etcd_cli
            .compare_and_put_with_lease(&owner.key, owner.mod_revision, &new_owner_val, lease)
            .and_then(|succeeded| {
                succeeded.then_some(()).ok_or_else(|| "put owner key failed, cmp is false".to_owned())
            });
        let mut fields = vec![
            Field::new("owner key", Value::Str(String::from_utf8_lossy(&owner.key).into_owned())),
            Field::new("ownerID", Value::ByteString(owner_id.to_vec())),
            Field::new("old Op", Value::Str(curr_op.to_string())),
            Field::new("op", Value::Str(op.to_string())),
        ];
        fields.extend(error_field(&put));
        m.logger.info("set owner op value", &fields);
        WATCH_OWNER_TOTAL
            .with_label_values(&[&m.prompt, &format!("{PUT_VALUE}_{}", tidb_metrics::ret_label(&put))])
            .inc();
        put
    }

    fn campaign_owner(&self, with_ttl: &[i64]) -> Result<(), String> {
        let m = &self.inner;
        let mut campaign = lock(&m.campaign);
        if campaign.is_some() {
            return Ok(());
        }
        let ttl = match with_ttl {
            [ttl] => *ttl,
            _ => manager_session_ttl(),
        };
        match m.etcd_ses() {
            None => {
                m.logger.info("start campaign owner", &[]);
                m.refresh_session(NEW_SESSION_DEFAULT_RETRY_CNT, ttl)?;
            }
            Some(session) => m.logger.info(
                "start campaign owner with existing session",
                &[Field::new("lease", Value::Str(tidb_util::etcd::format_lease_id(session.lease())))],
            ),
        }
        let (campaign_context, campaign_cancel) = Context::with_cancel(&m.ctx);
        let manager = Arc::clone(m);
        let worker = tidb_goruntime::go::Builder::new()
            .name("owner-campaign".to_owned())
            .spawn(move || {
                let looped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    manager.campaign_loop(&campaign_context);
                }));
                if let Err(panic) = looped {
                    manager.logger.error(
                        "recover panic",
                        &[
                            tidb_log::Field::string("prompt", &manager.prompt),
                            Field::new("error", Value::Str(tidb_logutil::panic_text(panic.as_ref()))),
                            Field { key: "buffer".to_owned(), ..tidb_logutil::zap_stack() },
                        ],
                    );
                    tidb_metrics::panic::PANIC_TOTAL.with_label_values(&["ddl-owner"]).inc();
                }
            })
            .map_err(|error| error.to_string())?;
        *campaign = Some((campaign_cancel, worker));
        Ok(())
    }

    fn campaign_cancel(&self) {
        self.break_campaign_loop();
        self.inner.close_session();
    }

    fn break_campaign_loop(&self) {
        let campaign = lock(&self.inner.campaign).take();
        if let Some((campaign_cancel, worker)) = campaign {
            campaign_cancel.cancel();
            let _ = worker.join();
        }
    }

    fn resign_owner(&self, context: &Context) -> Result<(), String> {
        let elec = lock(&self.inner.elec).clone();
        let Some(elec) = elec else {
            return Err("This node is not a owner, can't be resigned".to_owned());
        };
        if let Some(error) = context.err() {
            return Err(error.to_string());
        }
        elec.resign()?;

        self.inner.logger.warn("resign owner success", &[]);
        Ok(())
    }

    fn close(&self) {
        // same as CampaignCancel
        self.campaign_cancel();
    }

    fn set_listener(&self, listener: Arc<dyn Listener>) {
        *lock(&self.inner.listener) = Some(listener);
    }

    fn force_to_be_owner(&self, _context: &Context) -> Result<(), String> {
        let m = &self.inner;
        m.logger.info("force to be owner", &[]);
        m.refresh_session(NEW_SESSION_DEFAULT_RETRY_CNT, manager_session_ttl())?;

        // due to issue https://github.com/pingcap/tidb/issues/54689, if the cluster
        // version before upgrade don't have fix, when retire owners runs on older version
        // and trying to be the new owner, it's possible that multiple owner exist at
        // the same time, it cannot be avoided completely, but we can use below 2 strategies
        // to mitigate this issue:
        //   1. when trying to be owner, we delete all existing owner related keys and
        //      put new key in a single txn, if we delete the key one by one, other node
        //      might become the owner, it will have more chances to trigger previous issue.
        //   2. sleep for a while before trying to be owner to make sure there is an owner in
        //      the cluster, and it has started watching.
        for _ in 0..3 {
            // we need to sleep in every retry, as other TiDB nodes will start campaign
            // immediately after we delete their key.
            tidb_goruntime::proc::sleep(Duration::from_millis(
                WAIT_TIME_ON_FORCE_OWNER_MILLIS.load(Ordering::Acquire).unsigned_abs(),
            ));
            match m.try_to_be_owner_once() {
                Ok(()) => break,
                Err(error) => {
                    m.logger.warn("failed to retire owner on older version", &[zap_error(&error)]);
                }
            }
        }
        Ok(())
    }
}

impl Drop for OwnerManager {
    fn drop(&mut self) {
        if Arc::strong_count(&self.inner) == 1 {
            self.close();
        }
    }
}

fn campaign_key(owner_path: &str, lease: i64) -> String {
    format!("{owner_path}/{lease:x}")
}

/// Go `zap.Error(err)`, which adds nothing for a nil error.
fn error_field<T>(result: &Result<T, String>) -> Vec<Field> {
    result.as_ref().err().map(zap_error).into_iter().collect()
}

/// Go `ManagerSessionTTL`, which `setManagerSessionTTL` reads from the
/// environment when the package is loaded.
fn manager_session_ttl() -> i64 {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        let Some(ttl) = std::env::var("tidb_manager_ttl").ok().filter(|ttl| !ttl.is_empty()) else {
            return;
        };
        match ttl.parse::<i64>() {
            Ok(ttl) => MANAGER_SESSION_TTL.store(ttl, Ordering::Release),
            Err(error) => bg_logger().warn("set manager session TTL failed", &[zap_error(error)]),
        }
    });
    MANAGER_SESSION_TTL.load(Ordering::Acquire)
}

/// Go `getOwnerInfo`: the owner's key and the response's header revision,
/// from which the campaign's watch starts.
fn get_owner_info(
    context: &Context,
    store: &dyn OwnerStore,
    owner_path: &str,
) -> Result<(EtcdKeyValue, i64), String> {
    let logger = bg_logger().with_fields(&[tidb_log::Field::string("key", owner_path)]);
    let mut last_error = String::new();
    for i in 0..3 {
        if let Some(error) = context.err() {
            return Err(error.to_string());
        }
        match store.get_prefix_metadata_with_revision(owner_path.as_bytes()) {
            Ok((entries, revision)) => {
                let entry = entries.into_iter().next().ok_or_else(|| "election: no leader".to_owned())?;
                return Ok((entry, revision));
            }
            Err(error) => last_error = error,
        }
        logger.info(
            "etcd-cli get owner info failed",
            &[Field::new("retryCnt", Value::I64(i)), zap_error(&last_error)],
        );
        tidb_goruntime::proc::sleep(KEY_OP_RETRY_INTERVAL);
    }
    logger.warn("etcd-cli get owner info failed", &[zap_error(&last_error)]);
    Err(last_error)
}

/// Go `GetOwnerOpValue`: the owner's current operation value; without an
/// etcd client, the mock managers' one.
pub fn get_owner_op_value(
    context: &Context,
    store: Option<&dyn OwnerStore>,
    owner_path: &str,
) -> Result<OpType, String> {
    let Some(store) = store else {
        return Ok(mock::mock_owner_op_value());
    };
    let op = get_owner_info(context, store, owner_path).map(|(owner, _)| split_owner_values(&owner.value).1);
    bg_logger().info(
        "get owner op value",
        &[
            tidb_log::Field::string("key", owner_path),
            Field::new("owner op", Value::Str(op.as_ref().copied().unwrap_or_default().to_string())),
        ],
    );
    op
}

/// Go `GetOwnerKeyInfo`: the owner key, once its owner is checked to be
/// `id`, and the response's header revision -- the watch must start from
/// that revision + 1 so no event past the read is missed.
pub fn get_owner_key_info(
    context: &Context,
    store: &dyn OwnerStore,
    owner_path: &str,
    id: &str,
) -> Result<(String, i64), String> {
    let (owner, curr_revision) = get_owner_info(context, store, owner_path)?;
    let owner_id = split_owner_values(&owner.value).0;
    let key = String::from_utf8_lossy(&owner.key).into_owned();
    bg_logger().info(
        "get owner",
        &[
            tidb_log::Field::string("key", owner_path),
            tidb_log::Field::string("owner key", &key),
            Field::new("ownerID", Value::ByteString(owner_id.to_vec())),
        ],
    );
    if owner_id != id.as_bytes() {
        bg_logger().warn(
            "is not the owner",
            &[
                tidb_log::Field::string("key", owner_path),
                tidb_log::Field::string("id", id),
                tidb_log::Field::string("ownerID", String::from_utf8_lossy(owner_id)),
            ],
        );
        return Err("ownerInfoNotMatch".to_owned());
    }
    Ok((key, curr_revision))
}

/// Go `mockDelOwnerKey` (`MockDelOwnerKey`): the owner key goes, after the
/// campaign is cancelled (`delOwnerKeyAndNotOwner`) or with the manager left
/// to win the next campaign (`onlyDelOwnerKey`).
fn mock_del_owner_key(mock_cal: &str, owner_key: &[u8], m: &OwnerManager) -> Result<(), String> {
    let check_is_owner = |check_true: bool| {
        // 5s
        for _ in 0..100 {
            if Manager::is_owner(m) == check_true {
                break;
            }
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(50));
        }
        if Manager::is_owner(m) == check_true {
            Ok(())
        } else {
            Err(format!("expect manager state:{check_true}"))
        }
    };
    let mut need_check_owner = false;
    match mock_cal {
        "delOwnerKeyAndNotOwner" => {
            m.campaign_cancel();
            // Make sure the manager is not owner. And it will exit campaignLoop.
            check_is_owner(false)?;
        }
        "onlyDelOwnerKey" => need_check_owner = true,
        _ => {}
    }
    m.inner.etcd_cli.delete(owner_key)?;
    if need_check_owner {
        // Mock the manager become not owner because the owner is deleted(like TTL is timeout).
        // And then the manager campaigns the owner again, and become the owner.
        check_is_owner(true)?;
    }
    Ok(())
}

/// Go `WatchOwnerForTest`: a manager's `watchOwner`, under a session of its
/// own.
pub fn watch_owner_for_test(
    context: &Context,
    manager: &OwnerManager,
    etcd_session: &Session,
    key: &str,
    create_revision: i64,
) -> Result<(), String> {
    manager.inner.watch_owner(context, etcd_session, key, create_revision)
}

/// Go `splitOwnerValues`: the owner ID and the op an owner key's value
/// carries.
pub fn split_owner_values(value: &[u8]) -> (&[u8], OpType) {
    // Go indexes `vals[1][0]` whenever the value splits into exactly two
    // parts, so a value like "one_" (empty op part) panics there; etcd never
    // stores such a value in production. This port deliberately returns
    // OpNone for that and for any shape with more than two parts, matching
    // Go's `len(vals) != 2` arm.
    let mut parts = value.split(|byte| *byte == b'_');
    let owner_id = parts.next().unwrap_or_default();
    let Some(op_bytes) = parts.next() else {
        return (owner_id, OpType::NONE);
    };
    if parts.next().is_some() {
        return (owner_id, OpType::NONE);
    }
    (
        owner_id,
        OpType::from_byte(op_bytes.first().copied().unwrap_or(0)),
    )
}

fn join_owner_values(owner_id: &[u8], op: OpType) -> Vec<u8> {
    let mut value = Vec::with_capacity(owner_id.len() + 2);
    value.extend_from_slice(owner_id);
    value.push(b'_');
    value.push(op.as_byte());
    value
}

fn lock<T>(mutex: &Mutex<T>) -> tidb_goruntime::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Go `AcquireDistributedLock`: takes the etcd mutex `key` and returns the
/// function that releases it.
pub fn acquire_distributed_lock(
    context: &Context,
    store: Arc<dyn OwnerStore>,
    key: &str,
    ttl_seconds: i64,
) -> Result<Box<dyn FnOnce() + Send>, String> {
    let se = Session::new(&Context::background(), Arc::clone(&store) as Arc<dyn LeaseClient>, ttl_seconds)?;
    let mu = Election::new(&store, se.lease(), key);
    let max_retry_cnt = 10;
    let mut err = tidb_util::misc::run_with_retry(max_retry_cnt, tidb_util::misc::RETRY_INTERVAL, || {
        let locked = mu.lock(context);
        (locked.is_err(), locked)
    })
    .err();
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/owner/mockAcquireDistLockFailed", &mut err);
    let close_session = move || {
        if let Err(error) = se.close() {
            bg_logger().warn("close session error", &[zap_error(&error)]);
        }
    };
    if let Some(error) = err {
        close_session();
        return Err(error);
    }
    let key = key.to_owned();
    bg_logger().info("acquire distributed lock success", &[tidb_log::Field::string("key", &key)]);
    Ok(Box::new(move || {
        match mu.resign() {
            Err(error) => bg_logger()
                .warn("release distributed lock error", &[zap_error(&error), tidb_log::Field::string("key", &key)]),
            Ok(()) => bg_logger().info("release distributed lock success", &[tidb_log::Field::string("key", &key)]),
        }
        close_session();
    }))
}
