// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, Once};
use std::time::{Duration, Instant};

use tidb_domain_sqlsvrapi::{KsRuntimeHandle, Runtime};
use tidb_gocontext::Context;

/// Go `crossKSRuntimeIdleTimeout`.
const CROSS_KS_RUNTIME_IDLE_TIMEOUT: Duration = Duration::from_secs(30 * 60);
/// Go `crossKSRuntimeSweepInterval`.
const CROSS_KS_RUNTIME_SWEEP_INTERVAL: Duration = Duration::from_secs(60);

/// Go `errManagerClosed`.
pub const ERR_MANAGER_CLOSED: &str = "cross keyspace runtime manager is closed";

/// Go `SessionManager`'s runtime and close operations, implemented by the owner
/// of the target store, sessions, schema synchronization and server registration.
/// This trait is the Rust boundary for Go's concrete resource owner, not a
/// factory for reusing the current keyspace's sessions.
pub trait SessionManager<C: ?Sized>: Runtime<C> {
    /// Go `SessionManager.InfoCache`.
    fn info_cache(&self) -> Arc<tidb_infoschema_issyncer::catalog_watch::InfoCache>;
    /// Go `SessionManager.close(afterWorkersStopped)`: closes sessions and
    /// workers, calls `after_workers_stopped`, then releases leases, etcd and
    /// the target store. The SYSTEM store is owned outside the runtime.
    fn close(&self, after_workers_stopped: Option<&dyn Fn()>);
}

/// Go `runtimeState`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RuntimeState {
    Initializing,
    Ready,
    /// Workers may still reenter GetOrCreate while they drain.
    Draining,
    /// Workers have stopped; the runtime is hidden until resource cleanup ends.
    Closing,
}

/// Go's `chan struct{}` completion signal, closed once: dropping the only
/// sender disconnects every receiver.
#[derive(Clone)]
struct Done {
    closed: crossbeam_channel::Receiver<()>,
    close: Arc<Mutex<Option<crossbeam_channel::Sender<()>>>>,
}

impl Default for Done {
    fn default() -> Self {
        let (tx, rx) = crossbeam_channel::bounded(0);
        Self {
            closed: rx,
            close: Arc::new(Mutex::new(Some(tx))),
        }
    }
}

impl Done {
    fn close(&self) {
        self.close.lock().unwrap().take();
    }

    /// Go `<-done`.
    fn wait(&self) {
        let _ = self.closed.recv();
    }

    /// Go `select { case <-ctx.Done(): case <-done: }`.
    fn wait_with_context(&self, ctx: &Context) -> Result<(), String> {
        crossbeam_channel::select! {
            recv(ctx.done()) -> _ => Err(ctx_err(ctx)),
            recv(self.closed) -> _ => Ok(()),
        }
    }
}

/// Go `ctx.Err()` once `ctx.Done()` fired.
fn ctx_err(ctx: &Context) -> String {
    ctx.err()
        .unwrap_or(tidb_gocontext::CtxError::Canceled)
        .to_string()
}

/// Go `sessionManagerFactory`: creates the keyspace's runtime; cancellation
/// is checked before each store-open attempt and after a successful open.
pub trait CreateSessionManager<C: ?Sized>:
    FnOnce(&Context, &str) -> Result<Arc<dyn SessionManager<C>>, String>
{
}
impl<C: ?Sized, F: FnOnce(&Context, &str) -> Result<Arc<dyn SessionManager<C>>, String>>
    CreateSessionManager<C> for F
{
}

/// Go `runtimeEntry`: the runtime of one keyspace, guarded by the manager's
/// lock. `id` is Go's entry pointer identity.
struct RuntimeEntry<C: ?Sized> {
    id: u64,
    sess_mgr: Option<Arc<dyn SessionManager<C>>>,
    state: RuntimeState,
    /// Go `done`: closed when initialization or teardown finishes; `None`
    /// while ready.
    done: Option<Done>,
    active_holders: HashSet<String>,
    last_release_at: Option<Instant>,
}

impl<C: ?Sized> RuntimeEntry<C> {
    /// Go `runtimeEntry.visible`: session factories can use a published
    /// runtime until its workers have stopped, including during teardown.
    fn visible(&self) -> bool {
        self.sess_mgr.is_some() && self.state != RuntimeState::Closing
    }

    /// Go `runtimeEntry.startClosing`: draining workers and closing
    /// resources share one completion signal.
    fn start_closing(&mut self) {
        self.state = RuntimeState::Draining;
        self.done = Some(Done::default());
    }
}

/// Go `Manager.mu`'s guarded fields.
struct ManagerState<C: ?Sized> {
    /// Keyspace name -> runtime entry. Placeholders serialize initialization
    /// and teardown for each keyspace and remain until all cleanup finishes.
    runtimes: HashMap<String, RuntimeEntry<C>>,
    closed: bool,
    next_id: u64,
}

/// Go `Manager`. Runtime state transitions are serialized by its lock;
/// initialization, teardown and waits happen outside it.
pub struct Manager<C: ?Sized> {
    store_keyspace: String,
    state: Mutex<ManagerState<C>>,
}

/// Go `entryLookup`.
enum EntryLookup<C: ?Sized> {
    /// A usable runtime (with its holder count for an acquisition).
    Found(Arc<dyn SessionManager<C>>, u64, usize),
    /// A fresh placeholder this caller initializes.
    Initialize(u64),
    /// Another transition is in flight; wait and retry.
    Wait(Done),
    /// The holder already holds the runtime.
    Duplicate(usize),
}

impl<C: ?Sized + 'static> Manager<C> {
    /// Go `NewManager`: remembers the owning store's keyspace, not global config.
    pub fn new(store_keyspace: String) -> Self {
        Self {
            store_keyspace,
            state: Mutex::new(ManagerState {
                runtimes: HashMap::new(),
                closed: false,
                next_id: 0,
            }),
        }
    }

    /// Go `Manager.GetAllKeyspace`: the visible runtimes.
    pub fn get_all_keyspace(&self) -> Vec<String> {
        let state = self.state.lock().unwrap();
        state
            .runtimes
            .iter()
            .filter(|(_, entry)| entry.visible())
            .map(|(ks, _)| ks.clone())
            .collect()
    }

    /// Go `Manager.get`.
    fn get(&self, ks: &str) -> Option<Arc<dyn SessionManager<C>>> {
        let state = self.state.lock().unwrap();
        state
            .runtimes
            .get(ks)
            .filter(|entry| entry.visible())
            .and_then(|entry| entry.sess_mgr.clone())
    }

    /// Go `Manager.validateTargetKS`.
    fn validate_target_ks(&self, ks: &str) -> Result<(), String> {
        if tidb_config_kerneltype::is_classic() || self.store_keyspace == ks {
            return Err(
                "cross keyspace is not available in classic kernel or current keyspace".into(),
            );
        }
        Ok(())
    }

    /// Go `Manager.GetOrCreate`: raw callers do not start an idle deadline.
    pub fn get_or_create(
        &self,
        ks: &str,
        create_session_manager: impl CreateSessionManager<C>,
    ) -> Result<Arc<dyn SessionManager<C>>, String> {
        self.validate_target_ks(ks)?;
        if let Some(manager) = self.get(ks) {
            return Ok(manager);
        }
        self.get_or_create_raw_entry(ks, create_session_manager)
    }

    /// Go `Manager.Acquire`: one holder may not acquire a keyspace twice.
    pub fn acquire(
        self: &Arc<Self>,
        ks: &str,
        holder_id: &str,
        create_session_manager: impl CreateSessionManager<C>,
    ) -> Result<Arc<dyn KsRuntimeHandle<C>>, String> {
        self.acquire_with_context(
            &Context::background(),
            ks,
            holder_id,
            create_session_manager,
        )
    }

    /// Go `Manager.AcquireWithContext`: honors cancellation while waiting for
    /// runtime initialization or teardown, before each store-open attempt, and
    /// during retry backoff. A driver open and runtime initialization each run
    /// to completion once started. Acquisition checks for cancellation after a
    /// successful open and before registering a holder.
    pub fn acquire_with_context(
        self: &Arc<Self>,
        ctx: &Context,
        ks: &str,
        holder_id: &str,
        create_session_manager: impl CreateSessionManager<C>,
    ) -> Result<Arc<dyn KsRuntimeHandle<C>>, String> {
        if holder_id.is_empty() {
            return Err("cross keyspace runtime holderID must not be empty".into());
        }
        self.validate_target_ks(ks)?;
        let (sess_mgr, entry_id, holder_count) =
            self.acquire_entry(ctx, ks, holder_id, create_session_manager)?;
        tidb_logutil::bg_logger().info(
            "acquire cross keyspace runtime",
            &[
                tidb_log::Field::new("targetKS", tidb_log::Value::Str(ks.to_owned())),
                tidb_log::Field::new("holderID", tidb_log::Value::Str(holder_id.to_owned())),
                tidb_log::Field::new(
                    "activeHolderCount",
                    tidb_log::Value::I64(holder_count as i64),
                ),
            ],
        );
        Ok(Arc::new(RuntimeHandle {
            manager: Arc::clone(self),
            target_ks: ks.to_owned(),
            holder_id: holder_id.to_owned(),
            entry_id,
            sess_mgr,
            release_once: Once::new(),
        }))
    }

    /// Go `Manager.newInitializingEntry`, under the lock with no entry for ks.
    fn new_initializing_entry(state: &mut ManagerState<C>, ks: &str) -> u64 {
        state.next_id += 1;
        let id = state.next_id;
        state.runtimes.insert(
            ks.to_owned(),
            RuntimeEntry {
                id,
                sess_mgr: None,
                state: RuntimeState::Initializing,
                done: Some(Done::default()),
                active_holders: HashSet::new(),
                last_release_at: None,
            },
        );
        id
    }

    /// Go `Manager.lookupOrReserveEntry`: a raw lookup (empty holder) may use
    /// a published runtime while its workers start or drain; a holder can
    /// only enter a ready runtime.
    fn lookup_or_reserve_entry(
        &self,
        ctx: &Context,
        ks: &str,
        holder_id: &str,
    ) -> Result<EntryLookup<C>, String> {
        let mut state = self.state.lock().unwrap();
        if let Some(error) = ctx.err() {
            return Err(error.to_string());
        }
        if !holder_id.is_empty() && state.closed {
            return Err(ERR_MANAGER_CLOSED.to_owned());
        }
        let closed = state.closed;
        let Some(entry) = state.runtimes.get_mut(ks) else {
            if closed {
                return Err(ERR_MANAGER_CLOSED.to_owned());
            }
            return Ok(EntryLookup::Initialize(Self::new_initializing_entry(
                &mut state, ks,
            )));
        };
        if holder_id.is_empty() && entry.visible() {
            return Ok(EntryLookup::Found(
                entry.sess_mgr.clone().unwrap(),
                entry.id,
                0,
            ));
        }
        if !holder_id.is_empty() && entry.state == RuntimeState::Ready {
            let holder_count = entry.active_holders.len();
            if entry.active_holders.contains(holder_id) {
                return Ok(EntryLookup::Duplicate(holder_count));
            }
            entry.active_holders.insert(holder_id.to_owned());
            return Ok(EntryLookup::Found(
                entry.sess_mgr.clone().unwrap(),
                entry.id,
                holder_count + 1,
            ));
        }
        Ok(EntryLookup::Wait(
            entry
                .done
                .clone()
                .expect("a transitioning runtime has a completion signal"),
        ))
    }

    /// Go `Manager.getOrCreateRawEntry`: may return a published runtime while
    /// its workers start or drain; waits for unpublished initialization or
    /// teardown.
    fn get_or_create_raw_entry(
        &self,
        ks: &str,
        create_session_manager: impl CreateSessionManager<C>,
    ) -> Result<Arc<dyn SessionManager<C>>, String> {
        let background = Context::background();
        let mut create = Some(create_session_manager);
        loop {
            match self.lookup_or_reserve_entry(&background, ks, "")? {
                EntryLookup::Initialize(id) => {
                    let create = create.take().expect("one initialization per lookup loop");
                    return self
                        .initialize_entry(&background, ks, id, "", create)
                        .map(|(mgr, _)| mgr);
                }
                EntryLookup::Found(mgr, _, _) => return Ok(mgr),
                EntryLookup::Wait(done) => {
                    tidb_failpoint::inject_call(
                        "github.com/pingcap/tidb/pkg/domain/crossks/beforeRuntimeEntryWait",
                        &mut ks.to_owned(),
                    );
                    done.wait();
                }
                EntryLookup::Duplicate(_) => unreachable!("a raw lookup has no holder"),
            }
        }
    }

    /// Go `Manager.acquireEntry`: admits the holder only after initialization.
    fn acquire_entry(
        &self,
        ctx: &Context,
        ks: &str,
        holder_id: &str,
        create_session_manager: impl CreateSessionManager<C>,
    ) -> Result<(Arc<dyn SessionManager<C>>, u64, usize), String> {
        let mut create = Some(create_session_manager);
        loop {
            match self.lookup_or_reserve_entry(ctx, ks, holder_id)? {
                EntryLookup::Initialize(id) => {
                    let create = create.take().expect("one initialization per lookup loop");
                    let (mgr, holder_count) =
                        self.initialize_entry(ctx, ks, id, holder_id, create)?;
                    return Ok((mgr, id, holder_count));
                }
                EntryLookup::Wait(done) => {
                    tidb_failpoint::inject_call(
                        "github.com/pingcap/tidb/pkg/domain/crossks/beforeRuntimeEntryWait",
                        &mut ks.to_owned(),
                    );
                    done.wait_with_context(ctx)?;
                }
                EntryLookup::Duplicate(holder_count) => {
                    tidb_logutil::bg_logger().warn(
                        "cross keyspace runtime already acquired",
                        &[
                            tidb_log::Field::new("targetKS", tidb_log::Value::Str(ks.to_owned())),
                            tidb_log::Field::new(
                                "holderID",
                                tidb_log::Value::Str(holder_id.to_owned()),
                            ),
                            tidb_log::Field::new(
                                "activeHolderCount",
                                tidb_log::Value::I64(holder_count as i64),
                            ),
                        ],
                    );
                    return Err(format!(
                        "cross keyspace runtime for keyspace {ks} is already acquired by holderID {holder_id}"
                    ));
                }
                EntryLookup::Found(mgr, id, holder_count) => return Ok((mgr, id, holder_count)),
            }
        }
    }

    /// Go `Manager.removeEntry`: finishes an initialization failure or a
    /// completed teardown and wakes its waiters.
    fn remove_entry(&self, ks: &str, id: u64) {
        let mut state = self.state.lock().unwrap();
        if state.runtimes.get(ks).is_some_and(|entry| entry.id == id) {
            let entry = state.runtimes.remove(ks).unwrap();
            if let Some(done) = entry.done {
                done.close();
            }
        }
    }

    /// Go `Manager.publishEntry`.
    fn publish_entry(&self, ks: &str, id: u64, mgr: &Arc<dyn SessionManager<C>>) -> bool {
        let mut state = self.state.lock().unwrap();
        if state.closed {
            return false;
        }
        let entry = state
            .runtimes
            .get_mut(ks)
            .filter(|entry| entry.id == id)
            .expect("the initializing placeholder");
        entry.sess_mgr = Some(Arc::clone(mgr));
        true
    }

    /// Go `Manager.finishInitializingEntry`: admits the creator before
    /// waking waiters, which could otherwise acquire and eagerly release the
    /// runtime before its first holder is registered.
    fn finish_initializing_entry(
        &self,
        ctx: &Context,
        ks: &str,
        id: u64,
        holder_id: &str,
    ) -> (usize, Result<(), String>) {
        let mut state = self.state.lock().unwrap();
        let mut err = ctx.err().map(|error| error.to_string());
        if state.closed {
            err = Some(ERR_MANAGER_CLOSED.to_owned());
        }
        let entry = state
            .runtimes
            .get_mut(ks)
            .filter(|entry| entry.id == id)
            .expect("the initializing placeholder");
        if err.is_none() && !holder_id.is_empty() {
            entry.active_holders.insert(holder_id.to_owned());
        } else if err.is_some() {
            // Let the idle sweep reclaim a runtime published without a holder.
            entry.last_release_at = Some(Instant::now());
        }
        let holder_count = entry.active_holders.len();
        entry.state = RuntimeState::Ready;
        if let Some(done) = entry.done.take() {
            done.close();
        }
        (holder_count, err.map_or(Ok(()), Err))
    }

    /// Go `Manager.initializeEntry`: owns the placeholder until the runtime
    /// is ready; shutdown waits for that same placeholder.
    fn initialize_entry(
        &self,
        ctx: &Context,
        ks: &str,
        id: u64,
        holder_id: &str,
        create_session_manager: impl CreateSessionManager<C>,
    ) -> Result<(Arc<dyn SessionManager<C>>, usize), String> {
        let mgr = match create_session_manager(ctx, ks) {
            Ok(mgr) => mgr,
            Err(error) => {
                self.remove_entry(ks, id);
                return Err(error);
            }
        };
        if !self.publish_entry(ks, id, &mgr) {
            mgr.close(None);
            self.remove_entry(ks, id);
            return Err(ERR_MANAGER_CLOSED.to_owned());
        }
        let (holder_count, finished) = self.finish_initializing_entry(ctx, ks, id, holder_id);
        finished?;
        Ok((mgr, holder_count))
    }

    /// Go `Manager.releaseEntry`.
    fn release_entry(
        &self,
        handle: &RuntimeHandle<C>,
        close_if_idle: bool,
    ) -> Option<(usize, bool)> {
        let mut state = self.state.lock().unwrap();
        // The runtime is already closed, and a replacement may have reused
        // the same holder ID.
        let entry = state
            .runtimes
            .get_mut(&handle.target_ks)
            .filter(|entry| entry.id == handle.entry_id && entry.state == RuntimeState::Ready)?;
        entry.active_holders.remove(&handle.holder_id);
        let holder_count = entry.active_holders.len();
        let should_close = holder_count == 0 && close_if_idle;
        if holder_count == 0 {
            entry.last_release_at = Some(Instant::now());
            if should_close {
                entry.start_closing();
            }
        }
        Some((holder_count, should_close))
    }

    /// Go `Manager.release`.
    fn release(&self, handle: &RuntimeHandle<C>, close_if_idle: bool) {
        let Some((holder_count, should_close)) = self.release_entry(handle, close_if_idle) else {
            return;
        };
        tidb_logutil::bg_logger().info(
            "release cross keyspace runtime",
            &[
                tidb_log::Field::new("targetKS", tidb_log::Value::Str(handle.target_ks.clone())),
                tidb_log::Field::new("holderID", tidb_log::Value::Str(handle.holder_id.clone())),
                tidb_log::Field::new(
                    "activeHolderCount",
                    tidb_log::Value::I64(holder_count as i64),
                ),
            ],
        );
        if should_close {
            self.close_entry(&handle.target_ks, handle.entry_id);
        }
    }

    /// Go `Manager.startClosingRuntime`.
    fn start_closing_runtime(&self, ks: &str) -> (Option<u64>, Option<Done>) {
        let mut state = self.state.lock().unwrap();
        let Some(entry) = state.runtimes.get_mut(ks) else {
            return (None, None);
        };
        if entry.state != RuntimeState::Ready {
            return (None, entry.done.clone());
        }
        entry.start_closing();
        (Some(entry.id), None)
    }

    /// Go `Manager.closeRuntime`: waits for in-flight work on ks, then closes
    /// its runtime, if any.
    fn close_runtime(&self, ks: &str) {
        loop {
            match self.start_closing_runtime(ks) {
                (_, Some(done)) => {
                    tidb_failpoint::inject_call(
                        "github.com/pingcap/tidb/pkg/domain/crossks/beforeRuntimeCloseWait",
                        &mut ks.to_owned(),
                    );
                    done.wait();
                }
                (Some(id), None) => {
                    self.close_entry(ks, id);
                    return;
                }
                (None, None) => return,
            }
        }
    }

    /// Go `Manager.markEntryClosing`.
    fn mark_entry_closing(&self, ks: &str, id: u64) {
        let mut state = self.state.lock().unwrap();
        if let Some(entry) = state.runtimes.get_mut(ks).filter(|entry| entry.id == id) {
            entry.state = RuntimeState::Closing;
        }
    }

    /// Go `Manager.closeEntry`, outside the lock by the owner of the
    /// teardown transition.
    fn close_entry(&self, ks: &str, id: u64) {
        let sess_mgr = {
            let state = self.state.lock().unwrap();
            state
                .runtimes
                .get(ks)
                .filter(|entry| entry.id == id)
                .and_then(|entry| entry.sess_mgr.clone())
        };
        if let Some(sess_mgr) = sess_mgr {
            sess_mgr.close(Some(&|| self.mark_entry_closing(ks, id)));
        }
        self.remove_entry(ks, id);
    }

    /// Go `Manager.RunSystemKSGCLoop`: its domain caller restricts it to SYSTEM.
    pub fn run_system_ks_gc_loop(&self, ctx: &Context) {
        let mut config = (
            CROSS_KS_RUNTIME_SWEEP_INTERVAL,
            CROSS_KS_RUNTIME_IDLE_TIMEOUT,
        );
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/domain/crossks/mockRuntimeGCLoopConfig",
            &mut config,
        );
        let ticker = crossbeam_channel::tick(config.0);
        loop {
            crossbeam_channel::select! {
                recv(ctx.done()) -> _ => return,
                recv(ticker) -> _ => self.sweep_idle_runtimes(config.1),
            }
        }
    }

    /// Go `Manager.claimIdleRuntime`: claims only the runtime about to be
    /// closed; other idle runtimes stay available while it is cleaned up.
    fn claim_idle_runtime(&self, ks: &str, idle_timeout: Duration) -> Option<(u64, Instant)> {
        let mut state = self.state.lock().unwrap();
        let entry = state.runtimes.get_mut(ks)?;
        let released = entry.last_release_at?;
        if entry.state != RuntimeState::Ready
            || !entry.active_holders.is_empty()
            || released.elapsed() < idle_timeout
        {
            return None;
        }
        entry.start_closing();
        Some((entry.id, released))
    }

    /// Go `Manager.sweepIdleRuntimes`.
    fn sweep_idle_runtimes(&self, idle_timeout: Duration) {
        for ks in self.get_all_keyspace() {
            let Some((id, _released)) = self.claim_idle_runtime(&ks, idle_timeout) else {
                continue;
            };
            tidb_logutil::bg_logger().info(
                "evict idle cross keyspace runtime",
                &[
                    tidb_log::Field::new("targetKS", tidb_log::Value::Str(ks.clone())),
                    tidb_log::Field::new(
                        "idleTimeout",
                        tidb_log::Value::Duration(idle_timeout.as_nanos() as i64),
                    ),
                ],
            );
            self.close_entry(&ks, id);
        }
    }

    /// Go `Manager.closeKeyspaces`: the map includes every in-flight
    /// initialization and teardown, so repeated closes wait for them too.
    fn close_keyspaces(&self) -> Vec<String> {
        let mut state = self.state.lock().unwrap();
        state.closed = true;
        state.runtimes.keys().cloned().collect()
    }

    /// Go `Manager.Close`: closes all runtimes regardless of holders or idle
    /// time, waiting for in-flight transitions.
    pub fn close(&self) {
        let mut keyspaces = self.close_keyspaces();
        keyspaces.sort();
        for ks in keyspaces {
            self.close_runtime(&ks);
        }
    }
}

/// Go `runtimeHandle`. Dropping a handle does not implicitly release it in Go.
struct RuntimeHandle<C: ?Sized> {
    manager: Arc<Manager<C>>,
    target_ks: String,
    holder_id: String,
    /// Go `runtimeHandle.entry`.
    entry_id: u64,
    sess_mgr: Arc<dyn SessionManager<C>>,
    release_once: Once,
}

impl<C: ?Sized + 'static> Runtime<C> for RuntimeHandle<C> {
    fn store(&self) -> Arc<dyn tidb_kv::kv_storage::Storage> {
        self.sess_mgr.store()
    }
    /// Go `runtimeHandle.AlterTableMode`.
    fn alter_table_mode(
        &self,
        ctx: &Context,
        target: &tidb_model::AlterTableModeTarget,
    ) -> Result<(), String> {
        self.sess_mgr.alter_table_mode(ctx, target)
    }
    /// Go `runtimeHandle.Store().GetKeyspace`.
    fn store_keyspace(&self) -> String {
        self.sess_mgr.store_keyspace()
    }
    /// Go `runtimeHandle.SysSessionPool`.
    fn sys_session_pool(&self) -> Arc<dyn tidb_syssession::Pool<C>> {
        self.sess_mgr.sys_session_pool()
    }
}

impl<C: ?Sized + 'static> KsRuntimeHandle<C> for RuntimeHandle<C> {
    /// Go `runtimeHandle.Release(closeIfIdle)`: only the first call counts.
    fn release(&self, close_if_idle: bool) {
        self.release_once
            .call_once(|| self.manager.release(self, close_if_idle));
    }
    /// Go `runtimeHandle` as `sqlsvrapi.Runtime`.
    fn as_runtime(self: Arc<Self>) -> Arc<dyn Runtime<C>> {
        self
    }
}

#[cfg(test)]
#[path = "cross_ks_internal_test.rs"]
mod tests;
