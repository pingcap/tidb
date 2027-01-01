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

//! Go `testkit.CreateMockStoreAndDomain` (`pkg/testkit/mockstore.go`): an
//! embedded unistore booted through the node's own domain, and the sessions
//! Go's testkit opens on it with `session.CreateSession4Test`.
//!
//! A [`Session`] built over this domain runs each statement through its
//! node connection, so DDL is a persisted job, a write commits through the
//! store and a read goes through the coprocessor, exactly as Go's unit tests
//! run them.

use crate::domain::cluster_session_node::DomainTestSessions as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;
use tidb_goruntime::sync::Mutex;

use crate::domain::cluster_session_node::NodeConn;
use crate::domain::configured_user_store::ConfiguredUserStore;
use tidb_domain_core::node_config::{NodeConfig, NodeOptions, StatsLease};
use crate::domain::unistore_node::{
    unistore_cluster_session_stack_from, BootstrapImage, UnistoreClusterStack,
};
use crate::Session;
use tidb_ddl::embedded_store::MockOptions;
use tikv_client::proto::keyspacepb::{keyspace_meta, KeyspaceMeta};

/// Go `mockstore.NewMockStore` + `session.BootstrapSession`: one embedded
/// store and the domain booted over it.
pub struct MockStoreDomain {
    stack: UnistoreClusterStack,
    /// The node's account table and the rest of its configured users.
    #[cfg(test)]
    users: Arc<ConfiguredUserStore>,
    /// Go testkit's `testKitIDGenerator`.
    next_connection_id: AtomicU64,
}

/// Go testkit's `CreateMockStoreAndDomain` cleanup, `dom.Close()`: the
/// domain's own workers hold it, so it would never drop on its own and its
/// DDL loop, owner campaigns and stats workers would outlive the store.
impl Drop for MockStoreDomain {
    fn drop(&mut self) {
        // Go `Domain.Close` waits for `distTaskFrameworkLoop` before it closes
        // the session pools the loop reads its tasks through.
        self.stack.dist_task_loop.take();
        self.stack.factory.close();
    }
}

impl MockStoreDomain {
    /// The domain booted over this store.
    #[cfg(test)]
    pub(crate) fn domain(&self) -> &Arc<tidb_domain_core::domain::Domain> {
        &self.stack.factory
    }
}

#[path = "mock_store_keyspace.rs"]
mod multi_keyspace;
pub use multi_keyspace::MockTenant;

impl MockStoreDomain {
    /// Go `h.LoadNeededHistograms()`: one pass of the domain's asynchronous
    /// statistics load.
    ///
    /// # Errors
    ///
    /// The storage read that failed.
    pub fn load_needed_histograms(&self) -> Result<(), String> {
        let factory = &self.stack.factory;
        let pool = factory.advanced_sys_session_pool();
        tidb_stats_handle_syncload::real_tikv_stats::load_needed_histograms(
            &tidb_domain_core::sys_session::StatsPool { session_pool: Some(&pool) },
            &crate::domain::real_tikv_node::schema_following::current_stats_targets(&factory.catalog)?,
            &factory.stats,
            &factory.load_workers(),
        )
        .map_err(|error| error.to_string())
    }

    /// Boots a fresh store with Go testkit's settings: a 500ms schema lease
    /// (`vardef.SetSchemaLease(500 * time.Millisecond)`) and the bootstrap's
    /// passwordless `root`@`%`.
    pub fn create() -> Result<Arc<Self>, String> {
        Self::create_with_accounts(None)
    }

    /// Go `testkit.CreateMockStoreAndDomainForKS` and its keyspace ID allocator.
    pub fn create_for_keyspace(keyspace:&str)->Result<Arc<Self>,String> {
        let users=ConfiguredUserStore::parse("root\t%\tmysql_native_password\t\n").map_err(|error|format!("configured user store: {error:?}"))?;
        Self::create_for_keyspace_with(keyspace,users,0)
    }

    /// [`Self::create_for_keyspace`] whose node has the accounts and global variables of `users`,
    /// over a store with `mock_tiflash` TiFlash stores.
    pub(crate) fn create_for_keyspace_with(keyspace:&str,users:ConfiguredUserStore,mock_tiflash:usize)->Result<Arc<Self>,String> {
        assert!(tidb_config_kerneltype::is_next_gen());
        static KEYSPACE_IDS:std::sync::atomic::AtomicU32=std::sync::atomic::AtomicU32::new(0);
        let id=if keyspace=="SYSTEM" {0x00ff_fffe} else {KEYSPACE_IDS.fetch_add(1,Ordering::SeqCst)+1};
        let mut config=testkit_config()?;
        config.global_config.keyspace_name=keyspace.to_owned();
        let users=Arc::new(users);
        let meta = KeyspaceMeta {
            keyspace: Some(keyspace_meta::Keyspace::Id(id)),
            name: keyspace.into(),
            ..Default::default()
        };
        let options = MockOptions::default().with_mock_tiflash(mock_tiflash).with_current_keyspace_meta(Some(meta));
        let mut stack = unistore_cluster_session_stack_from(&config, &users, None, None, None, &options)
            .map_err(|error| format!("unistore stack: {error:?}"))?;
        // Go's bootstrap runs `InitDistTaskLoop`. In a user keyspace that
        // only installs the DXF service task manager over the SYSTEM
        // keyspace's pool (`GetKSSessPool(SYSTEM)`, resolved through
        // `kvstore.SetSystemStorage`); this mock store has no system-storage
        // registry to resolve it from, so only SYSTEM starts the loop.
        if keyspace == "SYSTEM" {
            stack.dist_task_loop = Some(stack.factory.init_dist_task_loop()?);
        }
        Ok(Arc::new(Self {stack,#[cfg(test)] users,next_connection_id:AtomicU64::new(1)}))
    }

    /// Go `MockStorage`'s underlying target transaction capability.
    #[cfg(test)]
    pub(crate) fn transaction_opener(&self)->tidb_ddl::embedded_store::InProcessOpener {self.stack.opener.clone()}

    /// [`Self::create`] whose node keeps its accounts in `accounts`: the
    /// store bootstraps with that table's rows and every account change on
    /// it lands back in that table.
    pub fn create_with_accounts(
        accounts: Option<tidb_privilege::PrivilegeRegistry>,
    ) -> Result<Arc<Self>, String> {
        let config = testkit_config()?;
        let users = Arc::new(match accounts {
            Some(accounts) => ConfiguredUserStore::from_accounts(accounts),
            None => ConfiguredUserStore::parse("root\t%\tmysql_native_password\t\n")
                .map_err(|error| format!("configured user store: {error:?}"))?,
        });
        Self::boot(config, users, &MockOptions::default())
    }

    /// Go `testkit.CreateMockStoreAndDomainWithSchemaLease(t, lease)`:
    /// [`Self::create`] booted with `lease` as its schema lease.
    pub fn create_with_schema_lease(lease: std::time::Duration) -> Result<Arc<Self>, String> {
        Self::create_with_options(lease, &MockOptions::default())
    }

    /// Go `mockstore.NewMockStore(options...)` and the bootstrap a test runs
    /// on it with `lease` as the schema lease.
    pub fn create_with_options(lease: std::time::Duration, options: &MockOptions) -> Result<Arc<Self>, String> {
        let mut config = testkit_config()?;
        config.global_config.lease = format!("{}ms", lease.as_millis());
        config.schema_lease = lease;
        let users = Arc::new(
            ConfiguredUserStore::parse("root\t%\tmysql_native_password\t\n")
                .map_err(|error| format!("configured user store: {error:?}"))?,
        );
        Self::boot(config, users, options)
    }

    /// Go `CreateMockStore(t, mockstore.WithMockTiFlash(nodes))`: [`Self::create`]
    /// over a store whose PD also lists `nodes` TiFlash stores.
    pub fn create_with_mock_tiflash(nodes: usize) -> Result<Arc<Self>, String> {
        let users = Arc::new(
            ConfiguredUserStore::parse("root\t%\tmysql_native_password\t\n")
                .map_err(|error| format!("configured user store: {error:?}"))?,
        );
        Self::boot(testkit_config()?, users, &MockOptions::default().with_mock_tiflash(nodes))
    }

    /// [`Self::create`] whose node authenticates and keeps its accounts in
    /// `users`, as a server boots over its configured user store: what a
    /// wire-protocol test serves its connections from.
    pub fn create_with_users(users: Arc<ConfiguredUserStore>) -> Result<Arc<Self>, String> {
        Self::boot(testkit_config()?, users, &MockOptions::default())
    }

    /// The booted store and its domain.
    #[must_use]
    pub fn stack(&self) -> &UnistoreClusterStack {
        &self.stack
    }

    /// Go `StatsHandle().InitStatsDone`.
    #[cfg(test)]
    pub(crate) fn init_stats_done(&self) -> tidb_stats_handle_syncload::stats_watch::AsyncStatsLoaderInit {
        self.stack.loops.async_stats_loader.initialization()
    }

    /// The session factory of this domain's node: Go's server, which opens
    /// each connection's session on the store.
    #[must_use]
    pub fn factory(&self) -> &Arc<tidb_domain_core::domain::Domain> {
        &self.stack.factory
    }

    fn boot(
        config: NodeConfig,
        users: Arc<ConfiguredUserStore>,
        options: &MockOptions,
    ) -> Result<Arc<Self>, String> {
        // The fixture's accounts, taken before the node's privilege loop
        // replaces `users`' table with the store's.
        let accounts = tidb_privilege::load::cluster_image_from_registry(&users.accounts());
        let mut stack = unistore_cluster_session_stack_for_test(&config, &users, options)?;
        // A node's accounts are its store's `mysql.user`: the fixture's are
        // made the store's own, as Go's tests run `CREATE USER`.
        super::cluster_session_node::provision_accounts(&stack.factory, &accounts)?;
        // Go `Server.Run` serves once the statistics are loaded; a statement
        // run earlier has its ANALYZE replaced by that load.
        stack.loops.async_stats_loader.initialization().wait(|| false);
        // Go `BootstrapSession`'s last step, which testkit's `CreateMockStore`
        // runs too.
        stack.dist_task_loop = Some(stack.factory.init_dist_task_loop()?);
        let domain = Arc::new(Self {
            stack,
            #[cfg(test)]
            users: Arc::clone(&users),
            next_connection_id: AtomicU64::new(1),
        });
        remember_accounts_domain(&domain);
        Ok(domain)
    }

    /// Go `testkit.NewSession`: a fresh session over this domain.
    pub fn new_session(self: &Arc<Self>) -> Result<Session, String> {
        let connection_id = self.next_connection_id.fetch_add(1, Ordering::Relaxed);
        let mut session = self
            .stack
            .factory
            .create_session_4_test(connection_id)
            .map_err(|error| format!("open session {connection_id}: {}", error.message))?;
        session.node.as_mut().expect("a session on the store").store = Some(Arc::clone(self));
        remember_catalog_domain(&session.shared_catalog(), self);
        Ok(session)
    }
}

/// The waits Go's test mains shorten, for every mock store: a failed DDL
/// step's retry (`ddl/tests/*/main_test.go`), and the DXF's polling intervals
/// (`dxf/framework/scheduler/main_test.go`) at a fifth of Go's, between whose
/// ticks an `ADD INDEX` through the framework spends its seconds. A value the
/// test already chose stays.
pub(crate) fn shorten_waits_for_test() {
    use tidb_goruntime::sync::RwLock;
    tidb_ddl::worker::shorten_wait_time_when_error_occurred_for_test();
    let intervals: [(&RwLock<Duration>, u64); 6] = [
        (&tidb_dxf_scheduler::CHECK_TASK_RUNNING_INTERVAL, 3000),
        (&tidb_dxf_scheduler::CHECK_TASK_FINISHED_INTERVAL, 500),
        (&tidb_dxf_handle::CHECK_TASK_FINISH_INTERVAL, 300),
        (&tidb_dxf_taskexecutor::TASK_CHECK_INTERVAL, 300),
        (&tidb_dxf_taskexecutor::SUBTASK_CHECK_INTERVAL, 300),
        (&tidb_dxf_taskexecutor::MAX_SUBTASK_CHECK_INTERVAL, 2000),
    ];
    for (interval, default_ms) in intervals {
        let mut interval = interval.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        if *interval == Duration::from_millis(default_ms) {
            *interval /= 5;
        }
    }
}

/// The node configuration Go's testkit boots its store with: a 500ms schema
/// lease (`vardef.SetSchemaLease(500 * time.Millisecond)`) and a negative
/// stats lease (`session.DisableStats4Test()`). With it Go loads every
/// histogram an ANALYZE or `h.Update` reads (`columnStatsFromStorage`'s
/// `lease > 0` condition), and no background worker reloads statistics.
fn testkit_config() -> Result<NodeConfig, String> {
    shorten_waits_for_test();
    // Go `teststore.NewMockStoreWithoutBootstrap`: a NextGen mock store runs in
    // the SYSTEM keyspace with the DXF service scope, so its node registers
    // as a `dxf_service` node.
    if tidb_config_kerneltype::is_next_gen() {
        tidb_config::config_tree::config::update_global(|conf| {
            conf.keyspace_name = "SYSTEM".to_owned();
            conf.instance.tidb_service_scope = tidb_dxf_handle::NEXT_GEN_TARGET_SCOPE.to_owned();
        });
        tidb_vardef::set_service_scope(tidb_dxf_handle::NEXT_GEN_TARGET_SCOPE.to_owned());
    }
    let mut config = NodeConfig::with_defaults(
        |config| {
            config.store = tidb_config::store::StoreType("unistore".to_owned());
            config.port = 0;
            config.lease = "500ms".to_owned();
            // Go `getServerInfo` reads the process's config, which a test edits.
            config.status.status_port =
                tidb_config::config_tree::config::get_global_config().status.status_port;
        },
        NodeOptions::default(),
    )
    .map_err(|error| format!("node config: {error:?}"))?;
    config.stats_lease = STATS_LEASE_FOR_TEST
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .map_or(StatsLease::Disabled, StatsLease::Positive);
    Ok(config)
}

/// The stats lease the next mock stores boot with; `None` is the testkit's
/// disabled lease.
static STATS_LEASE_FOR_TEST: Mutex<Option<std::time::Duration>> = Mutex::new(None);

/// Go `vardef.SetStatsLease(lease)` before `testkit.CreateMockStore`: the
/// stores created afterwards run with a positive stats lease (the real
/// server's default is 3s), so `TableStatsFromStorage` leaves histograms a
/// table does not hold evicted.
pub fn set_stats_lease_for_test(lease: Option<std::time::Duration>) {
    *STATS_LEASE_FOR_TEST
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = lease;
}

/// Go testkit's `tryMakeImage` + the image's use: the bootstrapped store
/// every mock store starts from, made once and shared.
///
/// The image lives in a file beside the test binary, so every test process
/// of one build starts from it (nextest runs each test in its own process);
/// its name carries the binary's identity and every input the bootstrap
/// reads from its environment, so a rebuild or a different environment
/// makes a fresh one. Go writes its image to a fixed `/tmp` path and leaves
/// using it disabled ("we figure out why the test image does not accelerate
/// out unit tests", `mockstore.go`); here the bootstrap is the larger part
/// of a store's boot, so the image is used.
///
/// `None` on a thread that overrides the bootstrap layout: its stores
/// bootstrap that layout themselves.
pub(crate) fn bootstrap_image(
    security: &tidb_pd_client::ClusterSecurity,
) -> Result<Option<Arc<BootstrapImage>>, String> {
    static IMAGE: OnceLock<Arc<BootstrapImage>> = OnceLock::new();
    if crate::bootstrap_publish::layout_overridden_on_this_thread() {
        return Ok(None);
    }
    if let Some(image) = IMAGE.get() {
        return Ok(Some(Arc::clone(image)));
    }
    let path = bootstrap_image_path();
    let read = || {
        let bytes = std::fs::read(path.as_ref()?).ok()?;
        BootstrapImage::from_bytes(&bytes).ok()
    };
    // The test processes of a fresh build start together: one makes the
    // image while the others wait for it.
    let mut making = None;
    let image = match read().or_else(|| {
        let lock = std::fs::File::create(path.as_ref()?.with_extension("lock")).ok()?;
        lock.lock().ok()?;
        making = Some(lock);
        read()
    }) {
        Some(image) => image,
        None => {
            let image = BootstrapImage::make(security)?;
            if let Some(path) = &path {
                // Written whole and renamed into place, so a concurrent
                // reader sees either no image or a complete one.
                let staging = path.with_extension(format!("tmp{}", std::process::id()));
                if std::fs::write(&staging, image.to_bytes()).is_ok() {
                    let _ = std::fs::rename(&staging, path);
                }
            }
            image
        }
    };
    Ok(Some(Arc::clone(IMAGE.get_or_init(|| Arc::new(image)))))
}

/// The server's unistore stack over a store that starts from the bootstrap
/// image, as Go's `testkit.CreateMockStore` does, for tests that build their
/// node's configuration themselves.
pub fn unistore_cluster_session_stack_for_test(
    config: &NodeConfig,
    users: &Arc<ConfiguredUserStore>,
    options: &MockOptions,
) -> Result<UnistoreClusterStack, String> {
    // The image holds the default keyspace's keys.
    let keyspace = |options: &MockOptions| options.current_keyspace_meta().map(KeyspaceMeta::get_id);
    let image = if keyspace(options) == keyspace(&MockOptions::default()) {
        bootstrap_image(&config.cluster_security)?
    } else {
        None
    };
    unistore_cluster_session_stack_from(config, users, None, None, image.as_deref(), options)
        .map_err(|error| format!("unistore stack: {error:?}"))
}

/// [`unistore_cluster_session_stack_for_test`] of a default node, whose
/// `root` has no password.
pub fn unistore_stack_for_test() -> UnistoreClusterStack {
    let config = NodeConfig::with_defaults(
        |config| {
            config.store = tidb_config::store::StoreType("unistore".to_owned());
            config.port = 0;
        },
        NodeOptions::default(),
    )
    .expect("node config");
    let users = Arc::new(
        ConfiguredUserStore::parse("root\t%\tmysql_native_password\t\n")
            .expect("configured user store"),
    );
    unistore_cluster_session_stack_for_test(&config, &users, &MockOptions::default()).expect("unistore stack")
}

/// `<test binary>.<identity>.bootstrap-image`, or `None` when the binary
/// cannot be named.
fn bootstrap_image_path() -> Option<std::path::PathBuf> {
    use std::hash::{Hash, Hasher};
    let exe = std::env::current_exe().ok()?;
    let metadata = std::fs::metadata(&exe).ok()?;
    let mut identity = std::collections::hash_map::DefaultHasher::new();
    metadata.len().hash(&mut identity);
    metadata.modified().ok()?.hash(&mut identity);
    // What the bootstrap reads from its environment: the kernel type a test
    // build runs, the system time zone it persists and the layout a debug
    // build may be told to use.
    tidb_config_kerneltype::is_next_gen().hash(&mut identity);
    tidb_timeutil::infer_system_tz().hash(&mut identity);
    std::env::var("TIDB_RS_TEST_BOOTSTRAP_LAYOUT")
        .ok()
        .hash(&mut identity);
    let name = format!(
        "{}.{:016x}.bootstrap-image",
        exe.file_name()?.to_string_lossy(),
        identity.finish()
    );
    Some(exe.with_file_name(name))
}

/// Which domain each node session's catalog belongs to.
///
/// A test names "another connection to the same store" by the catalog it
/// shares (`Session::with_catalog(first.shared_catalog())`); Go's testkit
/// names it by the store (`testkit.NewTestKit(t, store)`). This table turns
/// the one into the other.
static CATALOG_DOMAINS: Mutex<Vec<(Weak<Mutex<crate::SessionExtendedInfoSchema>>, Weak<MockStoreDomain>)>> =
    Mutex::new(Vec::new());

fn remember_catalog_domain(catalog: &crate::SharedCatalog, domain: &Arc<MockStoreDomain>) {
    let mut domains = CATALOG_DOMAINS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    domains.retain(|(catalog, domain)| catalog.strong_count() > 0 && domain.strong_count() > 0);
    domains.push((Arc::downgrade(catalog.inner()), Arc::downgrade(domain)));
}

/// Which domain keeps its accounts in each account table.
static ACCOUNT_DOMAINS: Mutex<Vec<Weak<MockStoreDomain>>> = Mutex::new(Vec::new());

fn remember_accounts_domain(domain: &Arc<MockStoreDomain>) {
    let mut domains = ACCOUNT_DOMAINS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    domains.retain(|domain| domain.strong_count() > 0);
    domains.push(Arc::downgrade(domain));
}

/// The live domain whose node keeps its accounts in `accounts`.
#[cfg(test)]
pub(crate) fn domain_of_accounts(
    accounts: &tidb_privilege::PrivilegeRegistry,
) -> Option<Arc<MockStoreDomain>> {
    let domains = ACCOUNT_DOMAINS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    domains
        .iter()
        .filter_map(Weak::upgrade)
        .find(|domain| domain.users.accounts().is_same_table(accounts))
}

/// Go `domain.GetDomain(sctx)`: the domain `session` is on, if it is a
/// mock-store session.
#[must_use]
pub fn domain_of(session: &Session) -> Option<Arc<MockStoreDomain>> {
    domain_of_catalog(&session.shared_catalog())
}

/// The domain a node session's catalog belongs to, if `catalog` is one.
pub(crate) fn domain_of_catalog(catalog: &crate::SharedCatalog) -> Option<Arc<MockStoreDomain>> {
    let domains = CATALOG_DOMAINS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    domains.iter().find_map(|(known, domain)| {
        let known = known.upgrade()?;
        Arc::ptr_eq(&known, catalog.inner())
            .then(|| domain.upgrade())
            .flatten()
    })
}

/// The testkit's view of a session's store half: the mock store it keeps.
impl NodeConn {
    fn mock_store(&self) -> &Arc<MockStoreDomain> {
        self.store.as_ref().expect("a session on a mock store")
    }
    /// The `engine=tiflash` stores `mockstore.WithMockTiFlash` added.
    pub(crate) fn mock_tiflash_stores(&self) -> Vec<(u64, String)> {
        self.mock_store().stack.mock_tiflash_stores.clone()
    }

    /// Go `dom.DDL()` of this mock store's domain.
    pub(crate) fn ddl(&self) -> Arc<dyn tidb_ddl::Ddl> {
        Arc::clone(&self.mock_store().stack.factory.ddl)
    }

    /// Go `cluster.MockRegionManager` of this mock store.
    pub(crate) fn mock_region_manager(&self) -> Arc<tidb_unistore_tikv::region_manager::MockRegionManager> {
        Arc::clone(&self.mock_store().stack.mock_region_manager)
    }

    /// The store a GC worker over this mock store runs on (Go
    /// `gcworker.NewMockGCWorker(store)`).
    pub(crate) fn gc_worker_parts(&self) -> (Arc<tidb_domain_core::domain::Domain>, tidb_ddl::embedded_store::InProcessOpener) {
        let stack = &self.mock_store().stack;
        (Arc::clone(&stack.factory), stack.opener.clone())
    }

    /// Go `ddl.EnableTiFlashPoll` / `DisableTiFlashPoll` on the store's DDL.
    pub(crate) fn set_tiflash_poll(&self, enable: bool) {
        (self.mock_store().stack.set_tiflash_poll)(enable);
    }

    /// The channel a test build's DDL sends each schema change event to.
    pub(crate) fn stats_ddl_event_ch(&self) -> tidb_goruntime::chan::Receiver<tidb_ddl_notifier::SchemaChangeEvent> {
        self.mock_store().stack.factory.ddl_event_ch()
    }

    /// Go `statstestutil.HandleNextDDLEventWithTxn` for the pending events.
    pub(crate) fn handle_ddl_events(&self) -> Result<(), String> {
        // Go `statstestutil.HandleNextDDLEventWithTxn`, for every event the
        // DDL sent to the statistics handle's channel.
        let factory = &self.mock_store().stack.factory;
        let pool = factory.advanced_sys_session_pool();
        while let Ok(event) = factory.ddl_event_ch().try_recv() {
            tidb_stats_handle_util::call_with_sctx(
                pool.as_ref(),
                |sctx| {
                    sctx.handle_stats_ddl_event(&event)
                        .map_err(tidb_domain_core::sys_session::stats_session_error)
                },
                &[tidb_stats_handle_util::FLAG_WRAP_TXN],
            )
            .map_err(|error| format!("stats subscriber handles the event: {error}"))?;
        }
        Ok(())
    }

    /// columns its sessions recorded into `mysql.column_stats_usage`.
    #[cfg(test)]
    pub(crate) fn dump_col_stats_usage(&self) -> Result<(), String> {
        self.mock_store()
            .stack
            .factory
            .dump_col_stats_usage_to_kv()
    }

    /// removes the observer).
    #[cfg(test)]
    pub(crate) fn set_store_send_hook(&self, hook: Option<tidb_unistore::rpc::UnistoreRPCClientSendHook>) {
        self.mock_store().stack.rpc.set_send_hook(hook);
    }

    /// Go `UnistoreRPCClientResponseHook` with its failpoint on the node's
    /// embedded store (`None` removes the hook).
    #[cfg(test)]
    pub(crate) fn set_store_response_hook(&self, hook: Option<tidb_unistore::rpc::UnistoreRPCClientResponseHook>) {
        self.mock_store().stack.rpc.set_response_hook(hook);
    }

    /// An adapter over `set_client_hijacker`: Go `mockstore.WithClientHijacker` on the node's embedded store
    /// (`None` removes it).
    #[cfg(test)]
    pub(crate) fn set_store_client_hijacker(
        &self,
        hijacker: Option<tidb_unistore::rpc::UnistoreClientHijacker>,
    ) {
        self.mock_store().stack.rpc.set_client_hijacker(hijacker);
    }

    /// The committed value of one raw key, read at a fresh timestamp.
    #[cfg(test)]
    pub(crate) fn get_key_for_test(&self, key: &[u8]) -> Result<Option<Vec<u8>>, String> {
        let key = self.physical_key_for_test(key);
        let version = self.fresh_timestamp_for_test()?;
        let handler = self.mock_store().stack.rpc.handler();
        handler
            .store
            .get(&key, version)
            .map_err(|error| format!("get: {error:?}"))
    }

    /// commits the delete of `key` straight into the embedded store.
    #[cfg(test)]
    pub(crate) fn delete_key_for_test(&self, key: &[u8]) -> Result<(), String> {
        self.write_key_for_test(key, None)
    }

    /// commits `key = value` straight into the embedded store.
    #[cfg(test)]
    pub(crate) fn put_key_for_test(&self, key: &[u8], value: &[u8]) -> Result<(), String> {
        self.write_key_for_test(key, Some(value))
    }

    /// Go `codecV2.EncodeKey`: direct MVCC test mutations bypass the transaction codec.
    #[cfg(test)]
    fn physical_key_for_test(&self, key: &[u8]) -> Vec<u8> {
        self.mock_store().stack.opener.store().store().keyspace().encode_key(key)
    }

    /// Go `kv.Transaction.Set/Delete`: test corruption commits at a fresh timestamp.
    #[cfg(test)]
    fn write_key_for_test(&self, key: &[u8], value: Option<&[u8]>) -> Result<(), String> {
        use tidb_proto::{KvrpcMutation, KvrpcOp};
        let key = self.physical_key_for_test(key);
        let (op, value) = match value {
            Some(value) => (KvrpcOp::Put, value.to_vec()),
            None => (KvrpcOp::Del, Vec::new()),
        };
        let start = self.fresh_timestamp_for_test()?;
        let commit = self.fresh_timestamp_for_test()?;
        let handler = self.mock_store().stack.rpc.handler();
        handler
            .store
            .prewrite(&tidb_proto::kvrpcpb::PrewriteRequest {
                mutations: vec![KvrpcMutation {
                    op: op as i32,
                    key: key.to_vec(),
                    value,
                    ..KvrpcMutation::default()
                }],
                primary_lock: key.to_vec(),
                start_version: start,
                lock_ttl: 3000,
                ..tidb_proto::kvrpcpb::PrewriteRequest::default()
            })
            .map_err(|error| format!("prewrite: {error:?}"))?;
        handler
            .store
            .commit(&[key.to_vec()], start, commit)
            .map_err(|error| format!("commit: {error:?}"))
    }

}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    /// Go testkit closes the domain at cleanup (`dom.Close()`), and
    /// `Domain.Close` stops the DDL (its delete-range emulator included) and
    /// closes the session pools whose sessions hold the domain. A store's
    /// last session dropping therefore frees its domain, and the workers
    /// with it: a test opening many sessions does not keep every store
    /// alive.
    #[test]
    fn a_dropped_store_frees_its_domain() {
        let mut session = crate::Session::new();
        session.run("select 1").unwrap();
        let store = session.node.as_ref().unwrap().store.clone().unwrap();
        let domain = Arc::downgrade(store.domain());
        drop(store);
        drop(session);
        tidb_goruntime::testify::eventuallyf(
            || domain.strong_count() == 0,
            std::time::Duration::from_secs(10),
            std::time::Duration::from_millis(50),
            "the domain outlived its store",
        );
    }
}
