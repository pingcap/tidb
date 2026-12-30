//! The session doubles of the task framework, with Go's `sqlsvrapi/mock`, for
//! the tests of the crates over this one.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use tidb_domain_sqlsvrapi::{KsRuntimeHandle, Runtime, Server};
use tidb_goruntime::sync::Mutex;
use tidb_syssession::{AdvancedSessionPool, Pool};

use crate::{Result, SessionContext};

/// Go `utilmock.NewContext()` with a store of the keyspace, and Go's
/// `sessionWithSQLServer` when it has a server.
pub struct MockSession {
    /// The keyspace of its store.
    keyspace: String,
    /// What `GetSQLServer` answers.
    server: Option<Arc<dyn Server<dyn SessionContext>>>,
    vars: Mutex<tidb_variable::SessionVars>,
}

impl MockSession {
    /// A session over a store of `keyspace`, on `server`.
    #[must_use]
    pub fn new(keyspace: &str, server: Option<Arc<dyn Server<dyn SessionContext>>>) -> Self {
        let mut vars = tidb_variable::SessionVars::new();
        vars.set_global_vars_accessor(Arc::new(tidb_variable::MockGlobalAccessor::new()));
        Self { keyspace: keyspace.to_owned(), server, vars: Mutex::new(vars) }
    }
}

impl tidb_syssession::SessionVarsProvider for MockSession {
    fn affected_rows(&self) -> u64 {
        0
    }

    fn with_session_vars(&self, f: &mut dyn FnMut(&mut tidb_syssession::SessionVars)) -> std::result::Result<(), tidb_sqlexec::SqlExecError> {
        f(&mut self.vars.lock().unwrap());
        Ok(())
    }
}

impl tidb_syssession::SessionContext for MockSession {
    fn close(&self) {}
    fn rollback_txn(&self, _: &dyn tidb_sqlexec::ExecutionContext) {}
    fn has_prepared_txn_future(&self) -> bool {
        false
    }
    fn txn_valid(&self) -> std::result::Result<bool, tidb_sqlexec::SqlExecError> {
        Ok(false)
    }
    fn sql_executor(&self) -> Arc<dyn tidb_sqlexec::SqlExecutor> {
        unreachable!("the tests run no SQL")
    }
    fn restricted_sql_executor(&self) -> Arc<dyn tidb_sqlexec::RestrictedSqlExecutor> {
        unreachable!("the tests run no SQL")
    }
    fn register_internal_session(&self) {}
    fn unregister_internal_session(&self) {}
    fn contains_internal_session(&self) -> bool {
        false
    }
    fn store_internal_session(&self) -> bool {
        true
    }
}

impl SessionContext for MockSession {
    fn sql_killer(&self) -> Arc<tidb_sqlkiller::SqlKiller> {
        Arc::default()
    }
    fn commit_txn(&self, _: &dyn tidb_sqlexec::ExecutionContext) -> Result<()> {
        Ok(())
    }
    fn store_keyspace(&self) -> String {
        self.keyspace.clone()
    }
    fn get_store(&self) -> Arc<dyn tidb_kv::kv_storage::Storage> {
        panic!("unexpected GetStore")
    }

    fn get_sql_server(&self) -> Arc<dyn Server<dyn SessionContext>> {
        Arc::clone(self.server.as_ref().expect("the session has a server"))
    }
}

/// Go `newSessionPoolForStore`: one session of the store's keyspace.
pub fn new_session_pool_for_store(keyspace: &str) -> Arc<dyn Pool<dyn SessionContext>> {
    let keyspace = keyspace.to_owned();
    Arc::new(AdvancedSessionPool::<dyn SessionContext>::new(1, move || {
        Ok(Arc::new(MockSession::new(&keyspace, None)) as Arc<dyn SessionContext>)
    }))
}

/// Go `sqlsvrapimock.MockRuntime` over a store of the keyspace.
pub struct MockRuntime {
    /// The keyspace of its store.
    pub keyspace: String,
    /// What `SysSessionPool` answers.
    pub se_pool: Option<Arc<dyn Pool<dyn SessionContext>>>,
}

impl Runtime<dyn SessionContext> for MockRuntime {
    fn store(&self) -> Arc<dyn tidb_kv::kv_storage::Storage> {
        panic!("unexpected Go mock Store call")
    }
    fn alter_table_mode(&self, _: &tidb_gocontext::Context, _: &tidb_model::AlterTableModeTarget) -> std::result::Result<(), String> {
        panic!("unexpected Go mock AlterTableMode call")
    }
    fn store_keyspace(&self) -> String {
        self.keyspace.clone()
    }
    fn sys_session_pool(&self) -> Arc<dyn Pool<dyn SessionContext>> {
        Arc::clone(self.se_pool.as_ref().expect("the test sets a session pool"))
    }
}

/// Go `sqlsvrapimock.MockKSRuntimeHandle` over a store of the keyspace.
pub struct MockRuntimeHandle {
    /// The keyspace of its store.
    pub keyspace: String,
    /// How often it was released.
    pub released: AtomicUsize,
}

impl MockRuntimeHandle {
    /// Whether `runtime`, a `Param`'s `TaskRuntime`, is this handle.
    #[must_use]
    pub fn is(self: &Arc<Self>, runtime: Option<&Arc<dyn Runtime<dyn SessionContext>>>) -> bool {
        runtime.is_some_and(|runtime| std::ptr::addr_eq(Arc::as_ptr(runtime), Arc::as_ptr(self)))
    }
}

impl Runtime<dyn SessionContext> for MockRuntimeHandle {
    fn store(&self) -> Arc<dyn tidb_kv::kv_storage::Storage> {
        panic!("unexpected Go mock Store call")
    }
    fn alter_table_mode(&self, _: &tidb_gocontext::Context, _: &tidb_model::AlterTableModeTarget) -> std::result::Result<(), String> {
        panic!("unexpected Go mock AlterTableMode call")
    }
    fn store_keyspace(&self) -> String {
        self.keyspace.clone()
    }
    fn sys_session_pool(&self) -> Arc<dyn Pool<dyn SessionContext>> {
        unreachable!("Go's handle answers a nil pool")
    }
}

impl KsRuntimeHandle<dyn SessionContext> for MockRuntimeHandle {
    fn release(&self, close_if_idle: bool) {
        assert!(!close_if_idle, "Go expects Release(false)");
        self.released.fetch_add(1, Ordering::SeqCst);
    }
    fn as_runtime(self: Arc<Self>) -> Arc<dyn Runtime<dyn SessionContext>> {
        self
    }
}

/// Go `sqlsvrapimock.MockServer`.
#[derive(Default)]
pub struct MockServer {
    /// What `GetRuntime` answers.
    pub runtime: Option<Arc<dyn Runtime<dyn SessionContext>>>,
    /// What the calls of `AcquireKSRuntime` answer, in order.
    pub acquire: Mutex<VecDeque<std::result::Result<Arc<MockRuntimeHandle>, String>>>,
    /// The keyspaces and holders `AcquireKSRuntime` was called with.
    pub acquired: Mutex<Vec<(String, String)>>,
}

impl Server<dyn SessionContext> for MockServer {
    fn get_ddl_owner_mgr(&self) -> Option<Arc<dyn tidb_owner::Manager>> {
        panic!("the test does not expect GetDDLOwnerMgr")
    }
    fn get_runtime(&self) -> Arc<dyn Runtime<dyn SessionContext>> {
        Arc::clone(self.runtime.as_ref().expect("the test expects GetRuntime"))
    }
    fn acquire_ks_runtime(
        &self,
        target_ks: &str,
        holder_id: &str,
    ) -> std::result::Result<Arc<dyn KsRuntimeHandle<dyn SessionContext>>, String> {
        self.acquired.lock().unwrap().push((target_ks.to_owned(), holder_id.to_owned()));
        self.acquire
            .lock()
            .unwrap()
            .pop_front()
            .expect("the test expects AcquireKSRuntime")
            .map(|handle| handle as Arc<dyn KsRuntimeHandle<dyn SessionContext>>)
    }
}
