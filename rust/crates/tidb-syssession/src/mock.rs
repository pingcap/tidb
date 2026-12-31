//! Go `pkg/util/mock.Context` as a pooled system session, for the tests of
//! the packages that only run statements on one.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use tidb_goruntime::sync::Mutex;
use tidb_sqlexec::{ExecutionContext, RestrictedSqlExecutor, SqlExecError, SqlExecutor};
use tidb_variable::SessionVars;

use crate::{SessionContext, SessionPool, SessionVarsProvider};

/// Go `mock.Context`: the executors a test gives it and variables of its own.
pub struct MockContext {
    sql_executor: Arc<dyn SqlExecutor>,
    restricted_sql_executor: Arc<dyn RestrictedSqlExecutor>,
    vars: Mutex<SessionVars>,
    /// Whether the session manager holds it.
    internal: AtomicBool,
}

impl MockContext {
    /// A session whose statements run on `sql_executor`, its restricted ones
    /// on `restricted_sql_executor`.
    pub fn new(sql_executor: Arc<dyn SqlExecutor>, restricted_sql_executor: Arc<dyn RestrictedSqlExecutor>) -> Self {
        Self {
            sql_executor,
            restricted_sql_executor,
            vars: Mutex::new(SessionVars::new()),
            internal: AtomicBool::new(false),
        }
    }
}

impl SessionVarsProvider for MockContext {
    fn affected_rows(&self) -> u64 {
        0
    }

    fn with_session_vars(&self, f: &mut dyn FnMut(&mut SessionVars)) -> Result<(), SqlExecError> {
        f(&mut self.vars.lock().unwrap());
        Ok(())
    }
}

impl SessionContext for MockContext {
    fn close(&self) {}

    fn rollback_txn(&self, _: &dyn ExecutionContext) {}

    fn has_prepared_txn_future(&self) -> bool {
        false
    }

    fn txn_valid(&self) -> Result<bool, SqlExecError> {
        Ok(false)
    }

    fn sql_executor(&self) -> Arc<dyn SqlExecutor> {
        Arc::clone(&self.sql_executor)
    }

    fn restricted_sql_executor(&self) -> Arc<dyn RestrictedSqlExecutor> {
        Arc::clone(&self.restricted_sql_executor)
    }

    fn register_internal_session(&self) {
        self.internal.store(true, Ordering::SeqCst);
    }

    fn unregister_internal_session(&self) {
        self.internal.store(false, Ordering::SeqCst);
    }

    fn contains_internal_session(&self) -> bool {
        self.internal.load(Ordering::SeqCst)
    }

    fn store_internal_session(&self) -> bool {
        self.internal.store(true, Ordering::SeqCst);
        true
    }
}

/// A pool of this one session.
impl SessionPool<dyn SessionContext> for MockContext {
    fn with_session(&self, f: &mut dyn FnMut(&(dyn SessionContext + 'static)) -> bool) -> crate::Result<()> {
        f(self);
        Ok(())
    }
}
