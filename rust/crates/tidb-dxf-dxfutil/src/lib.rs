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

//! Go `pkg/dxf/framework/dxfutil`: the runtime of a task's keyspace, which
//! the scheduler and the task executor reach the keyspace through.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::sync::Arc;

use tidb_domain_sqlsvrapi::Runtime;
use tidb_dxf_storage::{Result, SessionContext, StorageError, TaskManager};

/// The runtime of a task's keyspace, as the framework holds it.
pub type TaskRuntime = Arc<dyn Runtime<dyn SessionContext>>;

/// Ends the holding of a runtime [`acquire_task_runtime`] returned.
pub type ReleaseFn = Box<dyn FnOnce() + Send>;

/// Go `sessionProvider`: provides a session to reach the SQL server.
pub trait SessionProvider {
    /// Go `WithNewSession`.
    ///
    /// # Errors
    /// The session or `f` failed.
    fn with_new_session(&self, f: &mut dyn FnMut(&dyn SessionContext) -> Result<()>) -> Result<()>;
}

impl SessionProvider for TaskManager {
    fn with_new_session(&self, f: &mut dyn FnMut(&dyn SessionContext) -> Result<()>) -> Result<()> {
        TaskManager::with_new_session(self, f)
    }
}

/// Go `AcquireTaskRuntime`: the runtime of the task's keyspace and the
/// function that releases it. The provider's sessions must be of the
/// current node's keyspace, which tells whether the task belongs to another
/// keyspace. Callers must call the release function once done with the
/// runtime.
///
/// # Errors
/// The session failed, or the task's keyspace cannot be reached.
pub fn acquire_task_runtime(
    session_provider: &dyn SessionProvider,
    task_ks: &str,
    holder_id: &str,
) -> Result<(TaskRuntime, ReleaseFn)> {
    let mut acquired: Option<(TaskRuntime, ReleaseFn)> = None;
    session_provider.with_new_session(&mut |se| {
        let current_ks = se.store_keyspace();
        let sql_server = se.get_sql_server();
        if task_ks != current_ks {
            let handle = sql_server.acquire_ks_runtime(task_ks, holder_id).map_err(StorageError::Other)?;
            let release_handle = Arc::clone(&handle);
            // Go `releaseTaskRuntime`: a keyspace runtime handle is released.
            acquired = Some((handle.as_runtime(), Box::new(move || release_handle.release(false))));
            return Ok(());
        }
        acquired = Some((sql_server.get_runtime(), Box::new(|| {})));
        Ok(())
    })?;
    Ok(acquired.expect("the session callback ran"))
}

/// Go `CheckTaskRuntime`: whether the runtime is valid for a task of the
/// target keyspace.
///
/// # Errors
/// The runtime's store, or its sessions' store, is of another keyspace.
pub fn check_task_runtime(runtime: &dyn Runtime<dyn SessionContext>, task_ks: &str) -> Result<()> {
    let store_ks = runtime.store_keyspace();
    if store_ks != task_ks {
        // shouldn't happen normally, but since keyspace mismatch might cause
        // correctness error, we check it at runtime too.
        return Err(StorageError::Other(format!("store keyspace mismatch with task: {store_ks} vs {task_ks}")));
    }
    let task_mgr = TaskManager::new(runtime.sys_session_pool());
    task_mgr.with_new_session(&mut |se| {
        let sess_ks = se.store_keyspace();
        if store_ks != sess_ks {
            // shouldn't happen normally. we do it for the same reason as above.
            return Err(StorageError::Other(format!(
                "invalid task runtime with mismatched keyspace: {store_ks} vs {sess_ks}"
            )));
        }
        Ok(())
    })
}

/// Go `GenHolderID`: the holder ID of a DXF component working on a task.
#[must_use]
pub fn gen_holder_id(component: &str, task_id: i64) -> String {
    format!("DXF/{component}/{task_id}")
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use tidb_goruntime::sync::Mutex;

    use tidb_dxf_storage::mock::{new_session_pool_for_store, MockRuntime, MockRuntimeHandle, MockServer, MockSession};
    use tidb_dxf_storage::{Result, SessionContext, StorageError};

    use super::{acquire_task_runtime, check_task_runtime, SessionProvider, TaskRuntime};

    fn mock_runtime(keyspace: &str, se_pool: Option<Arc<dyn tidb_syssession::Pool<dyn SessionContext>>>) -> Arc<MockRuntime> {
        Arc::new(MockRuntime { keyspace: keyspace.to_owned(), se_pool })
    }

    /// Go `mockServer.EXPECT().AcquireKSRuntime("task_ks", "holder")`.
    fn acquiring(answer: std::result::Result<Arc<MockRuntimeHandle>, String>) -> Arc<MockServer> {
        Arc::new(MockServer { acquire: Mutex::new([answer].into()), ..MockServer::default() })
    }

    /// Go `taskSessionProvider`.
    struct TaskSessionProvider {
        se: Option<MockSession>,
        err: Option<StorageError>,
    }

    impl SessionProvider for TaskSessionProvider {
        fn with_new_session(&self, f: &mut dyn FnMut(&dyn SessionContext) -> Result<()>) -> Result<()> {
            if let Some(err) = &self.err {
                return Err(err.clone());
            }
            f(self.se.as_ref().expect("a session"))
        }
    }

    /// Go `newTaskSessionProvider`.
    fn new_task_session_provider(server: Arc<MockServer>, current_ks: &str) -> TaskSessionProvider {
        TaskSessionProvider {
            se: Some(MockSession::new(current_ks, Some(server))),
            err: None,
        }
    }

    fn same<T>(runtime: &TaskRuntime, expected: &Arc<T>) -> bool {
        std::ptr::addr_eq(Arc::as_ptr(runtime), Arc::as_ptr(expected))
    }

    /// Go `TestAcquireTaskRuntime`.
    #[test]
    fn test_acquire_task_runtime() {
        // current keyspace uses server runtime
        let runtime = mock_runtime("task_ks", None);
        let server = Arc::new(MockServer { runtime: Some(Arc::<MockRuntime>::clone(&runtime)), ..MockServer::default() });
        let (got_runtime, release_runtime) =
            acquire_task_runtime(&new_task_session_provider(server, "task_ks"), "task_ks", "holder").unwrap();
        assert!(same(&got_runtime, &runtime));
        release_runtime();

        // different keyspace acquires and releases handle
        let runtime_handle = Arc::new(MockRuntimeHandle { keyspace: "task_ks".to_owned(), released: Default::default() });
        let server = acquiring(Ok(Arc::clone(&runtime_handle)));
        let (got_runtime, release_runtime) =
            acquire_task_runtime(&new_task_session_provider(Arc::clone(&server), "current_ks"), "task_ks", "holder").unwrap();
        assert_eq!(*server.acquired.lock().unwrap(), [("task_ks".to_owned(), "holder".to_owned())]);
        assert!(same(&got_runtime, &runtime_handle));
        release_runtime();
        assert_eq!(runtime_handle.released.load(Ordering::SeqCst), 1);

        // acquire error
        let server = acquiring(Err("ks runtime not found".to_owned()));
        let error = acquire_task_runtime(&new_task_session_provider(server, "current_ks"), "task_ks", "holder")
            .err()
            .unwrap();
        assert_eq!(error, StorageError::Other("ks runtime not found".to_owned()));

        // session error
        let session_err = StorageError::Other("session error".to_owned());
        let error = acquire_task_runtime(&TaskSessionProvider { se: None, err: Some(session_err.clone()) }, "task_ks", "holder")
            .err()
            .unwrap();
        assert_eq!(error, session_err);
    }

    /// Go `TestCheckTaskRuntime`.
    #[test]
    fn test_check_task_runtime() {
        // valid runtime
        let runtime = mock_runtime("task_ks", Some(new_session_pool_for_store("task_ks")));
        check_task_runtime(runtime.as_ref(), "task_ks").unwrap();

        // store keyspace mismatch
        let runtime = mock_runtime("store_ks", None);
        let error = check_task_runtime(runtime.as_ref(), "task_ks").unwrap_err();
        assert!(error.to_string().contains("store keyspace mismatch with task: store_ks vs task_ks"), "{error}");

        // session keyspace mismatch
        let runtime = mock_runtime("task_ks", Some(new_session_pool_for_store("session_ks")));
        let error = check_task_runtime(runtime.as_ref(), "task_ks").unwrap_err();
        assert!(error.to_string().contains("invalid task runtime with mismatched keyspace: task_ks vs session_ks"), "{error}");
    }
}
