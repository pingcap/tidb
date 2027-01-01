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

//! Go `pkg/store` (`store.go`, `etcd.go`): opening the node's store and its
//! etcd client. Its driver registry has
//! no counterpart: the TiKV and the embedded store are types of their own.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::time::Duration;

use tidb_goruntime::sync::Mutex;
use tidb_kv::driver::tikv_store::{cluster_security, TikvStore};
use tidb_log::Field;

use tidb_util::misc::{run_with_retry_context, RETRY_INTERVAL};

/// Go `NewEtcdCli`: a new etcd client over the store's etcd endpoints,
/// namespaced by the store's keyspace; `None` for a store without endpoints.
///
/// # Errors
/// The endpoints could not be read, or the client could not be built.
pub fn new_etcd_cli(
    store: &TikvStore,
    security: &tidb_pd_client::ClusterSecurity,
) -> Result<Option<tidb_pd_client::EtcdClient>, String> {
    let addrs = store.etcd_addrs()?;
    if addrs.is_empty() {
        return Ok(None);
    }
    let mut client = tidb_pd_client::EtcdClient::connect_with_security(
        addrs,
        Duration::from_secs(5),
        std::sync::Arc::new(security.clone()),
    )
    .map_err(|error| error.to_string())?;
    client.set_etcd_cli_by_namespace(&tidb_keyspace::make_keyspace_etcd_namespace(store));
    Ok(Some(client))
}

/// Go `InitStorage`: opens the store of the keyspace `keyspace_name`, empty
/// for a cluster without keyspaces.
///
/// # Errors
/// See [`init_storage_with_context`].
pub fn init_storage(
    pd_endpoints: &[String],
    security: &tidb_pd_client::ClusterSecurity,
    keyspace_name: &str,
) -> Result<TikvStore, String> {
    init_storage_with_context(&tidb_gocontext::Context::background(), pd_endpoints, security, keyspace_name)
}

/// The store of the SYSTEM keyspace beside a user keyspace's (Go
/// `systemStore`).
static SYSTEM_STORE: Mutex<Option<TikvStore>> = Mutex::new(None);

/// Go `MustInitStorage`: the node's store; a user keyspace's node opens the
/// SYSTEM keyspace's too. Go's ends the process on a failure, as the caller
/// of this does.
///
/// # Errors
/// See [`init_storage_with_context`].
pub fn must_init_storage(
    pd_endpoints: &[String],
    security: &tidb_pd_client::ClusterSecurity,
    keyspace_name: &str,
) -> Result<TikvStore, String> {
    let default_store = init_storage(pd_endpoints, security, keyspace_name)?;
    if tidb_kv::is_user_ks(default_store.get_keyspace()) {
        let system = init_storage(pd_endpoints, security, tidb_keyspace::SYSTEM)?;
        *SYSTEM_STORE.lock().unwrap() = Some(system);
    }
    Ok(default_store)
}

/// Go `GetSystemStorage`, for a user keyspace's node: a SYSTEM node's own
/// store is the SYSTEM keyspace's, and a clone kept here would outlive its
/// close.
#[must_use]
pub fn get_system_storage() -> Option<TikvStore> {
    SYSTEM_STORE.lock().unwrap().clone()
}

/// Go `closeDDLOwnerMgrDomainAndStorage`'s `GetSystemStorage().Close()` of a
/// user keyspace's node.
pub fn close_system_storage() {
    let Some(store) = SYSTEM_STORE.lock().unwrap().take() else {
        return;
    };
    let native = store.store().clone();
    if let Err(error) = store.block_on(native.close()) {
        tidb_logutil::terror_log(&format!("close system storage: {error}"));
    }
}

/// Go `InitStorageWithContext`: [`init_storage`] that observes cancellation
/// before each attempt and during retry backoff. An open in progress runs to
/// completion.
///
/// # Errors
/// The context's error once it ends, else why the last open failed.
pub fn init_storage_with_context(
    ctx: &tidb_gocontext::Context,
    pd_endpoints: &[String],
    security: &tidb_pd_client::ClusterSecurity,
    keyspace_name: &str,
) -> Result<TikvStore, String> {
    let mut path = format!("tikv://{}", pd_endpoints.join(","));
    let mut config = cluster_security(security);
    if !keyspace_name.is_empty() {
        path.push_str("?keyspaceName=");
        path.push_str(keyspace_name);
        config = config.with_keyspace(keyspace_name);
    }
    new_store_with_retry(ctx, &path, tidb_util::misc::DEFAULT_MAX_RETRIES, || {
        TikvStore::connect(pd_endpoints.to_vec(), config.clone())
    })
}

/// Go `newStoreWithRetry`.
fn new_store_with_retry<S>(
    ctx: &tidb_gocontext::Context,
    path: &str,
    max_retries: usize,
    open: impl Fn() -> Result<S, String>,
) -> Result<S, String> {
    let path = || Field::string("path", path);
    let sam_logger = tidb_logutil::sample_logger_factory(Duration::from_secs(30), 1, vec![path()])();
    let mut store = None;
    let result = run_with_retry_context(ctx, max_retries, RETRY_INTERVAL, || {
        tidb_logutil::bg_logger().info("new store", &[path()]);
        match open() {
            Ok(opened) => {
                store = Some(opened);
                (false, Ok(()))
            }
            Err(error) => {
                sam_logger.info("open store failed, retrying", &[Field::string("error", error.clone())]);
                (is_new_store_retryable_error(&error), Err(error))
            }
        }
    });
    match &result {
        Ok(()) => tidb_logutil::bg_logger().info("new store with retry success", &[]),
        Err(error) => tidb_logutil::bg_logger()
            .warn("new store with retry failed", &[Field::string("error", error.clone())]),
    }
    result.map(|()| store.expect("an open that succeeded left its store"))
}

/// Go `isNewStoreRetryableError`: whether opening the store should be tried
/// again after `error`. Go also asks `kv.IsTxnRetryableError`; an open runs
/// no transaction.
fn is_new_store_retryable_error(error: &str) -> bool {
    // PD is not bootstrapped at the time of request.
    error.contains("NOT_BOOTSTRAPPED")
        // The keyspace does not exist (request prior to PD keyspace pre-split).
        || error.contains("ENTRY_NOT_FOUND")
        || is_not_tso_leader_error(error)
}

/// Go `IsNotTSOLeaderError`: the requested TSO server is not the leader. The
/// PD client's errors name their RFC code.
fn is_not_tso_leader_error(error: &str) -> bool {
    error.contains("not leader")
        && ["[PD:client:ErrClientGetTSO]", "[PD:client:ErrClientGetLeader]"]
            .iter()
            .any(|code| error.contains(code))
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOT_BOOTSTRAPPED: &str =
        r#"Load keyspace ks failed: type:NOT_BOOTSTRAPPED message:"cluster is not bootstrapped" "#;

    /// Go `TestRetryOpenStore/RetryTxnRetryableError` over PD's own
    /// retryable error: every attempt is made, with a growing wait between.
    #[test]
    fn test_retry_open_store() {
        let attempts = std::cell::Cell::new(0);
        let begin = std::time::Instant::now();
        let ctx = tidb_gocontext::Context::background();
        let opened = new_store_with_retry(&ctx, "tikv://pd", 3, || {
            attempts.set(attempts.get() + 1);
            Err::<(), _>(NOT_BOOTSTRAPPED.to_owned())
        });
        assert_eq!(opened, Err(NOT_BOOTSTRAPPED.to_owned()));
        assert_eq!(attempts.get(), 3);
        assert!(begin.elapsed() >= Duration::from_secs(3));

        // An open that succeeds in the end is the store.
        let attempts = std::cell::Cell::new(0);
        let opened = new_store_with_retry(&ctx, "tikv://pd", 3, || {
            attempts.set(attempts.get() + 1);
            if attempts.get() == 2 { Ok("store") } else { Err(NOT_BOOTSTRAPPED.to_owned()) }
        });
        assert_eq!((opened, attempts.get()), (Ok("store"), 2));

        // Other failures are not retried.
        let attempts = std::cell::Cell::new(0);
        let opened = new_store_with_retry(&ctx, "tikv://pd", 3, || {
            attempts.set(attempts.get() + 1);
            Err::<(), _>("connection refused".to_owned())
        });
        assert_eq!((opened, attempts.get()), (Err("connection refused".to_owned()), 1));
    }

    /// Go `TestRetryOpenStore/OnlyRetryPDTSOLeaderErrors`.
    #[test]
    fn only_retry_pd_tso_leader_errors() {
        assert!(is_new_store_retryable_error("[PD:client:ErrClientGetTSO]get TSO failed, not leader"));
        assert!(is_new_store_retryable_error("[PD:client:ErrClientGetLeader]get leader failed, not leader"));
        assert!(!is_new_store_retryable_error("autoid service: not leader"));
        assert!(!is_not_tso_leader_error("br: not leader"));
    }
}
