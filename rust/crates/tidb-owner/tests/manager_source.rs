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

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tidb_etcd_integration::{Call, ClusterV3, Status};
use tidb_owner::{
    acquire_distributed_lock, get_owner_key_info, get_owner_op_value, watch_owner_for_test,
    Context, Listener, ListenersWrapper, Manager, OpType, OwnerManager,
    WAIT_TIME_ON_FORCE_OWNER_MILLIS,
};
use tidb_pd_client::EtcdClient;
use tidb_util::etcd::Session;

/// The lease under the owner key.
fn owner_lease(store: &EtcdClient, prefix: &[u8]) -> Option<i64> {
    store.get_prefix_metadata(prefix).unwrap().first().map(|entry| entry.lease)
}

fn manager(store: &Arc<EtcdClient>, id: &str, key: &str) -> OwnerManager {
    OwnerManager::new(Context::background(), Arc::clone(store), "owner-test", id, key)
}

fn wait_for(condition: impl FnMut() -> bool) {
    tidb_goruntime::testify::eventually(condition, Duration::from_secs(60), Duration::from_millis(10));
}

#[test]
fn test_force_to_be_owner() {
    WAIT_TIME_ON_FORCE_OWNER_MILLIS.store(0, Ordering::Release);
    let cluster = ClusterV3::new();
    let store = cluster.client();
    let first = manager(&store, "first", "/owner");
    first.campaign_owner(&[]).unwrap();
    wait_for(|| first.is_owner());
    let forced = manager(&store, "forced", "/owner");
    forced.force_to_be_owner(&Context::background()).unwrap();
    forced.campaign_owner(&[]).unwrap();
    wait_for(|| forced.is_owner() && !first.is_owner());
    first.close();
    forced.close();
}

#[test]
fn test_single() {
    let cluster = ClusterV3::new();
    let store = cluster.client();
    let owner = manager(&store, "one", "/owner-single");
    owner.campaign_owner(&[]).unwrap();
    wait_for(|| owner.is_owner());
    let lease = owner_lease(&store, b"/owner-single").unwrap();
    store.lease_revoke(lease).unwrap();
    wait_for(|| {
        owner.is_owner()
            && owner_lease(&store, b"/owner-single").is_some_and(|new| new != lease)
    });
    owner.close();
}

/// Go `TestSingle`'s "retry on lease revoked before election"
/// (`beforeElectionCampaign`).
#[test]
fn test_single_retry_on_lease_revoked_before_election() {
    let cluster = ClusterV3::new();
    let store = cluster.client();
    let owner = manager(&store, "1", "/owner/key");
    let counter = Arc::new(std::sync::atomic::AtomicI32::new(0));
    let (revoker, seen) = (Arc::clone(&store), Arc::clone(&counter));
    let _campaign = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/owner/beforeElectionCampaign",
        move |lease| {
            if seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1 <= 2 {
                revoker.lease_revoke(*lease.downcast_mut::<i64>().expect("the session lease")).unwrap();
            }
        },
    );
    owner.campaign_owner(&[]).unwrap();
    wait_for(|| owner.is_owner());
    assert_eq!(counter.load(std::sync::atomic::Ordering::SeqCst), 3);
    owner.close();
}

#[test]
fn test_set_and_get_owner_op_value() {
    let cluster = ClusterV3::new();
    let store = cluster.client();
    let owner = manager(&store, "one", "/owner-op");
    owner.campaign_owner(&[]).unwrap();
    wait_for(|| owner.is_owner());
    owner
        .set_owner_op_value(&Context::background(), OpType::SYNC_UPGRADING_STATE)
        .unwrap();
    assert_eq!(
        get_owner_op_value(&Context::background(), Some(&*store), "/owner-op").unwrap(),
        OpType::SYNC_UPGRADING_STATE
    );
    assert_eq!(owner.get_owner_id(&Context::background()).unwrap(), "one");

    // test del owner key when SetOwnerOpValue
    {
        let _del = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/owner/MockDelOwnerKey",
            r#"return("delOwnerKeyAndNotOwner")"#,
        );
        let error = owner.set_owner_op_value(&Context::background(), OpType::NONE).unwrap_err();
        assert!(error.contains("put owner key failed, cmp is false"), "{error}");
        let error = get_owner_op_value(&Context::background(), Some(&*store), "/owner-op").unwrap_err();
        assert_eq!(error, "election: no leader");
    }

    // Let ddl run for the owner again.
    owner.campaign_owner(&[]).unwrap();
    wait_for(|| owner.is_owner());
    // Mock the manager become not owner because the owner is deleted(like TTL is timeout).
    // And then the manager campaigns the owner again, and become the owner.
    {
        let _del =
            tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/owner/MockDelOwnerKey", r#"return("onlyDelOwnerKey")"#);
        let error = owner.set_owner_op_value(&Context::background(), OpType::SYNC_UPGRADING_STATE).unwrap_err();
        assert!(error.contains("put owner key failed, cmp is false"), "{error}");
        // The re-elected owner puts its key back (Go reads after `checkOwner`).
        wait_for(|| owner.is_owner() && get_owner_op_value(&Context::background(), Some(&*store), "/owner-op").is_ok());
        assert_eq!(
            get_owner_op_value(&Context::background(), Some(&*store), "/owner-op").unwrap(),
            OpType::NONE
        );
    }
    owner.close();
}

/// Go `TestGetOwnerOpValueBeforeSet`: the mock manager without an etcd
/// client reads the process-wide op value, which `MockNotSetOwnerOp` keeps
/// from being set.
#[test]
fn test_get_owner_op_value_before_set() {
    let not_set = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/owner/MockNotSetOwnerOp", "return(true)");
    let owner_mgr = tidb_owner::MockManager::new(Context::background(), "1", None, "/owner/key");
    owner_mgr.campaign_owner(&[]).unwrap();
    wait_for(|| owner_mgr.is_owner());

    // test set/get owner info
    assert_eq!(owner_mgr.get_owner_id(&Context::background()).unwrap(), owner_mgr.id());
    assert_eq!(get_owner_op_value(&Context::background(), None, "/owner/key").unwrap(), OpType::NONE);
    owner_mgr.set_owner_op_value(&Context::background(), OpType::SYNC_UPGRADING_STATE).unwrap();
    assert_eq!(get_owner_op_value(&Context::background(), None, "/owner/key").unwrap(), OpType::NONE);
    drop(not_set);
    owner_mgr.set_owner_op_value(&Context::background(), OpType::SYNC_UPGRADING_STATE).unwrap();
    assert_eq!(
        get_owner_op_value(&Context::background(), None, "/owner/key").unwrap(),
        OpType::SYNC_UPGRADING_STATE
    );
    owner_mgr.close();
}

#[test]
fn test_cluster() {
    let cluster = ClusterV3::new();
    let store = cluster.client();
    let first = manager(&store, "first", "/owner-cluster");
    let second = manager(&store, "second", "/owner-cluster");
    first.campaign_owner(&[]).unwrap();
    second.campaign_owner(&[]).unwrap();
    wait_for(|| first.is_owner() ^ second.is_owner());
    let first_was_owner = first.is_owner();
    if first_was_owner {
        first.close();
        wait_for(|| second.is_owner());
    } else {
        second.close();
        wait_for(|| first.is_owner());
    }
    first.close();
    second.close();
}

fn watch_owner_count(result: &str) -> f64 {
    tidb_metrics::owner::WATCH_OWNER_TOTAL.with_label_values(&["owner-watch-test", result]).get()
}

/// Go `TestWatchOwner`: the watch ends with its context, with its session,
/// and with the owner key, each counted under its own result.
#[test]
fn test_watch_owner() {
    let cluster = ClusterV3::new();
    let store = cluster.client();
    let owner =
        OwnerManager::new(Context::background(), store.clone(), "owner-watch-test", "one", "/owner-watch");
    owner.campaign_owner(&[]).unwrap();
    wait_for(|| owner.is_owner());
    let watched = store.get_prefix_metadata(b"/owner-watch").unwrap()[0].clone();
    let key = String::from_utf8(watched.key.clone()).unwrap();
    let session = || Session::new(&Context::background(), store.clone(), 60).unwrap();

    // test the ctx is done.
    let done = watch_owner_count("context_done");
    let (ctx, _cancel) = Context::with_timeout(&Context::background(), Duration::from_millis(100));
    watch_owner_for_test(&ctx, &owner, &session(), &key, watched.create_revision).unwrap();
    assert_eq!(watch_owner_count("context_done"), done + 1.0);

    // test the session is closed.
    let done = watch_owner_count("session_done");
    let closed = session();
    closed.close().unwrap();
    watch_owner_for_test(&Context::background(), &owner, &closed, &key, watched.create_revision).unwrap();
    assert_eq!(watch_owner_count("session_done"), done + 1.0);

    // test the leader key is deleted.
    let deleted = watch_owner_count("deleted");
    let (watching, watching_key, watcher_session) = (owner.clone(), key.clone(), session());
    let watcher = std::thread::spawn(move || {
        let revision = watched.create_revision;
        watch_owner_for_test(&Context::background(), &watching, &watcher_session, &watching_key, revision).unwrap();
    });
    store.delete(key.as_bytes()).unwrap();
    watcher.join().unwrap();
    // The manager's own watch ends too, and it campaigns again.
    wait_for(|| watch_owner_count("deleted") >= deleted + 2.0);
    let retired = || {
        tidb_metrics::owner::CAMPAIGN_OWNER_TOTAL
            .with_label_values(&["owner-watch-test", "no_longer_owner"])
            .get()
    };
    wait_for(|| retired() >= 1.0);
    owner.close();
}

#[test]
fn test_watch_owner_after_delete_owner_key() {
    let cluster = ClusterV3::new();
    let store = cluster.client();
    let owner = manager(&store, "one", "/owner-watch-deleted");
    owner.campaign_owner(&[]).unwrap();
    wait_for(|| owner.is_owner());
    let watched = store.get_prefix_metadata(b"/owner-watch-deleted").unwrap()[0].clone();
    store.delete(&watched.key).unwrap();
    let session = Session::new(&Context::background(), store.clone(), 60).unwrap();
    let key = String::from_utf8(watched.key).unwrap();
    watch_owner_for_test(&Context::background(), &owner, &session, &key, watched.create_revision).unwrap();
    owner.close();
}

#[test]
fn test_immediately_cancel() {
    let cluster = ClusterV3::new();
    let store = cluster.client();
    let owner = manager(&store, "one", "/owner-cancel");
    owner.campaign_owner(&[]).unwrap();
    owner.campaign_cancel();
    assert!(!owner.is_owner());
}

#[test]
fn test_acquire_distributed_lock() {
    let cluster = ClusterV3::new();
    let store = cluster.client();
    let first = acquire_distributed_lock(
        &Context::background(),
        Arc::clone(&store),
        "/lock",
        2,
    )
    .unwrap();
    let acquired = Arc::new(AtomicBool::new(false));
    let acquired_in_thread = Arc::clone(&acquired);
    let thread_store = Arc::clone(&store);
    let waiter = std::thread::spawn(move || {
        let second =
            acquire_distributed_lock(&Context::background(), thread_store, "/lock", 2).unwrap();
        acquired_in_thread.store(true, Ordering::Release);
        second();
    });
    tidb_goruntime::proc::sleep(Duration::from_millis(100));
    assert!(!acquired.load(Ordering::Acquire));
    first();
    wait_for(|| acquired.load(Ordering::Acquire));
    waiter.join().unwrap();
}

#[derive(Default)]
struct CountingListener {
    became: AtomicUsize,
    retired: AtomicUsize,
}

impl Listener for CountingListener {
    fn on_become_owner(&self) {
        self.became.fetch_add(1, Ordering::AcqRel);
    }

    fn on_retire_owner(&self) {
        self.retired.fetch_add(1, Ordering::AcqRel);
    }
}

#[test]
fn test_listeners_wrapper() {
    let first = Arc::new(CountingListener::default());
    let second = Arc::new(CountingListener::default());
    let wrapper = ListenersWrapper::new(vec![first.clone(), second.clone()]);
    wrapper.on_become_owner();
    wrapper.on_retire_owner();
    assert_eq!(first.became.load(Ordering::Acquire), 1);
    assert_eq!(first.retired.load(Ordering::Acquire), 1);
    assert_eq!(second.became.load(Ordering::Acquire), 1);
    assert_eq!(second.retired.load(Ordering::Acquire), 1);
}

#[test]
fn test_fail_new_session() {
    let cluster = ClusterV3::new();
    let store = cluster.client();
    cluster.intercept(|call, _| match call {
        Call::LeaseGrant(_) => Err(Status::unavailable("new session failed")),
        _ => Ok(()),
    });
    let owner = manager(&store, "one", "/owner-fail");
    let error = owner.campaign_owner(&[]).unwrap_err();
    assert!(error.contains("new session failed"), "{error}");
}

#[test]
fn test_get_owner_key_info_returns_header_revision() {
    let cluster = ClusterV3::new();
    let store = cluster.client();
    // The owner key is created at one revision; an unrelated write then moves
    // the store's global (response header) revision on. Go's GetOwnerKeyInfo
    // returns `resp.Header.Revision` -- not the key's ModRevision -- so the
    // watch started from `revision + 1` cannot miss events past the read.
    let (lease, _) = store.lease_grant(60).unwrap();
    store.create_with_lease(b"/owner/1", b"one", lease).unwrap();
    store.put(b"/unrelated", b"x").unwrap();
    let (key, revision) = get_owner_key_info(&Context::background(), &store, "/owner", "one").unwrap();
    assert_eq!(key, "/owner/1");
    let created = store.get_key_value(b"/owner/1").unwrap().unwrap().mod_revision;
    assert_eq!(revision, created + 1, "Go GetOwnerKeyInfo returns resp.Header.Revision");
}

/// A session whose keepalive fails once keeps its lease and its owner.
#[test]
fn one_failed_keepalive_does_not_retire_the_owner() {
    let cluster = ClusterV3::new();
    let store = cluster.client();
    let keep_alives = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&keep_alives);
    cluster.intercept(move |call, _| match call {
        Call::LeaseKeepAlive(_) if seen.fetch_add(1, Ordering::SeqCst) == 0 => {
            Err(Status::unavailable("transport is closing"))
        }
        _ => Ok(()),
    });
    let owner = manager(&store, "one", "/owner-flaky");
    let listener = Arc::new(CountingListener::default());
    owner.set_listener(listener.clone());
    owner.campaign_owner(&[]).unwrap();
    wait_for(|| owner.is_owner());
    let lease = owner_lease(&store, b"/owner-flaky");
    wait_for(|| keep_alives.load(Ordering::SeqCst) >= 2);
    assert_eq!(owner_lease(&store, b"/owner-flaky"), lease);
    assert_eq!(listener.retired.load(Ordering::Acquire), 0);
    owner.close();
}
