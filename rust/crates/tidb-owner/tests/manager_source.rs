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

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use std::time::Duration;

use tidb_owner::{
    acquire_distributed_lock, get_owner_key_info, get_owner_op_value, watch_owner_for_test,
    Context, Listener, ListenersWrapper, Manager, OpType, OwnerManager, OwnerStore, OwnerWatch, OwnerWatchEvent,
    WAIT_TIME_ON_FORCE_OWNER_MILLIS,
};
use tidb_pd_client::EtcdKeyValue;
use tidb_util::etcd::{LeaseClient, Session};

#[derive(Default)]
struct StoreState {
    revision: i64,
    next_lease: i64,
    leases: HashSet<i64>,
    entries: HashMap<Vec<u8>, EtcdKeyValue>,
    /// Every deletion with its revision, for watches that start before it.
    deleted: Vec<(Vec<u8>, i64)>,
    watches: Vec<(Vec<u8>, i64, tidb_goruntime::chan::Sender<OwnerWatchEvent>)>,
}

impl StoreState {
    fn delete(&mut self, key: &[u8]) {
        if self.entries.remove(key).is_some() {
            self.revision += 1;
            self.deleted.push((key.to_vec(), self.revision));
            for (watched, start_revision, events) in &self.watches {
                if watched == key && self.revision >= *start_revision {
                    let _ = events.send(OwnerWatchEvent::Deleted);
                }
            }
        }
    }
}

#[derive(Clone, Default)]
struct FakeStore {
    state: Arc<Mutex<StoreState>>,
    fail_grant: Arc<AtomicBool>,
}

impl FakeStore {
    fn revoke(&self, lease: i64) {
        let _ = self.lease_revoke(lease);
    }

    fn owner_lease(&self, prefix: &[u8]) -> Option<i64> {
        self.get_prefix_metadata(prefix)
            .unwrap()
            .first()
            .map(|entry| entry.lease)
    }
}

impl LeaseClient for FakeStore {
    fn lease_grant(&self, _ttl: i64) -> Result<i64, String> {
        if self.fail_grant.load(Ordering::Acquire) {
            return Err("new session failed".to_owned());
        }
        let mut state = self.state.lock().unwrap();
        state.next_lease += 1;
        let lease = state.next_lease;
        state.leases.insert(lease);
        Ok(lease)
    }

    fn lease_keep_alive_ttl(&self, lease: i64) -> Result<i64, String> {
        Ok(i64::from(self.state.lock().unwrap().leases.contains(&lease)))
    }

    fn lease_revoke(&self, lease: i64) -> Result<(), String> {
        let mut state = self.state.lock().unwrap();
        state.leases.remove(&lease);
        let keys: Vec<_> =
            state.entries.values().filter(|entry| entry.lease == lease).map(|entry| entry.key.clone()).collect();
        for key in keys {
            state.delete(&key);
        }
        Ok(())
    }
}

impl OwnerStore for FakeStore {
    fn create_with_lease(&self, key: &[u8], value: &[u8], lease: i64) -> Result<bool, String> {
        let mut state = self.state.lock().unwrap();
        if !state.leases.contains(&lease) {
            return Err("lease not found".to_owned());
        }
        if state.entries.contains_key(key) {
            return Ok(false);
        }
        state.revision += 1;
        let revision = state.revision;
        state.entries.insert(
            key.to_vec(),
            EtcdKeyValue {
                key: key.to_vec(),
                value: value.to_vec(),
                create_revision: revision,
                mod_revision: revision,
                lease,
            },
        );
        Ok(true)
    }

    fn get_prefix_metadata(&self, prefix: &[u8]) -> Result<Vec<EtcdKeyValue>, String> {
        Ok(self.get_prefix_metadata_with_revision(prefix)?.0)
    }

    fn get_prefix_metadata_with_revision(
        &self,
        prefix: &[u8],
    ) -> Result<(Vec<EtcdKeyValue>, i64), String> {
        let state = self.state.lock().unwrap();
        let mut entries = state
            .entries
            .values()
            .filter(|entry| entry.key.starts_with(prefix))
            .cloned()
            .collect::<Vec<_>>();
        entries.sort_by_key(|entry| entry.create_revision);
        Ok((entries, state.revision))
    }

    fn delete(&self, key: &[u8]) -> Result<(), String> {
        self.state.lock().unwrap().delete(key);
        Ok(())
    }

    fn compare_and_put_with_lease(
        &self,
        key: &[u8],
        expected_mod_revision: i64,
        value: &[u8],
        lease: i64,
    ) -> Result<bool, String> {
        let mut state = self.state.lock().unwrap();
        if state
            .entries
            .get(key)
            .is_none_or(|entry| entry.mod_revision != expected_mod_revision)
        {
            return Ok(false);
        }
        state.revision += 1;
        let revision = state.revision;
        let entry = state.entries.get_mut(key).unwrap();
        entry.value = value.to_vec();
        entry.mod_revision = revision;
        entry.lease = lease;
        Ok(true)
    }

    fn delete_keys_and_put_with_lease(
        &self,
        delete_keys: Vec<Vec<u8>>,
        key: &[u8],
        value: &[u8],
        lease: i64,
    ) -> Result<(), String> {
        let mut state = self.state.lock().unwrap();
        for key in delete_keys {
            state.delete(&key);
        }
        state.revision += 1;
        let revision = state.revision;
        state.entries.insert(
            key.to_vec(),
            EtcdKeyValue {
                key: key.to_vec(),
                value: value.to_vec(),
                create_revision: revision,
                mod_revision: revision,
                lease,
            },
        );
        Ok(())
    }

    fn watch(&self, key: &[u8], start_revision: i64) -> Result<OwnerWatch, String> {
        let (events, receiver) = tidb_goruntime::chan::unbounded();
        let mut state = self.state.lock().unwrap();
        if state.deleted.iter().any(|(deleted, revision)| deleted == key && *revision >= start_revision) {
            events.send(OwnerWatchEvent::Deleted).unwrap();
        }
        state.watches.push((key.to_vec(), start_revision, events));
        Ok(OwnerWatch::new(receiver, ()))
    }
}

fn manager(store: Arc<FakeStore>, id: &str, key: &str) -> OwnerManager {
    OwnerManager::new(Context::background(), store, "owner-test", id, key)
}

#[test]
fn test_force_to_be_owner() {
    WAIT_TIME_ON_FORCE_OWNER_MILLIS.store(0, Ordering::Release);
    let store = Arc::new(FakeStore::default());
    let first = manager(Arc::clone(&store), "first", "/owner");
    first.campaign_owner(&[2]).unwrap();
    tidb_goruntime::testify::eventually(|| first.is_owner(), Duration::from_secs(5), Duration::from_millis(10));
    let forced = manager(Arc::clone(&store), "forced", "/owner");
    forced.force_to_be_owner(&Context::background()).unwrap();
    forced.campaign_owner(&[2]).unwrap();
    tidb_goruntime::testify::eventually(|| forced.is_owner() && !first.is_owner(), Duration::from_secs(5), Duration::from_millis(10));
    first.close();
    forced.close();
}

#[test]
fn test_single() {
    let store = Arc::new(FakeStore::default());
    let owner = manager(Arc::clone(&store), "one", "/owner-single");
    owner.campaign_owner(&[1]).unwrap();
    tidb_goruntime::testify::eventually(|| owner.is_owner(), Duration::from_secs(5), Duration::from_millis(10));
    let lease = store.owner_lease(b"/owner-single").unwrap();
    store.revoke(lease);
    tidb_goruntime::testify::eventually(|| {
        owner.is_owner()
            && store
                .owner_lease(b"/owner-single")
                .is_some_and(|new| new != lease)
    }, Duration::from_secs(5), Duration::from_millis(10));
    owner.close();
}

/// Go `TestSingle`'s "retry on lease revoked before election"
/// (`beforeElectionCampaign`).
#[test]
fn test_single_retry_on_lease_revoked_before_election() {
    let store = Arc::new(FakeStore::default());
    let owner = manager(Arc::clone(&store), "1", "/owner/key");
    let counter = Arc::new(std::sync::atomic::AtomicI32::new(0));
    let (revoker, seen) = (Arc::clone(&store), Arc::clone(&counter));
    let _campaign = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/owner/beforeElectionCampaign",
        move |lease| {
            if seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1 <= 2 {
                revoker.revoke(*lease.downcast_mut::<i64>().expect("the session lease"));
            }
        },
    );
    owner.campaign_owner(&[]).unwrap();
    tidb_goruntime::testify::eventually(|| owner.is_owner(), Duration::from_secs(5), Duration::from_millis(10));
    assert_eq!(counter.load(std::sync::atomic::Ordering::SeqCst), 3);
    owner.close();
}

#[test]
fn test_set_and_get_owner_op_value() {
    let store = Arc::new(FakeStore::default());
    let owner = manager(Arc::clone(&store), "one", "/owner-op");
    owner.campaign_owner(&[2]).unwrap();
    tidb_goruntime::testify::eventually(|| owner.is_owner(), Duration::from_secs(5), Duration::from_millis(10));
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
    owner.campaign_owner(&[2]).unwrap();
    tidb_goruntime::testify::eventually(|| owner.is_owner(), Duration::from_secs(5), Duration::from_millis(10));
    // Mock the manager become not owner because the owner is deleted(like TTL is timeout).
    // And then the manager campaigns the owner again, and become the owner.
    {
        let _del =
            tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/owner/MockDelOwnerKey", r#"return("onlyDelOwnerKey")"#);
        let error = owner.set_owner_op_value(&Context::background(), OpType::SYNC_UPGRADING_STATE).unwrap_err();
        assert!(error.contains("put owner key failed, cmp is false"), "{error}");
        // The re-elected owner puts its key back (Go reads after `checkOwner`).
        tidb_goruntime::testify::eventually(|| owner.is_owner() && get_owner_op_value(&Context::background(), Some(&*store), "/owner-op").is_ok(), Duration::from_secs(5), Duration::from_millis(10));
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
    tidb_goruntime::testify::eventually(|| owner_mgr.is_owner(), Duration::from_secs(5), Duration::from_millis(10));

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
    let store = Arc::new(FakeStore::default());
    let first = manager(Arc::clone(&store), "first", "/owner-cluster");
    let second = manager(Arc::clone(&store), "second", "/owner-cluster");
    first.campaign_owner(&[2]).unwrap();
    second.campaign_owner(&[2]).unwrap();
    tidb_goruntime::testify::eventually(|| first.is_owner() ^ second.is_owner(), Duration::from_secs(5), Duration::from_millis(10));
    let first_was_owner = first.is_owner();
    if first_was_owner {
        first.close();
        tidb_goruntime::testify::eventually(|| second.is_owner(), Duration::from_secs(5), Duration::from_millis(10));
    } else {
        second.close();
        tidb_goruntime::testify::eventually(|| first.is_owner(), Duration::from_secs(5), Duration::from_millis(10));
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
    let store = Arc::new(FakeStore::default());
    let owner =
        OwnerManager::new(Context::background(), store.clone(), "owner-watch-test", "one", "/owner-watch");
    owner.campaign_owner(&[2]).unwrap();
    tidb_goruntime::testify::eventually(|| owner.is_owner(), Duration::from_secs(5), Duration::from_millis(10));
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
    tidb_goruntime::testify::eventually(|| watch_owner_count("deleted") >= deleted + 2.0, Duration::from_secs(5), Duration::from_millis(10));
    let retired = || {
        tidb_metrics::owner::CAMPAIGN_OWNER_TOTAL
            .with_label_values(&["owner-watch-test", "no_longer_owner"])
            .get()
    };
    tidb_goruntime::testify::eventually(|| retired() >= 1.0, Duration::from_secs(5), Duration::from_millis(10));
    owner.close();
}

#[test]
fn test_watch_owner_after_delete_owner_key() {
    let store = Arc::new(FakeStore::default());
    let owner = manager(Arc::clone(&store), "one", "/owner-watch-deleted");
    owner.campaign_owner(&[2]).unwrap();
    tidb_goruntime::testify::eventually(|| owner.is_owner(), Duration::from_secs(5), Duration::from_millis(10));
    let watched = store.get_prefix_metadata(b"/owner-watch-deleted").unwrap()[0].clone();
    store.delete(&watched.key).unwrap();
    let session = Session::new(&Context::background(), store.clone(), 60).unwrap();
    let key = String::from_utf8(watched.key).unwrap();
    watch_owner_for_test(&Context::background(), &owner, &session, &key, watched.create_revision).unwrap();
    owner.close();
}

#[test]
fn test_immediately_cancel() {
    let store = Arc::new(FakeStore::default());
    let owner = manager(store, "one", "/owner-cancel");
    owner.campaign_owner(&[2]).unwrap();
    owner.campaign_cancel();
    assert!(!owner.is_owner());
}

#[test]
fn test_acquire_distributed_lock() {
    let store = Arc::new(FakeStore::default());
    let first = acquire_distributed_lock(
        &Context::background(),
        Arc::clone(&store) as Arc<dyn OwnerStore>,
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
    tidb_goruntime::testify::eventually(|| acquired.load(Ordering::Acquire), Duration::from_secs(5), Duration::from_millis(10));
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
    let store = Arc::new(FakeStore::default());
    store.fail_grant.store(true, Ordering::Release);
    let owner = manager(store, "one", "/owner-fail");
    assert_eq!(
        owner.campaign_owner(&[1]).unwrap_err(),
        "new session failed"
    );
}

#[test]
fn test_get_owner_key_info_returns_header_revision() {
    let store = Arc::new(FakeStore::default());
    // The owner key is created at revision 1; an unrelated write then moves
    // the store's global (response header) revision to 2. Go's GetOwnerKeyInfo
    // returns `resp.Header.Revision` -- not the key's ModRevision -- so the
    // watch started from `revision + 1` cannot miss events past the read.
    let lease = store.lease_grant(1).unwrap();
    store
        .create_with_lease(b"/owner/1", b"one", lease)
        .unwrap();
    let unrelated_lease = store.lease_grant(1).unwrap();
    store
        .create_with_lease(b"/unrelated", b"x", unrelated_lease)
        .unwrap();
    let (key, revision) =
        get_owner_key_info(&Context::background(), store.as_ref(), "/owner", "one").unwrap();
    assert_eq!(key, "/owner/1");
    assert_eq!(revision, 2, "Go GetOwnerKeyInfo returns resp.Header.Revision");
}

/// A session whose keepalive fails once keeps its lease and its owner.
#[test]
fn one_failed_keepalive_does_not_retire_the_owner() {
    #[derive(Clone, Default)]
    struct Flaky(FakeStore, Arc<AtomicUsize>);
    impl LeaseClient for Flaky {
        fn lease_grant(&self, ttl: i64) -> Result<i64, String> {
            self.0.lease_grant(ttl)
        }
        fn lease_keep_alive_ttl(&self, lease: i64) -> Result<i64, String> {
            if self.1.fetch_add(1, Ordering::SeqCst) == 1 {
                return Err("transport is closing".to_owned());
            }
            self.0.lease_keep_alive_ttl(lease)
        }
        fn lease_revoke(&self, lease: i64) -> Result<(), String> {
            self.0.lease_revoke(lease)
        }
    }
    impl OwnerStore for Flaky {
        fn create_with_lease(&self, key: &[u8], value: &[u8], lease: i64) -> Result<bool, String> {
            self.0.create_with_lease(key, value, lease)
        }
        fn get_prefix_metadata(&self, prefix: &[u8]) -> Result<Vec<EtcdKeyValue>, String> {
            self.0.get_prefix_metadata(prefix)
        }
        fn get_prefix_metadata_with_revision(&self, prefix: &[u8]) -> Result<(Vec<EtcdKeyValue>, i64), String> {
            self.0.get_prefix_metadata_with_revision(prefix)
        }
        fn delete(&self, key: &[u8]) -> Result<(), String> {
            self.0.delete(key)
        }
        fn compare_and_put_with_lease(&self, key: &[u8], rev: i64, value: &[u8], lease: i64) -> Result<bool, String> {
            self.0.compare_and_put_with_lease(key, rev, value, lease)
        }
        fn delete_keys_and_put_with_lease(
            &self,
            delete_keys: Vec<Vec<u8>>,
            key: &[u8],
            value: &[u8],
            lease: i64,
        ) -> Result<(), String> {
            self.0.delete_keys_and_put_with_lease(delete_keys, key, value, lease)
        }
        fn watch(&self, key: &[u8], start_revision: i64) -> Result<OwnerWatch, String> {
            self.0.watch(key, start_revision)
        }
    }

    let store = Arc::new(Flaky::default());
    let owner = OwnerManager::new(Context::background(), store.clone(), "owner-test", "one", "/owner-flaky");
    let listener = Arc::new(CountingListener::default());
    owner.set_listener(listener.clone());
    owner.campaign_owner(&[1]).unwrap();
    tidb_goruntime::testify::eventually(|| owner.is_owner(), Duration::from_secs(5), Duration::from_millis(10));
    let lease = store.0.owner_lease(b"/owner-flaky");
    tidb_goruntime::testify::eventually(|| store.1.load(Ordering::SeqCst) >= 4, Duration::from_secs(5), Duration::from_millis(10));
    assert_eq!(store.0.owner_lease(b"/owner-flaky"), lease);
    assert_eq!(listener.retired.load(Ordering::Acquire), 0);
    owner.close();
}
