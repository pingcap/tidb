//! Go `pkg/util/etcd/etcd_test.go` and `zzprobe/o15_etcd/TestNamespaceOperations`.
//! The server records physical keys; callers observe logical keys.

use std::sync::mpsc;

use super::mock_server::MockEtcd;
use super::tests::test_io;
use super::*;

/// Go `TestSetEtcdCliByNamespace`: the unprefixed client sees prefix + key.
fn key_value(key: &[u8], value: &[u8]) -> EtcdKeyValue {
    EtcdKeyValue { key: key.to_vec(), value: value.to_vec(), create_revision: 1, mod_revision: 1, lease: 0 }
}

#[test]
fn test_set_etcd_cli_by_namespace() {
    let server = MockEtcd::start();
    let raw = EtcdClient::connect([server.endpoint()], Duration::from_secs(2), test_io()).unwrap();
    let mut scoped = raw.clone();
    scoped.set_etcd_cli_by_namespace("testNamespace/");
    scoped.put(b"testkey", b"test").unwrap();
    assert_eq!(
        raw.get(b"testNamespace/testkey").unwrap(),
        Some(b"test".to_vec())
    );
    assert_eq!(raw.get(b"testkey").unwrap(), None);
    assert_eq!(scoped.get(b"testkey").unwrap(), Some(b"test".to_vec()));

    // Go wrappers compose, do not add '/', and do not mutate older handles.
    let original_scoped = scoped.clone();
    scoped.set_etcd_cli_by_namespace("nested");
    scoped.put(b"/b", b"v3").unwrap();
    assert_eq!(
        raw.get(b"testNamespace/nested/b").unwrap(),
        Some(b"v3".to_vec())
    );
    assert_eq!(original_scoped.get(b"/b").unwrap(), None);
}

/// Go `TestNamespaceOperations` over the in-process server.
#[test]
fn test_namespace_operations() {
    let server = MockEtcd::start();
    namespace_operations(server.endpoint(), "/keyspaces/tidb/42");
}

/// Go `TestNamespaceOperations`, using a real etcd endpoint supplied by the
/// throwaway Go probe. Exercise transport, response unprefixing and watches.
#[test]
#[ignore = "requires TIDB_ETCD_TEST_ENDPOINT (an isolated etcd server)"]
fn test_namespace_operations_real_etcd() {
    let endpoint = std::env::var("TIDB_ETCD_TEST_ENDPOINT").unwrap();
    namespace_operations(&endpoint, &format!("/o15-{}", std::process::id()));
}

/// Every namespaced operation and watch shape, with logical keys under
/// `namespace` and physical keys checked through the unprefixed client.
fn namespace_operations(endpoint: &str, namespace: &str) {
    let raw = EtcdClient::connect([endpoint], Duration::from_secs(5), test_io()).unwrap();
    let prefix = format!("{namespace}/");
    let mut a = raw.clone();
    a.set_etcd_cli_by_namespace(&prefix);
    let mut b = a.clone();
    b.set_etcd_cli_by_namespace("other/");
    let (lease, _) = a.lease_grant(30).unwrap();
    a.put_with_lease(b"key", b"v1", lease).unwrap();
    assert_eq!(
        raw.get(format!("{prefix}key").as_bytes()).unwrap(),
        Some(b"v1".to_vec())
    );
    assert_eq!(b.get(b"key").unwrap(), None);
    let (entries, revision) = a.get_prefix_metadata_with_revision(b"key").unwrap();
    assert_eq!(entries[0].key, b"key");
    assert_eq!(entries[0].lease, lease);

    let (events_tx, events_rx) = mpsc::channel();
    let mut event_watch = a
        .watch_key(b"key".to_vec(), revision + 1, move |event| {
            events_tx.send(event.clone()).unwrap();
        })
        .unwrap();
    let (single_tx, single_rx) = mpsc::channel();
    let mut single_watch = a
        .watch_key_responses(
            b"key".to_vec(),
            revision + 1,
            || false,
            move |response| {
                single_tx.send(response.clone()).unwrap();
            },
        )
        .unwrap();
    let (prefix_tx, prefix_rx) = mpsc::channel();
    let mut prefix_watch = a
        .watch_prefix_responses(
            b"ke".to_vec(),
            revision + 1,
            || false,
            move |response| {
                prefix_tx.send(response.clone()).unwrap();
            },
        )
        .unwrap();
    assert!(a
        .compare_and_put(b"key", entries[0].mod_revision, b"v2")
        .unwrap());
    let event = events_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(event.key, b"key");
    assert_eq!(event.value, b"v2");
    for receiver in [single_rx, prefix_rx] {
        let response = receiver.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(response.events[0].key, b"key");
        assert_eq!(response.events[0].value, b"v2");
        assert_eq!(response.events[0].mod_revision, event.mod_revision);
    }
    event_watch.shutdown();
    single_watch.shutdown();
    prefix_watch.shutdown();

    let existing = a
        .create_or_get_with_lease(b"key", b"unused", lease)
        .unwrap();
    assert!(!existing.created);
    assert_eq!(existing.existing.unwrap().key, b"key");
    assert!(a.compare_value_and_put(b"key", b"v2", b"v3").unwrap());
    let entries = a.get_prefix_metadata(b"key").unwrap();
    assert!(a
        .compare_and_put_with_lease(b"key", entries[0].mod_revision, b"v4", lease)
        .unwrap());
    assert!(a.create_with_lease(b"old", b"old", lease).unwrap());
    a.delete_keys_and_put_with_lease(vec![b"old".to_vec()], b"key", b"v5", lease)
        .unwrap();
    assert_eq!(a.get(b"old").unwrap(), None);
    assert_eq!(
        a.get_prefix(b"key").unwrap(),
        [(b"key".to_vec(), b"v5".to_vec())]
    );
    b.put(b"key", b"other").unwrap();
    // `other/key` is in `a`'s namespace too: the range sees both keys.
    assert_eq!(
        a.scan(b"a", b"z", 1).unwrap(),
        (vec![(b"key".to_vec(), b"v5".to_vec())], true)
    );
    assert_eq!(a.delete_count(b"missing").unwrap(), 0);
    a.delete_prefix(b"key", Duration::from_secs(10)).unwrap();
    assert_eq!(a.get(b"key").unwrap(), None);
    assert_eq!(b.get(b"key").unwrap(), Some(b"other".to_vec()));
    assert!(a.create(b"new", b"new").unwrap());
    let entries = a.get_prefix_metadata(b"new").unwrap();
    assert!(a
        .delete_if_mod_revision(b"new", entries[0].mod_revision)
        .unwrap());
    assert!(a.lease_keep_alive_once(lease).unwrap() > 0);
    a.lease_revoke(lease).unwrap();
    raw.delete_prefix(prefix.as_bytes(), Duration::from_secs(10)).unwrap();
}
