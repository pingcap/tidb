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

//! The statements that read the cluster's servers from etcd, over an etcd
//! member: `CLUSTER_INFO`, `TIDB_SERVERS_INFO` and closest replica reads.

#![cfg(test)]

use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;

use tidb_domain_serverinfo::serverinfo::{DynamicInfo, ServerInfo, StaticInfo};
use tidb_domain_serverinfo::serverinfo_syncer::{server_info_key_path, Syncer};
use tidb_etcd_integration::{Call, ClusterV3, Status};
use tidb_pd_client::EtcdClient;

/// An etcd member and a client of it.
struct Etcd {
    client: Arc<EtcdClient>,
    cluster: ClusterV3,
}

impl Etcd {
    fn new() -> Self {
        let cluster = ClusterV3::new();
        Self { client: cluster.client(), cluster }
    }

    fn put(&self, key: &str, value: impl AsRef<[u8]>) {
        self.client.put(key.as_bytes(), value.as_ref()).unwrap();
    }

    /// Whether the member answers reads.
    fn set_readable(&self, readable: bool) {
        self.cluster.intercept(move |call, _| match call {
            Call::Range(_) if !readable => Err(Status::unavailable("server discovery unavailable")),
            _ => Ok(()),
        });
    }
}

fn check_cluster_metadata_discovery_error(table: &str) {
    use crate::{tests_support::row_text, Session};

    let etcd = Etcd::new();
    let mut session = Session::new();
    session.set_server_info_syncer(Arc::new(Syncer::new(
        mock_server_info("local", "192.0.2.10", 4000),
        Some(etcd.client.clone()),
    )));
    etcd.set_readable(false);
    for sql in [
        format!("SELECT * FROM information_schema.{table}"),
        format!("SELECT COUNT(*) FROM information_schema.{table}"),
    ] {
        let error = session
            .run(&sql)
            .expect_err("discovery errors must reach SQL");
        assert!(error.to_string().contains("server discovery unavailable"), "{error}");
    }
    etcd.set_readable(true);
    assert!(row_text(session.run(&format!("SELECT * FROM information_schema.{table}"))).is_empty());
}

#[test]
fn cluster_metadata_cluster_info_propagates_discovery_errors() {
    check_cluster_metadata_discovery_error("cluster_info");
}

#[test]
fn cluster_metadata_servers_info_propagates_discovery_errors() {
    check_cluster_metadata_discovery_error("tidb_servers_info");
}

/// Go `getServerInfo` (`pkg/domain/serverinfo/syncer.go:481`) under the
/// `mockServerInfo` failpoint (`:501-508`).
fn mock_server_info(id: &str, ip: &str, port: usize) -> ServerInfo {
    ServerInfo {
        static_info: StaticInfo {
            id: id.to_owned(),
            ip: ip.to_owned(),
            port,
            status_port: 10080,
            start_timestamp: 1_282_967_700,
            server_id_getter: Some(Arc::new(|| 1)),
            ..StaticInfo::default()
        },
        dynamic_info: DynamicInfo {
            labels: HashMap::from([("foo".to_owned(), "bar".to_owned())]),
        },
    }
}

// Go `TestClosestReplicaReadChecker` and infoschema's component retriever contract.
#[derive(Default)]
struct TopologyDiscovery {
    stores: Mutex<Vec<tidb_domain::cluster_topology::ClusterStore>>,
    error: Mutex<Option<String>>,
}
impl tidb_domain::cluster_topology::ClusterDiscovery for TopologyDiscovery {
    fn pd_servers(
        &self,
        warnings: &mut Vec<String>,
    ) -> Result<Vec<tidb_domain::cluster_topology::ClusterServer>, String> {
        warnings.push("one PD member unavailable".into());
        Ok(vec![component("pd", "192.0.2.2:2379")])
    }
    fn stores(&self) -> Result<Vec<tidb_domain::cluster_topology::ClusterStore>, String> {
        if let Some(error) = self.error.lock().unwrap().clone() {
            return Err(error);
        }
        Ok(self.stores.lock().unwrap().clone())
    }
    fn microservice_servers(
        &self,
        service: &str,
        _: &mut Vec<String>,
    ) -> Result<Vec<tidb_domain::cluster_topology::ClusterServer>, String> {
        Ok(vec![component(service, "192.0.2.3:3379")])
    }
}
fn component(kind: &str, address: &str) -> tidb_domain::cluster_topology::ClusterServer {
    tidb_domain::cluster_topology::ClusterServer {
        server_type: kind.into(),
        address: address.into(),
        status_address: address.into(),
        ..Default::default()
    }
}
fn zone_store(zone: &str) -> tidb_domain::cluster_topology::ClusterStore {
    tidb_domain::cluster_topology::ClusterStore {
        server: component("tikv", "192.0.2.4:20160"),
        labels: vec![("zone".into(), zone.into())],
        removing: false,
    }
}

#[test]
fn cluster_metadata_composes_retrievers_and_retains_warnings_on_failure() {
    use crate::{tests_support::row_text, Session};
    use tidb_domain::cluster_topology::ClusterTopology;
    let etcd = Etcd::new();
    let mut info = mock_server_info("one", "192.0.2.1", 4000);
    info.static_info.server_id_getter = Some(Arc::new(|| 77));
    let syncer = Arc::new(Syncer::new(info.clone(), Some(etcd.client.clone())));
    etcd.put(&server_info_key_path("one"), info.marshal().unwrap());
    etcd.put("/topology/tiproxy/one/info",
        r#"{"ip":"192.0.2.5","port":"6000","status_port":"3080"}"#,
    );
    etcd.put("/topology/ticdc/one",
        r#"{"address":"192.0.2.6:8300"}"#,
    );
    let discovery = Arc::new(TopologyDiscovery::default());
    discovery.stores.lock().unwrap().push(zone_store("z1"));
    let topology = Arc::new(ClusterTopology::new(
        syncer.clone(),
        Some(discovery.clone()),
    ));
    let mut session = Session::new();
    session.set_server_info_syncer(syncer);
    session.set_cluster_topology(topology);
    assert_eq!(
        row_text(session.run("SELECT TYPE FROM information_schema.cluster_info ORDER BY TYPE")),
        [
            ["pd"],
            ["scheduling"],
            ["ticdc"],
            ["tidb"],
            ["tikv"],
            ["tiproxy"],
            ["tso"]
        ]
    );
    assert!(session
        .warnings()
        .iter()
        .any(|warning| warning.message() == "one PD member unavailable"));
    assert_eq!(
        row_text(
            session
                .run("SELECT SERVER_ID FROM information_schema.cluster_info WHERE TYPE = 'tidb'")
        ),
        [["77"]]
    );
    *discovery.error.lock().unwrap() = Some("PD stores unavailable".into());
    assert_eq!(
        session
            .run("SELECT * FROM information_schema.cluster_info")
            .unwrap_err()
            .to_string(),
        "PD stores unavailable"
    );
    assert!(session
        .warnings()
        .iter()
        .any(|warning| warning.message() == "one PD member unavailable"));
    *discovery.error.lock().unwrap() = None;
    etcd.put("/topology/tiproxy/broken/info", "bad json");
    assert!(session
        .run("SELECT * FROM information_schema.cluster_info")
        .is_err());
    etcd.client.delete("/topology/tiproxy/broken/info".as_bytes()).unwrap();
    assert_eq!(
        row_text(session.run("SELECT COUNT(*) FROM information_schema.cluster_info")),
        [["7"]]
    );
}

#[test]
fn closest_adaptive_balances_zones_and_updates_existing_sessions() {
    // Sets `tidb_replica_read` off the leader, which Go's NextGen kernel refuses.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    use tidb_domain::cluster_topology::ClusterTopology;
    use tidb_kv::ReplicaReadType;
    let etcd = Etcd::new();
    for (id, zone) in [
        ("s1", "z1"),
        ("s2", "z2"),
        ("s22", "z2"),
        ("s3", "z3"),
        ("s4", "z4"),
    ] {
        let mut info = mock_server_info(id, "192.0.2.1", 4000);
        info.dynamic_info.labels.insert("zone".into(), zone.into());
        etcd.put(&server_info_key_path(id), info.marshal().unwrap());
    }
    let discovery = Arc::new(TopologyDiscovery::default());
    *discovery.stores.lock().unwrap() = ["z1", "z2", "z3"].into_iter().map(zone_store).collect();
    let mut ignored = zone_store("z4");
    ignored.labels.push(("engine".into(), "tiflash".into()));
    discovery.stores.lock().unwrap().push(ignored);
    let mut ignored = zone_store("z4");
    ignored.removing = true;
    discovery.stores.lock().unwrap().push(ignored);
    for (id, zone, enabled) in [
        ("s1", "z1", true),
        ("s2", "z2", true),
        ("s22", "z2", false),
        ("s3", "z3", true),
        ("s4", "z4", false),
    ] {
        let mut local = mock_server_info(id, "192.0.2.1", 4000);
        local.dynamic_info.labels.insert("zone".into(), zone.into());
        let syncer = Arc::new(Syncer::new(local, Some(etcd.client.clone())));
        let topology = Arc::new(ClusterTopology::new(
            syncer.clone(),
            Some(discovery.clone()),
        ));
        let mut session = crate::Session::new();
        session.set_server_info_syncer(syncer);
        session.set_cluster_topology(topology.clone());
        session
            .run("SET tidb_replica_read='closest-adaptive'")
            .unwrap();
        topology.check_replica_read("CLOSEST-ADAPTIVE").unwrap();
        assert_eq!(topology.adaptive_enabled(), enabled, "{id}");
        assert_eq!(
            session.statement_context(false).replica_read(),
            if enabled {
                ReplicaReadType::ClosestAdaptive
            } else {
                ReplicaReadType::Leader
            }
        );
        // Changing the global mode does not overwrite the retained decision.
        topology.check_replica_read("leader").unwrap();
        assert_eq!(topology.adaptive_enabled(), enabled);
        // Both transport and registry errors preserve the last decision.
        if zone != "z4" {
            *discovery.error.lock().unwrap() = Some("PD failed".into());
            assert!(topology.check_replica_read("closest-adaptive").is_err());
            *discovery.error.lock().unwrap() = None;
            etcd.set_readable(false);
            assert!(topology.check_replica_read("closest-adaptive").is_err());
            etcd.set_readable(true);
            assert_eq!(topology.adaptive_enabled(), enabled);
        }
        session.stmt_hints.has_replica_read_hint = true;
        session.stmt_hints.replica_read = ReplicaReadType::Follower.raw();
        assert_eq!(
            session.effective_replica_read(ReplicaReadType::ClosestAdaptive, true),
            ReplicaReadType::Follower
        );
        assert_eq!(
            session.statement_context(false).replica_read(),
            ReplicaReadType::Follower
        );
    }
    let syncer = Arc::new(Syncer::new(
        mock_server_info("no-zone", "192.0.2.1", 4000),
        None,
    ));
    let topology = ClusterTopology::new(syncer, None);
    topology.check_replica_read("closest-adaptive").unwrap();
    assert!(!topology.adaptive_enabled());
}

/// Go `TestReplicaRead`'s `GetReplicaReadUnadjusted`: the session's
/// `tidb_replica_read` as set, even for a statement replica read cannot
/// serve (which reads the leader otherwise).
#[test]
fn get_replica_read_unadjusted_returns_the_session_value() {
    use tidb_kv::ReplicaReadType;
    let session = crate::Session::new();
    assert_eq!(
        session.effective_replica_read(ReplicaReadType::Follower, false),
        ReplicaReadType::Leader
    );
    let _unadjusted = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/sessionctx/variable/GetReplicaReadUnadjusted",
        "return(true)",
    );
    assert_eq!(
        session.effective_replica_read(ReplicaReadType::Follower, false),
        ReplicaReadType::Follower
    );
    assert_eq!(
        session.effective_replica_read(ReplicaReadType::Leader, false),
        ReplicaReadType::Leader
    );
}

#[test]
fn cluster_metadata_instance_uses_local_status_identity_without_discovery() {
    use crate::Session;
    let etcd = Etcd::new();
    let mut peer = mock_server_info("peer", "192.0.2.90", 4400);
    etcd.put(&server_info_key_path("peer"), peer.marshal().unwrap());
    let mut session = Session::new();
    session.set_server_info_syncer(Arc::new(Syncer::new(
        mock_server_info("local-id", "2001:db8::7", 4000),
        Some(etcd.client.clone()),
    )));
    assert_eq!(session.cluster_instance_address(), "[2001:db8::7]:10080");
    etcd.set_readable(false);
    assert_eq!(session.cluster_instance_address(), "[2001:db8::7]:10080");
}

#[test]
#[ignore = "isolated subprocess helper for process-global SEM"]
fn cluster_metadata_sem_child() {
    use crate::{tests_support::*, *};
    tidb_sem::disable();
    tidb_sem_v2::disable();
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut bootstrap = bootstrap_session(&registry);
    bootstrap.run("CREATE USER 'metadata_reader'@'%'").unwrap();
    bootstrap.run("CREATE ROLE 'metadata_admin'@'%'").unwrap();
    bootstrap
        .run("GRANT 'metadata_admin'@'%' TO 'metadata_reader'@'%'")
        .unwrap();
    bootstrap
        .run("GRANT RESTRICTED_TABLES_ADMIN ON *.* TO 'metadata_admin'@'%'")
        .unwrap();
    let info = mock_server_info("local-ddl-id", "2001:db8::7", 4000);
    let syncer = Arc::new(Syncer::new(info, None));
    let mut reader = authenticated_session(&registry, "metadata_reader", "%");
    reader.set_server_info_syncer(syncer.clone());
    let mut internal = Session::new();
    internal.set_server_info_syncer(syncer);
    let mut failures = Vec::new();
    for version in [1, 2] {
        if version == 1 {
            tidb_sem::enable();
        } else {
            tidb_sem::disable();
            tidb_sem_v2::enable_by(&tidb_sem_v2::Config {
                version: "1.0".into(),
                tidb_version: tidb_sem_v2::tidb_release_version(),
                ..Default::default()
            })
            .unwrap();
        }
        for (label, session) in [
            ("missing checker", &mut internal),
            ("ordinary account", &mut reader),
        ] {
            let cluster = session.cluster_info_table_rows().unwrap();
            if cluster[0][1] != tidb_datatype::Datum::Bytes(b"1".to_vec())
                || [2, 5, 6]
                    .into_iter()
                    .any(|i| cluster[0][i] != tidb_datatype::Datum::Null)
            {
                failures.push(format!("SEM{version} {label}: CLUSTER_INFO not redacted"));
            }
            let servers = session.tidb_servers_info_table_rows().unwrap();
            if servers[0][1] != tidb_datatype::Datum::Null {
                failures.push(format!(
                    "SEM{version} {label}: TIDB_SERVERS_INFO IP not redacted"
                ));
            }
            if session.cluster_instance_address() != "local-ddl-id" {
                failures.push(format!("SEM{version} {label}: cluster instance not DDL ID"));
            }
            assert_eq!(cluster[0][7], tidb_datatype::Datum::UInt(1));
            assert_eq!(servers[0][2], tidb_datatype::Datum::Int(4000));
        }
        reader.run("SET ROLE ALL").unwrap();
        assert_eq!(
            reader.cluster_info_table_rows().unwrap()[0][1],
            tidb_datatype::Datum::Bytes(b"[2001:db8::7]:4000".to_vec())
        );
        assert_eq!(
            reader.tidb_servers_info_table_rows().unwrap()[0][1],
            tidb_datatype::Datum::Bytes(b"2001:db8::7".to_vec())
        );
        if reader.cluster_instance_address() != "[2001:db8::7]:10080" {
            failures.push(format!("SEM{version} active role: wrong instance"));
        }
        reader.run("SET ROLE NONE").unwrap();
        // A present Go checker with no identity, or SkipWithGrant, permits
        // the dynamic verification. Only an absent checker hides by default.
        let mut anonymous = bootstrap_session(&registry);
        anonymous.set_server_info_syncer(internal.server_info_syncer.as_ref().unwrap().clone());
        let mut bypassed = authenticated_session(&registry, "metadata_reader", "%");
        bypassed.set_server_info_syncer(internal.server_info_syncer.as_ref().unwrap().clone());
        bypassed.enable_privilege_bypass();
        for session in [&mut anonymous, &mut bypassed] {
            assert_eq!(session.cluster_instance_address(), "[2001:db8::7]:10080");
            assert_ne!(
                session.tidb_servers_info_table_rows().unwrap()[0][1],
                tidb_datatype::Datum::Null
            );
        }
    }
    tidb_sem_v2::disable();
    tidb_sem::disable();
    assert_eq!(
        internal.cluster_info_table_rows().unwrap()[0][1],
        tidb_datatype::Datum::Bytes(b"[2001:db8::7]:4000".to_vec())
    );
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn cluster_config_checks_config_privilege_before_discovery() {
    use crate::tests_support::*;
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut bootstrap = bootstrap_session(&registry);
    bootstrap.run("CREATE USER 'config_reader'@'%'").unwrap();
    let mut reader = authenticated_session(&registry, "config_reader", "%");
    let error = reader
        .run("SELECT * FROM information_schema.cluster_config")
        .unwrap_err();
    let error = error.to_mysql_error();
    assert_eq!(error.code, 1227);
    assert!(error.message.contains("CONFIG"), "{}", error.message);
}

/// Go `mockStoreServerInfo` (TestTiFlashSystemTableWithTiFlashV620's
/// instances): `GetStoreServerInfo` answers the failpoint's
/// `type,address,statusAddr,version,gitHash` stores, so CLUSTER_INFO lists
/// them after this node even with no PD to ask.
#[test]
fn cluster_info_lists_mock_store_server_info() {
    use crate::tests_support::*;
    let syncer = Arc::new(Syncer::new(mock_server_info("stores", "127.0.0.1", 4000), None));
    let mut session = crate::Session::new();
    session.set_server_info_syncer(syncer);
    let sql = "SELECT TYPE, INSTANCE, STATUS_ADDRESS, VERSION, GIT_HASH FROM information_schema.cluster_info WHERE TYPE <> 'tidb'";
    assert!(row_text(session.run(sql)).is_empty());
    let _fp = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/infoschema/mockStoreServerInfo",
        r#"return("tiflash,127.0.0.1:3933,127.0.0.1:7777,,;tikv,127.0.0.1:11080,127.0.0.1:10080,v8.5.0,abc")"#,
    );
    assert_eq!(
        row_text(session.run(sql)),
        [
            ["tiflash", "127.0.0.1:3933", "127.0.0.1:7777", "", ""],
            ["tikv", "127.0.0.1:11080", "127.0.0.1:10080", "v8.5.0", "abc"]
        ]
    );
}

/// Go TestTiDBClusterConfig's `mockClusterConfigServerInfo`: the failpoint's
/// `type,address,statusAddr` servers stand in for discovery and erase its
/// error, then filter and fetch like discovered ones.
#[test]
fn cluster_config_mock_server_info_replaces_discovery() {
    use crate::tests_support::*;
    use std::io::{Read, Write};
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::time::Duration;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let stop = Arc::new(AtomicBool::new(false));
    let requests = Arc::new(AtomicUsize::new(0));
    struct ServerGuard(Arc<AtomicBool>, Option<std::thread::JoinHandle<()>>);
    impl Drop for ServerGuard {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
            self.1.take().unwrap().join().unwrap();
        }
    }
    let stopping = stop.clone();
    let calls = requests.clone();
    let server = std::thread::spawn(move || {
        while !stopping.load(Ordering::Acquire) {
            let (mut stream, _) = match listener.accept() {
                Ok(pair) => pair,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    tidb_goruntime::proc::sleep(Duration::from_millis(2));
                    continue;
                }
                Err(error) => panic!("{error}"),
            };
            stream.set_nonblocking(false).unwrap();
            stream.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                let mut byte = [0];
                stream.read_exact(&mut byte).unwrap();
                request.push(byte[0]);
            }
            calls.fetch_add(1, Ordering::SeqCst);
            let body = r#"{"key1":"value1","key2":{"nest1":"n-value1"}}"#;
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });
    let _server = ServerGuard(stop, Some(server));
    let client =
        Arc::new(tidb_executor::cluster_config::ClusterConfigClient::new(&Default::default()).unwrap());
    // Discovery lists only this node, whose status port nothing serves.
    let syncer = Arc::new(Syncer::new(mock_server_info("mocked-config", "127.0.0.1", 4000), None));
    let mut session = crate::Session::new();
    session.set_server_info_syncer(syncer);
    session.set_cluster_config_client(client);
    let _fp = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/mockClusterConfigServerInfo",
        &format!(r#"return("tidb,{address},{address};tikv,{address},{address};pd,nostatus:2379,")"#),
    );
    assert_eq!(
        row_text(session.run("SELECT type, `key`, value FROM information_schema.cluster_config WHERE type IN ('tidb','tikv')")),
        [
            ["tidb", "key1", "value1"],
            ["tidb", "key2.nest1", "n-value1"],
            ["tikv", "key1", "value1"],
            ["tikv", "key2.nest1", "n-value1"]
        ]
    );
    assert_eq!(requests.load(Ordering::SeqCst), 2);
    assert_eq!(
        row_text(session.run("SELECT count(*) FROM information_schema.cluster_config WHERE type='pd'")),
        [["0"]]
    );
    assert_eq!(
        session.warnings().iter().map(|warning| warning.message()).collect::<Vec<_>>(),
        ["pd node nostatus:2379 does not contain status address"]
    );
    assert_eq!(requests.load(Ordering::SeqCst), 2);
}

#[test]
fn cluster_config_contradictory_types_skip_retrieval() {
    use crate::{tests_support::row_text, Session};
    let mut session = Session::new();
    assert_eq!(row_text(session.run(
        "SELECT count(*) FROM information_schema.cluster_config WHERE type='tidb' AND type='tikv'"
    )), [["0"]]);
}

#[test]
fn cluster_config_live_http_filters_roles_warnings_and_prepared_reads() {
    use crate::{tests_support::*, *};
    use std::io::{Read, Write};
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::time::Duration;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let requests = Arc::new(AtomicUsize::new(0));
    struct ServerGuard(Arc<AtomicBool>, Option<std::thread::JoinHandle<()>>);
    impl Drop for ServerGuard {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
            self.1.take().unwrap().join().unwrap();
        }
    }
    let stopping = stop.clone();
    let calls = requests.clone();
    let server = std::thread::spawn(move || {
        while !stopping.load(Ordering::Acquire) {
            let (mut stream, _) = match listener.accept() {
                Ok(pair) => pair,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    tidb_goruntime::proc::sleep(Duration::from_millis(2));
                    continue;
                }
                Err(error) => panic!("{error}"),
            };
            // An accepted socket inherits the listener's non-blocking mode on
            // BSD/macOS; the request read below must block.
            stream.set_nonblocking(false).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let mut request = Vec::new();
            loop {
                let mut byte = [0];
                stream.read_exact(&mut byte).unwrap();
                request.push(byte[0]);
                if request.ends_with(b"\r\n\r\n") {
                    break;
                }
            }
            let request = String::from_utf8(request).unwrap();
            assert!(request.starts_with("GET /config HTTP/1.1\r\n"));
            assert!(request
                .to_ascii_lowercase()
                .contains("pd-allow-follower-handle: true"));
            let call = calls.fetch_add(1, Ordering::SeqCst) + 1;
            let body = format!(
                r#"{{"key":"live-{call}","nested":{{"enabled":true}},"performance":{{"INDEX-USAGE-SYNC-LEASE":"hidden"}},"enable-batch-dml":true}}"#
            );
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });
    let _server = ServerGuard(stop, Some(server));
    let mut info = mock_server_info("live-config", "127.0.0.1", 4000);
    info.static_info.status_port = usize::from(address.port());
    let syncer = Arc::new(Syncer::new(info, None));
    let client =
        Arc::new(tidb_executor::cluster_config::ClusterConfigClient::new(&Default::default()).unwrap());
    let mut session = Session::new();
    session.set_server_info_syncer(syncer.clone());
    session.set_cluster_config_client(client.clone());
    assert_eq!(row_text(session.run("SELECT type, `key`, value FROM information_schema.cluster_config WHERE type='tidb' ORDER BY `key`")),
        [["tidb", "key", "live-1"], ["tidb", "nested.enabled", "true"]]);
    for predicate in [
        "type='tikv'",
        "type IN ('pd','tso')",
        "instance='unselected:4000'",
        "type='tidb' AND type='tikv'",
    ] {
        assert_eq!(
            row_text(session.run(&format!(
                "SELECT count(*) FROM information_schema.cluster_config WHERE {predicate}"
            ))),
            [["0"]]
        );
    }
    assert_eq!(
        requests.load(Ordering::SeqCst),
        1,
        "excluded nodes receive no HTTP request"
    );
    session.run("PREPARE cfg FROM 'SELECT value FROM information_schema.cluster_config WHERE type=\"tidb\" AND `key`=\"key\"'").unwrap();
    assert_eq!(row_text(session.run("EXECUTE cfg")), [["live-2"]]);
    assert_eq!(row_text(session.run("EXECUTE cfg")), [["live-3"]]);
    session.run("DEALLOCATE PREPARE cfg").unwrap();
    assert_eq!(row_text(session.run("SELECT c.value FROM information_schema.cluster_config c JOIN information_schema.cluster_info i ON c.instance=i.instance WHERE c.`key`='key'")), [["live-4"]]);

    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut bootstrap = bootstrap_session(&registry);
    bootstrap.run("CREATE USER 'http_reader'@'%'").unwrap();
    bootstrap.run("CREATE ROLE 'config_role'@'%'").unwrap();
    bootstrap
        .run("GRANT CONFIG ON *.* TO 'config_role'@'%'")
        .unwrap();
    bootstrap
        .run("GRANT 'config_role'@'%' TO 'http_reader'@'%'")
        .unwrap();
    let mut reader = authenticated_session(&registry, "http_reader", "%");
    reader.set_server_info_syncer(syncer);
    reader.set_cluster_config_client(client);
    assert_eq!(
        crate::tests_support::err_code(
            reader.run("SELECT * FROM information_schema.cluster_config")
        ),
        1227
    );
    assert_eq!(
        requests.load(Ordering::SeqCst),
        4,
        "privilege failure precedes HTTP"
    );
    reader.run("SET ROLE ALL").unwrap();
    assert_eq!(
        row_text(
            reader.run("SELECT value FROM information_schema.cluster_config WHERE `key`='key'")
        ),
        [["live-5"]]
    );
    assert_eq!(
        row_text(reader.run("SHOW CONFIG WHERE Name='key'")),
        [["tidb", "127.0.0.1:4000", "key", "live-6"]]
    );
    assert!(row_text(reader.run("SHOW CONFIG LIKE 'pd'")).is_empty());
    assert_eq!(
        requests.load(Ordering::SeqCst),
        7,
        "SHOW filters run after shared live retrieval, as Go does"
    );
    reader.run("SET ROLE NONE").unwrap();
    crate::tests_support::assert_err(
        reader.run("SHOW CONFIG"),
        1227,
        "Access denied; you need (at least one of) the CONFIG privilege(s) for this operation",
    );
}

#[test]
fn cluster_peer_batch_processlist_discovery_errors_are_not_hidden() {
    let etcd = Etcd::new();
    etcd.set_readable(false);
    let mut session = crate::Session::new();
    session.set_server_info_syncer(Arc::new(Syncer::new(
        mock_server_info("local", "192.0.2.10", 4000),
        Some(etcd.client.clone()),
    )));
    let error = session
        .run("SELECT * FROM information_schema.CLUSTER_PROCESSLIST")
        .unwrap_err();
    assert!(
        error.to_string().contains("server discovery unavailable"),
        "{error}"
    );
}
