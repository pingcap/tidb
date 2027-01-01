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

use std::sync::Arc;
use std::time::Duration;

use tidb_ast::BrieKind;
use tidb_datatype::Datum;
use tidb_gocontext::Context;
use tidb_vardef::{snapshot, VardefSnapshot};

use super::super::tests::{parse_brie, tikv_store};
use super::super::{brie_next, build_brie};
use super::*;
use crate::multi_keyspace::SharedNode;

/// A node whose store fails with its name, once `open` lets it.
struct NamedNode {
    name: &'static str,
    open: tidb_goruntime::chan::Receiver<()>,
}

impl NamedNode {
    fn fail<T>(&self) -> Result<T, String> {
        let _ = self.open.recv();
        Err(format!("the store of {}", self.name))
    }
}

impl BrieNode for NamedNode {
    fn storage(&self) -> Result<Arc<dyn tidb_kv::kv_storage::Storage>, String> {
        self.fail()
    }

    fn domain(&self) -> Result<Arc<dyn tidb_br::glue::Domain>, String> {
        self.fail()
    }

    fn create_session(&self) -> Result<Box<dyn tidb_br::glue::Session>, String> {
        self.fail()
    }
}

fn run(sql: &str) -> String {
    let exec = build_brie(&parse_brie(sql), &tidb_datatype::SessionTimeZone::default()).unwrap();
    let killer = Arc::new(tidb_sqlkiller::SqlKiller::default());
    brie_next(&Context::background(), exec, 1, killer).unwrap_err().to_mysql_error().message
}

/// (job ID, storage, whether it finished) of every backup job this scope
/// lists.
fn jobs() -> Vec<(u64, String, bool)> {
    let text = |datum: &Datum| String::from_utf8_lossy(&datum.to_bytes().unwrap()).into_owned();
    let rows = StatementBrie::current().unwrap().queue.fetch_show_brie(BrieKind::Backup);
    rows.iter()
        .map(|row| {
            let Datum::UInt(id) = row[0] else { panic!("job ID {:?}", row[0]) };
            (id, text(&row[1]), !row[8].is_null())
        })
        .collect()
}

/// Two keyspaces back up at once: B's job runs while A's holds A's one
/// worker, each reads its own store, each lists and cancels only its own
/// job, though both have the ID 1. After A retires, B still has its own, and
/// A's statements have none, not B's or the process's.
#[test]
fn two_keyspaces_run_their_own_backup_jobs() {
    let _store = tikv_store();
    let _mode = SharedNode::enter();
    let open = |name: &'static str| {
        let scope = Arc::new(VardefSnapshot::per_keyspace());
        let (hold, open) = tidb_goruntime::chan::bounded::<()>(1);
        let bound = bind_keyspace_brie(scope.clone(), name, Arc::new(NamedNode { name, open })).unwrap();
        (scope, hold, bound)
    };
    let (a, hold_a, bound_a) = open("ks_a");
    let (b, hold_b, _bound_b) = open("ks_b");
    drop(hold_b);

    let in_a = |work: &dyn Fn()| {
        let _scope = snapshot::enter(a.clone());
        work();
    };
    let in_b = |work: &dyn Fn()| {
        let _scope = snapshot::enter(b.clone());
        work();
    };
    std::thread::scope(|threads| {
        let scope = a.clone();
        let running = threads.spawn(move || {
            let _scope = snapshot::enter(scope);
            run("BACKUP DATABASE d TO 'noop://of_a'")
        });
        in_a(&|| {
            let listed = (0..500).any(|_| {
                std::thread::sleep(Duration::from_millis(10));
                !jobs().is_empty()
            });
            assert!(listed, "A's job never started");
        });
        in_b(&|| {
            assert_eq!(jobs(), []);
            assert_eq!(run("BACKUP DATABASE d TO 'noop://of_b'"), "Backup failed: the store of ks_b");
            assert_eq!(jobs(), [(1, "noop://of_b".to_owned(), true)]);
            // B cancels its own finished job, not A's running one.
            assert!(StatementBrie::current().unwrap().queue.cancel_task(1));
        });
        in_a(&|| assert_eq!(jobs(), [(1, "noop://of_a".to_owned(), false)]));
        assert!(!running.is_finished());
        drop(hold_a);
        assert_eq!(running.join().unwrap(), "Backup failed: the store of ks_a");
    });
    in_a(&|| assert_eq!(jobs(), [(1, "noop://of_a".to_owned(), true)]));

    drop(bound_a);
    in_a(&|| assert!(StatementBrie::current().is_err()));
    in_b(&|| assert_eq!(jobs().len(), 1));
    assert!(StatementBrie::current().is_err(), "a thread of no keyspace reached a queue");
}

/// A tenant's job names its keyspace and shares the cluster; on a
/// single-keyspace node the configuration stays Go's.
#[test]
fn a_tenant_job_is_configured_for_its_keyspace() {
    let _store = tikv_store();
    let configured = || {
        let zone = tidb_datatype::SessionTimeZone::default();
        let mut restore = build_brie(&parse_brie("RESTORE DATABASE d FROM 'noop://x'"), &zone).unwrap();
        let mut backup = build_brie(&parse_brie("BACKUP DATABASE d TO 'noop://x'"), &zone).unwrap();
        let services = StatementBrie::current().unwrap();
        services.configure(&mut restore);
        services.configure(&mut backup);
        let restore = restore.restore_cfg.unwrap();
        (restore.config.keyspace_name, restore.shares_cluster, backup.backup_cfg.unwrap().config.keyspace_name)
    };
    assert_eq!(configured(), (String::new(), false, String::new()));

    let _mode = SharedNode::enter();
    let scope = Arc::new(VardefSnapshot::per_keyspace());
    let (_hold, open) = tidb_goruntime::chan::bounded::<()>(1);
    let node = Arc::new(NamedNode { name: "ks_a", open });
    let _bound = bind_keyspace_brie(scope.clone(), "ks_a", node).unwrap();
    let _scope = snapshot::enter(scope);
    assert_eq!(configured(), ("ks_a".to_owned(), true, "ks_a".to_owned()));
}

/// A tenant's statement reaches neither the server's disk nor its files.
#[test]
fn a_tenant_statement_uses_no_file_of_the_server() {
    let _store = tikv_store();
    let code = |sql: &str| {
        tenant_statement(&parse_brie(sql), "ks_a").map(|_| ()).map_err(|error| error.to_mysql_error().code)
    };
    let refused = [
        "BACKUP DATABASE d TO 'local:///tmp/x'",
        "RESTORE DATABASE d FROM 's3://bucket/x'",
        "SHOW BACKUP METADATA FROM 'local:///tmp/x'",
        "BACKUP DATABASE d TO 'noop://x' ENCRYPTION_METHOD = 'aes128-ctr' ENCRYPTION_KEYFILE = '/etc/key'",
    ];
    for sql in refused {
        assert_eq!(code(sql), Ok(()), "{sql}");
    }
    let _mode = SharedNode::enter();
    for sql in refused {
        assert_eq!(code(sql), Err(1235), "{sql}");
    }
    assert_eq!(code("SHOW BR JOB QUERY 1"), Ok(()));
    assert_eq!(code("BACKUP DATABASE d TO 's3://bucket/x?access-key=ak&secret-access-key=sk'"), Ok(()));
}
