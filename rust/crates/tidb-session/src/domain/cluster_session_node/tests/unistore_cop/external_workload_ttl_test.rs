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

//! Go `pkg/ddl/external_workload_ttl_test.go` and the external workload tests
//! of `pkg/executor/set_test.go`: what the node tells its external workload
//! controller. Go's tests bind a manager per store; here one process-wide
//! manager is replaced per case, in one test of its own process.

use super::sql_kit::{exec_to_err, session, Logged};
use super::*;
use std::time::Duration;
use tidb_goruntime::sync::Mutex;
use tidb_config::external_workload::{
    ExternalWorkloadRole, ROLE_AUTO_ANALYZE_WORKER, ROLE_GCV2_WORKER, ROLE_MASTER, ROLE_TTL_TASK_WORKER,
};
use tidb_extworkload::client::ClientError;
use tikv_client::proto::keyspacepb::KeyspaceMeta;

type Fail = Box<dyn Fn(i64) -> bool + Send + Sync>;

/// Go `recordingExternalWorkloadManager` and `setGCLifeTimeManager`.
#[derive(Default)]
struct RecordingManager {
    role: String,
    meta: KeyspaceMeta,
    registered: Mutex<Vec<i64>>,
    deleted: Mutex<Vec<i64>>,
    active: Mutex<std::collections::BTreeSet<i64>>,
    register_fails: Mutex<Option<Fail>>,
    delete_fails: Mutex<Option<Fail>>,
    gc_life_times: Mutex<Vec<Duration>>,
    ttl_job_enable: Mutex<Vec<bool>>,
}

impl RecordingManager {
    /// Binds a new manager of `role` to the store.
    fn bind(role: &str, meta: KeyspaceMeta) -> Arc<Self> {
        let manager = Arc::new(Self { role: role.to_owned(), meta, ..Self::default() });
        tidb_extworkload::set_manager_for_store(Some(Arc::clone(&manager) as _));
        manager
    }
    fn registered(&self) -> Vec<i64> {
        self.registered.lock().unwrap().clone()
    }
    fn deleted(&self) -> Vec<i64> {
        self.deleted.lock().unwrap().clone()
    }
    fn active(&self) -> Vec<i64> {
        self.active.lock().unwrap().iter().copied().collect()
    }
}

fn fails(fail: &Mutex<Option<Fail>>, table_id: i64) -> Result<(), ClientError> {
    match &*fail.lock().unwrap() {
        Some(fail) if fail(table_id) => Err(ClientError::Other("context deadline exceeded".to_owned())),
        _ => Ok(()),
    }
}

impl tidb_extworkload::Manager for RecordingManager {
    fn close(&self) -> Result<(), ClientError> {
        Ok(())
    }
    fn role(&self) -> ExternalWorkloadRole {
        ExternalWorkloadRole(self.role.clone())
    }
    fn meta(&self) -> &KeyspaceMeta {
        &self.meta
    }
    fn initialize_gcv2(&self, _: Duration) -> Result<(), ClientError> {
        Ok(())
    }
    fn abort_gcv2(&self) -> Result<(), ClientError> {
        Ok(())
    }
    fn register_gcv2(&self, _: u64, _: Duration) -> Result<(), ClientError> {
        Ok(())
    }
    fn recycle_gcv2(&self, _: u64) -> Result<(), ClientError> {
        Ok(())
    }
    fn update_gc_life_time(&self, gc_life_time: Duration) -> Result<(), ClientError> {
        self.gc_life_times.lock().unwrap().push(gc_life_time);
        Ok(())
    }
    fn register_ttl_table_info(&self, table_id: i64, _: bool) -> Result<(), ClientError> {
        fails(&self.register_fails, table_id)?;
        self.registered.lock().unwrap().push(table_id);
        self.active.lock().unwrap().insert(table_id);
        Ok(())
    }
    fn delete_ttl_table_info(&self, table_id: i64) -> Result<(), ClientError> {
        fails(&self.delete_fails, table_id)?;
        self.deleted.lock().unwrap().push(table_id);
        self.active.lock().unwrap().remove(&table_id);
        Ok(())
    }
    fn recycle_ttl_task(&self, _: u64) -> Result<(), ClientError> {
        Ok(())
    }
    fn update_ttl_job_enable(&self, enable: bool) -> Result<(), ClientError> {
        fails(&self.register_fails, 0)?;
        self.ttl_job_enable.lock().unwrap().push(enable);
        Ok(())
    }
    fn register_auto_analyze(&self, _: u64) -> Result<(), ClientError> {
        Ok(())
    }
    fn recycle_auto_analyze(&self, _: u64) -> Result<(), ClientError> {
        Ok(())
    }
}

fn table_id(tk: &mut Session, database: &str, table: &str) -> i64 {
    displayed(rows(
        tk,
        &format!("select tidb_table_id from information_schema.tables where table_schema='{database}' and table_name='{table}'"),
    ))[0][0]
        .parse()
        .unwrap()
}

/// Creates a table with a TTL, which `options` may turn off, and answers its ID.
fn create_ttl_table(tk: &mut Session, database: &str, table: &str, options: &str) -> i64 {
    rows(
        tk,
        &format!("create table {database}.{table}(id int primary key, created_at datetime) TTL = created_at + interval 1 day {options}"),
    );
    table_id(tk, database, table)
}

fn deadline(tk: &mut Session, sql: &str) {
    let error = exec_to_err(tk, sql).unwrap_or_else(|| panic!("{sql}: expected an error"));
    assert!(error.message.contains("context deadline exceeded"), "{sql}: {}", error.message);
}

/// Go `TestExternalWorkloadTTLDDLIntegration`.
#[test]
fn test_external_workload_ttl_ddl_integration() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2311);
    let tk = &mut tk;
    let master = || RecordingManager::bind(ROLE_MASTER, KeyspaceMeta::default());
    let never: fn() -> Option<Fail> = || None;

    // create table registration failure aborts ddl
    let mgr = master();
    *mgr.register_fails.lock().unwrap() = Some(Box::new(|_| true));
    deadline(tk, "create table t(id int primary key, created_at datetime) TTL = created_at + interval 1 day");
    assert!(rows(tk, "show tables like 't'").is_empty());
    assert!(mgr.registered().is_empty());

    // create table with foreign key registers ttl
    let mgr = master();
    rows(tk, "create table parent(id int primary key)");
    rows(
        tk,
        "create table child(id int primary key, parent_id int, created_at datetime, index idx_parent(parent_id), \
         foreign key (parent_id) references parent(id)) TTL = created_at + interval 1 day",
    );
    assert_eq!(mgr.registered(), [table_id(tk, "test", "child")]);
    assert!(mgr.deleted().is_empty());

    // drop table deletes ttl metadata, and a failure to delete aborts it
    let mgr = master();
    let id = create_ttl_table(tk, "test", "t", "");
    *mgr.delete_fails.lock().unwrap() = Some(Box::new(move |table| table == id));
    deadline(tk, "drop table t");
    assert_eq!(table_id(tk, "test", "t"), id);
    assert!(mgr.deleted().is_empty());
    *mgr.delete_fails.lock().unwrap() = never();
    rows(tk, "drop table t");
    assert_eq!(mgr.deleted(), [id]);

    // alter table syncs ttl metadata (`onTTLInfoChange`, `onTTLInfoRemove`)
    let mgr = master();
    let id = create_ttl_table(tk, "test", "t", "");
    rows(tk, "alter table t TTL_ENABLE='OFF'");
    assert_eq!((mgr.registered(), mgr.deleted()), (vec![id], vec![id]));
    rows(tk, "alter table t TTL_ENABLE='ON'");
    assert_eq!(mgr.registered(), [id, id]);
    rows(tk, "alter table t remove ttl");
    assert_eq!(mgr.deleted(), [id, id]);
    rows(tk, "drop table t");
    assert_eq!(mgr.deleted(), [id, id], "a table without a TTL is not deleted");

    // drop and flashback database sync ttl metadata
    let mgr = master();
    rows(tk, "create database test_drop_schema_ttl");
    let enabled1 = create_ttl_table(tk, "test_drop_schema_ttl", "t_enabled_1", "");
    let enabled2 = create_ttl_table(tk, "test_drop_schema_ttl", "t_enabled_2", "");
    let disabled = create_ttl_table(tk, "test_drop_schema_ttl", "t_disabled", "TTL_ENABLE='OFF'");
    assert_eq!(mgr.registered(), [enabled1, enabled2]);
    rows(tk, "drop database test_drop_schema_ttl");
    let mut deleted = mgr.deleted();
    deleted.sort_unstable();
    assert_eq!(deleted, [enabled1, enabled2, disabled]);
    assert!(mgr.active().is_empty());
    rows(tk, "replace into mysql.tidb values ('tikv_gc_safe_point', '20060102-15:04:05 -0700', ''), ('tikv_gc_enable', 'true', '')");
    rows(tk, "flashback database test_drop_schema_ttl");
    assert_eq!(mgr.registered(), [enabled1, enabled2]);
    assert!(mgr.active().is_empty());
    for table in ["t_enabled_1", "t_enabled_2", "t_disabled"] {
        let shown = displayed(rows(tk, &format!("show create table test_drop_schema_ttl.{table}")));
        assert!(shown[0][1].contains("TTL_ENABLE='OFF'"), "{}", shown[0][1]);
    }

    // drop database delete failure restores ttl registrations
    let mgr = master();
    rows(tk, "create database test_drop_schema_ttl_fail");
    let enabled1 = create_ttl_table(tk, "test_drop_schema_ttl_fail", "t_enabled_1", "");
    let disabled = create_ttl_table(tk, "test_drop_schema_ttl_fail", "t_disabled", "TTL_ENABLE='OFF'");
    let enabled2 = create_ttl_table(tk, "test_drop_schema_ttl_fail", "t_enabled_2", "");
    // DROP DATABASE visits tables in the byte order of their meta keys, so
    // fail the enabled table that comes second in that order.
    let (first, second) =
        if enabled2.to_string() < enabled1.to_string() { (enabled2, enabled1) } else { (enabled1, enabled2) };
    *mgr.delete_fails.lock().unwrap() = Some(Box::new(move |table| table == second));
    deadline(tk, "drop database test_drop_schema_ttl_fail");
    assert_eq!(mgr.registered(), [enabled1, enabled2, first]);
    assert_eq!(mgr.active(), [enabled1, enabled2]);
    for (table, id) in [("t_enabled_1", enabled1), ("t_disabled", disabled), ("t_enabled_2", enabled2)] {
        assert_eq!(table_id(tk, "test_drop_schema_ttl_fail", table), id);
    }

    // truncate table refreshes ttl metadata
    let mgr = master();
    let old = create_ttl_table(tk, "test", "t", "");
    rows(tk, "truncate table t");
    let new = table_id(tk, "test", "t");
    assert_ne!(old, new);
    assert_eq!((mgr.deleted(), mgr.registered()), (vec![old], vec![old, new]));

    // truncate table register failure restores old ttl registration
    *mgr.register_fails.lock().unwrap() = Some(Box::new(move |table| table != new));
    deadline(tk, "truncate table t");
    assert_eq!(table_id(tk, "test", "t"), new);
    assert_eq!((mgr.deleted(), mgr.registered()), (vec![old, new], vec![old, new, new]));

    // truncate table compensation failure logs keyword
    *mgr.register_fails.lock().unwrap() = Some(Box::new(|_| true));
    let logged = Logged::new();
    deadline(tk, "truncate table t");
    let log = logged.0.string();
    drop(logged);
    let line = log
        .lines()
        .find(|line| line.contains("truncate TTL external workload compensation failed"))
        .unwrap_or_else(|| panic!("{log}"));
    assert!(line.contains("[keyword=truncate_ttl_restore_old_registration_failed]"), "{line}");
    assert!(line.contains(&format!("[oldTableID={new}]")), "{line}");

    // ddl syncs ttl metadata from ttl worker role
    let mgr = RecordingManager::bind(ROLE_TTL_TASK_WORKER, KeyspaceMeta::default());
    let id = create_ttl_table(tk, "test", "t2", "");
    assert_eq!(mgr.registered(), [id]);
    rows(tk, "drop table t2");
    assert_eq!(mgr.deleted(), [id]);
    tidb_extworkload::set_manager_for_store(None);
}

/// Go `TestSetGCLifeTimeNotifiesExternalWorkloadWithEffectiveValue`, and the
/// switch of the TTL jobs (`updateExternalWorkloadTTLJobEnable`).
#[test]
fn test_set_global_notifies_external_workload() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2312);
    let tk = &mut tk;
    let keyspace_level = || KeyspaceMeta {
        config: [("gc_management_type".to_owned(), "keyspace_level".to_owned())].into(),
        ..KeyspaceMeta::default()
    };
    let hours = |hours: u64| Duration::from_secs(hours * 3600);
    for (role, meta, set_value, shown, notified) in [
        (ROLE_MASTER, keyspace_level(), "24h", "24h0m0s", Some(hours(24))),
        (ROLE_GCV2_WORKER, keyspace_level(), "24h", "24h0m0s", Some(hours(24))),
        (ROLE_TTL_TASK_WORKER, keyspace_level(), "24h", "24h0m0s", Some(hours(24))),
        (ROLE_AUTO_ANALYZE_WORKER, keyspace_level(), "24h", "24h0m0s", Some(hours(24))),
        (ROLE_MASTER, keyspace_level(), "1m", "10m0s", Some(Duration::from_secs(600))),
        (ROLE_MASTER, KeyspaceMeta::default(), "24h", "24h0m0s", None),
    ] {
        let mgr = RecordingManager::bind(role, meta);
        rows(tk, &format!("set global tidb_gc_life_time = '{set_value}'"));
        assert_eq!(displayed(rows(tk, "select @@global.tidb_gc_life_time")), [[shown]]);
        assert_eq!(*mgr.gc_life_times.lock().unwrap(), Vec::from_iter(notified), "{role} {set_value}");
    }

    let mgr = RecordingManager::bind(ROLE_MASTER, KeyspaceMeta::default());
    rows(tk, "set global tidb_ttl_job_enable = 0");
    rows(tk, "set global tidb_ttl_job_enable = 'on'");
    assert_eq!(*mgr.ttl_job_enable.lock().unwrap(), [false, true]);
    // A refused value tells the controller nothing, and a refusing controller
    // leaves the variable as it was.
    assert!(exec_to_err(tk, "set global tidb_ttl_job_enable = 'x'").is_some());
    assert_eq!(*mgr.ttl_job_enable.lock().unwrap(), [false, true]);
    *mgr.register_fails.lock().unwrap() = Some(Box::new(|_| true));
    deadline(tk, "set global tidb_ttl_job_enable = 0");
    assert_eq!(displayed(rows(tk, "select @@global.tidb_ttl_job_enable")), [["1"]]);
    // Only the regular TiDB tells it.
    let mgr = RecordingManager::bind(ROLE_TTL_TASK_WORKER, KeyspaceMeta::default());
    rows(tk, "set global tidb_ttl_job_enable = 0");
    assert!(mgr.ttl_job_enable.lock().unwrap().is_empty());
    tidb_extworkload::set_manager_for_store(None);
}

/// Go `Domain.shouldStartTTLJobManager`: with an external workload, only the
/// TTL task worker runs TTL jobs.
#[test]
fn only_the_ttl_task_worker_runs_ttl_jobs_of_an_external_workload() {
    let (stack, _users) =
        cop_backed_stack_with_stats_lease(Some(tidb_domain_core::node_config::StatsLease::Zero));
    let _mgr = RecordingManager::bind(ROLE_MASTER, KeyspaceMeta::default());
    assert!(stack.factory.start_ttl_job_manager().is_none());
    tidb_extworkload::set_manager_for_store(None);
    // Configured, but the controller cannot be reached.
    tidb_config::config_tree::config::update_global(|config| config.external_workload.enable = true);
    assert!(stack.factory.start_ttl_job_manager().is_none());
    let _mgr = RecordingManager::bind(ROLE_TTL_TASK_WORKER, KeyspaceMeta::default());
    assert!(stack.factory.start_ttl_job_manager().is_some());
    tidb_extworkload::set_manager_for_store(None);
    tidb_config::config_tree::config::update_global(|config| config.external_workload.enable = false);
}

/// Go `TestWaitSystemBootVersion`, whose clock the sleeps of this one stand
/// in for.
#[test]
fn test_wait_system_boot_version() {
    use crate::upgrade_def::CURRENT_BOOTSTRAP_VERSION;
    use crate::upgrade_run::{finish_bootstrap, wait_system_boot_version, NOT_BOOTSTRAPPED};
    let (stack, _users) = cop_backed_stack();
    let reset = || {
        crate::bootstrap::mutate_meta_in_new_txn(&stack.opener, tidb_kv::INTERNAL_TXN_BOOTSTRAP, true, |t| {
            t.finish_bootstrap(NOT_BOOTSTRAPPED)
        })
        .unwrap();
    };

    // get the version after retry
    reset();
    let logged = Logged::new();
    let sleeps = Mutex::new(Vec::new());
    let version = wait_system_boot_version(&stack.opener, |wait| {
        sleeps.lock().unwrap().push(wait.as_secs());
        if sleeps.lock().unwrap().len() == 6 {
            finish_bootstrap(&stack.opener).unwrap();
        }
    });
    assert_eq!(version, Ok(CURRENT_BOOTSTRAP_VERSION));
    assert_eq!(*sleeps.lock().unwrap(), [1, 2, 4, 5, 5, 5]);
    assert_eq!(logged.0.string().matches("waiting for the SYSTEM keyspace bootstrap to complete").count(), 1);
    drop(logged);

    // exhaust all retry budget
    reset();
    let waited = Mutex::new(Duration::ZERO);
    assert_eq!(wait_system_boot_version(&stack.opener, |wait| *waited.lock().unwrap() += wait), Ok(NOT_BOOTSTRAPPED));
    assert!(*waited.lock().unwrap() > Duration::from_secs(29 * 60));
}
