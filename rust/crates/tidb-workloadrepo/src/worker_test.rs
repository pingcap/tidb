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

//! Go `worker_test.go`, over an in-process etcd member and a bootstrapped
//! mock store.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Days, Local, NaiveDate, NaiveTime, TimeZone as _, Timelike as _};
use tidb_domain_core::sys_session::DomainSysSession;
use tidb_etcd_integration::ClusterV3;
use tidb_gocontext::Context;
use tidb_goruntime::testify::eventually;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_kv::INTERNAL_TXN_OTHERS;
use tidb_mysql::consts::WorkloadSchema;
use tidb_owner::{Manager, OwnerManager, OwnerStore};
use tidb_session::domain::mock_store::MockStoreDomain;
use tidb_session::testkit::TestKit;

use crate::consts::*;
use crate::housekeeper::*;
use crate::snapshot::*;
use crate::table::*;
use crate::utils::*;
use crate::worker::*;

const MINUTE: Duration = Duration::from_secs(60);
const SECOND: Duration = Duration::from_secs(1);
const TICK: Duration = Duration::from_millis(100);

/// Go `setupDomainAndContext`'s `ctx`.
fn context() -> Context {
    tidb_kv::with_internal_source_type(&Context::background(), INTERNAL_TXN_OTHERS)
}

/// Go `setupDomainAndContext`: a store, its domain and an etcd member.
struct Suite {
    dom: Arc<MockStoreDomain>,
    etcd: ClusterV3,
}

/// A worker that stops with its test.
struct TestWorker(Arc<Worker>);

impl Drop for TestWorker {
    fn drop(&mut self) {
        self.0.set_repository_dest("").unwrap();
    }
}

impl std::ops::Deref for TestWorker {
    type Target = Arc<Worker>;

    fn deref(&self) -> &Arc<Worker> {
        &self.0
    }
}

impl Suite {
    fn new() -> Self {
        Self { dom: MockStoreDomain::create().unwrap(), etcd: ClusterV3::new() }
    }

    fn new_test_kit(&self) -> TestKit {
        TestKit::from_session(self.dom.new_session().unwrap())
    }

    /// Go `setupWorker`; the domain's sysvars reach the one that is not a
    /// `test_worker`.
    fn setup_worker(&self, id: &'static str, test_worker: bool) -> TestWorker {
        self.setup_worker_on(&self.etcd, id, test_worker)
    }

    fn setup_worker_on(&self, etcd: &ClusterV3, id: &'static str, test_worker: bool) -> TestWorker {
        tidb_owner::MANAGER_SESSION_TTL.store(3, Ordering::Release);
        let client = etcd.client();
        let store = Arc::clone(&client) as Arc<dyn OwnerStore>;
        let new_owner = move |prompt: &str, key: &str| {
            Arc::new(OwnerManager::new(Context::background(), Arc::clone(&store), prompt, id, key)) as Arc<dyn Manager>
        };
        let dom = self.dom.factory();
        let worker = Worker::new(Some(client), Box::new(new_owner), dom.advanced_sys_session_pool(), workload_tables());
        if !test_worker {
            init(dom, &worker);
        }
        worker.settings().sampling_interval = 1;
        worker.settings().snapshot_interval = 1;
        worker.instance_id.set(id.to_owned()).unwrap();
        TestWorker(worker)
    }
}

/// Go `wrk.owner.IsOwner()`; a stopped worker has no owner.
fn is_owner(wrk: &Worker) -> bool {
    wrk.state().owner.as_ref().is_some_and(|owner| owner.is_owner())
}

fn owner_of(wrk: &Worker) -> Arc<dyn Manager> {
    Arc::clone(wrk.state().owner.as_ref().expect("the worker runs"))
}

fn wait_for_tables(wrk: &Worker, now: DateTime<Local>) {
    eventually(|| wrk.check_tables_exists(now), MINUTE, TICK);
}

fn count(tk: &mut TestKit, sql: &str) -> usize {
    tk.must_query(sql).len()
}

fn wait_for_rows(tk: &mut TestKit, sql: &str, rows: usize) {
    eventually(|| count(tk, sql) >= rows, MINUTE, TICK);
}

const SNAPSHOTS: &str = "select snap_id, count(*) from workload_schema.hist_snapshots group by snap_id";

#[test]
fn test_race_to_create_tables_worker() {
    let suite = Suite::new();
    let mut tk = suite.new_test_kit();
    assert!(!tk.info_schema().schema_exists(WorkloadSchema));

    let wrk1 = suite.setup_worker("worker1", true);
    let wrk2 = suite.setup_worker("worker2", true);
    wrk1.change_snapshot_interval("3600").unwrap();
    wrk2.change_snapshot_interval("3600").unwrap();
    let now = Local::now();
    wrk1.set_repository_dest("table").unwrap();
    wrk2.set_repository_dest("table").unwrap();
    wait_for_tables(&wrk1, now);
    wait_for_tables(&wrk2, now);

    // sampling succeeded
    wait_for_rows(
        &mut tk,
        "select instance_id, count(*) from workload_schema.hist_memory_usage group by instance_id",
        2,
    );

    // no snapshot for now
    assert_eq!(count(&mut tk, SNAPSHOTS), 0);

    // manually trigger snapshot by sending a tick to all workers
    wrk1.take_snapshot(&context()).unwrap();
    assert_eq!(count(&mut tk, SNAPSHOTS), 1);
    wrk2.take_snapshot(&context()).unwrap();
    assert_eq!(count(&mut tk, SNAPSHOTS), 2);
}

/// The nodes of a cluster, Go's among them, elect the owner under the key Go
/// campaigns for: `w.newOwner(ownerKey, promptKey)` hands `promptKey` to the
/// parameter that is the owner key.
#[test]
fn the_owner_is_elected_under_gos_key() {
    let suite = Suite::new();
    let wrk = suite.setup_worker("worker1", true);
    wrk.set_repository_dest("table").unwrap();
    eventually(|| is_owner(&wrk), MINUTE, TICK);
    let elected = suite.etcd.client().get_prefix(b"workloadrepo/").unwrap();
    assert_eq!(elected.iter().map(|(_, id)| id.as_slice()).collect::<Vec<_>>(), [b"worker1".as_slice()]);
}

#[test]
fn test_multiple_worker() {
    const COUNT1: &str = "select * from workload_schema.hist_memory_usage where instance_id = 'worker1'";
    const COUNT2: &str = "select * from workload_schema.hist_memory_usage where instance_id = 'worker2'";

    let suite = Suite::new();
    let mut tk = suite.new_test_kit();
    let wrk1 = suite.setup_worker("worker1", true);
    let wrk2 = suite.setup_worker("worker2", true);

    // start worker 1
    let now = Local::now();
    wrk1.set_repository_dest("table").unwrap();
    wait_for_tables(&wrk1, now);
    wait_for_rows(&mut tk, COUNT1, 1);
    // worker1 should be the owner.
    assert!(is_owner(&wrk1));

    // start worker 2
    wrk2.set_repository_dest("table").unwrap();
    wait_for_rows(&mut tk, COUNT2, 1);
    // worker1 should still be the owner.
    assert!(is_owner(&wrk1));
    assert!(!is_owner(&wrk2));

    // stop worker1, and worker2 should become owner
    wrk1.set_repository_dest("").unwrap();
    assert!(wrk1.state().cancel.is_none());
    eventually(|| is_owner(&wrk2), MINUTE, TICK);

    // start worker 1 again, and wait for it to start writing rows again
    let cnt1 = count(&mut tk, COUNT1);
    wrk1.set_repository_dest("table").unwrap();
    wait_for_rows(&mut tk, COUNT1, cnt1 + 1);
    // worker2 should still be the owner.
    assert!(!is_owner(&wrk1));
    assert!(is_owner(&wrk2));

    // stop worker 2, and worker 1 should become owner
    wrk2.set_repository_dest("").unwrap();
    assert!(wrk2.state().cancel.is_none());
    eventually(|| is_owner(&wrk1), MINUTE, TICK);

    // start worker 2 again, and wait for it to start writing rows again
    let cnt2 = count(&mut tk, COUNT2);
    wrk2.set_repository_dest("table").unwrap();
    wait_for_rows(&mut tk, COUNT2, cnt2 + 1);
    // worker1 should still be the owner
    assert!(is_owner(&wrk1));
    assert!(!is_owner(&wrk2));
}

#[test]
fn test_global_worker() {
    let suite = Suite::new();
    let mut tk = suite.new_test_kit();
    assert!(!tk.info_schema().schema_exists(WorkloadSchema));

    let wrk = suite.setup_worker("worker", false);
    let now = Local::now();
    tk.must_exec("set @@global.tidb_workload_repository_dest='table'");
    wait_for_tables(&wrk, now);

    // sampling succeeded
    wait_for_rows(&mut tk, "select instance_id from workload_schema.hist_memory_usage", 1);
}

#[test]
fn test_admin_workload_repo() {
    let suite = Suite::new();
    let mut tk = suite.new_test_kit();
    let wrk = suite.setup_worker("worker", false);
    let now = Local::now();
    tk.must_exec("set @@global.tidb_workload_repository_snapshot_interval='5000'");
    tk.must_exec("set @@global.tidb_workload_repository_active_sampling_interval='600'");
    tk.must_exec("set @@global.tidb_workload_repository_dest='table'");
    wait_for_tables(&wrk, now);

    // able to snapshot manually
    tk.must_exec("admin create workload snapshot");
    wait_for_rows(&mut tk, SNAPSHOTS, 1);

    // Validate that user without Super can not execute admin command.
    tk.must_exec("CREATE USER 'testcheck'@'localhost'");
    let mut check_tk = suite.new_test_kit();
    check_tk
        .session()
        .set_user(tidb_parser::auth::UserIdentity::authenticated("testcheck", "localhost", "testcheck", "localhost"));
    check_tk.must_exec_to_err("admin create workload snapshot");

    // Add super to testcheck user and retry command.
    tk.must_exec("grant super on *.* to 'testcheck'@'localhost'");
    check_tk.must_exec("admin create workload snapshot");

    // disable the worker and it will fail
    tk.must_exec("set @@global.tidb_workload_repository_dest=''");
    for tk in [&mut tk, &mut check_tk] {
        let error = tk.must_exec_to_err("admin create workload snapshot");
        assert_eq!((error.code, error.message.as_str()), (1235, "Workload repository is not enabled"));
    }
}

/// The rows a worker of `interval` seconds has written, one a tick. Go reads
/// the times in the rows, which a busy machine delays; how soon a number of
/// ticks can have passed does not depend on the load.
fn wait_for_ticks(tk: &mut TestKit, sql: &str, since: Instant, ticks: usize, interval: u64) {
    let before = count(tk, sql);
    // One tick may have been under way when the interval changed.
    wait_for_rows(tk, sql, before + ticks + 1);
    let earliest = SECOND * u32::try_from(ticks as u64 * interval).unwrap();
    assert!(since.elapsed() >= earliest, "{ticks} ticks of {interval}s took {:?}", since.elapsed());
}

#[test]
fn test_sampling_timing_worker() {
    const ROWS: &str = "select instance_id, ts from workload_schema.hist_memory_usage where instance_id = 'worker'";

    let suite = Suite::new();
    let mut tk = suite.new_test_kit();
    let wrk = suite.setup_worker("worker", true);
    let now = Local::now();
    wrk.set_repository_dest("table").unwrap();
    wait_for_tables(&wrk, now);
    wait_for_ticks(&mut tk, ROWS, Instant::now() - SECOND, 2, 1);

    // Change interval and verify new samples are taken at new interval
    let changed = Instant::now();
    wrk.change_sampling_interval("3").unwrap();
    wait_for_ticks(&mut tk, ROWS, changed, 2, 3);

    // Every row is of this instance.
    assert_eq!(count(&mut tk, ROWS), count(&mut tk, "select * from workload_schema.hist_memory_usage"));
}

#[test]
fn test_snapshot_timing_worker() {
    const IDS: &str = "select snap_id from workload_schema.hist_snapshots order by snap_id";

    let suite = Suite::new();
    let mut tk = suite.new_test_kit();
    let wrk = suite.setup_worker("worker", true);

    // MEMORY_USAGE will contain a single row.  Ideal for testing here.
    let copy = |dest: &str| RepositoryTable {
        dest_table: dest.to_owned(),
        ..RepositoryTable::information_schema("MEMORY_USAGE", TableType::Snapshot)
    };
    {
        let mut tables = wrk.workload_tables.lock().unwrap();
        let tables = Arc::make_mut(&mut tables);
        tables[1] = copy("HIST_MEMORY_USAGE2");
        tables.push(copy("HIST_MEMORY_USAGE3"));
    }

    let now = Local::now();
    wrk.set_repository_dest("table").unwrap();
    wait_for_tables(&wrk, now);

    // Check that snapshots are taken at 1 second intervals
    wait_for_ticks(&mut tk, IDS, Instant::now() - SECOND, 2, 1);

    // Change interval and verify new snapshots are taken at new interval
    let changed = Instant::now();
    wrk.change_snapshot_interval("3").unwrap();
    wait_for_ticks(&mut tk, IDS, changed, 1, 3);

    // The snapshots are numbered from 1, and each is in both tables.
    let ended = "select count(*) from workload_schema.hist_snapshots where end_time is null";
    eventually(|| tk.must_query(ended).rows()[0][0] == "0", MINUTE, TICK);
    wrk.set_repository_dest("").unwrap();
    let ids = tk.must_query(IDS);
    ids.check((1..=ids.len()).map(|id| id.to_string()));
    for table in ["HIST_MEMORY_USAGE2", "HIST_MEMORY_USAGE3"] {
        tk.must_query(&format!("select snap_id from workload_schema.{table} where instance_id = 'worker' order by snap_id"))
            .check_result(&ids);
    }
    tk.must_query("select error from workload_schema.hist_snapshots where error is not null").check_empty();
}

#[test]
fn test_stopping_and_restarting_worker() {
    const SAMPLES: &str = "select instance_id from workload_schema.hist_memory_usage";
    const SNAPS: &str = "select snap_id from workload_schema.hist_snapshots";

    let suite = Suite::new();
    let mut tk = suite.new_test_kit();
    let wrk = suite.setup_worker("worker", true);
    let now = Local::now();
    wrk.set_repository_dest("table").unwrap();
    wait_for_tables(&wrk, now);

    // There should be one row every second.
    wait_for_rows(&mut tk, SAMPLES, 1);
    wait_for_rows(&mut tk, SNAPS, 1);

    // Stop worker and verify no new samples are taken
    wrk.set_repository_dest("").unwrap();
    assert!(wrk.state().cancel.is_none());
    let (samples, snaps) = (count(&mut tk, SAMPLES), count(&mut tk, SNAPS));
    tidb_goruntime::proc::sleep(SECOND * 2);
    assert_eq!((count(&mut tk, SAMPLES), count(&mut tk, SNAPS)), (samples, snaps));

    // Restart worker and verify new samples are taken
    wrk.set_repository_dest("table").unwrap();
    wait_for_rows(&mut tk, SAMPLES, samples + 1);
    wait_for_rows(&mut tk, SNAPS, snaps + 1);
}

#[test]
fn test_setting_sql_variables() {
    let suite = Suite::new();
    let mut tk = suite.new_test_kit();
    let wrk = suite.setup_worker("worker", false);
    let settings = || {
        let settings = wrk.settings();
        (settings.sampling_interval, settings.snapshot_interval, settings.retention_days)
    };
    let set = |tk: &mut TestKit, sampling: i32, snapshot: i32, retention: i32| {
        tk.must_exec(&format!("set @@global.{REPOSITORY_SAMPLING_INTERVAL} = {sampling}"));
        tk.must_exec(&format!("set @@global.{REPOSITORY_SNAPSHOT_INTERVAL} = {snapshot}"));
        tk.must_exec(&format!("set @@global.{REPOSITORY_RETENTION_DAYS} = {retention}"));
    };

    // Order of less than minimum, maximum, minimum, and greater than maximum
    // tests are not random. Because we need to know if the invalid values are
    // converted to the minimum or maximum.
    set(&mut tk, -1, 899, -1);
    assert_eq!(settings(), (0, 900, 0));
    set(&mut tk, 600, 7200, 365);
    assert_eq!(settings(), (600, 7200, 365));
    set(&mut tk, 0, 900, 0);
    assert_eq!(settings(), (0, 900, 0));
    set(&mut tk, 601, 7201, 366);
    assert_eq!(settings(), (600, 7200, 365));

    // Test invalid values for intervals
    for name in [REPOSITORY_SAMPLING_INTERVAL, REPOSITORY_SNAPSHOT_INTERVAL, REPOSITORY_RETENTION_DAYS] {
        tk.must_get_err_code(&format!("set @@global.{name} = 'invalid'"), 1232);
    }

    // Test that if the strconv.Atoi call fails that the error is correctly handled.
    {
        let _failed = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/util/workloadrepo/FastRunawayGC", "return(1)");
        tk.must_get_err_msg(
            &format!("set @@global.{REPOSITORY_SAMPLING_INTERVAL} = 10"),
            "[util:1231]Variable 'tidb_workload_repository_active_sampling_interval' can't be set to the value of '10'",
        );
        tk.must_get_err_msg(
            &format!("set @@global.{REPOSITORY_SNAPSHOT_INTERVAL} = 901"),
            "[util:1231]Variable 'tidb_workload_repository_snapshot_interval' can't be set to the value of '901'",
        );
    }
    assert_eq!(settings(), (600, 7200, 365));

    // Test setting and disabling repository destination
    tk.must_exec(&format!("set @@global.{REPOSITORY_DEST} = 'table'"));
    assert!(wrk.state().enabled);
    tk.must_exec(&format!("set @@global.{REPOSITORY_DEST} = ''"));
    assert!(!wrk.state().enabled);

    // Test invalid value for repository destination
    tk.must_get_err_code(&format!("set @@global.{REPOSITORY_DEST} = 'invalid'"), 1231);
}

/// Go `now.AddDate(0, 0, days)`.
fn add_days(now: DateTime<Local>, days: i64) -> DateTime<Local> {
    tidb_go_zoneinfo::date(&Local, now.naive_local() + chrono::Duration::days(days))
}

/// The partition Go's tests name by the day `days` from `now`: it ends with
/// that day.
fn partition_of(now: DateTime<Local>, days: i64) -> NaiveDate {
    add_days(now, days + 1).date_naive()
}

fn get_table(wrk: &Worker, table: &str) -> RepositoryTable {
    wrk.workload_tables().iter().find(|rt| rt.table == table).expect(table).clone()
}

/// Go `validatePartitionsMatchExpected`.
fn partitions_match(is: &SessionExtendedInfoSchema, tbl: &RepositoryTable, now: DateTime<Local>, days: &[i64]) -> bool {
    let table = table_by_name(is, WorkloadSchema, &tbl.dest_table).unwrap();
    let expected: Vec<_> = days.iter().map(|days| generate_partition_name(partition_of(now, *days))).collect();
    let partitions = partition_names(&table.meta().read());
    partitions == expected
}

/// Go `createTableWithParts`.
fn create_table_with_parts(sess: &dyn DomainSysSession, tk: &mut TestKit, tbl: &RepositoryTable, now: DateTime<Local>, days: &[i64]) {
    let partitions: Vec<_> = days
        .iter()
        .map(|days| {
            let day = partition_of(now, *days);
            format!("PARTITION {} VALUES LESS THAN (TO_DAYS('{day}'))", generate_partition_name(day))
        })
        .collect();
    let create = build_create_query(sess, tbl).unwrap();
    tk.must_exec(&format!("{create} PARTITION BY RANGE (TO_DAYS(TS)) ({})", partitions.join(", ")));
    assert!(partitions_match(&sess.get_latest_info_schema(), tbl, now, days));
}

/// A suite with an empty `WORKLOAD_SCHEMA`, and its worker.
fn partition_suite() -> (Suite, TestWorker, TestKit) {
    let suite = Suite::new();
    let wrk = suite.setup_worker("worker", true);
    let mut tk = suite.new_test_kit();
    tk.must_exec("create database WORKLOAD_SCHEMA");
    tk.must_exec("use WORKLOAD_SCHEMA");
    wrk.fill_in_table_names();
    (suite, wrk, tk)
}

#[test]
fn test_create_partition() {
    let (_suite, wrk, mut tk) = partition_suite();

    // Anchored at noon to avoid instability around wall-clock day boundaries.
    let noon = NaiveTime::from_hms_opt(12, 0, 0).unwrap();
    let now = tidb_go_zoneinfo::date(&Local, Local::now().date_naive().and_time(noon));

    // Tables without partitions are not currently supported.
    let cases: [(&str, bool, &[i64], &[i64]); 6] = [
        // Should create one partition for today and tomorrow on a table with only old partitions before today.
        ("PROCESSLIST", false, &[-1], &[-1, 0, 1]),
        // Should create one partition for tomorrow on a table with only a partition for today.
        ("DATA_LOCK_WAITS", false, &[0], &[0, 1]),
        // Should not create any partitions on a table with only a partition for tomorrow.
        ("TIDB_TRX", true, &[1], &[1]),
        // Should not create any partitions on a table with only partitions for both today and tomorrow.
        ("MEMORY_USAGE", true, &[0, 1], &[0, 1]),
        // Should not create any partitions on a table with a partition for the day after tomorrow.
        ("DEADLOCKS", true, &[2], &[2]),
        // Should not fill in missing partitions on a table with a partition for dates beyond tomorrow.
        ("TIDB_INDEX_USAGE", true, &[0, 3], &[0, 3]),
    ];
    wrk.with_session(|sess| {
        for (table, exists, partitions, expected) in cases {
            let tbl = get_table(&wrk, table);
            create_table_with_parts(sess, &mut tk, &tbl, now, partitions);
            let is = sess.get_latest_info_schema();
            assert_eq!(check_table_exists_by_is(&is, &tbl.dest_table, Some(now)), exists, "{table}");
            create_partition(&context(), &is, &tbl, sess, now).unwrap();
            let is = sess.get_latest_info_schema();
            assert!(partitions_match(&is, &tbl, now, expected), "{table}");
            assert!(check_table_exists_by_is(&is, &tbl.dest_table, Some(now)), "{table}");
        }
        // this table should be updated when the repository is enabled
        create_table_with_parts(sess, &mut tk, &get_table(&wrk, "TIDB_STATEMENTS_STATS"), now, &[0]);
        Ok(())
    })
    .unwrap();

    // turn on the repository and see if it creates the remaining tables
    wrk.set_repository_dest("table").unwrap();
    wait_for_tables(&wrk, now);
}

#[test]
fn test_drop_old_partitions() {
    let (_suite, wrk, mut tk) = partition_suite();
    let now = Local::now();

    // Zero retention days disabled the partition deletion code.  So we will not test it here.
    let cases: [(&str, &[i64], i64, &[i64]); 6] = [
        // Should not trim any partitions
        ("PROCESSLIST", &[-1, 0, 1], 1, &[-1, 0, 1]),
        // Test trimming a single partition more than one date before retention date.
        ("DATA_LOCK_WAITS", &[-2, 0, 1], 1, &[0, 1]),
        // Check that multiple partitions can be removed.
        ("TIDB_TRX", &[-3, -2, -1, 0, 1], 1, &[-1, 0, 1]),
        // should trim nothing
        ("MEMORY_USAGE", &[-2, -1, 0, 1], 2, &[-2, -1, 0, 1]),
        // should trim one partition
        ("DEADLOCKS", &[-3, -2, 1], 2, &[-2, 1]),
        // validate that it works when not dropping any partitions
        ("TIDB_INDEX_USAGE", &[-1], 2, &[-1]),
    ];
    wrk.with_session(|sess| {
        for (table, partitions, retention, expected) in cases {
            let tbl = get_table(&wrk, table);
            create_table_with_parts(sess, &mut tk, &tbl, now, partitions);
            drop_old_partition(&context(), &sess.get_latest_info_schema(), &tbl, now, retention, sess).unwrap();
            assert!(partitions_match(&sess.get_latest_info_schema(), &tbl, now, expected), "{table}");
        }

        // there must be partitions, so this should error
        let tbl = get_table(&wrk, "TIDB_STATEMENTS_STATS");
        create_table_with_parts(sess, &mut tk, &tbl, now, &[-2]);
        let error = drop_old_partition(&context(), &sess.get_latest_info_schema(), &tbl, now, 1, sess).unwrap_err();
        assert!(error.starts_with("workload repository cannot drop partition (p"), "{error}");
        assert!(partitions_match(&sess.get_latest_info_schema(), &tbl, now, &[-2]));
        Ok(())
    })
    .unwrap();
}

#[test]
fn test_add_new_partitions_on_start() {
    let suite = Suite::new();
    let wrk = suite.setup_worker("worker", true);
    wrk.fill_in_table_names();
    let now = Local::now();
    wrk.create_all_tables(&context(), now).unwrap();
    assert!(wrk.check_tables_exists(now));

    let is = suite.new_test_kit().info_schema();
    for tbl in wrk.workload_tables().iter() {
        // check for now and now + 1 partitions
        assert!(partitions_match(&is, tbl, now, &[0, 1]), "{}", tbl.dest_table);
    }
}

/// Now, far enough from midnight for a test that reads the day more than
/// once.
fn now_within_a_day() -> DateTime<Local> {
    let day = Local::now().date_naive();
    if (midnight(day + Days::new(1)) - Local::now()).num_seconds() < 180 {
        eventually(|| Local::now().date_naive() > day, SECOND * 200, SECOND);
    }
    Local::now()
}

#[test]
fn test_house_keeper_thread() {
    let (suite, wrk, mut tk) = partition_suite();
    *wrk.workload_tables.lock().unwrap() = Arc::new(vec![
        RepositoryTable::information_schema("PROCESSLIST", TableType::Sampling),
        RepositoryTable::information_schema("DATA_LOCK_WAITS", TableType::Sampling),
    ]);
    wrk.fill_in_table_names();

    let now = now_within_a_day();
    let pl_tbl = get_table(&wrk, "PROCESSLIST");
    let dlw_tbl = get_table(&wrk, "DATA_LOCK_WAITS");
    wrk.with_session(|sess| {
        // This will have a partition added for tomorrow.
        create_table_with_parts(sess, &mut tk, &pl_tbl, now, &[-1, 0]);
        // This will have partitions removed.   -3 will be removed when retention is 2, and -2 will be removed at 1.
        create_table_with_parts(sess, &mut tk, &dlw_tbl, now, &[-3, -2, -1, 0]);
        Ok(())
    })
    .unwrap();

    // start the thread
    let owner = (wrk.new_owner)(OWNER_KEY, PROMPT_KEY);
    owner.campaign_owner(&[]).unwrap();
    eventually(|| owner.is_owner(), SECOND * 10, TICK);

    // build remaining tables and start housekeeper
    wrk.settings().retention_days = 2;
    let (ctx, cancel) = Context::with_cancel(&context());
    let keeper = tidb_goruntime::go::spawn(Arc::clone(&wrk).get_house_keeper(ctx, Arc::clone(&owner), |_| SECOND));

    // check partitions
    let tk = suite.new_test_kit();
    let wait_for = |tbl: &RepositoryTable, days: &[i64]| {
        eventually(|| partitions_match(&tk.info_schema(), tbl, now, days), MINUTE, TICK);
    };
    wait_for(&pl_tbl, &[-1, 0, 1]);
    wait_for(&dlw_tbl, &[-2, -1, 0, 1]);

    // Change the retention value.  We just want to see that it is still running.
    wrk.settings().retention_days = 1;
    wait_for(&dlw_tbl, &[-1, 0, 1]);
    assert!(partitions_match(&tk.info_schema(), &pl_tbl, now, &[-1, 0, 1]));

    cancel.cancel();
    keeper.join().unwrap();
    owner.close();
}

#[test]
fn test_calc_next_tick() {
    let at = |day, hour, minute, second, nanosecond| {
        let time = Local.with_ymd_and_hms(2024, 12, day, hour, minute, second).single().unwrap();
        calc_next_tick(time.with_nanosecond(nanosecond).unwrap())
    };
    let (hour, nanosecond) = (SECOND * 3600, Duration::from_nanos(1));
    assert_eq!(at(6, 23, 59, 59, 999_999_999), hour * 2 + nanosecond);
    assert_eq!(at(7, 0, 0, 0, 0), hour * 2);
    assert_eq!(at(7, 2, 0, 0, 1), hour * 24 - nanosecond);
    assert_eq!(at(7, 1, 59, 59, 999_999_999), nanosecond);
}

#[test]
fn test_owner_random_down() {
    let suite = Suite::new();
    let workers = ["worker0", "worker1", "worker2"].map(|id| {
        let wrk = suite.setup_worker(id, true);
        wrk.settings().sampling_interval = 6000;
        wrk
    });

    let now = Local::now();
    for wrk in &workers {
        wrk.set_repository_dest("table").unwrap();
    }
    wait_for_tables(&workers[0], now);
    eventually(|| workers.iter().any(|wrk| is_owner(wrk) && wrk.get_snap_id().is_ok()), MINUTE, TICK);

    // let us stop the owner, each way once
    for how in 0..3 {
        eventually(|| workers.iter().any(|wrk| is_owner(wrk)), MINUTE, TICK);
        let old = workers.iter().position(|wrk| is_owner(wrk)).unwrap();
        let old_owner = owner_of(&workers[old]);
        let prev_snap_id = workers[old].get_snap_id().unwrap();
        match how {
            // tidb is shutdown somehow
            0 => {
                workers[old].set_repository_dest("").unwrap();
                assert!(workers[old].state().cancel.is_none());
            }
            // immediate unexpected owner down due to bad network or crash
            1 => {
                old_owner.campaign_cancel();
                assert!(!old_owner.is_owner());
            }
            // normal owner switch triggered somehow
            _ => old_owner.resign_owner(&context()).unwrap(),
        }

        // new owner elected
        let others = || workers.iter().enumerate().filter(|(index, _)| *index != old).map(|(_, wrk)| wrk);
        eventually(|| others().any(|wrk| is_owner(wrk)), MINUTE, TICK);

        // new snapshot taken
        eventually(|| others().any(|wrk| wrk.get_snap_id().is_ok_and(|id| id > prev_snap_id)), MINUTE, TICK);

        // recover stopped owner
        workers[old].set_repository_dest("table").unwrap();
        if how == 1 {
            old_owner.campaign_owner(&[3]).unwrap();
        }
        for wrk in &workers {
            let state = wrk.state();
            assert!(state.cancel.is_some() && state.owner.is_some());
        }
    }
}

#[test]
fn test_recover_snap_id() {
    let suite = Suite::new();
    let worker = suite.setup_worker("worker1", true);
    worker.settings().snapshot_interval = 600;
    worker.settings().sampling_interval = 600;
    worker.set_repository_dest("table").unwrap();
    let now = Local::now();
    wait_for_tables(&worker, now);

    // it is zero
    assert_eq!(worker.with_session(|sess| query_max_snap_id(&context(), sess)), Ok(0));

    // start the worker
    let mut tk = suite.new_test_kit();
    worker.change_snapshot_interval("1").unwrap();
    wait_for_rows(&mut tk, "select snap_id from workload_schema.hist_snapshots", 1);
    worker.set_repository_dest("").unwrap();
    // wait for worker to stop
    assert!(worker.state().cancel.is_none());
    let max = tk.must_query("select max(snap_id) from workload_schema.hist_snapshots");
    let prev_snap_id: u64 = max.rows()[0][0].parse().unwrap();

    // setup a new etcd cluster and a new worker
    let etcd2 = ClusterV3::new();
    let worker2 = suite.setup_worker_on(&etcd2, "worker2", true);
    // new cluster, so not found
    assert_eq!(worker2.etcd_get(SNAP_ID_KEY), Ok(String::new()));
    assert_eq!(worker2.get_snap_id(), Err(ERR_KEY_NOT_FOUND.to_owned()));
    // it is equal to the previous maximum snap id
    assert_eq!(worker2.with_session(|sess| query_max_snap_id(&context(), sess)), Ok(prev_snap_id));

    // start the new worker and snapID is recovered
    worker2.set_repository_dest("table").unwrap();
    eventually(|| worker2.get_snap_id().is_ok_and(|id| id >= prev_snap_id), MINUTE, TICK);
    worker2.set_repository_dest("").unwrap();
}

/// The statements Go's `buildCreateQuery` and `buildInsertQuery` write for the
/// ten source tables, dumped from Go master: one line each, in table order.
#[test]
fn repository_statements_are_gos() {
    let suite = Suite::new();
    let wrk = suite.setup_worker("worker", true);
    wrk.fill_in_table_names();
    let mut written = String::new();
    wrk.with_session(|sess| {
        for tbl in wrk.workload_tables().iter().filter(|tbl| tbl.table_type != TableType::Metadata) {
            written += &(build_create_query(sess, tbl)? + "\n" + build_insert_query(sess, tbl)? + "\n");
        }
        Ok(())
    })
    .unwrap();
    let go = include_str!("../testdata/repository_statements_go.txt");
    for (rust, go) in written.lines().zip(go.lines()) {
        assert_eq!(rust, go);
    }
    assert_eq!(written, go);
}

/// A server without etcd (the embedded store): Go's repository refuses to
/// start, and `ADMIN CREATE WORKLOAD SNAPSHOT` says it is off.
#[test]
fn a_repository_without_etcd_answers_as_gos() {
    let dom = MockStoreDomain::create().unwrap();
    let _repository = setup_repository(dom.factory());
    let mut tk = TestKit::from_session(dom.new_session().unwrap());
    for (sql, message) in [
        ("ADMIN CREATE WORKLOAD SNAPSHOT", "Workload repository is not enabled"),
        ("SET GLOBAL tidb_workload_repository_dest = 'table'", "etcd client required for workload repository"),
    ] {
        let error = tk.must_exec_to_err(sql);
        assert_eq!((error.code, error.message.as_str()), (1235, message), "{sql}");
    }
    tk.must_query("SELECT @@global.tidb_workload_repository_dest").check([""]);
}

/// Go's lines of a manual snapshot (`takeSnapshot`), and of one whose stored
/// ID is not a number any more.
#[test]
fn snapshots_are_logged_as_in_go() {
    let suite = Suite::new();
    let mut tk = suite.new_test_kit();
    let wrk = suite.setup_worker("worker", false);
    wrk.settings().snapshot_interval = 3600;
    let now = Local::now();
    wrk.set_repository_dest("table").unwrap();
    wait_for_tables(&wrk, now);

    let _serial = tidb_logutil::global_logger_test_guard();
    let (observer, recorded) = tidb_logutil::observer::new(tidb_log::Level::Info);
    let restore = tidb_log::replace_globals(observer);
    let etcd = suite.etcd.client();
    etcd.put(SNAP_ID_KEY.as_bytes(), b"41").unwrap();
    tk.must_exec("admin create workload snapshot");
    etcd.put(SNAP_ID_KEY.as_bytes(), b"4x").unwrap();
    let error = tk.must_exec_to_err("admin create workload snapshot");
    restore.restore();

    assert_eq!((error.code, error.message.as_str()), (1105, "Snapshot initiation failed"));
    let done = &recorded.filter_message("workload repository ran manual snapshot")[0];
    assert_eq!(done.context_map()["owner"], "worker");
    assert_eq!(done.context_map()["snapID"], "41");
    let failed = &recorded.filter_message("workload repository manual snapshot failed")[0];
    assert_eq!(
        failed.context_map()["err"],
        r#"cannot get current snapid: strconv.ParseUint: parsing "4x": invalid syntax"#
    );
}

/// Go `createPartition` and `dropOldPartition`: a table that is not there, or
/// has no partitions, is an error.
#[test]
fn partition_failures_are_gos() {
    let (_suite, wrk, mut tk) = partition_suite();
    let tbl = get_table(&wrk, "PROCESSLIST");
    let now = Local::now();
    let drop_old = || {
        wrk.with_session(|sess| drop_old_partition(&context(), &sess.get_latest_info_schema(), &tbl, now, 1, sess)).unwrap_err()
    };

    let _serial = tidb_logutil::global_logger_test_guard();
    let (observer, recorded) = tidb_logutil::observer::new(tidb_log::Level::Info);
    let restore = tidb_log::replace_globals(observer);
    let created = wrk.with_session(|sess| create_partition(&context(), &sess.get_latest_info_schema(), &tbl, sess, now));
    let missing = drop_old();
    restore.restore();
    assert_eq!(created.unwrap_err(), "[schema:1146]Table 'workload_schema.HIST_PROCESSLIST' doesn't exist");
    assert_eq!(recorded.filter_message("workload repository cannot get table").len(), 1);
    assert_eq!(
        missing,
        "workload repository could not find table `HIST_PROCESSLIST`: [schema:1146]Table 'workload_schema.HIST_PROCESSLIST' doesn't exist"
    );

    tk.must_exec("create table HIST_PROCESSLIST (ts datetime)");
    assert_eq!(drop_old(), "workload repository could not load partition information for 'HIST_PROCESSLIST'");
}
