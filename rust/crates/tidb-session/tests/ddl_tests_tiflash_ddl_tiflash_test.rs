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

//! Go `pkg/ddl/tests/tiflash/ddl_tiflash_test.go`, over Go's
//! `createTiFlashContext` (`TestKit::new_with_tiflash_context`): two
//! TiFlash stores, a `MockTiFlash` as infosync's, the DDL's
//! `PollTiFlashRoutine` every second.

use std::time::Duration;

use crate::support::testkit::TestKit;
use tidb_domain_infosync::tiflash_manager::{make_new_rule, make_rule_id, MockTiFlash};
use tidb_infoschema::TableEntry;

/// Go `RoundToBeAvailable`.
const ROUND_TO_BE_AVAILABLE: u32 = 2;

/// Go `ddl.PollTiFlashInterval`.
fn poll_tiflash_interval() -> Duration {
    tidb_ddl::tiflash_replica_manager::poll_tiflash_interval()
}

/// Go `tb.Meta()` of `db.table` in the latest schema.
fn table_meta(tk: &TestKit, db: &str, table: &str) -> tidb_model::TableInfo {
    match tk.get_table_by_name(db, table) {
        TableEntry::Kv(table) => table.meta().read().clone(),
        other => panic!("{db}.{table} is not a stored table: {other:?}"),
    }
}

/// Go `CheckTableAvailableWithTableName`.
fn check_table_available_with_table_name(
    tk: &TestKit,
    count: u64,
    labels: &[&str],
    db: &str,
    table: &str,
) {
    let meta = table_meta(tk, db, table);
    let replica = meta
        .tiflash_replica
        .as_ref()
        .expect("a TiFlash replica")
        .read()
        .clone();
    assert!(replica.available, "{db}.{table}'s replica is available");
    assert_eq!(replica.count, count);
    let mut got: Vec<String> = replica.location_labels.iter().cloned().collect();
    let mut want: Vec<String> = labels.iter().map(|label| (*label).to_owned()).collect();
    got.sort();
    want.sort();
    assert_eq!(got, want);
}

/// Go `CheckTableAvailable`.
fn check_table_available(tk: &TestKit, count: u64, labels: &[&str]) {
    check_table_available_with_table_name(tk, count, labels, "test", "ddltiflash");
}

/// Go `ChangeGCSafePoint`.
fn change_gc_safe_point(
    tk: &mut TestKit,
    at: chrono::DateTime<chrono::Local>,
    enable: &str,
    life_time: &str,
) {
    let last_safe_point = at.format("%Y%m%d-%H:%M:%S %z").to_string();
    for (name, value) in [
        ("tikv_gc_safe_point", last_safe_point.as_str()),
        ("tikv_gc_enable", enable),
        ("tikv_gc_life_time", life_time),
    ] {
        tk.must_exec(&format!(
            "INSERT HIGH_PRIORITY INTO mysql.tidb VALUES ('{name}', '{value}', '') \
             ON DUPLICATE KEY UPDATE variable_value = '{value}'"
        ));
    }
}

/// Go `TempDisableEmulatorGC`: the emulator restored on drop.
struct TempDisableEmulatorGc(bool);

impl TempDisableEmulatorGc {
    fn new() -> Self {
        let origin = tidb_ddl_util::is_emulator_gc_enable();
        tidb_ddl_util::emulator_gc_disable();
        Self(origin)
    }
}

impl Drop for TempDisableEmulatorGc {
    fn drop(&mut self) {
        if self.0 {
            tidb_ddl_util::emulator_gc_enable();
        } else {
            tidb_ddl_util::emulator_gc_disable();
        }
    }
}

/// Go `tiflashContext.CheckFlashback`.
fn check_flashback(tk: &mut TestKit, tiflash: &MockTiFlash) {
    // If table is dropped after tikv_gc_safe_point, it can be recovered
    change_gc_safe_point(
        tk,
        chrono::Local::now() - chrono::Duration::hours(1),
        "false",
        "10m0s",
    );
    {
        let _gc = TempDisableEmulatorGc::new();
        tk.must_exec("drop table if exists ddltiflash");
        tk.must_exec("flashback table ddltiflash");
        std::thread::sleep(poll_tiflash_interval() * 3);
        check_table_available(tk, 1, &[]);

        let meta = table_meta(tk, "test", "ddltiflash");
        match &meta.partition {
            Some(partition) => {
                for definition in partition.read().definitions.snapshot().iter() {
                    assert!(tiflash
                        .get_placement_rule(&make_rule_id(definition.id))
                        .is_some());
                }
            }
            None => assert!(tiflash.get_placement_rule(&make_rule_id(meta.id)).is_some()),
        }
    }
    change_gc_safe_point(tk, chrono::Local::now(), "true", "10m0s");
}

/// Go `TestTiFlashReplicaAvailable`: run all kinds of DDLs, and will create
/// no redundant pd rules for TiFlash.
#[test]
fn test_tiflash_replica_available() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflash");
    tk.must_exec("create table ddltiflash(z int)");
    tk.must_exec("alter table ddltiflash set tiflash replica 1");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 3);
    check_table_available(&tk, 1, &[]);

    tk.must_exec("drop table if exists ddltiflash2");
    tk.must_exec("create table ddltiflash2 like ddltiflash");
    tk.must_exec("alter table ddltiflash2 set tiflash replica 1");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 3);
    check_table_available_with_table_name(&tk, 1, &[], "test", "ddltiflash2");

    check_flashback(&mut tk, &tiflash);
    let meta = table_meta(&tk, "test", "ddltiflash");
    assert!(tiflash.get_placement_rule(&make_rule_id(meta.id)).is_some());
    tk.must_exec("alter table ddltiflash set tiflash replica 0");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE);
    let meta = table_meta(&tk, "test", "ddltiflash");
    assert!(meta.tiflash_replica.is_none());
    assert!(tiflash.get_placement_rule(&make_rule_id(meta.id)).is_none());
}

/// Go `TestSetPlacementRuleNormal`.
#[test]
fn test_set_placement_rule_normal() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflash");
    tk.must_exec("create table ddltiflash(z int)");
    tk.must_exec("alter table ddltiflash set tiflash replica 1 location labels 'a','b'");
    let meta = table_meta(&tk, "test", "ddltiflash");
    let labels = ["a".to_owned(), "b".to_owned()];
    assert!(tiflash.check_placement_rule(&make_new_rule(meta.id, 1, &labels)));

    // Move the safe point into the future so delete-range cleanup is eligible to run.
    change_gc_safe_point(
        &mut tk,
        chrono::Local::now() + chrono::Duration::seconds(3),
        "true",
        "10m0s",
    );
    tk.must_exec("drop table ddltiflash");
    assert!(tiflash.check_placement_rule(&make_new_rule(meta.id, 1, &labels)));
    change_gc_safe_point(&mut tk, chrono::Local::now(), "true", "10m0s");
}

/// Go `RoundToBeAvailablePartitionTable`.
const ROUND_TO_BE_AVAILABLE_PARTITION_TABLE: u32 = 3;

/// Go's check over each definition of an added `VALUES LESS THAN (40)`
/// partition: every partition is available, the added one's schedule was
/// accelerated, and nothing is left adding.
fn check_added_partition_available(tk: &TestKit, tiflash: &MockTiFlash, less_than: &str) {
    let meta = table_meta(tk, "test", "ddltiflash");
    let partition = meta
        .partition
        .as_ref()
        .expect("a partitioned table")
        .read()
        .clone();
    let replica = meta
        .tiflash_replica
        .as_ref()
        .expect("a TiFlash replica")
        .read()
        .clone();
    for definition in partition.definitions.snapshot() {
        assert!(
            replica.is_partition_available(definition.id),
            "partition {} is available",
            definition.id
        );
        let bounds = definition.less_than.snapshot();
        if bounds.len() == 1 && bounds[0] == less_than {
            let table = tiflash
                .get_table_sync_status(definition.id)
                .expect("the added partition's sync status");
            assert!(
                table.accel,
                "the added partition's schedule was accelerated"
            );
        }
    }
    assert_eq!(partition.adding_definitions.snapshot().len(), 0);
}

/// Go `TestTiFlashReplicaPartitionTableNormal`.
#[test]
fn test_tiflash_replica_partition_table_normal() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflash");
    tk.must_exec("create table ddltiflash(z int) PARTITION BY RANGE(z) (PARTITION p0 VALUES LESS THAN (10),PARTITION p1 VALUES LESS THAN (20), PARTITION p2 VALUES LESS THAN (30))");
    assert!(table_meta(&tk, "test", "ddltiflash")
        .tiflash_replica
        .is_none());

    tk.must_exec("alter table ddltiflash set tiflash replica 1");
    let less_than = "40";
    tk.must_exec(&format!(
        "ALTER TABLE ddltiflash ADD PARTITION (PARTITION pn VALUES LESS THAN ({less_than}))"
    ));

    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE_PARTITION_TABLE);
    // Should get schema again
    check_table_available(&tk, 1, &[]);
    check_added_partition_available(&tk, &tiflash, less_than);
    check_flashback(&mut tk, &tiflash);
}

/// Go `TestTiFlashReplicaPartitionTableBlock`: when block add partition, new
/// partition shall be available even we break `UpdateTableReplicaInfo`.
#[test]
fn test_tiflash_replica_partition_table_block() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflash");
    tk.must_exec("create table ddltiflash(z int) PARTITION BY RANGE(z) (PARTITION p0 VALUES LESS THAN (10),PARTITION p1 VALUES LESS THAN (20), PARTITION p2 VALUES LESS THAN (30))");
    tk.must_exec("alter table ddltiflash set tiflash replica 1");
    // Make sure is available
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE_PARTITION_TABLE);
    check_table_available(&tk, 1, &[]);

    let less_than = "40";
    // Stop loop
    let _stop = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/BeforeRefreshTiFlashTickerLoop",
        "return",
    );
    tk.must_exec(&format!(
        "ALTER TABLE ddltiflash ADD PARTITION (PARTITION pn VALUES LESS THAN ({less_than}))"
    ));
    // Partition `lessThan` shall be ready
    check_added_partition_available(&tk, &tiflash, less_than);
    check_flashback(&mut tk, &tiflash);
}

/// Go `WaitTablesAvailableWithTableName`: every table's replica available
/// within `timeout`, checked every `PollTiFlashInterval / 2`.
fn wait_tables_available_with_table_name(
    tk: &TestKit,
    count: u64,
    labels: &[&str],
    db: &str,
    tables: &[String],
    timeout: Duration,
) {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let all_available = tables.iter().all(|table| {
            table_meta(tk, db, table)
                .tiflash_replica
                .as_ref()
                .is_some_and(|replica| replica.read().available)
        });
        if all_available {
            break;
        }
        if std::time::Instant::now() >= deadline {
            let pending: Vec<_> = tables
                .iter()
                .filter_map(|table| {
                    let meta = table_meta(tk, db, table);
                    let replica = meta
                        .tiflash_replica
                        .as_ref()
                        .map(|replica| replica.read().clone());
                    (!replica.as_ref().is_some_and(|replica| replica.available))
                        .then(|| format!("{table}#{} {replica:?}", meta.id))
                })
                .collect();
            panic!("the tables' replicas never became available: {pending:?}");
        }
        std::thread::sleep(poll_tiflash_interval() / 2);
    }
    for table in tables {
        check_table_available_with_table_name(tk, count, labels, db, table);
    }
}

/// Go `TestTiFlashTruncatePartition`.
#[test]
fn test_tiflash_truncate_partition() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, _tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflash");
    tk.must_exec("create table ddltiflash(i int not null, s varchar(255)) partition by range (i) (partition p0 values less than (10), partition p1 values less than (20))");
    tk.must_exec("alter table ddltiflash set tiflash replica 1");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE_PARTITION_TABLE);
    tk.must_exec("insert into ddltiflash values(1, 'abc'), (11, 'def')");
    tk.must_exec("alter table ddltiflash truncate partition p1");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE_PARTITION_TABLE);
    check_table_available_with_table_name(&tk, 1, &[], "test", "ddltiflash");
}

/// Go `TestTiFlashFailTruncatePartition`.
#[test]
fn test_tiflash_fail_truncate_partition() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, _tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("set @@global.tidb_ddl_error_count_limit = 3");
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflash");
    tk.must_exec("create table ddltiflash(i int not null, s varchar(255)) partition by range (i) (partition p0 values less than (10), partition p1 values less than (20))");
    tk.must_exec("alter table ddltiflash set tiflash replica 1");

    let _fail = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/FailTiFlashTruncatePartition",
        "return",
    );
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE_PARTITION_TABLE);

    tk.must_exec("insert into ddltiflash values(1, 'abc'), (11, 'def')");
    tk.must_get_err_msg(
        "alter table ddltiflash truncate partition p1",
        "[ddl:-1]DDL job rollback, error msg: enforced error",
    );
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE_PARTITION_TABLE);
    check_table_available_with_table_name(&tk, 1, &[], "test", "ddltiflash");
}

/// Go `TestTiFlashDropPartition`: drop partition shall not block.
#[test]
fn test_tiflash_drop_partition() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, _tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflash");
    tk.must_exec("create table ddltiflash(i int not null, s varchar(255)) partition by range (i) (partition p0 values less than (10), partition p1 values less than (20))");
    tk.must_exec("alter table ddltiflash set tiflash replica 1");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE_PARTITION_TABLE);
    check_table_available_with_table_name(&tk, 1, &[], "test", "ddltiflash");
    tk.must_exec("alter table ddltiflash drop partition p1");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE_PARTITION_TABLE * 5);
    check_table_available_with_table_name(&tk, 1, &[], "test", "ddltiflash");
}

/// Go `TestTiFlashTruncateTable`.
#[test]
fn test_tiflash_truncate_table() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, _tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflashp");
    tk.must_exec("create table ddltiflashp(z int not null) partition by range (z) (partition p0 values less than (10), partition p1 values less than (20))");
    tk.must_exec("alter table ddltiflashp set tiflash replica 1");

    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE_PARTITION_TABLE);
    // Should get schema right now
    tk.must_exec("truncate table ddltiflashp");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE_PARTITION_TABLE);
    check_table_available_with_table_name(&tk, 1, &[], "test", "ddltiflashp");
    tk.must_exec("drop table if exists ddltiflash2");
    tk.must_exec("create table ddltiflash2(z int)");
    tk.must_exec("alter table ddltiflash2 set tiflash replica 1");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE);
    // Should get schema right now

    tk.must_exec("truncate table ddltiflash2");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE);
    check_table_available_with_table_name(&tk, 1, &[], "test", "ddltiflash2");
}

/// Go `TestTiFlashMassiveReplicaAvailable`: TiFlash table shall be
/// eventually available, even with lots of small table created.
///
/// Its CREATE TABLEs race the poller's UpdateTiFlashReplicaStatus jobs: a
/// step committed with unistore 1PC once lost a CREATE TABLE to a job that
/// read the version key before the write landed (Go keeps 1PC off unless
/// the store is TiKV).
#[test]
fn test_tiflash_massive_replica_available() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, _tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("use test");
    let table_names: Vec<String> = (0..100).map(|i| format!("ddltiflash{i}")).collect();
    for table in &table_names {
        tk.must_exec(&format!("drop table if exists {table}"));
        tk.must_exec(&format!("create table {table}(z int)"));
        tk.must_exec(&format!("alter table {table} set tiflash replica 1"));
    }
    wait_tables_available_with_table_name(
        &tk,
        1,
        &[],
        "test",
        &table_names,
        Duration::from_secs(30),
    );
}

/// Go `tableReplicaWithTableName`.
fn table_replica_with_table_name(
    tk: &TestKit,
    db: &str,
    table: &str,
) -> Option<tidb_model::TiFlashReplicaInfo> {
    table_meta(tk, db, table)
        .tiflash_replica
        .as_ref()
        .map(|replica| replica.read().clone())
}

/// Go `require.Eventually(condition, timeout, tick)`.
fn eventually(timeout: Duration, tick: Duration, mut condition: impl FnMut() -> bool) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if condition() {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(tick);
    }
}

/// Go `require.Never(condition, waitFor, tick)`: whether it held at some tick.
fn ever(wait_for: Duration, tick: Duration, condition: impl FnMut() -> bool) -> bool {
    eventually(wait_for, tick, condition)
}

/// Go `waitTableReplicaStateWithTableName`.
fn wait_table_replica_state_with_table_name(
    tk: &TestKit,
    db: &str,
    table: &str,
    available: bool,
    timeout: Duration,
) {
    assert!(
        eventually(timeout, poll_tiflash_interval() / 2, || {
            table_replica_with_table_name(tk, db, table)
                .is_some_and(|replica| replica.available == available)
        }),
        "{db}.{table}'s replica never became available={available}"
    );
    let replica = table_replica_with_table_name(tk, db, table).expect("a TiFlash replica");
    assert_eq!(replica.available, available);
}

/// The PD timestamp `tk` begins a transaction at (Go
/// `tk.Session().GetStore().GetOracle().GetTimestamp`).
fn oracle_timestamp(tk: &mut TestKit) -> u64 {
    tk.must_exec("begin");
    let ts = tk.must_query("select @@tidb_current_ts").rows()[0][0]
        .parse()
        .unwrap();
    tk.must_exec("rollback");
    ts
}

/// Go `oracle.GetTimeFromTS(ts).Format(types.TimeFSPFormat)`.
fn ts_time_fsp_format(ts: u64) -> String {
    use chrono::TimeZone;
    let physical = i64::try_from(ts >> 18).unwrap();
    let time = chrono::Local.timestamp_millis_opt(physical).unwrap();
    let micros = time.timestamp_subsec_micros();
    let mut formatted = time.format("%Y-%m-%d %H:%M:%S").to_string();
    if micros != 0 {
        let fraction = format!("{micros:06}");
        formatted.push('.');
        formatted.push_str(fraction.trim_end_matches('0'));
    }
    formatted
}

/// Go `TestTiFlashFlashbackCluster`.
#[test]
fn test_tiflash_flashback_cluster() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, _tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t");
    tk.must_exec("create table t(a int)");
    tk.must_exec("insert into t values (1), (2), (3)");

    let ts = oracle_timestamp(&mut tk);

    tk.must_exec("alter table t set tiflash replica 1");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE);
    check_table_available_with_table_name(&tk, 1, &[], "test", "t");

    let inject_safe_ts = ((ts >> 18) + 10_000) << 18;
    let _flashback = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest",
        "return(true)",
    );
    let _safe_ts = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
        &format!("return({inject_safe_ts})"),
    );

    change_gc_safe_point(
        &mut tk,
        chrono::Local::now() - chrono::Duration::seconds(10),
        "true",
        "10m0s",
    );
    let at = ts_time_fsp_format(ts);
    let error_msg = format!(
        "[ddl:-1]Detected unsupported DDL job type(set tiflash replica) during [{at}, now), can't do flashback"
    );
    tk.must_get_err_msg(
        &format!("flashback cluster to timestamp '{at}'"),
        &error_msg,
    );
    change_gc_safe_point(&mut tk, chrono::Local::now(), "true", "10m0s");
}

/// Go `TestSetPlacementRuleFail`.
#[test]
fn test_set_placement_rule_fail() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflash");
    tk.must_exec("create table ddltiflash(z int)");
    tiflash.pd_switch(false);
    tk.must_exec("alter table ddltiflash set tiflash replica 1");
    let meta = table_meta(&tk, "test", "ddltiflash");
    let expect_rule = make_new_rule(meta.id, 1, &[]);
    let res = tiflash.check_placement_rule(&expect_rule);
    tiflash.pd_switch(true);
    assert!(!res);
}

/// Go `TestTiFlashBackoffer`: the standalone backoffer.
#[test]
fn test_tiflash_backoffer() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    use tidb_ddl::tiflash_replica_manager::{PollTiFlashBackoffContext, TiFlashTick};
    let max_tick: TiFlashTick = 10.0;
    let rate: TiFlashTick = 1.5;
    let c = 2;
    let mut backoff = PollTiFlashBackoffContext::new(1.0, max_tick, c, rate).unwrap();
    let must_not_grow = |backoff: &mut PollTiFlashBackoffContext, id: i64| {
        let e = backoff.get(id).expect("in the pool").clone();
        let (growed, ok, total) = backoff.tick(id);
        assert!(ok);
        assert!(!growed);
        let after = backoff.get(id).unwrap();
        assert_eq!(after.threshold, e.threshold);
        assert_eq!(after.counter, e.counter + 1);
        assert_eq!(total, e.total_counter + 1);
    };
    let must_grow = |backoff: &mut PollTiFlashBackoffContext, id: i64| {
        let e = backoff.get(id).expect("in the pool").clone();
        let (growed, ok, total) = backoff.tick(id);
        assert!(ok);
        assert!(growed);
        let after = backoff.get(id).unwrap();
        assert_eq!(after.threshold, rate * e.threshold);
        assert_eq!(after.counter, 1);
        assert_eq!(total, e.total_counter + 1);
    };
    // Test grow
    assert!(backoff.put(1));
    assert!(!backoff.get(1).unwrap().need_grow());
    must_not_grow(&mut backoff, 1); // 0;1 -> 1;1
    must_grow(&mut backoff, 1); // 1;1 -> 0;1.5 -> 1;1.5
    must_grow(&mut backoff, 1); // 1;1.5 -> 0;2.25 -> 1;2.25
    must_not_grow(&mut backoff, 1); // 1;2.25 -> 2;2.25
    must_grow(&mut backoff, 1); // 2;2.25 -> 0;3.375 -> 1;3.375
    must_not_grow(&mut backoff, 1); // 1;3.375 -> 2;3.375
    must_not_grow(&mut backoff, 1); // 2;3.375 -> 3;3.375
    must_grow(&mut backoff, 1); // 3;3.375 -> 0;5.0625
    assert_eq!(backoff.get(1).unwrap().total_counter, 8);

    // Test converge
    backoff.put(2);
    for _ in 0..20 {
        backoff.tick(2);
    }
    assert_eq!(backoff.get(2).unwrap().threshold, max_tick);
    assert_eq!(backoff.get(2).unwrap().total_counter, 20);

    // Test context
    assert!(!backoff.put(3));
    let (_, ok, _) = backoff.tick(3);
    assert!(!ok);

    assert!(backoff.remove(1));
    assert!(!backoff.remove(1));
    assert_eq!(backoff.len(), 1);

    // Test error context
    assert!(PollTiFlashBackoffContext::new(0.5, 1.0, 1, 1.0).is_err());
    assert!(PollTiFlashBackoffContext::new(10.0, 1.0, 1, 1.0).is_err());
    assert!(PollTiFlashBackoffContext::new(1.0, 10.0, 0, 1.0).is_err());
    assert!(PollTiFlashBackoffContext::new(1.0, 10.0, 1, 0.5).is_err());
    assert!(PollTiFlashBackoffContext::new(1.0, 10.0, 1, -1.0).is_err());
}

/// Go `TestTiFlashBackoff`: the backoffer in TiFlash.
#[test]
fn test_tiflash_backoff() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflash");
    tk.must_exec("create table ddltiflash(z int)");

    // Hold the mocked TiFlash sync status unavailable while polling is paused so the
    // backoff path is exercised without relying on failpoint instrumentation.
    tk.session().set_tiflash_poll_for_test(false);
    tk.must_exec("alter table ddltiflash set tiflash replica 1");
    let meta = table_meta(&tk, "test", "ddltiflash");
    tiflash.reset_sync_status(meta.id, false);
    tk.session().set_tiflash_poll_for_test(true);

    // 1, 1.5, 2.25, 3.375, 5.5625
    // (1), 1, 1, 2, 3, 5
    std::thread::sleep(poll_tiflash_interval() * 5);
    assert!(
        !table_replica_with_table_name(&tk, "test", "ddltiflash")
            .unwrap()
            .available
    );

    tiflash.reset_sync_status(meta.id, true);
    wait_tables_available_with_table_name(
        &tk,
        1,
        &[],
        "test",
        &["ddltiflash".to_owned()],
        poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 10,
    );
    // Availability alone is not enough here: the poller keeps scheduling available
    // tables for post-availability progress refreshes on later ticks. First prove one
    // such refresh still happens after the table becomes available.
    tidb_domain_infosync::tiflash_manager::update_tiflash_progress_cache(meta.id, 0.0);
    assert!(eventually(
        poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 10,
        poll_tiflash_interval() / 2,
        || {
            tidb_domain_infosync::tiflash_manager::get_tiflash_progress_from_cache(meta.id)
                == Some(1.0)
        }
    ));
    // Then stop future polling and prove no in-flight or later refresh can still
    // reach the progress cache before teardown closes the mock status server.
    tk.session().set_tiflash_poll_for_test(false);
    // A pass already running when the switch flips may still refresh once.
    std::thread::sleep(poll_tiflash_interval());
    tidb_domain_infosync::tiflash_manager::update_tiflash_progress_cache(meta.id, 0.0);
    assert!(!ever(
        poll_tiflash_interval() * 2,
        poll_tiflash_interval() / 5,
        || {
            tidb_domain_infosync::tiflash_manager::get_tiflash_progress_from_cache(meta.id)
                == Some(1.0)
        }
    ));
}

/// Go `TestAlterDatabaseBasic`.
#[test]
fn test_alter_database_basic() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, _tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("drop database if exists tiflash_ddl");
    tk.must_exec("create database tiflash_ddl");
    tk.must_exec("create table tiflash_ddl.ddltiflash(z int)");
    tk.must_exec("create table tiflash_ddl.ddltiflash2(z int)");
    // ALTER DATABASE can override previous ALTER TABLE.
    tk.must_exec("alter table tiflash_ddl.ddltiflash set tiflash replica 1");
    tk.must_exec("alter database tiflash_ddl set tiflash replica 2");
    tk.check_last_message("In total 2 tables: 2 succeed, 0 failed, 0 skipped");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 2);
    check_table_available_with_table_name(&tk, 2, &[], "tiflash_ddl", "ddltiflash");
    check_table_available_with_table_name(&tk, 2, &[], "tiflash_ddl", "ddltiflash2");

    // Skip already set TiFlash tables.
    tk.must_exec("alter database tiflash_ddl set tiflash replica 2");
    tk.check_last_message("In total 2 tables: 0 succeed, 0 failed, 2 skipped");
    check_table_available_with_table_name(&tk, 2, &[], "tiflash_ddl", "ddltiflash");
    check_table_available_with_table_name(&tk, 2, &[], "tiflash_ddl", "ddltiflash2");

    // There is no existing database.
    tk.must_exec("drop database if exists tiflash_ddl_missing");
    tk.must_get_err_msg(
        "alter database tiflash_ddl_missing set tiflash replica 2",
        "[schema:1049]Unknown database 'tiflash_ddl_missing'",
    );

    // There is no table in database
    tk.must_exec("drop database if exists tiflash_ddl_empty");
    tk.must_exec("create database tiflash_ddl_empty");
    tk.must_get_err_msg(
        "alter database tiflash_ddl_empty set tiflash replica 2",
        "[schema:1049]Empty database 'tiflash_ddl_empty'",
    );

    // There is less TiFlash store
    tk.must_get_err_msg(
        "alter database tiflash_ddl set tiflash replica 3",
        "the tiflash replica count: 3 should be less than the total tiflash server count: 2",
    );

    // Test Issue #51990, alter database skip set tiflash replica on sequence and view.
    tk.must_exec("create database tiflash_ddl_skip;");
    tk.must_exec("use tiflash_ddl_skip");
    tk.must_exec("create table t (id int);");
    tk.must_exec("create sequence t_seq;");
    tk.must_exec("create view t_view as select id from t;");
    tk.must_exec("create global temporary table t_temp (id int) on commit delete rows;");
    tk.must_exec("alter database tiflash_ddl_skip set tiflash replica 1;");
    tk.check_last_message("In total 4 tables: 1 succeed, 0 failed, 3 skipped");
    tk.must_query("show warnings;").sort().check([
        "Note 1347 'tiflash_ddl_skip.t_seq' is not BASE TABLE",
        "Note 1347 'tiflash_ddl_skip.t_view' is not BASE TABLE",
        "Note 8006 `set TiFlash replica` is unsupported on temporary tables.",
    ]);
}

/// Go `execWithTimeout`: runs `sql`; past `to`, ends the batch through
/// `BatchAddTiFlashSendDone` and waits for it. Whether it timed out, and
/// the statement's error.
fn exec_with_timeout(
    tk: &mut TestKit,
    to: Duration,
    sql: &str,
) -> (bool, Option<tidb_terror::MysqlError>) {
    std::thread::scope(|scope| {
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        scope.spawn(move || {
            let error = tk.exec(sql).err();
            let _ = done_tx.send(error);
        });
        match done_rx.recv_timeout(to) {
            // Exit normally
            Ok(error) => (false, error),
            Err(_) => {
                // Exceed given timeout
                let _done = tidb_failpoint::enable_for_test(
                    "github.com/pingcap/tidb/pkg/ddl/BatchAddTiFlashSendDone",
                    "return(true)",
                );
                (true, done_rx.recv().expect("the statement ends"))
            }
        }
    })
}

/// Go `TestTiFlashBatchRateLimiter`.
#[test]
fn test_tiflash_batch_rate_limiter() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, _tiflash) = TestKit::new_with_tiflash_context();
    let threshold = 2;
    tk.must_exec("create database tiflash_ddl_limit");
    tk.must_exec(&format!(
        "set SESSION tidb_batch_pending_tiflash_count={threshold}"
    ));
    for i in 0..threshold {
        tk.must_exec(&format!("create table tiflash_ddl_limit.t{i}(z int)"));
    }
    let _unavailable = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/PollTiFlashReplicaStatusReplaceCurAvailableValue",
        "return(false)",
    );

    tk.must_exec("alter database tiflash_ddl_limit set tiflash replica 1");
    tk.must_exec(&format!(
        "create table tiflash_ddl_limit.t{threshold}(z int)"
    ));
    // The following statement shall fail, because it reaches limit
    let (time_out, error) = exec_with_timeout(
        &mut tk,
        Duration::from_secs(1),
        "alter database tiflash_ddl_limit set tiflash replica 1",
    );
    assert!(error.is_none(), "{error:?}");
    assert!(time_out);

    // There must be one table with no TiFlashReplica.
    let check = |tk: &TestKit, expected: usize, total: usize| {
        let cnt = (0..total)
            .filter(|i| {
                table_meta(tk, "tiflash_ddl_limit", &format!("t{i}"))
                    .tiflash_replica
                    .is_some()
            })
            .count();
        assert_eq!(cnt, expected);
    };
    check(&tk, 2, 3);

    // If we exec in another session, it will not trigger limit. Since DefTiDBBatchPendingTiFlashCount is more than 3.
    let mut tk2 = tk.new_tk();
    tk2.must_exec("alter database tiflash_ddl_limit set tiflash replica 1");
    check(&tk, 3, 3);

    let loop_count = 3;
    let _fast_fail = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/FastFailCheckTiFlashPendingTables",
        &format!("return({loop_count})"),
    );
    // We will force trigger its DDL to update schema cache.
    tk.must_exec(&format!(
        "create table tiflash_ddl_limit.t{}(z int)",
        threshold + 1
    ));
    let (time_out, error) = exec_with_timeout(
        &mut tk,
        Duration::from_millis(200 * (loop_count + 1)),
        "alter database tiflash_ddl_limit set tiflash replica 1",
    );
    assert!(error.is_none(), "{error:?}");
    assert!(!time_out);
    check(&tk, 4, 4);

    // However, forceCheck is true, so we will still enter try loop.
    tk.must_exec(&format!(
        "create table tiflash_ddl_limit.t{}(z int)",
        threshold + 2
    ));
    let (time_out, error) = exec_with_timeout(
        &mut tk,
        Duration::from_millis(200),
        "alter database tiflash_ddl_limit set tiflash replica 1",
    );
    assert!(error.is_none(), "{error:?}");
    assert!(time_out);
    check(&tk, 4, 5);

    // Retrigger. (Go closes the session from another goroutine while the
    // batch runs; `Session.Close` does not interrupt a running statement, so
    // the batch completes the same either way.)
    let (time_out, error) = exec_with_timeout(
        &mut tk,
        Duration::from_secs(2),
        "alter database tiflash_ddl_limit set tiflash replica 1",
    );
    assert!(error.is_none(), "{error:?}");
    assert!(!time_out);
    check(&tk, 5, 5);
}

/// Go `TestTiFlashBatchKill`.
#[test]
fn test_tiflash_batch_kill() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, _tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("create database tiflash_ddl_limit");
    tk.must_exec("set SESSION tidb_batch_pending_tiflash_count=0");
    tk.must_exec("create table tiflash_ddl_limit.t0(z int)");

    let killer = tk.session().sql_killer();
    let wg = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        killer.send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);
    });

    let _fast_fail = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/FastFailCheckTiFlashPendingTables",
        "return(2)",
    );
    let (time_out, error) = exec_with_timeout(
        &mut tk,
        Duration::from_secs(2000),
        "alter database tiflash_ddl_limit set tiflash replica 1",
    );
    let error = error.expect("the batch is interrupted");
    assert!(
        error
            .error_string()
            .contains("[executor:1317]Query execution was interrupted"),
        "{}",
        error.error_string()
    );
    assert!(!time_out);
    wg.join().unwrap();
}

/// Go `TestTiFlashBatchUnsupported`.
#[test]
fn test_tiflash_batch_unsupported() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, _tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("create database tiflash_ddl_view");
    tk.must_exec("create table tiflash_ddl_view.t(z int)");
    tk.must_exec("insert into tiflash_ddl_view.t values (1)");
    tk.must_exec("CREATE VIEW tiflash_ddl_view.v AS select * from tiflash_ddl_view.t");
    tk.must_exec("alter database tiflash_ddl_view set tiflash replica 1");
    tk.check_last_message("In total 2 tables: 1 succeed, 0 failed, 1 skipped");
    tk.must_get_err_code(
        "alter database information_schema set tiflash replica 1",
        8200,
    );
}

fn must_exist(tid: i64) {
    assert!(
        tidb_domain_infosync::tiflash_manager::get_tiflash_progress_from_cache(tid).is_some(),
        "{tid}'s progress is cached"
    );
}

fn must_absent(tid: i64) {
    assert!(
        tidb_domain_infosync::tiflash_manager::get_tiflash_progress_from_cache(tid).is_none(),
        "{tid}'s progress is not cached"
    );
}

/// Go `TestTiFlashProgress`.
#[test]
fn test_tiflash_progress() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    use tidb_domain_infosync::tiflash_manager::{
        delete_tiflash_table_sync_progress, update_tiflash_progress_cache,
    };
    let (mut tk, tiflash) = TestKit::new_with_tiflash_context();
    tiflash.set_not_available(true);
    tk.must_exec("create database tiflash_d");
    tk.must_exec("create table tiflash_d.t(z int)");
    tk.must_exec("alter table tiflash_d.t set tiflash replica 1");
    let meta = table_meta(&tk, "tiflash_d", "t");
    update_tiflash_progress_cache(meta.id, 5.0);
    must_exist(meta.id);
    delete_tiflash_table_sync_progress(&meta);
    must_absent(meta.id);

    update_tiflash_progress_cache(meta.id, 5.0);
    tk.must_exec("truncate table tiflash_d.t");
    must_absent(meta.id);

    let meta = table_meta(&tk, "tiflash_d", "t");
    update_tiflash_progress_cache(meta.id, 5.0);
    tk.must_exec("alter table tiflash_d.t set tiflash replica 0");
    must_absent(meta.id);
    tk.must_exec("alter table tiflash_d.t set tiflash replica 1");

    let meta = table_meta(&tk, "tiflash_d", "t");
    update_tiflash_progress_cache(meta.id, 5.0);
    tk.must_exec("drop table tiflash_d.t");
    must_absent(meta.id);

    std::thread::sleep(Duration::from_millis(100));
}

/// Go `TestTiFlashProgressForPartitionTable`.
#[test]
fn test_tiflash_progress_for_partition_table() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    use tidb_domain_infosync::tiflash_manager::{
        delete_tiflash_table_sync_progress, update_tiflash_progress_cache,
    };
    let (mut tk, tiflash) = TestKit::new_with_tiflash_context();
    tiflash.set_not_available(true);
    tk.must_exec("create database tiflash_d");
    tk.must_exec("create table tiflash_d.t(z int) PARTITION BY RANGE(z) (PARTITION p0 VALUES LESS THAN (10))");
    tk.must_exec("alter table tiflash_d.t set tiflash replica 1");
    let first_partition = |tk: &TestKit| {
        table_meta(tk, "tiflash_d", "t")
            .partition
            .as_ref()
            .unwrap()
            .read()
            .definitions
            .snapshot()[0]
            .id
    };
    let meta = table_meta(&tk, "tiflash_d", "t");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE);
    let p0 = first_partition(&tk);
    must_exist(p0);
    delete_tiflash_table_sync_progress(&meta);
    must_absent(p0);

    update_tiflash_progress_cache(p0, 5.0);
    tk.must_exec("truncate table tiflash_d.t");
    must_absent(p0);

    let p0 = first_partition(&tk);
    update_tiflash_progress_cache(p0, 5.0);
    tk.must_exec("alter table tiflash_d.t set tiflash replica 0");
    must_absent(p0);
    tk.must_exec("alter table tiflash_d.t set tiflash replica 1");

    let p0 = first_partition(&tk);
    update_tiflash_progress_cache(p0, 5.0);
    tk.must_exec("drop table tiflash_d.t");
    must_absent(p0);

    std::thread::sleep(Duration::from_millis(100));
}

/// Go `TestTiFlashGroupIndexWhenStartup`.
#[test]
fn test_tiflash_group_index_when_startup() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (_tk, tiflash) = TestKit::new_with_tiflash_context();
    let timeout = std::time::Instant::now() + Duration::from_secs(10);
    let mut err_msg = "time out";
    while std::time::Instant::now() < timeout {
        std::thread::sleep(Duration::from_millis(100));
        if tiflash.get_rule_group_index() != 0 {
            err_msg = "invalid group index";
            break;
        }
    }
    assert_eq!(
        tiflash.get_rule_group_index(),
        tidb_placement::RULE_INDEX_TIFLASH,
        "{err_msg}"
    );
    assert!(tiflash.get_rule_group_index() > tidb_placement::RULE_INDEX_TABLE);
    assert!(tiflash.get_rule_group_index() > tidb_placement::RULE_INDEX_PARTITION);
}

/// Go `TestTiFlashFailureProgressAfterAvailable`: a progress refresh over
/// an unreachable TiFlash ends.
#[test]
fn test_tiflash_failure_progress_after_available() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    use tidb_ddl::tiflash_replica_manager::{
        poll_available_table_progress, AvailableTableID, TiFlashManagementContext,
    };
    let (mut tk, tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflash");
    tk.must_exec("create table ddltiflash(z int)");
    tk.must_exec("alter table ddltiflash set tiflash replica 1");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 3);
    check_table_available(&tk, 1, &[]);

    let meta = table_meta(&tk, "test", "ddltiflash");
    tiflash.set_network_error(true);
    let mut poll_tiflash_context = TiFlashManagementContext::new().unwrap();
    poll_tiflash_context
        .updating_progress_tables
        .push_back(AvailableTableID {
            id: meta.id,
            is_partition: false,
        });
    let schemas = tk.info_schema();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let wg = std::thread::spawn(move || {
        poll_available_table_progress(&schemas, &mut poll_tiflash_context);
        let _ = done_tx.send(());
    });
    std::thread::sleep(poll_tiflash_interval());
    done_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("DDL can't finish");
    wg.join().unwrap();
    tiflash.set_network_error(false);
}

/// Go `TestTiFlashProgressAfterAvailable`.
#[test]
fn test_tiflash_progress_after_available() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflash");
    tk.must_exec("create table ddltiflash(z int)");
    tk.must_exec("alter table ddltiflash set tiflash replica 1");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 3);
    check_table_available(&tk, 1, &[]);

    let meta = table_meta(&tk, "test", "ddltiflash");
    // after available, progress should can be updated.
    tiflash.reset_sync_status(meta.id, false);
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 3);
    assert_eq!(
        tidb_domain_infosync::tiflash_manager::get_tiflash_progress_from_cache(meta.id),
        Some(0.0)
    );

    tiflash.reset_sync_status(meta.id, true);
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 3);
    assert_eq!(
        tidb_domain_infosync::tiflash_manager::get_tiflash_progress_from_cache(meta.id),
        Some(1.0)
    );
}

/// Go `TestTiFlashProgressAfterAvailableForPartitionTable`.
#[test]
fn test_tiflash_progress_after_available_for_partition_table() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflash");
    tk.must_exec(
        "create table ddltiflash(z int) PARTITION BY RANGE(z) (PARTITION p0 VALUES LESS THAN (10))",
    );
    tk.must_exec("alter table ddltiflash set tiflash replica 1");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 3);
    check_table_available(&tk, 1, &[]);

    let meta = table_meta(&tk, "test", "ddltiflash");
    let p0 = meta
        .partition
        .as_ref()
        .unwrap()
        .read()
        .definitions
        .snapshot()[0]
        .id;
    // after available, progress should can be updated.
    tiflash.reset_sync_status(p0, false);
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 3);
    assert_eq!(
        tidb_domain_infosync::tiflash_manager::get_tiflash_progress_from_cache(p0),
        Some(0.0)
    );

    tiflash.reset_sync_status(p0, true);
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 3);
    assert_eq!(
        tidb_domain_infosync::tiflash_manager::get_tiflash_progress_from_cache(p0),
        Some(1.0)
    );
}

/// Go `TestTiFlashProgressCache`.
#[test]
fn test_tiflash_progress_cache() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, _tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflash");
    tk.must_exec("create table ddltiflash(z int)");
    tk.must_exec("alter table ddltiflash set tiflash replica 1");
    wait_tables_available_with_table_name(
        &tk,
        1,
        &[],
        "test",
        &["ddltiflash".to_owned()],
        poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 10,
    );

    let meta = table_meta(&tk, "test", "ddltiflash");
    tidb_domain_infosync::tiflash_manager::update_tiflash_progress_cache(meta.id, 0.0);
    // after available, it will still update progress cache.
    assert!(eventually(
        poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 10,
        poll_tiflash_interval() / 2,
        || {
            tidb_domain_infosync::tiflash_manager::get_tiflash_progress_from_cache(meta.id)
                == Some(1.0)
        }
    ));
    assert_eq!(
        tidb_domain_infosync::tiflash_manager::get_tiflash_progress_from_cache(meta.id),
        Some(1.0)
    );
}

/// Go `TestTiFlashProgressAvailableList`.
#[test]
fn test_tiflash_progress_available_list() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, tiflash) = TestKit::new_with_tiflash_context();
    let table_count = 8;
    let table_names: Vec<String> = (0..table_count).map(|i| format!("ddltiflash{i}")).collect();
    tk.must_exec("use test");
    for name in &table_names {
        tk.must_exec(&format!("drop table if exists {name}"));
        tk.must_exec(&format!("create table {name}(z int)"));
        tk.must_exec(&format!("alter table {name} set tiflash replica 1"));
    }
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 3);
    for name in &table_names {
        check_table_available_with_table_name(&tk, 1, &[], "test", name);
    }

    // After available, reset TiFlash sync status.
    let ids: Vec<i64> = table_names
        .iter()
        .map(|name| table_meta(&tk, "test", name).id)
        .collect();
    for id in &ids {
        tiflash.reset_sync_status(*id, false);
    }
    let _max_count = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/PollAvailableTableProgressMaxCount",
        "return(2)",
    );

    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE);
    let updated = || {
        ids.iter()
            .filter(|id| {
                let progress =
                    tidb_domain_infosync::tiflash_manager::get_tiflash_progress_from_cache(**id);
                assert!(progress.is_some());
                progress == Some(0.0)
            })
            .count()
    };
    // Not all table have updated progress
    let updated_table_count = updated();
    assert_ne!(updated_table_count, table_count);
    assert_ne!(updated_table_count, 0);
    for _ in 0..table_count {
        std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE);
    }
    // All table have updated progress
    assert_eq!(updated(), table_count);
}

/// Go `TestTiFlashAvailableAfterResetReplica`.
#[test]
fn test_tiflash_available_after_reset_replica() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, _tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflash");
    tk.must_exec("create table ddltiflash(z int)");
    tk.must_exec("alter table ddltiflash set tiflash replica 1");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 3);
    check_table_available(&tk, 1, &[]);

    let _store_count = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount",
        "return(true)",
    );

    tk.must_exec("alter table ddltiflash set tiflash replica 2");
    check_table_available(&tk, 2, &[]);

    tk.must_exec("alter table ddltiflash set tiflash replica 0");
    assert!(table_meta(&tk, "test", "ddltiflash")
        .tiflash_replica
        .is_none());
}

/// Go `TestTiFlashPartitionNotAvailable`.
#[test]
fn test_tiflash_partition_not_available() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, tiflash) = TestKit::new_with_tiflash_context();
    let transition_timeout = poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 6;
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflash");
    tk.must_exec(
        "create table ddltiflash(z int) PARTITION BY RANGE(z) (PARTITION p0 VALUES LESS THAN (10))",
    );

    let meta = table_meta(&tk, "test", "ddltiflash");
    let p0 = meta
        .partition
        .as_ref()
        .unwrap()
        .read()
        .definitions
        .snapshot()[0]
        .id;

    tk.must_exec("alter table ddltiflash set tiflash replica 1");
    tiflash.reset_sync_status(p0, false);
    wait_table_replica_state_with_table_name(&tk, "test", "ddltiflash", false, transition_timeout);

    tiflash.reset_sync_status(p0, true);
    wait_table_replica_state_with_table_name(&tk, "test", "ddltiflash", true, transition_timeout);

    tiflash.reset_sync_status(p0, false);
    assert!(!ever(
        poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 3,
        poll_tiflash_interval() / 2,
        || {
            table_replica_with_table_name(&tk, "test", "ddltiflash")
                .is_none_or(|replica| !replica.available)
        }
    ));
    check_table_available(&tk, 1, &[]);
}

/// Go `TestTiFlashAvailableAfterAddPartition`.
#[test]
fn test_tiflash_available_after_add_partition() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, _tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflash");
    tk.must_exec(
        "create table ddltiflash(z int) PARTITION BY RANGE(z) (PARTITION p0 VALUES LESS THAN (10))",
    );
    tk.must_exec("alter table ddltiflash set tiflash replica 1");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 3);
    check_table_available(&tk, 1, &[]);

    // still available after adding partition.
    let _sleep = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/sleepBeforeReplicaOnly",
        "return(2)",
    );
    let _wait = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/waitForAddPartition",
        "return(3)",
    );
    let _unavailable = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/PollTiFlashReplicaStatusReplaceCurAvailableValue",
        "return(false)",
    );
    tk.must_exec("ALTER TABLE ddltiflash ADD PARTITION (PARTITION pn VALUES LESS THAN (20))");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 3);
    check_table_available(&tk, 1, &[]);
    let meta = table_meta(&tk, "test", "ddltiflash");
    let partition = meta
        .partition
        .as_ref()
        .expect("a partitioned table")
        .read()
        .clone();
    assert_eq!(partition.definitions.snapshot().len(), 2);
}

/// Go `TestTiFlashAvailableAfterDownOneStore`.
#[test]
fn test_tiflash_available_after_down_one_store() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, _tiflash) = TestKit::new_with_tiflash_context();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflash");
    tk.must_exec(
        "create table ddltiflash(z int) PARTITION BY RANGE(z) (PARTITION p0 VALUES LESS THAN (10))",
    );
    let _ddl_down = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/OneTiFlashStoreDown",
        "return",
    );
    let _infosync_down = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/domain/infosync/OneTiFlashStoreDown",
        "return",
    );

    tk.must_exec("alter table ddltiflash set tiflash replica 1");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 3);
    check_table_available(&tk, 1, &[]);
}
