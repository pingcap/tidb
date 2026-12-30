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

//! DDL statements that meet another statement: a job queued behind one that
//! changes the same table, a step another session cancels or pauses, and the
//! table locks a refused or dead holder leaves. The answers are Go's
//! (`pkg/ddl/executor.go`, `pkg/ddl/partition.go`, `pkg/ddl/job_worker.go`).

use std::sync::atomic::AtomicBool;

use super::sql_kit::*;
use super::*;

const BEFORE_STEP: &str = "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep";

/// `answer`, for a statement without rows: "OK" or its error.
fn outcome(tk: &mut Session, sql: &str) -> String {
    let answer = answer(tk, sql);
    if answer.is_empty() { "OK".to_owned() } else { answer }
}

/// Runs `first`, and `second` in another session so that it is admitted
/// against the schema before `first` and its job runs after. Answers both,
/// with the second session.
fn queued_behind(stack: &UnistoreClusterStack, setup: &[&str], first: &str, second: &str) -> (String, String, Session) {
    queued_behind_step(stack, setup, |_| true, first, second)
}

/// The same, with `second` admitted once a job's next step is one of `step`.
fn queued_behind_step(
    stack: &UnistoreClusterStack,
    setup: &[&str],
    step: fn(&tidb_model::Job) -> bool,
    first: &str,
    second: &str,
) -> (String, String, Session) {
    let mut tk = session(stack, 1001);
    exec_all(&mut tk, &["set tidb_enable_exchange_partition = on"]);
    exec_all(&mut tk, setup);
    let later = Arc::new(tidb_goruntime::sync::Mutex::new(None));
    let started = AtomicBool::new(false);
    let hook = tidb_failpoint::enable_call_for_test(BEFORE_STEP, {
        let (later, factory, second) = (Arc::clone(&later), stack.factory.clone(), second.to_owned());
        move |job| {
            let job = job.downcast_ref::<tidb_model::Job>().expect("the failpoint passes the job");
            if !step(job) || started.swap(true, Ordering::SeqCst) {
                return;
            }
            let mut other = factory.open_session(session_context(1002)).expect("session opens");
            rows(&mut other, "use test");
            let mut observer = factory.open_session(session_context(1003)).expect("session opens");
            let second = second.clone();
            *later.lock().unwrap() = Some(std::thread::spawn(move || (outcome(&mut other, &second), other)));
            tidb_goruntime::testify::eventuallyf(|| {
                answer(&mut observer, "select count(*) from mysql.tidb_ddl_job") == "2"
            }, Duration::from_secs(30), Duration::from_millis(20), "the second job was never queued");
        }
    });
    let first = outcome(&mut tk, first);
    let later = later.lock().unwrap().take().expect("the first job ran");
    let (second, other) = later.join().expect("the second statement ends");
    drop(hook);
    (first, second, other)
}

/// Go `validateReorganizePartition`: the owner checks the new definitions
/// against the partitions the table has by then.
#[test]
fn reorganize_partition_checks_the_partitions_of_its_turn() {
    for (create, add, reorganize, error) in [
        (
            "create table t(a int,b int) partition by range(a) (partition p0 values less than (10), partition p1 values less than (20))",
            "alter table t add partition (partition p2 values less than (25))",
            "alter table t reorganize partition p1 into (partition p1a values less than (15), partition p1b values less than (30))",
            "ERR 1493 VALUES LESS THAN value must be strictly increasing for each partition",
        ),
        (
            "create table t(a int,b int) partition by list(a) (partition p0 values in (1,2), partition p1 values in (3,4))",
            "alter table t add partition (partition p2 values in (5,6))",
            "alter table t reorganize partition p1 into (partition p1a values in (3,4,5))",
            "ERR 1495 Multiple definition of same constant in list partitioning",
        ),
    ] {
        let (stack, _users) = cop_backed_stack();
        let (first, second, mut tk) = queued_behind(&stack, &[create], add, reorganize);
        assert_eq!((first.as_str(), second.as_str()), ("OK", error));
        let names = "select group_concat(partition_name order by partition_ordinal_position) from information_schema.partitions where table_schema='test' and table_name='t'";
        assert_eq!(answer(&mut tk, names), "p0,p1,p2");
    }
}

/// Go `TestCreateConstraintForTable`'s "like during exchange partition resets
/// partition DDL state": a copy made while the source's partition is being
/// exchanged keeps nothing of that job.
#[test]
fn create_like_during_an_exchange_copies_no_running_state() {
    let (stack, _users) = cop_backed_stack();
    let (first, second, mut tk) = queued_behind_step(
        &stack,
        &[
            "set @@global.tidb_enable_check_constraint = 1",
            "create table pt (id int primary key, check (id > 0)) partition by range (id) (partition p0 values less than (10), partition p1 values less than (20))",
            "create table nt (id int primary key, check (id > 0))",
        ],
        |job| {
            job.type_ == tidb_model::ActionType::ACTION_EXCHANGE_TABLE_PARTITION
                && job.schema_state == tidb_model::SchemaState::WRITE_ONLY
        },
        "alter table pt exchange partition p0 with table nt",
        "create table pt_like like pt",
    );
    assert_eq!((first.as_str(), second.as_str()), ("OK", "OK"));
    let table = stack.factory.catalog.get_latest().table_info_by_name("test", "pt_like").expect("the copy").1;
    let table = table.read();
    assert!(table.exchange_partition_info.is_none());
    let partition = table.partition.as_ref().expect("partitioned").read().clone();
    assert_eq!(
        (partition.ddl_state, partition.ddl_action),
        (tidb_model::SchemaState::NONE, tidb_model::ActionType::ACTION_NONE)
    );
    exec_all(&mut tk, &["insert into pt_like values (1), (15)", "admin check table pt_like"]);
}

/// Go `doBatchDeleteTablesRange` writes nothing for no table: the second job
/// finds its partition replaced and has no range to delete.
#[test]
fn truncating_a_partition_twice_at_once_ends_both_jobs() {
    let (stack, _users) = cop_backed_stack();
    let truncate = "alter table z truncate partition p1";
    let (first, second, mut tk) = queued_behind(
        &stack,
        &["create table z(a int,b int,key kb(b)) partition by range(a) (partition p0 values less than (10),partition p1 values less than (20))"],
        truncate,
        truncate,
    );
    assert_eq!((first.as_str(), second.as_str()), ("OK", "OK"));
    assert_eq!(outcome(&mut tk, "alter table z add column c int"), "OK");
}

/// Go `executor.dropTableObject`: an object another session dropped first is
/// one of the missing names, and the rest of the list is still dropped.
#[test]
fn dropping_what_another_session_dropped_first() {
    for (create, drop, second, expected, warnings) in [
        ("create table o1(a int)", "drop table o1", "drop table if exists o1", "OK", "Note|1051|Unknown table 'test.o1'"),
        ("create table o1(a int)", "drop table o1", "drop table o1, o2", "ERR 1051 Unknown table 'test.o1'", ""),
        ("create view o1 as select 1", "drop view o1", "drop view if exists o1", "OK", "Note|1051|Unknown table 'test.o1'"),
        ("create sequence o1", "drop sequence o1", "drop sequence if exists o1", "OK", "Note|4139|Unknown SEQUENCE: 'test.o1'"),
    ] {
        let (stack, _users) = cop_backed_stack();
        let (first, got, mut tk) = queued_behind(&stack, &[create, "create table o2(a int)"], drop, second);
        assert_eq!((first.as_str(), got.as_str()), ("OK", expected), "{second}");
        if expected == "OK" {
            assert_eq!(answer(&mut tk, "show warnings"), warnings, "{second}");
        } else {
            assert_eq!(answer(&mut tk, "show tables like 'o2'"), "", "{second}");
        }
    }
}

/// Go `executor.createIndex` and `executor.AddTablePartitions`: under IF NOT
/// EXISTS, a name another session took first is a note.
#[test]
fn if_not_exists_covers_a_name_taken_first_by_another_session() {
    let range = "create table z(a int,b int) partition by range(a) (partition p0 values less than (10))";
    let index = "create index if not exists ia on z(a)";
    let add_index = "alter table z add index if not exists ia(a)";
    for (create, first, second, warnings) in [
        ("create table z(a int)", index, index, "Note|1061|index already exist ia"),
        ("create table z(a int)", add_index, add_index, "Note|1061|index already exist ia"),
        // `checkAddPartitionValue` comes before the names: a range above the
        // first session's reaches them.
        (
            range,
            "alter table z add partition if not exists (partition p1 values less than (20))",
            "alter table z add partition if not exists (partition p1 values less than (30))",
            "Note|1517|Duplicate partition name p1",
        ),
    ] {
        let (stack, _users) = cop_backed_stack();
        let (got, lost, mut tk) = queued_behind(&stack, &[create], first, second);
        assert_eq!((got.as_str(), lost.as_str()), ("OK", "OK"), "{second}");
        assert_eq!(answer(&mut tk, "show warnings"), warnings, "{second}");
    }
}

/// Go `onDropIndex`: "Drop Index" is refused on a table cached by then.
#[test]
fn drop_index_is_refused_on_a_table_cached_first() {
    let (stack, _users) = cop_backed_stack();
    let (first, second, _tk) =
        queued_behind(&stack, &["create table c(a int, key ia(a))"], "alter table c cache", "alter table c drop index ia");
    assert_eq!((first.as_str(), second.as_str()), ("OK", "ERR 8242 DDL job rollback, error msg: 'Drop Index' is unsupported on cache tables."));
}

/// Go `checkSchemaExistAndCancelNotExistJob` answers for the database, with
/// no name.
#[test]
fn a_job_in_a_database_dropped_first_is_cancelled() {
    let (stack, _users) = cop_backed_stack();
    let (first, second, _tk) = queued_behind(
        &stack,
        &["create database d"],
        "drop database d",
        "alter database d charset utf8mb4 collate utf8mb4_general_ci",
    );
    assert_eq!((first.as_str(), second.as_str()), ("OK", "ERR 1008 Can't drop database ''; database doesn't exist"));
}

/// Go `executor.LockTables`: a LOCK TABLES refused because the database has
/// become read-only leaves the session with the locks it had.
#[test]
fn a_refused_lock_tables_keeps_no_lock() {
    let _fp = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return(true)");
    tidb_config::config_tree::config::update_global(|config| config.enable_table_lock = true);
    let (stack, _users) = cop_backed_stack();
    let (first, second, tk) = queued_behind(
        &stack,
        &["create database d", "create table d.t(a int)"],
        "alter database d read only = 1",
        "lock tables d.t write",
    );
    assert_eq!(first, "OK");
    assert!(second.starts_with("ERR 3989 "), "{second}");
    assert!(tk.get_all_table_locks().is_empty());
}

/// Go `startCleanDeadTableLock`: the locks of a server that is gone are
/// released, those of a live one are not.
#[test]
fn the_table_locks_of_a_dead_server_are_released() {
    tidb_config::config_tree::config::update_global(|config| config.enable_table_lock = true);
    let (stack, _users) = cop_backed_stack();
    let mut holder = session(&stack, 1011);
    let mut tk = session(&stack, 1012);
    exec_all(&mut holder, &["create table l1(a int)", "create table l2(a int)", "lock tables l1 write, l2 write"]);
    let refused = answer(&mut tk, "insert into l1 values(1)");
    assert!(refused.starts_with("ERR 8020 Table 'l1' was locked in WRITE by server: "), "{refused}");
    let server = refused.split("server: ").nth(1).and_then(|rest| rest.split("_session").next()).expect("a server id");
    (stack.clean_dead_table_lock)(&std::collections::HashSet::from([server.to_owned()]));
    assert_eq!(answer(&mut tk, "insert into l1 values(1)"), refused);
    (stack.clean_dead_table_lock)(&std::collections::HashSet::new());
    for table in ["l1", "l2"] {
        assert_eq!(outcome(&mut tk, &format!("insert into {table} values(1)")), "OK", "{table}");
    }
}

/// Go `runOneJobStep`'s watcher ends a step whose job is cancelled: here the
/// wait for the transactions that began before the database is read-only.
#[test]
fn the_wait_for_open_transactions_can_be_cancelled() {
    let _fp = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return(true)");
    let (stack, _users) = cop_backed_stack();
    let mut writer = session(&stack, 1021);
    exec_all(&mut writer, &["create database d", "create table d.t(a int)", "begin", "insert into d.t values(1)"]);
    let mut alter = session(&stack, 1022);
    let ddl = std::thread::spawn(move || answer(&mut alter, "alter database d read only = 1"));
    let mut tk = session(&stack, 1023);
    let mut id = String::new();
    tidb_goruntime::testify::eventuallyf(|| {
        id = answer(&mut tk, "select job_id from mysql.tidb_ddl_job");
        !id.is_empty()
    }, Duration::from_secs(30), Duration::from_millis(20), "the job never started");
    assert_eq!(answer(&mut tk, &format!("admin cancel ddl jobs {id}")), format!("{id}|successful"));
    tidb_goruntime::testify::eventuallyf(|| ddl.is_finished(), Duration::from_secs(30), Duration::from_millis(20), "the job still waits for the transaction");
    assert_eq!(ddl.join().unwrap(), "ERR 8214 Cancelled DDL job");
    exec_all(&mut writer, &["commit"]);
    assert_eq!(answer(&mut writer, "select * from d.t"), "1");
}

/// The regions of the view's base table, and how long each read of one takes:
/// a build that is not interrupted needs `BUILD_TIME` at least (15 reads at a
/// time, `tidb_distsql_scan_concurrency`).
const REGIONS: u64 = 120;
const READ_TIME: Duration = Duration::from_secs(4);
const BUILD_TIME: Duration = Duration::from_secs(REGIONS / 15 * 4);

/// Interrupts a view's slow build with `admin {command} ddl jobs`. Answers the
/// statement's thread, when the build began, another session and the job.
fn build_interrupted_by(
    stack: &UnistoreClusterStack,
    command: &str,
) -> (std::thread::JoinHandle<String>, std::time::Instant, Session, String) {
    let mut tk = session(stack, 1031);
    exec_all(&mut tk, &[
        "set tidb_mview_enable = on",
        "create table t(a int primary key, b int not null)",
        "insert into t values (1,10),(2,7)",
        &format!("split table t between (0) and (1000000) regions {REGIONS}"),
        "create materialized view log on t(a,b) purge next date_add(now(), interval 1 hour)",
    ]);
    let table_id: i64 =
        answer(&mut tk, "select tidb_table_id from information_schema.tables where table_schema='test' and table_name='t'").parse().unwrap();
    let prefix = tidb_tablecodec::table_key::encode_table_prefix(table_id);
    let reading = Arc::new(AtomicBool::new(false));
    stack.rpc.set_send_hook(Some(Arc::new({
        let reading = Arc::clone(&reading);
        move |request| {
            let Some(request) = request.as_any().downcast_ref::<tikv_client::proto::coprocessor::Request>() else { return };
            if request.ranges.iter().any(|range| range.start.windows(prefix.len()).any(|key| key == &prefix[..])) {
                reading.store(true, Ordering::SeqCst);
                tidb_goruntime::proc::sleep(READ_TIME);
            }
        }
    })));
    let mut creator = session(stack, 1032);
    exec_all(&mut creator, &["set tidb_mview_enable = on"]);
    let ddl = std::thread::spawn(move || {
        outcome(&mut creator, "create materialized view mv(a,s,c) refresh fast next date_add(now(), interval 1 hour) as select a,sum(b),count(1) from t group by a")
    });
    tidb_goruntime::testify::eventuallyf(|| reading.load(Ordering::SeqCst), Duration::from_secs(30), Duration::from_millis(20), "the build never started");
    let building_since = std::time::Instant::now();
    let id = answer(&mut tk, "select job_id from mysql.tidb_ddl_job");
    assert_eq!(answer(&mut tk, &format!("admin {command} ddl jobs {id}")), format!("{id}|successful"));
    (ddl, building_since, tk, id)
}

/// Go `runOneJobStep`'s watcher over a view's build: a cancelled job does not
/// wait for the build's statement to end.
#[test]
fn a_running_view_build_can_be_cancelled() {
    let (stack, _users) = cop_backed_stack();
    let (ddl, building_since, mut tk, _) = build_interrupted_by(&stack, "cancel");
    assert_eq!(ddl.join().unwrap(), "ERR 8214 Cancelled DDL job");
    assert!(building_since.elapsed() < BUILD_TIME, "the cancelled build ran to its end");
    assert_eq!(answer(&mut tk, "show tables like 'mv'"), "");
}

/// The same for a paused job, which builds again once it is resumed.
#[test]
fn a_running_view_build_can_be_paused_and_resumed() {
    let (stack, _users) = cop_backed_stack();
    let (ddl, building_since, mut tk, id) = build_interrupted_by(&stack, "pause");
    tidb_goruntime::testify::eventuallyf(|| {
        answer(&mut tk, &format!("select state from information_schema.ddl_jobs where job_id={id}")) == "paused"
    }, Duration::from_secs(30), Duration::from_millis(20), "the job never paused");
    assert!(building_since.elapsed() < BUILD_TIME, "the paused build ran to its end");
    stack.rpc.set_send_hook(None);
    assert_eq!(answer(&mut tk, &format!("admin resume ddl jobs {id}")), format!("{id}|successful"));
    assert_eq!(ddl.join().unwrap(), "OK");
    assert_eq!(answer(&mut tk, "select a,s,c from mv order by a"), "1|10|1;2|7|1");
}

/// Go `metrics.DDLAddOneTempIndexWrite` and its siblings: the writes a
/// transaction makes to an index being added are counted once it commits,
/// and forgotten when the index is public.
#[test]
fn writes_to_a_temporary_index_are_counted_until_it_is_public() {
    fn counted(table_id: i64) -> Vec<String> {
        let mut counted: Vec<String> = prometheus::gather()
            .iter()
            .filter(|family| family.name() == "tidb_ddl_temp_index_op_count")
            .flat_map(|family| family.get_metric())
            .filter(|metric| metric.get_label().iter().any(|pair| pair.value() == table_id.to_string()))
            .map(|metric| {
                let kind = metric.get_label().iter().find(|pair| pair.name() == "type").unwrap().value();
                format!("{kind}={}", metric.get_gauge().get_value())
            })
            .collect();
        counted.sort();
        counted
    }
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1041);
    // NextGen always adds an index the fast way and refuses the setting.
    if !tidb_config_kerneltype::is_next_gen() {
        exec_all(&mut tk, &["set global tidb_ddl_enable_fast_reorg = on"]);
    }
    exec_all(&mut tk, &[
        "create table i(a int primary key, b int)",
        "insert into i values (1,1),(2,2)",
    ]);
    let table_id: i64 =
        answer(&mut tk, "select tidb_table_id from information_schema.tables where table_schema='test' and table_name='i'").parse().unwrap();
    let writer = session(&stack, 1042);
    let seen = Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
    let hook = tidb_failpoint::enable_call_for_test(BEFORE_STEP, {
        let (seen, writer) = (Arc::clone(&seen), tidb_goruntime::sync::Mutex::new((false, writer)));
        move |job| {
            let job = job.downcast_mut::<tidb_model::Job>().unwrap();
            if job.schema_state != tidb_model::SchemaState::WRITE_REORGANIZATION {
                return;
            }
            let mut writer = writer.lock().unwrap();
            if std::mem::replace(&mut writer.0, true) {
                return;
            }
            exec_all(&mut writer.1, &["begin", "insert into i values (3,3)", "rollback", "insert into i values (4,4),(5,5)"]);
            seen.lock().unwrap().extend(counted(table_id));
        }
    });
    exec_all(&mut tk, &["alter table i add index ib(b)"]);
    drop(hook);
    assert_eq!(*seen.lock().unwrap(), ["double_write=0", "single_write=2"]);
    exec_all(&mut tk, &["admin check table i"]);
    assert_eq!(counted(table_id), Vec::<String>::new());
}
