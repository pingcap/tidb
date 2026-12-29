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

//! Go `pkg/ddl/multi_schema_change_test.go` (`TestMultiSchemaChangeAddColumnsParallel`,
//! `TestMultiSchemaChangeDropColumnsParallel`, `TestMultiSchemaChangeDropIndexesParallel`),
//! on the mock store through the session, as Go's testkit runs it: the same
//! multi-schema job is queued twice, and the second answers what its
//! subjobs find.

use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;

use tidb_goruntime::sync::Mutex;
use tidb_model::{ActionType, Job, JobState, SchemaState};

use crate::support::testkit::*;

/// Go `putTheSameDDLJobTwice`.
fn put_the_same_ddl_job_twice(f: impl FnOnce()) {
    let _twice = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockParallelSameDDLJobTwice", "return(true)");
    f();
}

/// Go `TestMultiSchemaChangeAddColumnsParallel`.
#[test]
fn test_multi_schema_change_add_columns_parallel() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int default 1);");
    tk.must_exec("insert into t values ();");
    put_the_same_ddl_job_twice(|| {
        tk.must_exec("alter table t add column if not exists b int default 2, add column if not exists c int default 3;");
        tk.must_query("show warnings")
            .check(["Note 1060 Duplicate column name 'b'", "Note 1060 Duplicate column name 'c'"]);
    });
    tk.must_query("select * from t;").check(["1 2 3"]);
    tk.must_exec("drop table if exists t;");
    tk.must_exec("create table t (a int);");
    put_the_same_ddl_job_twice(|| {
        tk.must_get_err_code("alter table t add column b int, add column c int;", 1060);
    });
}

/// Go `TestMultiSchemaChangeDropColumnsParallel`.
#[test]
fn test_multi_schema_change_drop_columns_parallel() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int, b int, c int);");
    put_the_same_ddl_job_twice(|| {
        tk.must_exec("alter table t drop column if exists b, drop column if exists c;");
        tk.must_query("show warnings")
            .check(["Note 1091 column b doesn't exist", "Note 1091 column c doesn't exist"]);
    });
    tk.must_exec("drop table if exists t;");
    tk.must_exec("create table t (a int, b int, c int);");
    put_the_same_ddl_job_twice(|| {
        tk.must_get_err_code("alter table t drop column b, drop column a;", 1091);
    });
}

/// Go `TestMultiSchemaChangeDropIndexesParallel`.
#[test]
fn test_multi_schema_change_drop_indexes_parallel() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int, b int, c int, index(a), index(b), index(c));");
    put_the_same_ddl_job_twice(|| {
        tk.must_exec("alter table t drop index if exists b, drop index if exists c;");
        tk.must_query("show warnings")
            .check(["Note 1091 index b doesn't exist", "Note 1091 index c doesn't exist"]);
    });
    tk.must_exec("drop table if exists t;");
    tk.must_exec("create table t (a int, b int, c int, index (a), index(b), index(c));");
    put_the_same_ddl_job_twice(|| {
        tk.must_get_err_code("alter table t drop index b, drop index a;", 1091);
    });
}

/// Go `TestMultiSchemaChangePollJobCount`: every step of the job and its
/// sub-jobs runs `runOneJobStep` (`onRunOneJobStep`), and only the outermost
/// steps start the job-cancelled checker (`beforePollDDLJob`).
#[test]
fn test_multi_schema_change_poll_job_count() {
    // Go `TestMultiSchemaChangePollJobCount` skips on the NextGen kernel (`if kerneltype.IsNextGen() {`).
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int)");
    tk.must_exec("insert into t values (1);");
    tk.must_exec("set global tidb_ddl_enable_fast_reorg = 0;");
    tk.must_exec("set global tidb_enable_dist_task = 0;");
    let run_one_job_counter = Arc::new(AtomicU64::new(0));
    let poll_job_counter = Arc::new(AtomicU64::new(0));
    let runs = Arc::clone(&run_one_job_counter);
    let _run = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/onRunOneJobStep", move |_| {
        runs.fetch_add(1, Ordering::SeqCst);
    });
    let polls = Arc::clone(&poll_job_counter);
    let _poll = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforePollDDLJob", move |_| {
        polls.fetch_add(1, Ordering::SeqCst);
    });
    // Should not test reorg DDL because the result can be unstable.
    tk.must_exec("alter table t add column b int,  modify column a bigint, add column c char(10);");
    assert_eq!(run_one_job_counter.load(Ordering::SeqCst), 30);
    assert_eq!(poll_job_counter.load(Ordering::SeqCst), 10);
}

const BEFORE_RUN_ONE_JOB_STEP: &str = "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep";

/// Go `ddl.GetHistoryJobByID`.
fn get_history_job_by_id(tk: &mut TestKit, job_id: i64) -> Job {
    let hex = tk
        .must_query(&format!("select hex(job_meta) from mysql.tidb_ddl_history where job_id = {job_id}"))
        .rows()[0][0]
        .clone();
    let bytes: Vec<u8> = (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap()).collect();
    let mut job = Job::default();
    job.decode(&bytes).unwrap();
    job
}

/// Go `forEachMultiSchemaReorgMode`.
fn for_each_multi_schema_reorg_mode(tk: &mut TestKit, mut run: impl FnMut(&mut TestKit)) {
    if tidb_config_kerneltype::is_next_gen() {
        // Both variables are read-only in NextGen.
        return run(tk);
    }
    for mode in ["off", "on"] {
        tk.must_exec(&format!("set global tidb_ddl_enable_fast_reorg={mode}"));
        tk.must_exec(&format!("set global tidb_enable_dist_task={mode}"));
        run(tk);
    }
}

/// Go `runMultiSchemaWithDML`: a second session inserts, updates, reads and
/// deletes a row before every step of the job.
fn run_multi_schema_with_dml(tk: &mut TestKit, sql: &str) -> Job {
    let mut other = tk.new_tk();
    other.must_exec("use test");
    let other = Mutex::new(other);
    let job_id = Arc::new(AtomicI64::new(0));
    let dml_err = Arc::new(Mutex::new(None::<String>));
    let hook = tidb_failpoint::enable_call_for_test(BEFORE_RUN_ONE_JOB_STEP, {
        let (job_id, dml_err) = (Arc::clone(&job_id), Arc::clone(&dml_err));
        move |arg| {
            let job = arg.downcast_mut::<Job>().expect("a DDL job");
            if job.type_ != ActionType::ACTION_MULTI_SCHEMA_CHANGE {
                return;
            }
            let mut dml_err = dml_err.lock().unwrap();
            if dml_err.is_some() {
                return;
            }
            job_id.store(job.id, Ordering::SeqCst);
            let mut other = other.lock().unwrap();
            let mut run = || -> Result<(), String> {
                let renamed = other.exec_rs("show columns from t like 'x'").0;
                let col = if renamed.rows().is_empty() { "b" } else { "x" };
                let mut exec = |sql: String| match other.exec_to_err(&sql) {
                    Some(error) => Err(format!("{sql}: {}", error.error_string())),
                    None => Ok(()),
                };
                exec(format!("insert into t(a,{col}) values(2,3)"))?;
                exec(format!("update t set {col}=4 where a=2"))?;
                let sql = format!("select a,{col} from t where {col}=4");
                let (rows, error) = other.exec_rs(&sql);
                if let Some(error) = error {
                    return Err(format!("{sql}: {}", error.error_string()));
                }
                if rows.rows() != [["2", "4"]] {
                    return Err(format!("expected only the updated row (2, 4): {:?}", rows.rows()));
                }
                match other.exec_to_err("delete from t where a=2") {
                    Some(error) => Err(error.error_string()),
                    None => Ok(()),
                }
            };
            *dml_err = run().err();
        }
    });
    let ddl_err = tk.exec_to_err(sql);
    drop(hook);
    assert_eq!(*dml_err.lock().unwrap(), None, "{sql}");
    assert!(ddl_err.is_none(), "{sql}: {ddl_err:?}");
    tk.must_exec("admin check table t");
    get_history_job_by_id(tk, job_id.load(Ordering::SeqCst))
}

fn sub_job_types(job: &Job) -> Vec<ActionType> {
    let info = job.multi_schema_info.as_ref().expect("a multi-schema job").read();
    info.sub_jobs.iter_deref().map(|sub| sub.read().type_).collect()
}

/// Go `TestMultiSchemaChangeColumnDependencies`, the cases with concurrent
/// writes and both reorganization modes (the others are in `fix_a61`).
#[test]
fn test_multi_schema_change_column_dependencies() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    for_each_multi_schema_reorg_mode(&mut tk, |tk| {
        tk.must_exec("create table t(a int,b int)");
        tk.must_exec("insert into t values(1,2)");
        tk.must_exec("alter table t add column c int not null default 3, add index ic(c)");
        tk.must_query("select c from t force index(ic) where c=3").check(["3"]);
        tk.must_exec("alter table t add column d int default 4 first, add column e int default 5 after d, add index ide(d,e)");
        tk.must_exec("alter table t add index ih(h), add column h int default 8");
        tk.must_query("select * from t").check(["4 5 1 2 3 8"]);
        let history = run_multi_schema_with_dml(
            tk,
            "alter table t rename column b to x, add index ix(x), add column f int default 6 after x",
        );
        assert_eq!(
            sub_job_types(&history),
            [ActionType::ACTION_ADD_INDEX, ActionType::ACTION_ADD_COLUMN, ActionType::ACTION_MODIFY_COLUMN]
        );
        tk.must_query("select * from t use index(ix) where x=2").check(["4 5 1 2 6 3 8"]);
        tk.must_exec("alter table t add index ig(g), drop column a, add column g int default 7");
        tk.must_exec("admin check table t");
        tk.must_exec("drop table t");
    });
}

/// Go `TestMultiSchemaChangePrimaryKeyDependency`, `rename after concurrent
/// add primary key` (Go `testControlParallelExecSQL`).
#[test]
fn test_multi_schema_change_rename_after_concurrent_add_primary_key() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("set sql_mode='STRICT_ALL_TABLES'");
    tk.must_exec("create table t(a int, b int, c double default null, d int auto_increment,e int, index idx1(d), index idx2(d,e))");
    tk.must_exec("insert into t values(1, 2, 3.1234, 4, 5)");
    // The second ALTER is built on the table without the primary key.
    fn wait_jobs(tk: &mut TestKit, count: &str) {
        eventually("the jobs are queued", || {
            tk.must_query("select count(*) from mysql.tidb_ddl_job").rows()[0][0] == count
        });
    }
    let waited = AtomicBool::new(false);
    let watcher = Mutex::new(tk.new_tk());
    let _hook = tidb_failpoint::enable_call_for_test(BEFORE_RUN_ONE_JOB_STEP, move |_| {
        if !waited.swap(true, Ordering::SeqCst) {
            wait_jobs(&mut watcher.lock().unwrap(), "2");
        }
    });
    let mut first = tk.new_tk();
    let mut second = tk.new_tk();
    let mut queue = tk.new_tk();
    for tk in [&mut first, &mut second] {
        tk.must_exec("use test");
    }
    let first = std::thread::spawn(move || first.must_exec("alter table t add primary key(b) nonclustered"));
    wait_jobs(&mut queue, "1");
    second.must_exec("alter table t rename column b to x, add index ix(x)");
    first.join().expect("the first ALTER succeeds");
    tk.must_get_err_code("insert into t(x) values(null)", 1048);
}

/// Go `TestMultiSchemaChangePrimaryKeyDependency`, the concurrent writes and
/// both reorganization modes.
#[test]
fn test_multi_schema_change_primary_key_dependency() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    for sql in [
        "alter table t add column c int not null default 1, add primary key(a,c)",
        "alter table t add primary key(a,c) nonclustered, add column c int not null default 1",
    ] {
        tk.must_exec("create table t(a int,b int)");
        tk.must_exec("insert into t values(1,2)");
        run_multi_schema_with_dml(&mut tk, sql);
        tk.must_query("select a,c from t force index(`primary`) where a=1").check(["1 1"]);
        tk.must_get_err_code("insert into t(a,b) values(1,3)", 1062);
        tk.must_exec("drop table t");
    }
    for_each_multi_schema_reorg_mode(&mut tk, |tk| {
        tk.must_exec("create table t(a int,b int)");
        tk.must_exec("insert into t values(1,2)");
        tk.must_exec("alter table t add column c int not null default 1, add index ic(c), add primary key(a,c) nonclustered");
        tk.must_query("select a from t force index(ic) where c=1").check(["1"]);
        tk.must_get_err_code("insert into t(a,b) values(1,3)", 1062);
        tk.must_exec("admin check table t");
        tk.must_exec("drop table t");
    });
}

/// Go `cancelMultiSchemaBackfill`.
fn cancel_multi_schema_backfill(tk: &mut TestKit, sql: &str) {
    let other = Mutex::new(tk.new_tk());
    let result = Arc::new(Mutex::new(None::<Vec<Vec<String>>>));
    let answered = Arc::clone(&result);
    let hook = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", move |arg| {
        let job = arg.downcast_mut::<Job>().expect("a DDL job");
        if job.type_ != ActionType::ACTION_MULTI_SCHEMA_CHANGE {
            return;
        }
        let info = job.multi_schema_info.as_ref().unwrap().read();
        let backfills = info.sub_jobs.iter_deref().any(|sub| {
            let sub = sub.read();
            sub.type_ == ActionType::ACTION_ADD_INDEX && sub.schema_state == SchemaState::WRITE_REORGANIZATION
        });
        let mut result = answered.lock().unwrap();
        if backfills && result.is_none() {
            let rows = other.lock().unwrap().exec_rs(&format!("admin cancel ddl jobs {}", job.id)).0;
            *result = Some(rows.rows().to_vec());
        }
    });
    tk.must_get_err_code(sql, 8214);
    drop(hook);
    let result = result.lock().unwrap();
    let rows = result.as_ref().expect("the backfill was cancelled");
    assert!(rows.len() == 1 && rows[0][1].contains("success"), "{rows:?}");
}

/// Go `TestMultiSchemaChangeDependencyRollback`: `cancel staged column`,
/// `invisible implicit primary key` and the cancelled backfill.
#[test]
fn test_multi_schema_change_dependency_rollback() {
    for cancel_during_commit in [false, true] {
        let mut tk = TestKit::new();
        tk.must_exec("use test");
        tk.must_exec("create table t(a int)");
        if cancel_during_commit {
            let _hook = tidb_failpoint::enable_call_for_test(
                "github.com/pingcap/tidb/pkg/ddl/beforeBatchedMultiSchemaParentJobUpdate",
                |arg| {
                    let (parent, proxy) = arg.downcast_mut::<(Job, Job)>().expect("the two jobs");
                    let seq = proxy.multi_schema_info.as_ref().unwrap().read().seq as usize;
                    let parent = parent.multi_schema_info.as_ref().unwrap().read();
                    if proxy.type_ == ActionType::ACTION_ADD_COLUMN
                        && parent.sub_jobs.get(seq).unwrap().read().schema_state == SchemaState::WRITE_REORGANIZATION
                    {
                        proxy.state = JobState::CANCELLED;
                        proxy.error = Some(tidb_model::GoShared::new(tidb_meta::meta_errors::ERR_TABLE_NOT_EXISTS.clone()));
                    }
                },
            );
            tk.must_get_err_code("alter table t add c int, add index ic(c)", 1146);
        } else {
            let submitted = Arc::new(AtomicBool::new(false));
            let seen = Arc::clone(&submitted);
            let _hook = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/waitJobSubmitted", move |_| {
                seen.store(true, Ordering::SeqCst);
            });
            tk.must_get_err_code("alter table t add c int not null default 1, add unique index uc(c) invisible", 3522);
            assert!(!submitted.load(Ordering::SeqCst), "unexpected DDL job submission");
        }
        let tidb_infoschema::TableEntry::Kv(table) = tk.get_table_by_name("test", "t") else { panic!("a stored table") };
        assert!(table.meta().read().columns.iter_deref().all(|col| col.read().name.lowercase() != "c"));
        tk.must_exec("alter table t add c varchar(10)");
        tk.must_query("show columns from t like 'c'").check_at(&[1], ["varchar(10)"]);
    }

    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(a int,b int)");
    tk.must_exec("insert into t values(1,2),(2,2)");
    cancel_multi_schema_backfill(&mut tk, "alter table t add c int,add index ic(c)");
    tk.must_query("select * from t order by a").check(["1 2", "2 2"]);
    tk.must_query("show index from t").check_empty();
    tk.must_exec("admin check table t");
}

/// Go `testMultiSchemaGlobalIndexRollback`: the rolled back global index
/// leaves the table's range alone to the GC.
#[test]
fn test_multi_schema_global_index_rollback() {
    tidb_ddl_util::emulator_gc_disable();
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(p int not null, b int) partition by hash(p) partitions 2");
    tk.must_exec("insert into t values (1,10),(1,20)");
    let tidb_infoschema::TableEntry::Kv(table) = tk.get_table_by_name("test", "t") else { panic!("a stored table") };
    let (table_id, index_id, partitions) = {
        let table = table.meta();
        let table = table.read();
        let partition = table.partition.as_ref().unwrap().read();
        let ids: Vec<i64> = partition.definitions.snapshot().iter().map(|def| def.id).collect();
        (table.id, table.max_index_id + 1, ids)
    };
    // gi is the first index allocated by the ALTER.
    let index_prefix = |id: i64| -> String {
        tidb_tablecodec::table_key::encode_table_index_prefix(id, index_id).iter().map(|byte| format!("{byte:02x}")).collect()
    };
    tk.must_get_err_code(
        "alter table t add c int not null default 1, add unique index gi(b,c) global, add primary key(p,c) nonclustered",
        1062,
    );
    let prefixes: Vec<String> =
        std::iter::once(table_id).chain(partitions).map(|id| format!("'{}'", index_prefix(id))).collect();
    tk.must_query(&format!("select start_key from mysql.gc_delete_range where start_key in ({})", prefixes.join(",")))
        .check([index_prefix(table_id)]);
    tidb_ddl_util::emulator_gc_enable();
}

/// Go `TestMultiSchemaChangeDependencyDML`'s `afterBackfill`: the writes
/// commit after the backfill, before the atomic commit batch publishes the
/// column and the index together.
fn after_backfill(tk: &mut TestKit, other: &Arc<Mutex<TestKit>>, alter: &str, dml: &[&str]) {
    let done = Arc::new(Mutex::new(None::<Result<(), String>>));
    let hook = tidb_failpoint::enable_call_for_test(BEFORE_RUN_ONE_JOB_STEP, {
        let (done, other) = (Arc::clone(&done), Arc::clone(other));
        let dml: Vec<String> = dml.iter().map(|sql| (*sql).to_owned()).collect();
        move |arg| {
            let job = arg.downcast_mut::<Job>().expect("a DDL job");
            if job.type_ != ActionType::ACTION_MULTI_SCHEMA_CHANGE {
                return;
            }
            let info = job.multi_schema_info.as_ref().unwrap().read();
            let backfilled = info.sub_jobs.iter_deref().any(|sub| {
                let sub = sub.read();
                matches!(sub.type_, ActionType::ACTION_ADD_INDEX | ActionType::ACTION_ADD_PRIMARY_KEY)
                    && sub.schema_state == SchemaState::WRITE_REORGANIZATION
                    && !sub.revertible
            });
            let mut done = done.lock().unwrap();
            if backfilled && done.is_none() {
                let mut other = other.lock().unwrap();
                *done = Some(dml.iter().try_for_each(|sql| match other.exec_to_err(sql) {
                    Some(error) => Err(format!("{sql}: {}", error.error_string())),
                    None => Ok(()),
                }));
            }
        }
    });
    let error = tk.exec_to_err(&format!("alter table t {alter}"));
    drop(hook);
    assert!(error.is_none(), "{alter}: {error:?}");
    let done = done.lock().unwrap();
    assert_eq!(*done.as_ref().expect("the post-backfill window"), Ok(()), "{alter}");
}

/// Go `TestMultiSchemaChangeDependencyDML`'s `check`.
fn check_writes_after_backfill(tk: &mut TestKit, other: &Arc<Mutex<TestKit>>, alter: &str, idx: &str, predicate: &str) {
    let mut create = "create table t(a int, b int default 0, u int, unique key(a,b))".to_owned();
    if idx == "u" {
        create += " partition by range(b) (partition p0 values less than (10), partition p1 values less than (maxvalue))";
    }
    tk.must_exec(&create);
    tk.must_exec("insert into t(a) values (1),(2),(3),(4)");
    let (insert, col) = if idx == "ix" {
        ("insert into t(a,b) values (41,0)", "x")
    } else {
        ("insert into t(a) values (41)", "b")
    };
    after_backfill(tk, other, alter, &[
        insert,
        "update t set a = 50 where a = 1",
        "insert into t(a) values (2) on duplicate key update a = 52",
        // Use the old name during rename and cross the partition boundary on partitioned tables.
        "update t set b = 20 where a = 50",
        "delete from t where a = 3 and b = 0",
    ]);
    tk.must_query(&format!("select a,{col} from t order by a")).check(["4 0", "41 0", "50 20", "52 0"]);
    let suffix = format!(" index({idx}) where {predicate} order by a");
    let ignored = tk.must_query(&format!("select * from t ignore{suffix}"));
    tk.must_query(&format!("select * from t force{suffix}")).check_result(&ignored);
    tk.must_exec("admin check table t");
    tk.must_exec("drop table t");
}

/// Go `TestMultiSchemaChangeDependencyDML`.
#[test]
fn test_multi_schema_change_dependency_dml() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(a int,b int)");
    tk.must_exec("insert into t values(1,2)");
    tk.must_exec("set tidb_stats_update_during_ddl=1");
    let history = run_multi_schema_with_dml(&mut tk, "alter table t add c int default 3,add index ic(c,b)");
    assert_eq!(history.reorg_meta.as_ref().unwrap().read().analyze_state, tidb_model::reorg::analyze_state::DONE);
    tk.must_exec("drop table t");

    let other = Arc::new(Mutex::new(tk.new_tk()));
    other.lock().unwrap().must_exec("use test");
    for_each_multi_schema_reorg_mode(&mut tk, |tk| {
        for add in [
            "add column c int default 1",
            "add column c int not null",
            "add column c timestamp default current_timestamp",
            "add column c varchar(32) default (date_format(now(), '%Y-%m-%d'))",
            "add column c enum('x','y') not null",
            "add column c int default 1 first",
            "drop column u, add column c int default 1 first",
        ] {
            check_writes_after_backfill(tk, &other, &format!("{add}, add index ic(c)"), "ic", "c is not null");
        }
    });
    for (alter, idx, predicate) in [
        ("add column c int default 1, add index imix((a + 1), c)", "imix", "a + 1 > 0 and c = 1"),
        ("add column c int default 1 first, add index imix((a + 1), c)", "imix", "a + 1 > 0 and c = 1"),
        ("add column c int not null default 1, add primary key (a,c) nonclustered", "`primary`", "a > 0 and c = 1"),
        ("add column c int default 1, add unique index u(a,c) global", "u", "a > 0 and c = 1"),
        ("rename column b to x, add column c int default 1, add index ix(x,c)", "ix", "x >= 0 and c = 1"),
    ] {
        check_writes_after_backfill(&mut tk, &other, alter, idx, predicate);
    }
}

/// Go `TestMultiSchemaChangeDependencyDML`, `explicit row ID`.
#[test]
fn test_multi_schema_change_dependency_dml_explicit_row_id() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("set global tidb_ddl_enable_fast_reorg = 0");
    tk.must_exec("set global tidb_enable_dist_task = 0");
    tk.must_exec("create table t(a int)");
    tk.must_exec("insert into t values(10)");
    let other = Arc::new(Mutex::new(tk.new_tk()));
    other.lock().unwrap().must_exec("use test");
    other.lock().unwrap().must_exec("set tidb_opt_write_row_id=1");
    after_backfill(&mut tk, &other, "add c int not null default 1, add unique key uc(c)", &[
        "insert ignore into t(_tidb_rowid,a) values(99,20)",
    ]);
    tk.must_query("select * from t").check(["10 1"]);
    tk.must_exec("admin check table t");
}

/// Go `TestMultiSchemaChangeMergeBeforeRename`, the first table (the second
/// is in `fix_a61`).
#[test]
fn test_multi_schema_change_merge_before_rename() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int, b int)");
    tk.must_exec("insert into t values (1, 2)");
    let history =
        run_multi_schema_with_dml(&mut tk, "alter table t rename column b to x, add index ix(x), add index ia(a)");
    assert_eq!(sub_job_types(&history), [ActionType::ACTION_ADD_INDEX, ActionType::ACTION_MODIFY_COLUMN]);
    tk.must_query("select x from t force index(ia) where a=1").check(["2"]);
    tk.must_query("select a from t force index(ix) where x=2").check(["1"]);
}
