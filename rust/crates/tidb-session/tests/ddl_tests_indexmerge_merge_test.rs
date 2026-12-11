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

//! Go `pkg/ddl/tests/indexmerge/merge_test.go`. A Go callback's
//! `assert.NoError` becomes a recorded error the test checks once the DDL
//! returns (a panic would unwind the DDL worker, not the test).

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tidb_infoschema::TableEntry;
use tidb_model::{ActionType, BackfillState, IndexInfo, Job, JobState, SchemaState};

use crate::support::testkit::TestKit;

/// A second session a DDL callback runs statements on.
type Shared = Arc<Mutex<TestKit>>;

fn shared(tk: TestKit) -> Shared {
    Arc::new(Mutex::new(tk))
}

/// Errors the callbacks recorded (Go `assert.NoError` / `assert.Error`).
#[derive(Clone, Default)]
struct Errs(Arc<Mutex<Vec<String>>>);

impl Errs {
    fn push(&self, what: String) {
        self.0.lock().unwrap().push(what);
    }

    /// Go `assert.NoError(t, err)`.
    fn ok(&self, tk: &Shared, sql: &str) {
        if let Some(error) = tk.lock().unwrap().exec_to_err(sql) {
            self.push(format!("{sql}: {}", error.error_string()));
        }
    }

    /// Go `assert.Error(t, err)`.
    fn err(&self, tk: &Shared, sql: &str) {
        if tk.lock().unwrap().exec_to_err(sql).is_none() {
            self.push(format!("{sql}: expected an error"));
        }
    }

    fn check(&self) {
        let errors = self.0.lock().unwrap();
        assert!(errors.is_empty(), "{errors:?}");
    }
}

/// Go `testutil.FindIdxInfo(dom, db, table, idx)`: the index in the
/// domain's latest schema.
fn find_idx_info(tk: &Shared, db: &str, table: &str, idx: &str) -> Option<IndexInfo> {
    let schema = tk.lock().unwrap().info_schema();
    let TableEntry::Kv(table) = schema.table_in(db, table)? else {
        return None;
    };
    let meta = table.meta().read().clone();
    meta.indices
        .iter_deref()
        .find(|index| index.read().name.lowercase() == idx)
        .map(|index| index.read().clone())
}

/// Go `ingest.LitInitialized = false`: onCreateIndex takes the txn-merge
/// process.
fn force_txn_merge() {
    tidb_ddl_ingest::env::LIT_INITIALIZED.store(false, Ordering::SeqCst);
}

fn job_of(arg: &mut dyn std::any::Any) -> &mut Job {
    arg.downcast_mut::<Job>().expect("a DDL job")
}

/// Go `ddl.MockDMLExecution = f`.
fn set_mock_dml_execution(f: impl Fn() + Send + 'static) {
    *tidb_ddl::index::MOCK_DML_EXECUTION.lock().unwrap() = Some(Box::new(f));
}

/// Go `ddl.MockDMLExecutionMerging = f`.
fn set_mock_dml_execution_merging(f: impl Fn() + Send + 'static) {
    *tidb_ddl::index::MOCK_DML_EXECUTION_MERGING.lock().unwrap() = Some(Box::new(f));
}

/// Go `TestAddIndexMergeProcess`.
#[test]
fn test_add_index_merge_process() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    let mut tk2 = tk.new_tk();
    tk2.must_exec("use test");
    let tk2 = shared(tk2);
    tk.must_exec("create table t (c1 int primary key, c2 int, c3 int)");
    tk.must_exec("insert into t values (1, 2, 3), (4, 5, 6);");
    // Force onCreateIndex use the txn-merge process.
    force_txn_merge();

    let errs = Errs::default();
    let run_dml = Arc::new(AtomicBool::new(false));
    let backfill_done = Arc::new(AtomicBool::new(false));
    let _synced = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced",
        {
            let (tk2, errs, run_dml, backfill_done) = (
                tk2.clone(),
                errs.clone(),
                run_dml.clone(),
                backfill_done.clone(),
            );
            move |arg| {
                let job = job_of(arg);
                if !run_dml.load(Ordering::SeqCst)
                    && job.type_ == ActionType::ACTION_ADD_INDEX
                    && job.schema_state == SchemaState::WRITE_REORGANIZATION
                {
                    let Some(idx) = find_idx_info(&tk2, "test", "t", "idx") else {
                        return;
                    };
                    if idx.backfill_state != BackfillState::RUNNING {
                        return;
                    }
                    if !backfill_done.load(Ordering::SeqCst) {
                        // Wait another round so that the backfill range is determined(1-4).
                        backfill_done.store(true, Ordering::SeqCst);
                        return;
                    }
                    run_dml.store(true, Ordering::SeqCst);
                    // Write record 7 to the temporary index.
                    errs.ok(&tk2, "insert into t values (7, 8, 9);");
                }
            }
        },
    );
    tk.must_exec("alter table t add index idx(c1);");
    assert!(backfill_done.load(Ordering::SeqCst));
    assert!(run_dml.load(Ordering::SeqCst));
    errs.check();
    tk.must_exec("admin check table t;");
    tk.must_query("select * from t use index (idx);")
        .check(["1 2 3", "4 5 6", "7 8 9"]);
    tk.must_query("select * from t ignore index (idx);")
        .check(["1 2 3", "4 5 6", "7 8 9"]);
}

/// Go `TestAddPrimaryKeyMergeProcess`.
#[test]
fn test_add_primary_key_merge_process() {
    let mut tk = TestKit::new_with_schema_lease(std::time::Duration::from_secs(1));
    tk.must_exec("use test");
    let mut tk2 = tk.new_tk();
    tk2.must_exec("use test");
    let tk2 = shared(tk2);
    tk.must_exec("create table t (c1 int, c2 int, c3 int)");
    tk.must_exec("insert into t values (1, 2, 3), (4, 5, 6);");
    // Force onCreateIndex use the backfill-merge process.
    force_txn_merge();

    let errs = Errs::default();
    let run_dml = Arc::new(AtomicBool::new(false));
    let backfill_done = Arc::new(AtomicBool::new(false));
    // only trigger reload when schema version changed
    let _reload = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/infoschema/issyncer/disableOnTickReload",
        "return(true)",
    );
    let _synced = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforeWaitSchemaSynced",
        {
            let (tk2, errs, run_dml, backfill_done) = (
                tk2.clone(),
                errs.clone(),
                run_dml.clone(),
                backfill_done.clone(),
            );
            move |arg| {
                let (job, _) = arg
                    .downcast_mut::<(Job, i64)>()
                    .expect("a DDL job and its version");
                if !run_dml.load(Ordering::SeqCst)
                    && job.type_ == ActionType::ACTION_ADD_PRIMARY_KEY
                    && job.schema_state == SchemaState::WRITE_REORGANIZATION
                {
                    let Some(idx) = find_idx_info(&tk2, "test", "t", "primary") else {
                        return;
                    };
                    if idx.backfill_state != BackfillState::RUNNING || job.snapshot_version == 0 {
                        return;
                    }
                    if !backfill_done.load(Ordering::SeqCst) {
                        // Wait another round so that the backfill process is finished, but
                        // the info schema is not updated.
                        backfill_done.store(true, Ordering::SeqCst);
                        return;
                    }
                    run_dml.store(true, Ordering::SeqCst);
                    // Add delete record 4 to the temporary index.
                    errs.ok(&tk2, "delete from t where c1 = 4;");
                }
            }
        },
    );
    tk.must_exec("alter table t add primary key idx(c1);");
    assert!(backfill_done.load(Ordering::SeqCst));
    assert!(run_dml.load(Ordering::SeqCst));
    errs.check();
    tk.must_exec("admin check table t;");
    tk.must_query("select * from t use index (primary);")
        .check(["1 2 3"]);
    tk.must_query("select * from t ignore index (primary);")
        .check(["1 2 3"]);
}

/// Go `TestAddIndexMergeVersionIndexValue`.
#[test]
fn test_add_index_merge_version_index_value() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    let mut tk2 = tk.new_tk();
    tk2.must_exec("use test");
    let tk2 = shared(tk2);
    tk.must_exec("create table t (c1 int);");
    tk.must_exec("insert into t values (1);");
    // Force onCreateIndex use the txn-merge process.
    force_txn_merge();

    let errs = Errs::default();
    let run_dml = Arc::new(AtomicBool::new(false));
    let ids = Arc::new(Mutex::new((0_i64, 0_i64)));
    let synced = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced",
        {
            let (tk2, errs, run_dml, ids) =
                (tk2.clone(), errs.clone(), run_dml.clone(), ids.clone());
            move |arg| {
                let job = job_of(arg);
                if !run_dml.load(Ordering::SeqCst)
                    && job.type_ == ActionType::ACTION_ADD_INDEX
                    && job.schema_state == SchemaState::WRITE_REORGANIZATION
                {
                    let Some(idx) = find_idx_info(&tk2, "test", "t", "idx") else {
                        return;
                    };
                    if idx.backfill_state != BackfillState::READY_TO_MERGE {
                        return;
                    }
                    run_dml.store(true, Ordering::SeqCst);
                    *ids.lock().unwrap() = (job.table_id, idx.id);
                    errs.ok(&tk2, "insert into t values (2);");
                }
            }
        },
    );
    tk.must_exec("alter table t add unique index idx(c1);");
    drop(synced);
    assert!(run_dml.load(Ordering::SeqCst));
    errs.check();
    tk.must_exec("admin check table t;");
    tk.must_query("select * from t use index (idx);")
        .check(["1", "2"]);
    tk.must_query("select * from t ignore index (idx);")
        .check(["1", "2"]);

    let (tbl_id, idx_id) = *ids.lock().unwrap();
    let (_, opener) = tk.session().gc_worker_parts_for_test();
    let mut transaction = opener.begin_read_only().unwrap();
    let (start, end) = tidb_tablecodec::get_table_index_key_range(tbl_id, idx_id);
    let pairs = tidb_infoschema::cluster_catalog::MetaSnapshot::scan_range(
        &mut tidb_infoschema_issyncer::real_tikv_catalog::TransactionMetaSnapshot::new(
            &mut transaction,
            tidb_ddl::embedded_store::IN_PROCESS_TIMEOUT,
        ),
        &start,
        &end,
    )
    .unwrap();
    assert!(!pairs.is_empty());
    // The origin index value should not have 'm' version appended.
    assert_eq!(pairs[0].1, vec![0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1]);
}

/// Go `TestAddIndexMergeIndexUntouchedValue`.
#[test]
fn test_add_index_merge_index_untouched_value() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    let mut tk2 = tk.new_tk();
    tk2.must_exec("use test");
    let tk2 = shared(tk2);
    tk.must_exec(
        "create table t (
    	id int not null auto_increment,
		k int not null default '0',
		c char(120) not null default '',
		pad char(60) not null default '',
		primary key (id) clustered,
		key k_1(k));",
    );
    tk.must_exec("insert into t values (1, 1, 'a', 'a')");
    // Force onCreateIndex use the txn-merge process.
    force_txn_merge();

    let errs = Errs::default();
    let run_insert = Arc::new(AtomicBool::new(false));
    let run_update = Arc::new(AtomicBool::new(false));
    let synced = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced",
        {
            let (tk2, errs, run_insert, run_update) = (
                tk2.clone(),
                errs.clone(),
                run_insert.clone(),
                run_update.clone(),
            );
            move |arg| {
                let job = job_of(arg);
                if job.type_ != ActionType::ACTION_ADD_INDEX
                    || job.schema_state != SchemaState::WRITE_REORGANIZATION
                {
                    return;
                }
                let Some(idx) = find_idx_info(&tk2, "test", "t", "idx") else {
                    return;
                };
                if !run_insert.load(Ordering::SeqCst) {
                    if idx.backfill_state != BackfillState::RUNNING || job.snapshot_version == 0 {
                        return;
                    }
                    run_insert.store(true, Ordering::SeqCst);
                    errs.ok(&tk2, "insert into t values (100, 1, 'a', 'a');");
                }
                if !run_update.load(Ordering::SeqCst) {
                    if idx.backfill_state != BackfillState::READY_TO_MERGE {
                        return;
                    }
                    run_update.store(true, Ordering::SeqCst);
                    errs.ok(&tk2, "begin;");
                    errs.ok(&tk2, "update t set k=k+1 where id = 100;");
                    errs.ok(&tk2, "commit;");
                }
            }
        },
    );
    tk.must_exec("alter table t add index idx(c);");
    drop(synced);
    assert!(run_update.load(Ordering::SeqCst));
    errs.check();
    tk.must_exec("admin check table t;");
    tk.must_query("select * from t use index (idx);")
        .check(["1 1 a a", "100 2 a a"]);
    tk.must_query("select * from t ignore index (idx);")
        .check(["1 1 a a", "100 2 a a"]);
}

/// Go `TestCreateUniqueIndexKeyExist`: a unique index over an expression;
/// a temp key's deleted mark is skipped when checking it exists.
#[test]
fn test_create_unique_index_key_exist() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(a int default 0, b int default 0)");
    tk.must_exec("insert into t values (1, 1), (2, 2), (3, 3), (4, 4)");

    let mut tk1 = tk.new_tk();
    tk1.must_exec("use test");
    let tk1 = shared(tk1);

    let state_delete_only_sqls = [
        "insert into t values (5, 5)",
        "begin pessimistic;",
        "insert into t select * from t",
        "rollback",
        "insert into t set b = 6",
        "update t set b = 7 where a = 1",
        "delete from t where b = 4",
    ];

    // If waitReorg timeout, the worker may enter writeReorg more than 2 times.
    let reorg_time = Arc::new(AtomicUsize::new(0));
    let errs = Errs::default();
    let _synced = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced",
        {
            let (tk1, errs, reorg_time) = (tk1.clone(), errs.clone(), reorg_time.clone());
            move |arg| {
                match job_of(arg).schema_state {
                    SchemaState::DELETE_ONLY => {
                        for sql in state_delete_only_sqls {
                            errs.ok(&tk1, sql);
                        }
                        // (1, 7), (2, 2), (3, 3), (5, 5), (0, 6)
                    }
                    SchemaState::WRITE_ONLY => {
                        errs.ok(&tk1, "insert into t values (8, 8)");
                        errs.ok(&tk1, "update t set b = 7 where a = 2");
                        errs.ok(&tk1, "delete from t where b = 3");
                        // (1, 7), (2, 7), (5, 5), (0, 6), (8, 8)
                    }
                    SchemaState::WRITE_REORGANIZATION => {
                        if reorg_time.load(Ordering::SeqCst) >= 1 {
                            return;
                        }
                        reorg_time.fetch_add(1, Ordering::SeqCst);
                        errs.ok(&tk1, "insert into t values (10, 10)");
                        errs.ok(&tk1, "delete from t where b = 6");
                        errs.ok(&tk1, "insert into t set b = 9");
                        errs.ok(&tk1, "update t set b = 7 where a = 5");
                        // (1, 7), (2, 7), (5, 7), (8, 8), (10, 10), (0, 9)
                    }
                    _ => {}
                }
            }
        },
    );
    tk.must_exec("alter table t add unique index idx((a*b+1))");
    errs.check();
    tk.must_exec("admin check table t");
    tk.must_query("select * from t order by a, b")
        .check(["0 9", "1 7", "2 7", "5 7", "8 8", "10 10"]);
}

/// Go `TestAddIndexMergeIndexUpdateOnDeleteOnly`.
#[test]
fn test_add_index_merge_index_update_on_delete_only() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    let mut tk2 = tk.new_tk();
    tk2.must_exec("use test");
    let tk2 = shared(tk2);
    tk.must_exec("CREATE TABLE t (a DATE NULL DEFAULT '1619-01-18', b BOOL NULL DEFAULT '0') CHARACTER SET 'utf8mb4' COLLATE 'utf8mb4_bin';");
    tk.must_exec("INSERT INTO t SET b = '1';");

    let update_sqls = [
        "UPDATE t SET a = '9432-05-10', b = '0';",
        "UPDATE t SET a = '9432-05-10', b = '1';",
    ];

    // Force onCreateIndex use the txn-merge process.
    force_txn_merge();
    tk.must_exec("set @@global.tidb_enable_mutation_checker = 1;");
    tk.must_exec("set @@global.tidb_txn_assertion_level = 'STRICT';");

    let errs = Errs::default();
    let synced = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced",
        {
            let (tk2, errs) = (tk2.clone(), errs.clone());
            move |arg| {
                if job_of(arg).schema_state == SchemaState::DELETE_ONLY {
                    for sql in update_sqls {
                        errs.ok(&tk2, sql);
                    }
                }
            }
        },
    );
    tk.must_exec("alter table t add index idx(b);");
    drop(synced);
    errs.check();
    tk.must_exec("admin check table t;");
}

/// Go `TestAddIndexMergeDeleteUniqueOnWriteOnly`.
#[test]
fn test_add_index_merge_delete_unique_on_write_only() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(a int default 0, b int default 0);");
    tk.must_exec("insert into t values (1, 1), (2, 2), (3, 3), (4, 4);");

    let mut tk1 = tk.new_tk();
    tk1.must_exec("use test");
    let tk1 = shared(tk1);

    let errs = Errs::default();
    let _synced = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced",
        {
            let (tk1, errs) = (tk1.clone(), errs.clone());
            move |arg| match job_of(arg).schema_state {
                SchemaState::DELETE_ONLY => errs.ok(&tk1, "insert into t values (5, 5);"),
                SchemaState::WRITE_ONLY => {
                    errs.ok(&tk1, "insert into t values (5, 7);");
                    errs.ok(&tk1, "delete from t where b = 7;");
                }
                _ => {}
            }
        },
    );
    tk.must_exec("alter table t add unique index idx(a);");
    errs.check();
    tk.must_exec("admin check table t;");
}

/// Go `TestAddIndexMergeDeleteNullUnique`.
#[test]
fn test_add_index_merge_delete_null_unique() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(id int primary key, a int default 0);");
    tk.must_exec("insert into t values (1, 1), (2, null);");

    let mut tk1 = tk.new_tk();
    tk1.must_exec("use test");
    let tk1 = shared(tk1);

    let errs = Errs::default();
    set_mock_dml_execution({
        let (tk1, errs) = (tk1.clone(), errs.clone());
        move || errs.ok(&tk1, "delete from t where id = 2;")
    });
    let _dml = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/mockDMLExecution",
        "1*return(true)->return(false)",
    );
    tk.must_exec("alter table t add unique index idx(a);");
    errs.check();
    tk.must_query("select count(1) from t;").check(["1"]);
    tk.must_exec("admin check table t;");
}

/// Go `TestAddIndexMergeDoubleDelete`.
#[test]
fn test_add_index_merge_double_delete() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(id int primary key, a int default 0);");

    let mut tk1 = tk.new_tk();
    tk1.must_exec("use test");
    let tk1 = shared(tk1);

    let errs = Errs::default();
    let _synced = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced",
        {
            let (tk1, errs) = (tk1.clone(), errs.clone());
            move |arg| {
                if job_of(arg).schema_state == SchemaState::WRITE_ONLY {
                    errs.ok(&tk1, "insert into t values (1, 1);");
                }
            }
        },
    );

    set_mock_dml_execution({
        let (tk1, errs) = (tk1.clone(), errs.clone());
        move || {
            errs.ok(&tk1, "delete from t where id = 1;");
            errs.ok(&tk1, "insert into t values (2, 1);");
            errs.ok(&tk1, "delete from t where id = 2;");
        }
    });
    let _dml = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/mockDMLExecution",
        "1*return(true)->return(false)",
    );
    tk.must_exec("alter table t add unique index idx(a);");
    errs.check();
    tk.must_query("select count(1) from t;").check(["0"]);
    tk.must_exec("admin check table t;");
}

/// Go `TestAddIndexMergeConflictWithPessimistic`: the merge waits for a
/// pessimistic transaction holding the row's lock.
#[test]
fn test_add_index_merge_conflict_with_pessimistic() {
    if tidb_config_kerneltype::is_next_gen() {
        // MDL is always enabled and read only in nextgen
        return;
    }
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    let mut tk2 = tk.new_tk();
    tk2.must_exec("use test");
    let tk2 = shared(tk2);
    tk.must_exec("CREATE TABLE t (id int primary key, a int);");
    tk.must_exec("INSERT INTO t VALUES (1, 1);");

    // Go shortens ddl.CheckBackfillJobFinishInterval for the distributed
    // backfill's ReadyToMerge conversion; the txn-merge process below polls
    // nothing.

    // Force onCreateIndex use the txn-merge process.
    force_txn_merge();
    tk.must_exec("set @@global.tidb_enable_metadata_lock = 0;");

    let errs = Errs::default();
    let run_pessimistic_txn = Arc::new(AtomicBool::new(false));
    let (after_pess_dml_tx, after_pess_dml) = std::sync::mpsc::sync_channel::<()>(1);
    let step = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep",
        {
            let (tk2, errs, run_pessimistic_txn) =
                (tk2.clone(), errs.clone(), run_pessimistic_txn.clone());
            let after_pess_dml_tx = Mutex::new(after_pess_dml_tx);
            move |arg| {
                let job = job_of(arg);
                if job.schema_state == SchemaState::WRITE_ONLY {
                    // Write a record to the temp index.
                    errs.ok(&tk2, "update t set a = 2 where id = 1;");
                }
                if !run_pessimistic_txn.load(Ordering::SeqCst)
                    && job.schema_state == SchemaState::WRITE_REORGANIZATION
                {
                    let Some(idx) = find_idx_info(&tk2, "test", "t", "idx") else {
                        return;
                    };
                    if idx.backfill_state != BackfillState::READY_TO_MERGE {
                        return;
                    }
                    run_pessimistic_txn.store(true, Ordering::SeqCst);
                    errs.ok(&tk2, "begin pessimistic;");
                    errs.ok(&tk2, "update t set a = 3 where id = 1;");
                    let _ = after_pess_dml_tx.lock().unwrap().send(());
                }
            }
        },
    );
    let (after_commit_tx, after_commit) = std::sync::mpsc::sync_channel::<()>(1);
    let mut ddl = tk.new_tk();
    ddl.must_exec("use test");
    let alter = std::thread::spawn(move || {
        ddl.must_exec("alter table t add index idx(a);");
        let _ = after_commit_tx.send(());
    });
    assert!(
        after_commit
            .recv_timeout(std::time::Duration::from_millis(300))
            .is_err(),
        "should be blocked by the pessimistic txn"
    );
    after_pess_dml.recv().unwrap();
    tk2.lock().unwrap().must_exec("rollback;");
    after_commit.recv().unwrap();
    alter.join().unwrap();
    drop(step);
    errs.check();
    tk.must_exec("admin check table t;");
    tk.must_query("select * from t;").check(["1 2"]);
}

/// Go `TestNextGenPessimisticTxnNotFailWithTempIndex`.
#[test]
fn test_next_gen_pessimistic_txn_not_fail_with_temp_index() {
    if !tidb_config_kerneltype::is_next_gen() {
        // only meaningful when next-gen kernel enforces temp index locking
        return;
    }
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t_pess");
    tk.must_exec("create table t_pess (id int primary key, b int);");
    tk.must_exec("insert into t_pess values (1, 1);");
    force_txn_merge();

    let lookup = shared(tk.new_tk());
    let started = Arc::new(AtomicBool::new(false));
    let (txn_done_tx, txn_done) = std::sync::mpsc::sync_channel::<Option<String>>(1);
    let tk2 = shared(tk.new_tk());
    let _synced = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced",
        {
            let (lookup, started, tk2) = (lookup.clone(), started.clone(), tk2.clone());
            let txn_done_tx = Mutex::new(Some(txn_done_tx));
            move |arg| {
                let job = job_of(arg);
                if job.type_ != ActionType::ACTION_ADD_INDEX
                    || job.schema_state != SchemaState::WRITE_REORGANIZATION
                {
                    return;
                }
                let Some(idx) = find_idx_info(&lookup, "test", "t_pess", "idx_b") else {
                    return;
                };
                if idx.backfill_state != BackfillState::RUNNING
                    || started.swap(true, Ordering::SeqCst)
                {
                    return;
                }
                // let the user transaction acquire pessimistic lock first
                let (ready_tx, ready) = std::sync::mpsc::sync_channel::<()>(1);
                let tk2 = tk2.clone();
                let done = txn_done_tx.lock().unwrap().take().unwrap();
                std::thread::spawn(move || {
                    let mut tk2 = tk2.lock().unwrap();
                    tk2.must_exec("use test");
                    tk2.must_exec("begin pessimistic");
                    tk2.must_exec("update t_pess set b = b + 10 where id = 1");
                    ready_tx.send(()).unwrap();
                    std::thread::sleep(std::time::Duration::from_millis(200));
                    let _ = done.send(tk2.exec_to_err("commit").map(|error| error.error_string()));
                });
                // Wait for the txn to hold the pessimistic lock
                ready.recv().unwrap();
            }
        },
    );

    // Assert: both user transaction and DDL will succeed, and data are consistent
    tk.must_exec("alter table t_pess add index idx_b(b);");
    assert!(started.load(Ordering::SeqCst));
    assert_eq!(txn_done.recv().unwrap(), None);
    tk.must_exec("admin check table t_pess");
    tk.must_query("select * from t_pess").check(["1 11"]);
}

/// The DML Go's two `*OnMerging` tests run once the merge starts.
fn on_merging(
    tk1: &Shared,
    errs: &Errs,
    run: impl Fn(&Shared, &Errs) + Send + Sync + 'static,
) -> tidb_failpoint::Guard {
    let once = AtomicBool::new(false);
    let (tk1, errs) = (tk1.clone(), errs.clone());
    tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforeRunReorgJobAndHandleErr",
        move |arg| {
            let all_index_infos = arg
                .downcast_mut::<Vec<IndexInfo>>()
                .expect("the job's index infos");
            if all_index_infos[0].backfill_state == BackfillState::MERGING
                && !once.swap(true, Ordering::SeqCst)
            {
                run(&tk1, &errs);
            }
        },
    )
}

/// Go `TestAddIndexMergeInsertOnMerging`.
#[test]
fn test_add_index_merge_insert_on_merging() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(a int default 0, b int default 0)");

    let mut tk1 = tk.new_tk();
    tk1.must_exec("use test");
    let tk1 = shared(tk1);

    let errs = Errs::default();
    let _synced = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced",
        {
            let (tk1, errs) = (tk1.clone(), errs.clone());
            move |arg| match job_of(arg).schema_state {
                SchemaState::DELETE_ONLY => errs.ok(&tk1, "insert into t values (5, 5)"),
                SchemaState::WRITE_ONLY => {
                    errs.ok(&tk1, "insert into t values (5, 7)");
                    errs.ok(&tk1, "delete from t where b = 7");
                }
                _ => {}
            }
        },
    );

    let _merging = on_merging(&tk1, &errs, |tk1, errs| {
        errs.err(tk1, "insert into t values (5, 8);"); // [kv:1062]Duplicate entry '5' for key 't.idx'
        errs.ok(
            tk1,
            "insert into t values (5, 8) on duplicate key update a = 6;",
        ); // The row should be normally updated to (6, 5).
    });
    tk.must_exec("alter table t add unique index idx(a);");
    errs.check();
    tk.must_exec("admin check table t;");
    tk.must_query("select * from t;").check(["6 5"]);
}

/// Go `TestAddIndexMergeReplaceOnMerging`.
#[test]
fn test_add_index_merge_replace_on_merging() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(a int default 0, b int default 0);");
    tk.must_exec("insert into t values (5, 5);");

    let mut tk1 = tk.new_tk();
    tk1.must_exec("use test");
    let tk1 = shared(tk1);

    let errs = Errs::default();
    set_mock_dml_execution({
        let (tk1, errs) = (tk1.clone(), errs.clone());
        move || errs.ok(&tk1, "delete from t where b = 5;")
    });

    let _merging = on_merging(&tk1, &errs, |tk1, errs| {
        errs.ok(tk1, "replace into t values (5, 8);")
    });

    let _dml = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/mockDMLExecution",
        "1*return(true)->return(false)",
    );
    tk.must_exec("alter table t add unique index idx(a);");
    errs.check();
    tk.must_exec("admin check table t;");
    tk.must_query("select * from t;").check(["5 8"]);
}

/// Go `TestAddIndexMergeInsertToDeletedTempIndex`.
#[test]
fn test_add_index_merge_insert_to_deleted_temp_index() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(a int default 0, b int default 0)");
    tk.must_exec("insert into t values (5, 5);");

    let mut tk1 = tk.new_tk();
    tk1.must_exec("use test");
    let tk1 = shared(tk1);

    let errs = Errs::default();
    let _synced = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced",
        {
            let (tk1, errs) = (tk1.clone(), errs.clone());
            move |arg| {
                if job_of(arg).schema_state == SchemaState::WRITE_ONLY {
                    errs.ok(&tk1, "delete from t where b = 5");
                    errs.ok(&tk1, "set @@tidb_constraint_check_in_place = true;");
                    errs.ok(&tk1, "insert into t values (5, 8);");
                    errs.err(&tk1, "insert into t values (5, 8);");
                    errs.ok(&tk1, "set @@tidb_constraint_check_in_place = false;");
                    errs.err(&tk1, "insert into t values (5, 8);");
                }
            }
        },
    );

    tk.must_exec("alter table t add unique index idx(a);");
    errs.check();
    tk.must_exec("admin check table t;");
    tk.must_query("select * from t;").check(["5 8"]);
}

/// Go `TestAddIndexMergeReplaceDelete`.
#[test]
fn test_add_index_merge_replace_delete() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(id int primary key, a int default 0);");

    let mut tk1 = tk.new_tk();
    tk1.must_exec("use test");
    let tk1 = shared(tk1);
    // Don't skip merging temp index, otherwise MockDMLExecutionMerging will not execute.
    let _no_skip = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/skipReorgWorkForTempIndex",
        "return(false)",
    );

    let errs = Errs::default();
    let _synced = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced",
        {
            let (tk1, errs) = (tk1.clone(), errs.clone());
            move |arg| {
                if job_of(arg).schema_state == SchemaState::DELETE_ONLY {
                    errs.ok(&tk1, "insert into t values (1, 1);");
                }
            }
        },
    );

    set_mock_dml_execution_merging({
        let (tk1, errs) = (tk1.clone(), errs.clone());
        move || {
            errs.ok(&tk1, "replace into t values (2, 1);");
            errs.ok(&tk1, "delete from t where id = 2;");
        }
    });
    let _merging = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/mockDMLExecutionMerging",
        "1*return(true)->return(false)",
    );
    tk.must_exec("alter table t add unique index idx(a);");
    errs.check();
    tk.must_exec("admin check table t;");
    tk.must_query("select * from t;").check_empty();
}

/// Go `TestAddIndexMergeDeleteDifferentHandle`.
#[test]
fn test_add_index_merge_delete_different_handle() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(id int primary key, c char(10));");
    tk.must_exec("insert into t values (1, 'a');");

    let mut tk1 = tk.new_tk();
    tk1.must_exec("use test");
    let tk1 = shared(tk1);

    let errs = Errs::default();
    let run_dml = Arc::new(AtomicBool::new(false));
    let _synced = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced",
        {
            let (tk1, errs, run_dml) = (tk1.clone(), errs.clone(), run_dml.clone());
            move |arg| {
                let job = job_of(arg);
                if run_dml.load(Ordering::SeqCst) || job.snapshot_version == 0 {
                    return;
                }
                if job.schema_state == SchemaState::WRITE_REORGANIZATION {
                    errs.ok(&tk1, "insert into t values (2, 'a');");
                    errs.ok(&tk1, "replace into t values (3, 'a');");
                    run_dml.store(true, Ordering::SeqCst);
                }
            }
        },
    );

    set_mock_dml_execution({
        let (tk1, errs) = (tk1.clone(), errs.clone());
        // It is too late to remove the duplicated index value.
        move || errs.ok(&tk1, "delete from t where id = 1;")
    });
    let _dml = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/mockDMLExecution",
        "1*return(true)->return(false)",
    );
    tk.must_get_err_code(
        "alter table t add unique index idx(c);",
        tidb_errno::errcode::ErrDupEntry,
    );
    errs.check();
    tk.must_exec("admin check table t;");
    tk.must_query("select * from t;").check(["3 a"]);
}

/// Go `TestAddIndexDecodeTempIndexCommonHandle`.
#[test]
fn test_add_index_decode_temp_index_common_handle() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec(
        "create table t(id_a bigint, id_b char(20), c char(20), primary key (id_a, id_b));",
    );
    tk.must_exec("insert into t values (1, 'id_1', 'char_1');");

    let mut tk1 = tk.new_tk();
    tk1.must_exec("use test");
    let tk1 = shared(tk1);

    let errs = Errs::default();
    let run_dml = Arc::new(AtomicBool::new(false));
    let _synced = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced",
        {
            let (tk1, errs, run_dml) = (tk1.clone(), errs.clone(), run_dml.clone());
            move |arg| {
                let job = job_of(arg);
                if run_dml.load(Ordering::SeqCst) || job.snapshot_version == 0 {
                    return;
                }
                if job.schema_state == SchemaState::WRITE_REORGANIZATION {
                    errs.ok(&tk1, "insert into t values (2, 'id_2', 'char_2');");
                    errs.ok(&tk1, "insert into t values (3, 'id_3', 'char_3');");
                    run_dml.store(true, Ordering::SeqCst);
                }
            }
        },
    );

    tk.must_exec("alter table t add unique index idx(c);");
    errs.check();
    tk.must_exec("admin check table t;");
    tk.must_query("select * from t;")
        .check(["1 id_1 char_1", "2 id_2 char_2", "3 id_3 char_3"]);
}

/// Go `TestAddIndexInsertIgnoreOnBackfill`.
#[test]
fn test_add_index_insert_ignore_on_backfill() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(id int primary key, b int);");

    let mut tk1 = tk.new_tk();
    tk1.must_exec("use test");
    let tk1 = shared(tk1);

    let errs = Errs::default();
    let run_dml = Arc::new(AtomicBool::new(false));
    let _synced = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced",
        {
            let (tk1, errs, run_dml) = (tk1.clone(), errs.clone(), run_dml.clone());
            move |arg| {
                if run_dml.load(Ordering::SeqCst) {
                    return;
                }
                if job_of(arg).schema_state == SchemaState::WRITE_REORGANIZATION {
                    errs.ok(&tk1, "insert ignore into t values (1, 1);");
                    errs.ok(&tk1, "insert ignore into t values (2, 2);");
                    errs.ok(&tk1, "update t set b = null where id = 1;");
                    run_dml.store(true, Ordering::SeqCst);
                }
            }
        },
    );

    tk.must_exec("alter table t add unique index idx(b);");
    errs.check();
    tk.must_exec("admin check table t;");
    tk.must_query("select * from t;").check(["1 <nil>", "2 2"]);
}

/// Go `TestAddIndexMultipleDelete`.
#[test]
fn test_add_index_multiple_delete() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(id int primary key, b int);");
    tk.must_exec("insert into t values (1, 1), (2, 1), (3, 1), (4, 1), (5, 1), (6, 1);");

    let mut tk1 = tk.new_tk();
    tk1.must_exec("use test");
    let tk1 = shared(tk1);

    let errs = Errs::default();
    let _synced = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced",
        {
            let (tk1, errs) = (tk1.clone(), errs.clone());
            move |arg| match job_of(arg).schema_state {
                SchemaState::DELETE_ONLY => errs.ok(&tk1, "delete from t where id in (4, 5, 6);"),
                SchemaState::WRITE_ONLY => errs.ok(&tk1, "delete from t where id in (2, 3);"),
                _ => {}
            }
        },
    );

    set_mock_dml_execution({
        let (tk1, errs) = (tk1.clone(), errs.clone());
        move || errs.ok(&tk1, "delete from t where id = 1;")
    });
    let _dml = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/mockDMLExecution",
        "1*return(true)->return(false)",
    );
    tk.must_exec("alter table t add unique index idx(b);");
    errs.check();
    tk.must_exec("admin check table t;");
    tk.must_query("select * from t;").check_empty();
}

/// Go `TestAddIndexDuplicateAndWriteConflict`.
#[test]
fn test_add_index_duplicate_and_write_conflict() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(id int primary key, b int);");
    tk.must_exec("insert into t values (1, 1);");

    let mut tk1 = tk.new_tk();
    tk1.must_exec("use test");
    let tk1 = shared(tk1);

    let errs = Errs::default();
    let run_cancel = Arc::new(AtomicBool::new(false));
    let _step = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep",
        {
            let (tk1, errs, run_cancel) = (tk1.clone(), errs.clone(), run_cancel.clone());
            move |arg| {
                let job = job_of(arg);
                if run_cancel.load(Ordering::SeqCst) {
                    return;
                }
                if job.schema_state == SchemaState::WRITE_ONLY {
                    errs.ok(&tk1, "insert into t values (2, 1);");
                }
                if job.state == JobState::ROLLINGBACK {
                    errs.ok(&tk1, &format!("admin cancel ddl jobs {}", job.id));
                    run_cancel.store(true, Ordering::SeqCst);
                }
            }
        },
    );

    tk.must_get_err_code(
        "alter table t add unique index idx(b);",
        tidb_errno::errcode::ErrCancelledDDLJob,
    );
    errs.check();
    tk.must_exec("admin check table t;");
    tk.must_query("select * from t;").check(["1 1", "2 1"]);
}

/// Go `TestAddIndexUpdateUntouchedValues`.
#[test]
fn test_add_index_update_untouched_values() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(id int primary key, b int, k int);");
    tk.must_exec("insert into t values (1, 1, 1);");

    let mut tk1 = tk.new_tk();
    tk1.must_exec("use test");
    let tk1 = shared(tk1);

    let errs = Errs::default();
    let run_dml = Arc::new(AtomicBool::new(false));
    let _step = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep",
        {
            let (tk1, errs, run_dml) = (tk1.clone(), errs.clone(), run_dml.clone());
            move |arg| {
                if run_dml.load(Ordering::SeqCst) {
                    return;
                }
                if job_of(arg).schema_state == SchemaState::WRITE_REORGANIZATION {
                    errs.ok(&tk1, "begin;");
                    errs.ok(&tk1, "update t set k=k+1 where id = 1;");
                    // Should not report "invalid temp index value".
                    errs.ok(&tk1, "insert into t values (2, 1, 2);");
                    errs.ok(&tk1, "commit;");
                    run_dml.store(true, Ordering::SeqCst);
                }
            }
        },
    );

    tk.must_get_err_code(
        "alter table t add unique index idx(b);",
        tidb_errno::errcode::ErrDupEntry,
    );
    errs.check();
    tk.must_exec("admin check table t;");
    tk.must_query("select * from t;").check(["1 1 2", "2 1 2"]);
}

/// Go `TestAddUniqueIndexFalsePositiveDuplicate`.
#[test]
fn test_add_unique_index_false_positive_duplicate() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec(
        "create table t(a bigint DEFAULT '-13202',
        b varchar(221) NOT NULL DEFAULT 'dup',
        unique key exist_idx(b),
        PRIMARY KEY (a));",
    );
    tk.must_exec("INSERT INTO t VALUES (1,'1'), (2,'dup');");

    let mut tk1 = tk.new_tk();
    tk1.must_exec("use test");
    let tk1 = shared(tk1);
    let errs = Errs::default();
    set_mock_dml_execution({
        let (tk1, errs) = (tk1.clone(), errs.clone());
        move || errs.ok(&tk1, "replace into `t` values (3, 'dup');")
    });
    let _dml = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/mockDMLExecution",
        "1*return(true)->return(false)",
    );

    tk.must_exec("alter table t add unique index idx(b);");
    errs.check();
    tk.must_exec("admin check table t;");
}

/// Go `TestAddIndexSkipReorgCheck`.
#[test]
fn test_add_index_skip_reorg_check() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int);");

    let skip_table_reorg = Arc::new(AtomicBool::new(false));
    let skip_temp_idx_reorg = Arc::new(AtomicBool::new(false));
    let _table = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterCheckTableReorgCanSkip",
        {
            let skip = skip_table_reorg.clone();
            move |_| skip.store(true, Ordering::SeqCst)
        },
    );
    let _temp = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterCheckTempIndexReorgCanSkip",
        {
            let skip = skip_temp_idx_reorg.clone();
            move |_| skip.store(true, Ordering::SeqCst)
        },
    );
    tk.must_exec("alter table t add index idx1(a);");
    assert!(skip_table_reorg.load(Ordering::SeqCst));
    assert!(skip_temp_idx_reorg.load(Ordering::SeqCst));

    skip_table_reorg.store(false, Ordering::SeqCst);
    skip_temp_idx_reorg.store(false, Ordering::SeqCst);
    tk.must_exec("insert into t values (1);");
    tk.must_exec("alter table t add index idx2(a);");
    assert!(!skip_table_reorg.load(Ordering::SeqCst));
    assert!(skip_temp_idx_reorg.load(Ordering::SeqCst));

    skip_table_reorg.store(false, Ordering::SeqCst);
    skip_temp_idx_reorg.store(false, Ordering::SeqCst);
    let tk2 = shared(tk.new_tk());
    let run_dml = Arc::new(AtomicBool::new(false));
    let _step = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep",
        {
            let (tk2, run_dml) = (tk2.clone(), run_dml.clone());
            move |arg| {
                if run_dml.load(Ordering::SeqCst) {
                    return;
                }
                if job_of(arg).schema_state == SchemaState::WRITE_REORGANIZATION {
                    let mut tk2 = tk2.lock().unwrap();
                    tk2.must_exec("use test");
                    tk2.must_exec("insert into t values (2);");
                    run_dml.store(true, Ordering::SeqCst);
                }
            }
        },
    );
    tk.must_exec("alter table t add index idx3(a);");
    assert!(!skip_table_reorg.load(Ordering::SeqCst));
    assert!(!skip_temp_idx_reorg.load(Ordering::SeqCst));
    tk.must_query("select * from t;").check(["1", "2"]);
    tk.must_exec("admin check table t;");
}

/// Go `TestAddIndexInsertAfterReorgSkipCheck`.
#[test]
fn test_add_index_insert_after_reorg_skip_check() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int);");
    let tk2 = shared(tk.new_tk());
    let table = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterCheckTableReorgCanSkip",
        {
            let tk2 = tk2.clone();
            move |_| {
                let mut tk2 = tk2.lock().unwrap();
                tk2.must_exec("use test");
                tk2.must_exec("insert into t values (1);");
            }
        },
    );
    tk.must_exec("alter table t add index idx(a);");
    tk.must_query("select * from t;").check(["1"]);
    tk.must_exec("admin check table t;");
    drop(table);

    tk.must_exec("truncate table t;");
    let _temp = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterCheckTempIndexReorgCanSkip",
        {
            let tk2 = tk2.clone();
            move |_| {
                let mut tk2 = tk2.lock().unwrap();
                tk2.must_exec("use test");
                tk2.must_exec("insert into t values (2);");
            }
        },
    );
    tk.must_exec("alter table t add index idx2(a);");
    tk.must_query("select * from t;").check(["2"]);
    tk.must_exec("admin check table t;");
}
