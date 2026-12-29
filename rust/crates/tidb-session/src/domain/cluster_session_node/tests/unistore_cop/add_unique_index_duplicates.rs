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

//! Go `pkg/ddl/tests/indexmerge/merge_test.go` and `pkg/ddl/db_test.go`
//! (b0a5f4353f): the duplicate checks of statements that run while ADD
//! UNIQUE INDEX merges its temporary index, some of them on a transaction
//! that still sees the merging schema after the next one stopped writing the
//! temporary index.

use super::job_worker_tests::durable_table;
use super::*;
use tidb_goruntime::sync::Mutex;
use tidb_model::{ActionType, BackfillState, IndexInfo, Job, SchemaState};

const AFTER_SYNC: &str = "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced";
const BEFORE_SYNC: &str = "github.com/pingcap/tidb/pkg/ddl/beforeWaitSchemaSynced";

type Kit = Arc<Mutex<crate::testkit::TestKit>>;

/// What the DDL callbacks saw; the test checks it once the DDL returns.
#[derive(Default)]
struct Seen {
    /// Go `callbackErr`.
    error: Option<String>,
    /// Go `insertErr`.
    insert_error: Option<String>,
    /// The statement of the early schema state ran.
    prepared: bool,
    /// The old transaction began under the merging schema.
    started: bool,
    /// The old transaction wrote after the merge.
    checked: bool,
}

struct Fixture {
    stack: Arc<UnistoreClusterStack>,
    tk: Mutex<crate::testkit::TestKit>,
    /// Go `tkNew`: follows the newest schema.
    new: Kit,
    /// Go `tkOld`: keeps the merging schema in its transaction.
    old: Kit,
    seen: Arc<Mutex<Seen>>,
}

fn run(kit: &Kit, sql: &str) -> Result<(), String> {
    match kit.lock().unwrap().exec_to_err(sql) {
        Some(error) => Err(format!("{sql}: {error}")),
        None => Ok(()),
    }
}

fn run_all(kit: &Kit, statements: &[&str]) -> Result<(), String> {
    statements.iter().try_for_each(|sql| run(kit, sql))
}

/// Go `testutil.FindIdxInfo(dom, "test", "t", "idx")`.
fn domain_index(stack: &UnistoreClusterStack) -> Option<IndexInfo> {
    let (_, table) = stack.factory.catalog.get_latest().table_info_by_name("test", "t")?;
    let table = table.read();
    table.indices.iter_deref().find(|index| index.read().name.lowercase() == "idx").map(|index| index.read().clone())
}

/// Go `dom.Reload()`, up to schema `version`.
fn dom_reload(stack: &UnistoreClusterStack, version: i64) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while stack.factory.catalog_snapshot().schema_meta_version() < version {
        assert!(std::time::Instant::now() < deadline, "the domain did not load version {version}");
        stack.workers.reloader.waker().nudge();
        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(1));
    }
}

/// The temporary index's first entry: its key and history (Go's
/// `GetSnapshot(MaxVersion).Iter(GetTableIndexKeyRange(..))`).
fn first_temp_entry(
    kit: &Kit,
    table_id: i64,
    index_id: i64,
) -> Option<(Vec<u8>, Vec<tidb_tablecodec::TempIndexValueElem>)> {
    let (start, end) =
        tidb_tablecodec::get_table_index_key_range(table_id, tidb_tablecodec::table_key::TEMP_INDEX_PREFIX | index_id);
    let mut kit = kit.lock().unwrap();
    let domain = kit.session().domain_services().unwrap().domain.upgrade().unwrap();
    let ts = domain.transactions.store().get_oracle().get_timestamp().unwrap();
    let pairs = tidb_infoschema::cluster_catalog::MetaSnapshot::scan_range(
        &mut domain.get_snapshot_meta(ts).unwrap(),
        &start,
        &end,
    )
    .unwrap();
    pairs.into_iter().next().map(|(key, value)| {
        (key, tidb_tablecodec::decode_temp_index_value(&value).unwrap())
    })
}

fn names_row_1(handle: Option<&tidb_kv::Handle>) -> bool {
    handle.is_some_and(|handle| handle.equal(&tidb_kv::IntHandle::new(1).into()))
}

impl Fixture {
    fn new(connection_id: u64) -> Self {
        // Go `ingest.LitInitialized = false`: the transaction backfill.
        tidb_ddl_ingest::env::LIT_INITIALIZED.store(false, std::sync::atomic::Ordering::SeqCst);
        let (stack, _users) = cop_backed_stack();
        let kit = |id| {
            let mut tk = testkit(&stack, id);
            tk.must_exec("use test");
            tk
        };
        let (tk, new, old) = (kit(connection_id), kit(connection_id + 1), kit(connection_id + 2));
        Self {
            stack: Arc::new(stack),
            tk: Mutex::new(tk),
            new: Arc::new(Mutex::new(new)),
            old: Arc::new(Mutex::new(old)),
            seen: Arc::default(),
        }
    }

    /// Runs `prepare` on every synced ADD INDEX step until it answers
    /// `Some`, and begins the old transaction under the merging schema.
    fn on_synced(
        &self,
        prepare: impl Fn(&Job, &IndexInfo, &Kit) -> Option<Result<(), String>> + Send + Sync + 'static,
    ) -> tidb_failpoint::Guard {
        let (stack, new, old, seen) =
            (Arc::downgrade(&self.stack), Arc::clone(&self.new), Arc::clone(&self.old), Arc::clone(&self.seen));
        tidb_failpoint::enable_call_for_test(AFTER_SYNC, move |arg| {
            let job = arg.downcast_mut::<Job>().expect("a DDL job");
            let mut seen = seen.lock().unwrap();
            if job.type_ != ActionType::ACTION_ADD_INDEX || seen.error.is_some() {
                return;
            }
            let Some(index) = stack.upgrade().and_then(|stack| domain_index(&stack)) else { return };
            if !seen.prepared {
                if let Some(result) = prepare(job, &index, &new) {
                    seen.prepared = true;
                    seen.error = result.err();
                }
            }
            if seen.error.is_none() && index.backfill_state == BackfillState::MERGING && !seen.started {
                seen.started = true;
                seen.error = run_all(&old, &["begin pessimistic", "select * from t"]).err();
            }
        })
    }

    /// Runs `check` once the stored index is `BackfillStateInapplicable`
    /// while the old transaction still holds the merging schema. `check`
    /// gets a closure that loads the newest schema (Go `dom.Reload`).
    fn on_inapplicable(
        &self,
        check: impl Fn(&Job, i64, &dyn Fn(), &Kit, &Kit, &mut Seen) -> Result<(), String> + Send + Sync + 'static,
    ) -> tidb_failpoint::Guard {
        let (stack, new, old, seen) =
            (Arc::downgrade(&self.stack), Arc::clone(&self.new), Arc::clone(&self.old), Arc::clone(&self.seen));
        tidb_failpoint::enable_call_for_test(BEFORE_SYNC, move |arg| {
            let (job, version) = arg.downcast_mut::<(Job, i64)>().expect("Go's (job, schemaVer)");
            let mut seen = seen.lock().unwrap();
            if job.type_ != ActionType::ACTION_ADD_INDEX || !seen.started || seen.checked {
                return;
            }
            let Some(stack) = stack.upgrade() else { return };
            let stored = durable_table(&stack, &mut new.lock().unwrap(), "t");
            let Some(index_id) = stored
                .indices
                .iter_deref()
                .find(|index| {
                    index.read().name.lowercase() == "idx" && index.read().backfill_state == BackfillState::INAPPLICABLE
                })
                .map(|index| index.read().id)
            else {
                return;
            };
            seen.checked = true;
            if seen.error.is_none() {
                let reload = || dom_reload(&stack, *version);
                seen.error = check(job, index_id, &reload, &new, &old, &mut seen).err();
            }
            let _ = run(&old, "rollback");
        })
    }

    fn must_exec(&self, sql: &str) {
        self.tk.lock().unwrap().must_exec(sql);
    }

    /// The callbacks ran without an error, and the table holds `rows`.
    fn check(&self, name: &str, rows: &[&str]) {
        let seen = std::mem::take(&mut *self.seen.lock().unwrap());
        assert_eq!(seen.error, None, "{name}");
        assert!(seen.prepared && seen.started && seen.checked, "{name}");
        let mut tk = self.tk.lock().unwrap();
        tk.must_query("select * from t order by 1").check(rows);
        tk.must_exec("admin check table t");
    }
}

/// Go's refresh of the current-read timestamp: INSERT can reuse an older
/// one, so a locking read moves it past the new session's writes while the
/// transaction keeps the merging schema.
fn locking_read(old: &Kit) -> Result<(), String> {
    run(old, "select * from t for update")
}

/// Go `TestAddIndexMergeDeletedIntermediateOwner`: a value's first owner
/// moved away, a second owner took it and was deleted; the second delete
/// must not hide the first.
#[test]
fn test_add_index_merge_deleted_intermediate_owner() {
    let fixture = Fixture::new(9700);
    for insert in ["insert", "insert ignore"] {
        for delete_state in [BackfillState::RUNNING, BackfillState::READY_TO_MERGE] {
            fixture.must_exec("drop table if exists t");
            fixture.must_exec("create table t(id int primary key clustered, b int, c int)");
            fixture.must_exec("insert into t values (1, 10, 0)");
            let error = Arc::new(Mutex::new(None::<String>));
            let steps = Arc::new(Mutex::new([false; 3]));
            // Runs `statements` once as step `step`.
            let once = |step: usize| {
                let (error, steps, new) = (Arc::clone(&error), Arc::clone(&steps), Arc::clone(&fixture.new));
                move |statements: &[&str]| {
                    if std::mem::replace(&mut steps.lock().unwrap()[step], true) || error.lock().unwrap().is_some() {
                        return;
                    }
                    let result = run_all(&new, statements).err();
                    *error.lock().unwrap() = result;
                }
            };
            // Backfill has committed b=10 -> handle 1. Keep that row alive at
            // b=20, then let handle 2 temporarily own b=10 before deleting it.
            let dml = once(0);
            let take_value = format!("{insert} into t values (2, 10, 0)");
            *tidb_ddl::index::MOCK_DML_EXECUTION.lock().unwrap() = Some(Box::new(move || {
                let mut statements = vec!["update t set b = 20 where id = 1", take_value.as_str()];
                if delete_state == BackfillState::RUNNING {
                    statements.push("delete from t where id = 2");
                }
                dml(&statements);
            }));
            let _dml = tidb_failpoint::enable_for_test(
                "github.com/pingcap/tidb/pkg/ddl/mockDMLExecution",
                "1*return(true)->return(false)",
            );
            let ready = once(1);
            let _ready = tidb_failpoint::enable_call_for_test(
                "github.com/pingcap/tidb/pkg/ddl/beforeBackfillMerge",
                move |_| {
                    ready(if delete_state == BackfillState::READY_TO_MERGE { &["delete from t where id = 2"] } else { &[] })
                },
            );
            let merging = once(2);
            let _merging = tidb_failpoint::enable_call_for_test(
                "github.com/pingcap/tidb/pkg/ddl/beforeRunReorgJobAndHandleErr",
                move |arg| {
                    let indexes = arg.downcast_mut::<Vec<IndexInfo>>().expect("the job's index infos");
                    if indexes[0].backfill_state == BackfillState::MERGING {
                        merging(&["insert into t values (3, 10, 9) on duplicate key update c = c + 1"]);
                    }
                },
            );
            fixture.must_exec("alter table t add unique index idx(b)");
            *tidb_ddl::index::MOCK_DML_EXECUTION.lock().unwrap() = None;
            assert_eq!(*error.lock().unwrap(), None, "{insert} {delete_state:?}");
            assert_eq!(*steps.lock().unwrap(), [true; 3], "{insert} {delete_state:?}");
            let mut tk = fixture.tk.lock().unwrap();
            tk.must_query("select * from t order by id").check(["1 20 0", "3 10 9"]);
            tk.must_exec("admin check table t");
        }
    }
}

/// Go `TestAddIndexMergeSkippedDeleteHandleReuse`: merge retires a delete
/// marker it had nothing to do for, so the marker cannot hide a later owner
/// that reuses the handle.
#[test]
fn test_add_index_merge_skipped_delete_handle_reuse() {
    let fixture = Fixture::new(9710);
    fixture.must_exec("create table t(id int, v int, primary key(id) clustered)");
    fixture.must_exec("insert into t values (1, 10), (2, 10)");
    let temp_key = Arc::new(Mutex::new(Vec::new()));
    let _synced = {
        let temp_key = Arc::clone(&temp_key);
        fixture.on_synced(move |job, index, new| {
            (job.schema_state == SchemaState::WRITE_REORGANIZATION && index.backfill_state == BackfillState::RUNNING)
                .then(|| {
                    if job.snapshot_version != 0 {
                        return Err("Running deletion must precede the first backfill snapshot".to_owned());
                    }
                    // Backfill sees only handle 2, while the temp key records
                    // the delete of handle 1.
                    run(new, "delete from t where id = 1")?;
                    let (key, history) =
                        first_temp_entry(new, job.table_id, index.id).ok_or("expected a Running delete marker")?;
                    let last = history.last().unwrap();
                    if !last.delete || last.key_version != b'b' || !names_row_1(last.handle.as_ref()) {
                        return Err("expected bDelete for handle 1".to_owned());
                    }
                    *temp_key.lock().unwrap() = key;
                    Ok(())
                })
        })
    };
    let survived = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let _checked = {
        let survived = Arc::clone(&survived);
        fixture.on_inapplicable(move |job, index_id, reload, new, old, seen| {
            let entry = first_temp_entry(new, job.table_id, index_id);
            survived.store(
                entry.is_some_and(|(key, _)| key == *temp_key.lock().unwrap()),
                std::sync::atomic::Ordering::SeqCst,
            );
            reload();
            // Inapplicable changes only the normal index, so it cannot replace
            // an old bDelete.
            run_all(new, &["delete from t where id = 2", "insert into t values (1, 10)"])?;
            locking_read(old)?;
            seen.insert_error = run(old, "insert into t values (3, 10)").err();
            run(old, "commit")
        })
    };
    fixture.must_exec("alter table t add unique index idx(v)");
    let insert_error = fixture.seen.lock().unwrap().insert_error.clone().unwrap_or_default();
    assert!(insert_error.contains("Duplicate entry '10' for key 't.idx'"), "{insert_error}");
    assert!(!survived.load(std::sync::atomic::Ordering::SeqCst), "merge must retire a skipped bDelete");
    fixture.check("skipped delete", &["1 10"]);
}

/// Go `TestAddIndexStaleTempInsertAfterMerge`: a temporary INSERT that
/// survived the merge no longer names the value's owner once the next schema
/// changed only the normal index.
#[test]
fn test_add_index_stale_temp_insert_after_merge() {
    let fixture = Fixture::new(9720);
    let update = "insert into t values (3, 10, 9) on duplicate key update c = c + 1";
    for insert_state in [SchemaState::WRITE_ONLY, SchemaState::WRITE_REORGANIZATION] {
        for (name, change_owner, old_sql, rows) in [
            ("on-duplicate-new-owner", true, update, &["1 20 0", "2 10 1"][..]),
            ("on-duplicate-free-value", false, update, &["1 20 0", "2 30 0", "3 10 9"]),
            ("ignore-free-value", false, "insert ignore into t values (3, 10, 9)", &["1 20 0", "2 30 0", "3 10 9"]),
            ("insert-free-value", false, "insert into t values (3, 10, 9)", &["1 20 0", "2 30 0", "3 10 9"]),
        ] {
            fixture.must_exec("drop table if exists t");
            fixture.must_exec("create table t(id int primary key, v int, c int)");
            fixture.must_exec("insert into t values (2, 30, 0)");
            let _synced = fixture.on_synced(move |job, index, new| {
                (job.schema_state == insert_state
                    && (insert_state == SchemaState::WRITE_ONLY || index.backfill_state == BackfillState::MERGING))
                    .then(|| run(new, "insert into t values (1, 10, 0)"))
            });
            let _checked = fixture.on_inapplicable(move |job, index_id, reload, new, old, _| {
                let (_, history) = first_temp_entry(new, job.table_id, index_id)
                    .ok_or("temporary INSERT did not survive merge")?;
                let last = history.last().unwrap();
                let version = if insert_state == SchemaState::WRITE_ONLY { b'd' } else { b'm' };
                let owner = tidb_tablecodec::decode_handle_in_index_value(&last.value).unwrap();
                if last.delete || last.key_version != version || !names_row_1(owner.as_ref()) {
                    return Err("expected the original temporary INSERT for handle 1".to_owned());
                }
                reload();
                // The new schema updates only the normal index, leaving the
                // old INSERT.
                run(new, "update t set v = 20 where id = 1")?;
                if change_owner {
                    run(new, "update t set v = 10 where id = 2")?;
                }
                locking_read(old)?;
                run_all(old, &[old_sql, "commit"])
            });
            fixture.must_exec("alter table t add unique index idx(v)");
            fixture.check(&format!("{insert_state:?} {name}"), rows);
        }
    }
}

/// Go `runRace`: a delete-only transaction writes a row back after a
/// write-only session changed it, and both writes reach the finished index.
fn run_race(
    fixture: &Fixture,
    add_index: &str,
    write_only_sql: &'static str,
    delete_only_sql: &'static str,
    duplicate_row: bool,
) {
    fixture.must_exec("drop table if exists t");
    fixture.must_exec("create table t(a int primary key, b int)");
    fixture.must_exec("insert into t values (1, 1), (2, 2)");
    // The callbacks' first error, whether the race ran, whether the
    // duplicate row went in.
    let state = Arc::new(Mutex::new((None::<String>, false, false)));
    let _synced = {
        let (stack, new, old, state) =
            (Arc::downgrade(&fixture.stack), Arc::clone(&fixture.new), Arc::clone(&fixture.old), Arc::clone(&state));
        tidb_failpoint::enable_call_for_test(AFTER_SYNC, move |arg| {
            let job = arg.downcast_mut::<Job>().expect("a DDL job");
            let mut state = state.lock().unwrap();
            if state.0.is_some() {
                return;
            }
            if job.schema_state == SchemaState::DELETE_ONLY && !state.1 {
                state.0 = run_all(&old, &["begin pessimistic", "select * from t"]).err();
            } else if job.schema_state == SchemaState::WRITE_REORGANIZATION
                && duplicate_row
                && !state.2
                && job.snapshot_version != 0
                && stack
                    .upgrade()
                    .and_then(|stack| domain_index(&stack))
                    .is_some_and(|index| index.backfill_state == BackfillState::RUNNING)
            {
                state.2 = true;
                state.0 = run(&new, "insert into t values (3, 1)").err();
            }
        })
    };
    let _race = {
        let (stack, new, old, state) =
            (Arc::downgrade(&fixture.stack), Arc::clone(&fixture.new), Arc::clone(&fixture.old), Arc::clone(&state));
        tidb_failpoint::enable_call_for_test(BEFORE_SYNC, move |arg| {
            let (job, version) = arg.downcast_mut::<(Job, i64)>().expect("Go's (job, schemaVer)");
            let mut state = state.lock().unwrap();
            if job.schema_state != SchemaState::WRITE_ONLY || state.1 {
                return;
            }
            state.1 = true;
            if let Some(stack) = stack.upgrade() {
                dom_reload(&stack, *version);
            }
            let raced = run(&new, write_only_sql).and_then(|()| run_all(&old, &[delete_only_sql, "commit"]));
            if state.0.is_none() {
                state.0 = raced.err();
            }
            let _ = run(&old, "rollback");
        })
    };
    let mut tk = fixture.tk.lock().unwrap();
    if duplicate_row {
        tk.must_get_err_code(add_index, tidb_errno::errcode::ErrDupEntry);
    } else {
        tk.must_exec(add_index);
    }
    assert_eq!(*state.lock().unwrap(), (None, true, duplicate_row), "{add_index}: {write_only_sql}");
    if !duplicate_row {
        tk.must_query("select b from t use index (idx) order by b").check(["1", "2"]);
    }
    tk.must_exec("admin check table t");
}

/// Go `TestAddIndexDeleteOnlyReinsertAfterWriteOnlyDelete`: the races above;
/// then merge leaves the tombstones written before the backfill, and a row
/// the next schema inserts again still counts as the value's owner.
#[test]
fn test_add_index_delete_only_reinsert_after_write_only_delete() {
    let fixture = Fixture::new(9730);
    for add_index in ["alter table t add index idx(b)", "alter table t add unique index idx(b)"] {
        run_race(&fixture, add_index, "delete from t where a = 1", "insert into t values (1, 1)", false);
        run_race(&fixture, add_index, "update t set b = 9 where a = 1", "update t set b = 1 where a = 1", false);
    }
    run_race(
        &fixture,
        "alter table t add unique index idx(b)",
        "delete from t where a = 1",
        "insert into t values (1, 1)",
        true,
    );
    let (delete, insert) = ("delete from t where a = 1", "insert into t values (3, 1)");
    let duplicate = "insert into t values (3, 1) on duplicate key update b = 3";
    for (name, delete_state, delete_sql, reinsert, old_sql, commit_old, rows) in [
        ("delete-only-tombstone", SchemaState::DELETE_ONLY, delete, true, insert, false, &["1 1", "2 2"][..]),
        ("write-only-tombstone", SchemaState::WRITE_ONLY, delete, true, insert, false, &["1 1", "2 2"]),
        (
            "delete-only-update-frees-value",
            SchemaState::DELETE_ONLY,
            "update t set b = 9 where a = 1",
            false,
            insert,
            true,
            &["1 9", "2 2", "3 1"],
        ),
        (
            "delete-only-tombstone-insert-ignore",
            SchemaState::DELETE_ONLY,
            delete,
            true,
            "insert ignore into t values (3, 1)",
            true,
            &["1 1", "2 2"],
        ),
        ("tombstone-on-duplicate-update", SchemaState::DELETE_ONLY, delete, true, duplicate, true, &["1 3", "2 2"]),
        (
            "delete-only-tombstone-replace",
            SchemaState::DELETE_ONLY,
            delete,
            true,
            "replace into t values (3, 1)",
            true,
            &["2 2", "3 1"],
        ),
    ] {
        fixture.must_exec("drop table if exists t");
        fixture.must_exec("create table t(a int primary key, b int)");
        fixture.must_exec("insert into t values (1, 1), (2, 2)");
        let _synced =
            fixture.on_synced(move |job, _, new| (job.schema_state == delete_state).then(|| run(new, delete_sql)));
        let _checked = fixture.on_inapplicable(move |job, index_id, reload, new, old, seen| {
            let (_, history) = first_temp_entry(new, job.table_id, index_id)
                .ok_or("pre-reorg tombstone did not survive merge")?;
            let last = history.last().unwrap();
            if !last.delete || last.key_version != b'd' || !names_row_1(last.handle.as_ref()) {
                return Err("expected a pre-reorg delete tombstone for handle 1".to_owned());
            }
            reload();
            if reinsert {
                // The new schema writes only the normal index, leaving the old
                // tombstone.
                run(new, "insert into t values (1, 1)")?;
            }
            seen.insert_error = run(old, old_sql).err();
            if commit_old && seen.insert_error.is_none() {
                return run(old, "commit");
            }
            Ok(())
        });
        fixture.must_exec("alter table t add unique index idx(b)");
        let insert_error = fixture.seen.lock().unwrap().insert_error.clone();
        if commit_old {
            assert_eq!(insert_error, None, "{name}");
        } else {
            let error = insert_error.unwrap_or_default();
            assert!(error.contains("Duplicate entry '1' for key 't.idx'"), "{name}: {error}");
        }
        fixture.check(name, rows);
    }
}

/// Go `TestAddIndexDeleteOnlyReinsertAfterWriteOnlyDelete`'s
/// "mdl-off-write-only-insert-on-empty-table": without the metadata lock, a
/// one-phase commit that passed its schema check in write-only lands after the
/// table was first seen empty, and the backfill still indexes its row.
#[test]
fn mdl_off_write_only_insert_on_empty_table() {
    if tidb_config_kerneltype::is_next_gen() {
        // The metadata lock is always on in NextGen.
        return;
    }
    const PAUSE: &str = "tikvclient/beforePrewrite";
    const LONG: std::time::Duration = std::time::Duration::from_secs(10);
    let _config = tikv_client::config::update_global(|config| {
        config.tikv_client.async_commit.safe_window = std::time::Duration::from_secs(1);
    });
    let fixture = Fixture::new(9750);
    run_all(&fixture.new, &["set @@tidb_enable_async_commit = 1", "set @@tidb_enable_1pc = 1"]).unwrap();
    fixture.must_exec("set @@global.tidb_enable_metadata_lock = 0");
    fixture.must_exec("create table t(a int primary key, b int)");
    let table_id = {
        let (_, table) = fixture.stack.factory.catalog.get_latest().table_info_by_name("test", "t").unwrap();
        let id = table.read().id;
        id
    };

    // Go `callbackErr`, `commitStarted`, `released` and `skipped`.
    let state = Arc::new(Mutex::new((None::<String>, false, false, false)));
    let fail = |state: &Mutex<(Option<String>, bool, bool, bool)>, error: Option<String>| {
        let mut state = state.lock().unwrap();
        state.0 = state.0.take().or(error);
    };
    let (checked_tx, checked) = tidb_goruntime::chan::bounded::<()>(1);
    let (commit_tx, commit_done) = tidb_goruntime::chan::bounded::<Result<(), String>>(1);
    let _skipped = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterCheckTableReorgCanSkip", {
        let state = Arc::clone(&state);
        move |_| state.lock().unwrap().3 = true
    });
    let _checked = {
        let state = Arc::clone(&state);
        let check: Arc<dyn Fn(&[i64]) + Send + Sync> = Arc::new(move |tables: &[i64]| {
            if state.lock().unwrap().1 && tables.contains(&table_id) {
                let _ = checked_tx.try_send(());
            }
        });
        tidb_failpoint::enable_call_ref_for_test("github.com/pingcap/tidb/pkg/domain/afterSchemaCheckSucc", check)
    };
    let _race = {
        let (stack, new, state) = (Arc::downgrade(&fixture.stack), Arc::clone(&fixture.new), Arc::clone(&state));
        tidb_failpoint::enable_call_for_test(BEFORE_SYNC, move |arg| {
            let (job, version) = arg.downcast_mut::<(Job, i64)>().expect("Go's (job, schemaVer)");
            if job.schema_state != SchemaState::WRITE_ONLY || state.lock().unwrap().1 {
                return;
            }
            if let Some(stack) = stack.upgrade() {
                dom_reload(&stack, *version);
            }
            let begun = run_all(&new, &["begin", "insert into t values (1, 1)"])
                .and_then(|()| tidb_failpoint::enable(PAUSE, "pause"));
            if begun.is_err() {
                return fail(&state, begun.err());
            }
            state.lock().unwrap().1 = true;
            let (new, commit_tx) = (Arc::clone(&new), commit_tx.clone());
            std::thread::spawn(move || {
                let _ = commit_tx.send(run(&new, "commit"));
            });
            if checked.recv_timeout(LONG).is_err() {
                fail(&state, Some("timed out waiting for WriteOnly commit schema check".to_owned()));
            }
        })
    };
    // The write-only commit ends only after the table was first found empty.
    let _release = {
        let state = Arc::clone(&state);
        tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/beforeDelayForAsyncCommitInSkipCheck",
            move |_| {
                if std::mem::replace(&mut state.lock().unwrap().2, true) {
                    return;
                }
                tidb_failpoint::disable(PAUSE);
                let committed = commit_done
                    .recv_timeout(LONG)
                    .unwrap_or_else(|_| Err("timed out waiting for WriteOnly commit".to_owned()));
                fail(&state, committed.err());
            },
        )
    };
    fixture.must_exec("alter table t add index idx(b)");
    tidb_failpoint::disable(PAUSE);
    assert_eq!(*state.lock().unwrap(), (None, true, true, false));
    let mut tk = fixture.tk.lock().unwrap();
    tk.must_query("select b from t use index (idx)").check(["1"]);
    tk.must_exec("admin check table t");
}

/// Go `TestAddExpressionIndexRollback`: a backfill that meets an overflow
/// rolls the expression index back, and writes in its delete-only step work.
#[test]
fn test_add_expression_index_rollback() {
    let _config = crate::testkit::update_global_config(|config| config.experimental.allows_expression_index = true);
    let fixture = Fixture::new(9740);
    fixture.must_exec("create table t1 (c1 int, c2 int, c3 int, unique key(c1))");
    fixture.must_exec("insert into t1 values (20, 20, 20), (40, 40, 40), (80, 80, 80), (160, 160, 160)");
    let state = Arc::new(Mutex::new((None::<String>, 0_i64, false, false)));
    let _synced = {
        let (new, state) = (Arc::clone(&fixture.new), Arc::clone(&state));
        tidb_failpoint::enable_call_for_test(AFTER_SYNC, move |arg| {
            let job = arg.downcast_mut::<Job>().expect("a DDL job");
            let mut state = state.lock().unwrap();
            let (error, job_id, reorg_ran, rollback_synced) = &mut *state;
            if error.is_some() {
                return;
            }
            let statements: &[&str] = match job.schema_state {
                SchemaState::DELETE_ONLY if job.is_rollingback() && !*rollback_synced => {
                    *rollback_synced = true;
                    &["insert into t1 values (8, 8, 8)"]
                }
                _ if job.is_rollingback() => return,
                SchemaState::DELETE_ONLY => &[
                    "insert into t1 values (6, 3, 3) on duplicate key update c1 = 10",
                    "update t1 set c1 = 7 where c2=6;",
                    "delete from t1 where c1 = 40;",
                ],
                SchemaState::WRITE_ONLY => {
                    &["insert into t1 values (2, 2, 2)", "update t1 set c1 = 3 where c2 = 80"]
                }
                SchemaState::WRITE_REORGANIZATION if !*reorg_ran => {
                    (*reorg_ran, *job_id) = (true, job.id);
                    &["insert into t1 values (4, 4, 4)", "update t1 set c1 = 5 where c2 = 80"]
                }
                _ => return,
            };
            *error = run_all(&new, statements).err();
        })
    };
    let mut tk = fixture.tk.lock().unwrap();
    tk.must_get_err_msg(
        "alter table t1 add index expr_idx ((pow(c1, c2)));",
        "[types:1690]DOUBLE value is out of range in 'pow(160, 160)'",
    );
    let (error, job_id, reorg_ran, rollback_synced) = state.lock().unwrap().clone();
    assert_eq!(error, None);
    assert!(reorg_ran && rollback_synced);
    tk.must_query("select * from t1 order by c1;")
        .check(["2 2 2", "4 4 4", "5 80 80", "6 3 3", "8 8 8", "20 20 20", "160 160 160"]);
    // The reorg information is cleaned up, after the job is in history.
    tk.eventually_must_query_and_check(&format!("select count(*) from mysql.tidb_ddl_reorg where job_id = {job_id}"), &["0"]);
}
