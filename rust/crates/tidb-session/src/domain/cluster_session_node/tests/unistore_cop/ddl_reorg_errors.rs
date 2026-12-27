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

//! What a reorganization's error does to its job, and what the DDL steps log.

use super::sql_kit::{exec_all, exec_to_err, q, session, Logged};
use super::*;

const DDL: &str = "github.com/pingcap/tidb/pkg/ddl/";
const NO_LEADERS: &str = "All returned regions have no leaders, limit: 1";

/// Go `TestModifyColumnLoadTableRangeError` (`d15bed3942`).
#[test]
fn test_modify_column_load_table_range_error() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1801);
    let values = (0..100).map(|i| format!("({i}, {i}, {i})")).collect::<Vec<_>>().join(",");
    exec_all(
        &mut tk,
        &["use test", "create table t (a int primary key, b int, c int)", &format!("insert into t values {values}")],
    );
    let _error = tidb_failpoint::enable_for_test(
        &format!("{DDL}loadTableRangesFromPDErr"),
        &format!("1*return(\"{NO_LEADERS}\")"),
    );
    exec_all(&mut tk, &["alter table t change column b b varchar(16)", "admin check table t"]);
}

/// One reorganization error in each kind of job, as a Go master with
/// failpoints answers: ADD INDEX retries all of these, MODIFY COLUMN the
/// retryable ones, REORGANIZE PARTITION only a retryable transaction error;
/// a job that does not retry rolls back.
#[test]
fn a_reorganization_error_ends_each_job_as_in_go() {
    // NextGen has only the ingest reorganization.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1802);
    exec_all(
        &mut tk,
        &[
            "use test",
            "set @@global.tidb_ddl_enable_fast_reorg = off",
            "set @@global.tidb_enable_dist_task = off",
            // `mockBackfillRunErr` fails worker 0 only; another worker that
            // takes the task uses up its one shot.
            "set @@tidb_ddl_reorg_worker_cnt = 1",
        ],
    );
    let modify = "alter table t modify column b varchar(16)";
    let reorganize = "alter table t reorganize partition p1 into (partition p1 values less than (50), partition p2 values less than (100))";
    let add_index = "alter table t add index ib(b)";
    let mut wrong = Vec::new();
    for (failpoint, terms, message, failing) in [
        ("loadTableRangesFromPDErr", "1*return(\"boom\")".to_owned(), "boom", vec![modify, reorganize]),
        ("loadTableRangesFromPDErr", format!("1*return(\"{NO_LEADERS}\")"), NO_LEADERS, vec![reorganize]),
        ("mockBackfillRunErr", "1*return".to_owned(), "mock backfill error", vec![modify, reorganize]),
        ("mockBackfillRunErr", "1*return(\"txnRetryable\")".to_owned(), "", vec![]),
    ] {
        for statement in [modify, reorganize, add_index] {
            exec_all(&mut tk, &["drop table if exists t"]);
            let partition = if statement == reorganize {
                " partition by range (a) (partition p0 values less than (10), partition p1 values less than (100))"
            } else {
                ""
            };
            exec_all(
                &mut tk,
                &[
                    &format!("create table t (a int primary key, b int, index ia(a)){partition}"),
                    "insert into t values (1, 1), (20, 20), (60, 60)",
                ],
            );
            let guard = tidb_failpoint::enable_for_test(&format!("{DDL}{failpoint}"), &terms);
            let answer = exec_to_err(&mut tk, statement).map(|error| error.message);
            drop(guard);
            let state = q(&mut tk, "admin show ddl jobs 1")[0][11].clone();
            let want = failing.contains(&statement).then(|| message.to_owned());
            let want_state = if want.is_some() { "rollback done" } else { "synced" };
            if answer != want || state != want_state {
                wrong.push(format!("{failpoint} {terms} {statement}: {answer:?} {state}"));
            }
            exec_all(&mut tk, &["admin check table t"]);
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Go `adjustEndKeyAcrossVersion`: a reorganization that an older TiDB began
/// (`ReorgMeta.Version` 0) stored its last key inclusively, so the new TiDB
/// goes on up to and including it.
#[test]
fn a_reorganization_of_an_older_tidb_covers_its_last_row() {
    // NextGen has only the ingest reorganization.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1803);
    exec_all(
        &mut tk,
        &[
            "use test",
            "set @@global.tidb_ddl_enable_fast_reorg = off",
            "set @@global.tidb_enable_dist_task = off",
            "create table t (a int primary key, b int)",
            "insert into t values (1, 1), (2, 2), (3, 3)",
        ],
    );
    let logged = Logged::new();
    let _old = tidb_failpoint::enable_call_for_test(&format!("{DDL}beforeInitReorgMeta"), |meta| {
        meta.downcast_mut::<tidb_model::DDLReorgMeta>().expect("the reorg meta").version = 0;
    });
    let trimmed = Arc::new(AtomicU64::new(0));
    let _step = tidb_failpoint::enable_call_for_test(&format!("{DDL}beforeRunOneJobStep"), {
        let trimmed = Arc::clone(&trimmed);
        let old_tidb = std::sync::Mutex::new(session(&stack, 1804));
        move |job| {
            let job = job.downcast_ref::<tidb_model::Job>().expect("the job");
            if job.type_ != tidb_model::ActionType::ACTION_ADD_INDEX || trimmed.load(Ordering::SeqCst) > 0 {
                return;
            }
            let mut tk = old_tidb.lock().unwrap();
            let handle = q(&mut tk, &format!("select hex(end_key) from mysql.tidb_ddl_reorg where job_id = {}", job.id));
            if handle.iter().any(|row| row[0].ends_with("00")) {
                q(
                    &mut tk,
                    &format!("update mysql.tidb_ddl_reorg set end_key = substr(end_key, 1, length(end_key) - 1) where job_id = {}", job.id),
                );
                trimmed.fetch_add(1, Ordering::SeqCst);
            }
        }
    });
    exec_all(&mut tk, &["alter table t add index ib(b)"]);
    assert_eq!(trimmed.load(Ordering::SeqCst), 1);
    assert_eq!(q(&mut tk, "select count(*) from t use index(ib) where b > 0"), [["3"]]);
    exec_all(&mut tk, &["admin check table t"]);
    assert_eq!(logged.lines("adjust range end key for old version ReorgMetas").len(), 1);
}

/// The lines of several DDL steps.
#[test]
fn ddl_steps_log_what_go_logs() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1805);
    exec_all(&mut tk, &["use test", "create table t (a int primary key, b int)", "insert into t values (1, 1)"]);
    let logged = Logged::new();
    exec_all(&mut tk, &["alter table t add column c int", "alter table t add index ib(b)"]);
    let added = logged.lines("run add column job");
    assert_eq!(added.len(), 1, "{added:?}");
    assert!(added[0].contains("[category=ddl]") && added[0].contains("columnInfo="), "{added:?}");
    for message in ["[ddl] run add index job", "initialize reorg meta", "run add index job done"] {
        assert_eq!(logged.lines(message).len(), 1, "{message}");
    }

    exec_all(&mut tk, &["set tidb_mview_enable = ON", "create table mvb (a int not null, b int not null, primary key (a))"]);
    let log = |tail: &str| format!("create materialized view log on mvb (a, b) purge {tail}");
    exec_all(&mut tk, &[&log("start with timestamp(null) next now()")]);
    let disabled = logged.lines("create materialized view log: automatic purge schedule disabled because schedule expression evaluated to NULL, updating NEXT_PURGE_UNIX_SECONDS to NULL");
    assert_eq!(disabled.len(), 1, "{disabled:?}");
    assert!(
        disabled[0].contains("[schemaName=test] [tableName=$mlog$mvb] [nullExprClause=\"START WITH\"]"),
        "{disabled:?}"
    );
    exec_all(&mut tk, &["alter materialized view log on mvb purge next timestamp(null)"]);
    let disabled = logged.lines("alter materialized view log purge: automatic purge schedule disabled because schedule expression evaluated to NULL, updating NEXT_PURGE_UNIX_SECONDS to NULL");
    assert_eq!(disabled.len(), 1, "{disabled:?}");
    assert!(disabled[0].contains("[ERROR]") && disabled[0].contains("[nullExprClause=NEXT] [purgeStartWith=]"), "{disabled:?}");
}
