//! `tidb_mem_quota_query` end to end: a statement that outgrows its quota
//! reaches the client as the error Go sends, and one that fits does not.
//!
//! Every expectation here is a Go capture from `pkg/executor/test/memtest`
//! against a `testkit` session on a mock store:
//!
//! ```text
//! select @@tidb_mem_quota_query                 -> 1073741824
//! select @@global.tidb_mem_quota_query          -> 1073741824
//! select @@tidb_server_memory_limit             -> 80%
//! set @@global.tidb_mem_oom_action='CANCEL';
//! set @@tidb_mem_quota_query=1;
//! select a from t order by b                    -> ERRNO 8175
//!   [executor:8175]Your query has been cancelled due to exceeding the allowed
//!   memory limit for a single SQL query. Please try narrowing your query scope
//!   or increase the tidb_mem_quota_query limit and try again.[conn=1]
//! set @@global.tidb_mem_oom_action='LOG';
//! select ... (same statement, same quota)       -> OK, and SHOW WARNINGS empty
//! ```
//!
//! Note `tidb_mem_oom_action` reads `LOG` inside Go's own test binaries only
//! because `GlobalSystemVariableInitialValue` rewrites the initial value under
//! `intest.InTest`; `vardef.DefTiDBMemOOMAction` -- what a shipped server
//! bootstraps -- is `CANCEL`, which is the default honoured here.
#![cfg(test)]

use crate::domain::resultset_source::ResultSetSource;
use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use crate::*;

/// Go's test stores bootstrap `tidb_mem_oom_action = LOG` (`intest`); a
/// test that observes cancellation sets `CANCEL`, as Go's do.
fn cancel_on_oom(session: &mut Session) {
    session
        .run("SET @@global.tidb_mem_oom_action = 'CANCEL'")
        .unwrap();
}

fn ordered_session() -> Session {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a BIGINT, b BIGINT)").unwrap();
    for batch in 0..16 {
        let values: Vec<String> = (0..64)
            .map(|i| {
                let v = batch * 64 + i;
                format!("({v},{})", 1024 - v)
            })
            .collect();
        session
            .run(&format!("INSERT INTO t VALUES {}", values.join(",")))
            .unwrap();
    }
    session
}

#[test]
fn the_shipped_quota_and_action_defaults_match_go() {
    let mut session = Session::new();
    assert_eq!(
        crate::tests_support::scalar_text(&mut session, "SELECT @@tidb_mem_quota_query").as_deref(),
        Some("1073741824")
    );
    // The shipped default is CANCEL; Go's `GlobalSystemVariableInitialValue`
    // bootstraps a test store with LOG (`intest`).
    assert_eq!(
        tidb_variable::sysvar::get_sys_var("tidb_mem_oom_action").map(|def| def.value),
        Some("CANCEL")
    );
    assert_eq!(
        crate::tests_support::scalar_text(&mut session, "SELECT @@tidb_mem_oom_action").as_deref(),
        Some("LOG")
    );
}

#[test]
fn cursor_authority_is_captured_before_set_var_restoration() {
    let mut session = Session::new();
    session.run("SET @@tidb_mem_quota_query = 4096").unwrap();
    session.run("SET @@tidb_init_chunk_size = 16").unwrap();
    session.run("SET @@tidb_max_chunk_size = 128").unwrap();

    let mut result = crate::tests_support::execute_stmt(
        &mut session,
        "SELECT /*+ SET_VAR(tidb_mem_quota_query=197) \
         SET_VAR(tidb_init_chunk_size=8) \
         SET_VAR(tidb_max_chunk_size=64) */ 1",
    )
    .expect("a query answers a result set");
    let authority = result
        .take_cursor_materialization()
        .expect("a row result carries cursor authority");
    assert_eq!(authority.statement.memory.quota(), 197);
    assert_eq!(authority.statement.init_chunk_size, 8);
    assert_eq!(authority.statement.max_chunk_size, 64);
    result.source().close().unwrap();
    drop(result);

    assert_eq!(
        crate::tests_support::scalar_text(&mut session, "SELECT @@tidb_mem_quota_query").as_deref(),
        Some("4096")
    );
    assert_eq!(
        crate::tests_support::scalar_text(&mut session, "SELECT @@tidb_init_chunk_size").as_deref(),
        Some("16")
    );
    assert_eq!(
        crate::tests_support::scalar_text(&mut session, "SELECT @@tidb_max_chunk_size").as_deref(),
        Some("128")
    );
}

#[test]
fn prepared_server_result_retains_the_executing_statement_authority() {
    let mut session = Session::new();
    session.run("SET @@tidb_mem_quota_query = 4096").unwrap();
    session.run("SET @@tidb_init_chunk_size = 16").unwrap();
    session.run("SET @@tidb_max_chunk_size = 128").unwrap();

    let sql = "SELECT /*+ SET_VAR(tidb_mem_quota_query=197) \
               SET_VAR(tidb_init_chunk_size=8) \
               SET_VAR(tidb_max_chunk_size=64) */ 1";
    let prepared = crate::tests_support::prepare_binary(&mut session, sql);
    {
        use crate::domain::session_api::GeneralExecuteOutcome;
        let GeneralExecuteOutcome::Rows(mut result) =
            session.node_conn().execute_general(&prepared, &[]).unwrap()
        else {
            panic!("SELECT must retain its executor");
        };
        let result = result.source();
        let mut chunk = result.new_chunk();
        // Go exec.newExecutorChunkAllocator captures the statement's variables.
        assert_eq!(chunk.capacity(), 8);
        assert_eq!(chunk.required_rows(), 64);
        result.next_chunk(&mut chunk).unwrap();
        assert_eq!(chunk.num_rows(), 1);
        assert_eq!(chunk.get_row(0).get_int64(0), 1);
        result.close().unwrap();
    }

    // The cluster server asks for the authority after the session call has
    // returned. It must receive the tracker and chunk policy that executed
    // the statement, not rebuild them from the now-restored session vars.
    let crate::ResultMaterializationAuthority { memory, init_chunk_size, max_chunk_size, .. } =
        session.result_materialization_authority();
    assert_eq!(memory.quota(), 197);
    assert_eq!(init_chunk_size, 8);
    assert_eq!(max_chunk_size, 64);

    assert_eq!(
        crate::tests_support::scalar_text(&mut session, "SELECT @@tidb_mem_quota_query").as_deref(),
        Some("4096")
    );
    assert_eq!(
        crate::tests_support::scalar_text(&mut session, "SELECT @@tidb_init_chunk_size").as_deref(),
        Some("16")
    );
    assert_eq!(
        crate::tests_support::scalar_text(&mut session, "SELECT @@tidb_max_chunk_size").as_deref(),
        Some("128")
    );
}

#[test]
fn an_ordinary_statement_is_nowhere_near_the_default_quota() {
    let mut session = ordered_session();
    let rows = crate::tests_support::row_text(session.run("SELECT a FROM t ORDER BY b"));
    assert_eq!(rows.len(), 1024);
    // b descends as a ascends, so the smallest b is the largest a.
    assert_eq!(rows[0][0], "1023");
}

/// Regression: `SELECT @@name` used to answer the registry default forever for
/// a variable with GLOBAL scope only, so `SET GLOBAL` was invisible to every
/// reader. Go's `GetSessionOrGlobalSystemVar` falls through to the global table
/// when `HasSessionScope()` is false (captured: after
/// `set @@global.tidb_mem_oom_action='LOG'`, `select @@tidb_mem_oom_action`
/// reports `LOG`).
#[test]
fn set_global_is_visible_through_an_unprefixed_read_of_a_global_only_var() {
    let mut session = Session::new();
    assert_eq!(
        crate::tests_support::scalar_text(&mut session, "SELECT @@tidb_mem_oom_action").as_deref(),
        Some("LOG")
    );
    session
        .run("SET @@global.tidb_mem_oom_action = 'CANCEL'")
        .unwrap();
    assert_eq!(
        crate::tests_support::scalar_text(&mut session, "SELECT @@tidb_mem_oom_action").as_deref(),
        Some("CANCEL")
    );
}

/// Go's own answer, measured on this branch with `testkit` over a 168 MB
/// table and `SELECT a FROM t ORDER BY b` (`tidb_mem_oom_action = CANCEL`):
///
/// | `tidb_mem_quota_query` | tmp storage ON | tmp storage OFF |
/// | --- | --- | --- |
/// | 2 MiB   | 400000 rows | 8175 |
/// | 8 MiB   | 400000 rows | 8175 |
/// | 16 MiB  | 400000 rows | 8175 |
/// | 64 MiB  | 400000 rows | 400000 rows |
///
/// So spilling IS what saves an over-quota `ORDER BY`, and with spilling off
/// 8175 is Go's answer at every quota the sort does not fit in. This test
/// pins the OFF column, which is the one this tier reproduces exactly.
///
/// MEASURED DIVERGENCE, at quotas far below one chunk: at
/// `tidb_mem_quota_query = 1` Go answers 8175 even with tmp storage ON,
/// because the READ path's own tracker is cancelled before the sort's spill
/// action can release anything. This tier accounts in the sort only (see
/// `tidb_variable::mem_quota`'s "WHICH OPERATORS ACCOUNT"), so with spilling
/// on it spills and returns rows there. Closing that needs read-path
/// accounting, not a spill change -- so the gate below is set explicitly
/// rather than the divergence being papered over.
#[test]
fn a_sort_past_the_quota_reaches_the_client_as_go_s_8175() {
    let mut session = ordered_session();
    cancel_on_oom(&mut session);
    session
        .run("SET @@global.tidb_enable_tmp_storage_on_oom = 0")
        .unwrap();
    session.run("SET @@tidb_mem_quota_query = 1").unwrap();
    let error = session
        .run("SELECT a FROM t ORDER BY b")
        .expect_err("the quota must be enforced");
    let wire = error.to_mysql_error();
    assert_eq!(wire.code, 8175);
    assert_eq!(&wire.state, b"HY000");
    // Go appends the session's own connection ID (`[conn=%d]`).
    assert_eq!(
        wire.message,
        format!(
            "Your query has been cancelled due to exceeding the allowed memory limit for a \
             single SQL query. Please try narrowing your query scope or increase the \
             tidb_mem_quota_query limit and try again.[conn={}]",
            session.connection_id()
        )
    );
}

#[test]
fn the_same_statement_succeeds_with_oom_action_log() {
    let mut session = ordered_session();
    session.run("SET @@tidb_mem_quota_query = 1").unwrap();
    session
        .run("SET @@global.tidb_mem_oom_action = 'LOG'")
        .unwrap();
    assert_eq!(
        crate::tests_support::scalar_text(&mut session, "SELECT @@tidb_mem_oom_action").as_deref(),
        Some("LOG"),
        "the global SET must be visible to the statement that follows it"
    );
    // Captured: under LOG the statement RUNS, with no error and no warning.
    let rows = crate::tests_support::row_text(session.run("SELECT a FROM t ORDER BY b"));
    assert_eq!(rows.len(), 1024);
    let warnings = crate::tests_support::row_text(session.run("SHOW WARNINGS"));
    assert!(warnings.is_empty(), "captured: SHOW WARNINGS is empty");
}

#[test]
fn a_quota_of_minus_one_is_unlimited_as_the_sysvar_range_allows() {
    let mut session = ordered_session();
    session.run("SET @@tidb_mem_quota_query = -1").unwrap();
    let rows = crate::tests_support::row_text(session.run("SELECT a FROM t ORDER BY b"));
    assert_eq!(rows.len(), 1024);
}

/// `tests/integrationtest/t/executor/executor.test`'s `TestOOMPanicAction`,
/// verbatim: the same `INSERT` is 8175 at `tidb_mem_quota_query = 200` and
/// succeeds at 10000. This is the sysvar reaching the WRITE path -- before
/// the write path accounted, both spellings simply inserted.
#[test]
fn the_suite_s_oom_insert_is_8175_at_200_and_inserts_at_10000() {
    let mut session = Session::new();
    cancel_on_oom(&mut session);
    session.run("CREATE TABLE t1 (a BIGINT)").unwrap();
    session.run("SET @@tidb_mem_quota_query = 200").unwrap();
    let error = session
        .run("INSERT INTO t1 VALUES (1),(2),(3),(4),(5)")
        .expect_err("the quota must be enforced on the write path");
    assert_eq!(error.to_mysql_error().code, 8175);
    // Even the empty table's read is 8175 here: its coprocessor response's
    // `MemSize` alone passes 200 (Go's `copIteratorWorker.checkRespOOM`,
    // gorun).
    assert_eq!(
        session.run("SELECT a FROM t1").expect_err("the response is charged").to_mysql_error().code,
        8175
    );

    session.run("SET @@tidb_mem_quota_query = 10000").unwrap();
    assert!(
        crate::tests_support::row_text(session.run("SELECT a FROM t1")).is_empty(),
        "a cancelled INSERT stores nothing"
    );
    session
        .run("INSERT INTO t1 VALUES (1),(2),(3),(4),(5)")
        .unwrap();
    assert_eq!(
        crate::tests_support::row_text(session.run("SELECT a FROM t1")).len(),
        5
    );
}

/// `executor/foreign_key.test` (`TestForeignKeyAndMemoryTracker`): under
/// `tidb_mem_quota_query = 81920`, `update t1 set id=id+100000 where id=1`
/// over a self-referencing table whose 255 other rows hold `pid=1` is 8175:
/// the cascade `UPDATE` reads the table the statement just wrote through a
/// `UnionScan` over its membuffer. The statement leaves `1 NULL`; with the
/// checks off the same update goes through (recorded result).
///
/// The quota is reached only after the test's own preceding statements: the
/// parent `Update_3`'s one-row child chunk takes the columns the session's
/// chunk allocator kept from them (22.7 KB). A Go testkit run of exactly this
/// sequence is 8175; without the `select count(*)` and `select sum(id)` it is
/// not (statement peak 50755).
#[test]
fn a_self_referencing_cascade_past_the_quota_is_8175_as_go() {
    let mut session = Session::new();
    session.run("set @@foreign_key_checks=1").unwrap();
    session
        .run("create table t1 (id int auto_increment key, pid int, name varchar(200), index(pid))")
        .unwrap();
    session
        .run("insert into t1 (name) values ('abcdefghijklmnopqrstuvwxyz1234567890abcdefghijklmnopqrstuvwxyz')")
        .unwrap();
    for _ in 0..8 {
        session.run("insert into t1 (name) select name from t1").unwrap();
    }
    session.run("select count(*) from t1").unwrap();
    session.run("update t1 set pid=1 where id>1").unwrap();
    session
        .run("alter table t1 add foreign key (pid) references t1 (id) on update cascade")
        .unwrap();
    assert_eq!(
        crate::tests_support::row_text(session.run("select sum(id) from t1")),
        vec![vec!["32896".to_owned()]]
    );
    session.run("SET GLOBAL tidb_mem_oom_action='CANCEL'").unwrap();
    session.run("set @@tidb_mem_quota_query=81920").unwrap();
    let error = session
        .run("update t1 set id=id+100000 where id=1")
        .expect_err("the cascade must be stopped by the quota");
    assert_eq!(error.to_mysql_error().code, 8175);
    assert_eq!(
        crate::tests_support::row_text(session.run("select id, ifnull(pid, 'NULL') from t1 where id = 1")),
        vec![vec!["1".to_owned(), "NULL".to_owned()]]
    );
    session.run("set @@foreign_key_checks=0").unwrap();
    session.run("update t1 set id=id+100000 where id=1").unwrap();
    assert_eq!(
        crate::tests_support::row_text(
            session.run("select id, ifnull(pid, 'NULL') from t1 where id<3 or pid is null order by id")
        ),
        vec![
            vec!["2".to_owned(), "1".to_owned()],
            vec!["100001".to_owned(), "NULL".to_owned()],
        ]
    );
}

/// The same 256 child rows in a table of their own. The quota counts the
/// session tracker, which holds the transaction buffer's footprint (Go
/// `SetMemoryFootprintChangeHook`, here 122880 bytes), so the cascade goes
/// past 81920: under `tidb_mem_oom_action = LOG` (a Go testkit session's
/// default) the statement is only logged and repoints all 256 rows (`Rows
/// matched: 1  Changed: 257`); under `CANCEL` the same update is 8175. A Go
/// testkit run of exactly this sequence.
#[test]
fn a_cascade_into_another_table_exceeds_the_quota_only_under_cancel_as_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE p (id INT PRIMARY KEY)").unwrap();
    session
        .run(
            "CREATE TABLE c (id INT PRIMARY KEY, pid INT, name VARCHAR(200), INDEX(pid), \
             FOREIGN KEY (pid) REFERENCES p (id) ON UPDATE CASCADE)",
        )
        .unwrap();
    session.run("INSERT INTO p VALUES (1)").unwrap();
    let values: Vec<String> = (1..=256)
        .map(|i| {
            format!("({i}, 1, 'abcdefghijklmnopqrstuvwxyz1234567890abcdefghijklmnopqrstuvwxyz')")
        })
        .collect();
    session
        .run(&format!("INSERT INTO c VALUES {}", values.join(",")))
        .unwrap();
    session.run("SET GLOBAL tidb_mem_oom_action = 'LOG'").unwrap();
    session.run("SET @@tidb_mem_quota_query = 81920").unwrap();
    session.run("UPDATE p SET id = id + 100000").unwrap();
    assert_eq!(session.statement_message(), "Rows matched: 1  Changed: 257  Warnings: 0");
    assert_eq!(
        crate::tests_support::row_text(session.run("SELECT count(*) FROM c WHERE pid = 100001")),
        vec![vec!["256".to_owned()]]
    );
    session.run("UPDATE p SET id = 1").unwrap();
    session.run("SET GLOBAL tidb_mem_oom_action = 'CANCEL'").unwrap();
    let error = session
        .run("UPDATE p SET id = id + 100000")
        .expect_err("the cascade's buffer passes the quota");
    assert_eq!(error.to_mysql_error().code, 8175);
}

/// The hash join's build-side spill (Go v1's `chunk.RowContainer` +
/// `SpillDiskAction`), end to end through the session.
///
/// Every expectation is `./gorun` on this branch over exactly this data:
///
/// ```text
/// CREATE TABLE hjs (a BIGINT, b BIGINT);   -- 5000 rows, a = i % 1000, b = i
/// CREATE TABLE hjp (a BIGINT, c BIGINT);   --  200 rows, a = i,        c = i
/// SELECT sum(hjs.b), count(*) FROM hjp JOIN hjs ON hjp.a = hjs.a;
///   -> 2099500 | 1000
/// SELECT sum(hjs.b), sum(hjp.c), count(*) FROM hjp LEFT JOIN hjs ON hjp.a = hjs.a;
///   -> 2099500 | 99500 | 1000
/// ```
///
/// `hjs` is the BUILD side (the right child of an inner/left join), and at
/// 5000 rows it is five chunks -- so a quota of a few chunks is one the build
/// side cannot fit in, and the spill is what lets the query answer at all.
fn spill_session() -> Session {
    let mut session = Session::new();
    session
        .run("CREATE TABLE hjs (a BIGINT, b BIGINT)")
        .unwrap();
    for batch in 0..10 {
        let values: Vec<String> = (0..500)
            .map(|i| {
                let v = batch * 500 + i;
                format!("({},{v})", v % 1000)
            })
            .collect();
        session
            .run(&format!("INSERT INTO hjs VALUES {}", values.join(",")))
            .unwrap();
    }
    session
        .run("CREATE TABLE hjp (a BIGINT, c BIGINT)")
        .unwrap();
    let values: Vec<String> = (0..200).map(|i| format!("({i},{i})")).collect();
    session
        .run(&format!("INSERT INTO hjp VALUES {}", values.join(",")))
        .unwrap();
    session
}

const INNER: &str = "SELECT sum(hjs.b), count(*) FROM hjp JOIN hjs ON hjp.a = hjs.a";
const OUTER: &str =
    "SELECT sum(hjs.b), sum(hjp.c), count(*) FROM hjp LEFT JOIN hjs ON hjp.a = hjs.a";

/// The control: with room to spare, the answer is Go's.
#[test]
fn a_hash_join_with_room_answers_what_go_answers() {
    let mut session = spill_session();
    assert_eq!(
        crate::tests_support::row_text(session.run(INNER)),
        vec![vec!["2099500".to_owned(), "1000".to_owned()]]
    );
    assert_eq!(
        crate::tests_support::row_text(session.run(OUTER)),
        vec![vec![
            "2099500".to_owned(),
            "99500".to_owned(),
            "1000".to_owned()
        ]]
    );
}

/// MEASURED DIVERGENCE, and the honest boundary of what the spill buys at
/// the SQL level.
///
/// The spill works: at 65536 the build side does not fit, the container
/// moves to disk, and this tier answers `2099500 | 1000` -- the SAME row set
/// Go produces, only Go produces it at a larger quota. What does NOT match
/// is the quota at which the answer survives. Measured with `./gorun` on
/// this branch over exactly this data:
///
/// | `tidb_mem_quota_query` | Go | this tier |
/// | --- | --- | --- |
/// | 4096    | 8175 | 2099500 \| 1000 (spilled) |
/// | 65536   | 8175 | 2099500 \| 1000 (spilled) |
/// | 131072  | 8175 | 2099500 \| 1000 (spilled) |
/// | 196608  | 2099500 \| 1000 | 2099500 \| 1000 (no spill needed) |
/// | DEFAULT | 2099500 \| 1000 | 2099500 \| 1000 (no spill needed) |
///
/// Go's extra consumption is the coprocessor read path (`checkRespOOM`) and
/// `HashAggExec.initPartialWorkers`, both visible in the 8175 stack Go
/// prints at 4096 -- neither of which this tier accounts (see
/// `tidb_variable::mem_quota`'s "WHICH OPERATORS ACCOUNT"). That is #289's
/// mechanism, not a spill defect, and closing it needs read-path accounting
/// rather than a change here.
///
/// The consequence is worth stating plainly: for THIS query shape there is
/// no quota at which Go returns rows and this tier's build side also spills.
/// Below ~192 KiB Go has already cancelled for a reason this tier does not
/// model; above it, 5000 build rows fit and nothing spills. So the spill's
/// correctness is pinned by the executor-level tests
/// (`tidb_executor_join::hash_join_v1::tests`), which compare a spilled run against
/// both an unspilled run AND the nested loop, and by the row set below being
/// Go's own. What this test pins is THIS TIER's behaviour, deliberately, so
/// the divergence cannot drift unnoticed.
/// The gate, and the proof that the test above really is exercising the
/// spill: the SAME query at the SAME quota with
/// `tidb_enable_tmp_storage_on_oom` OFF cannot spill, so it takes the
/// cancellation that was there before -- Go's errno 8175, which is also
/// Go's own answer at this quota (see the ladder above).
///
/// The variable is GLOBAL-scope only, so it is set with the `@@global.`
/// prefix; a session-prefixed `SET` on it is error 1229.
#[test]
fn with_tmp_storage_off_the_same_hash_join_is_gos_8175() {
    let mut session = spill_session();
    cancel_on_oom(&mut session);
    session
        .run("SET @@global.tidb_enable_tmp_storage_on_oom = 0")
        .unwrap();
    session.run("SET @@tidb_mem_quota_query = 65536").unwrap();
    let error = session.run(INNER).expect_err("the quota must be enforced");
    let wire = error.to_mysql_error();
    assert_eq!(wire.code, 8175);
    assert_eq!(&wire.state, b"HY000");
}

#[test]
fn dml_batch_context_rebuild_keeps_one_active_statement_tracker() {
    let mut session = Session::new();
    cancel_on_oom(&mut session);
    // The SET above leaves its statement's authority installed; this test
    // builds its contexts inside a statement of its own.
    session.begin_statement_execution("SELECT 1");
    session.set_connection_id(71);
    // Go assigns `SessionVars.MemQuotaQuery` directly; `SET` clamps a
    // positive quota under 128.
    session.vars.mem_quota_query = 1;
    let first = session.statement_context(false).statement_memory();
    let second = session.statement_context(true).statement_memory();
    assert!(
        std::sync::Arc::ptr_eq(first.stmt_tracker(), second.stmt_tracker()),
        "planning and DML must use the same active statement lifetime"
    );
    drop(first);
    assert!(second
        .write_accountant(1)
        .account_row(&[tidb_datatype::Datum::Int(1)])
        .is_err());
}

#[test]
fn dml_batch_late_previous_authority_drop_cannot_unbind_current_oom_action() {
    let mut session = Session::new();
    cancel_on_oom(&mut session);
    session.set_connection_id(72);
    let previous = session.statement_context(false).statement_memory();
    session.begin_statement_execution("SELECT 1");
    // Go assigns `SessionVars.MemQuotaQuery` directly; `SET` clamps a
    // positive quota under 128.
    session.vars.mem_quota_query = 1;
    let current = session.statement_context(true).statement_memory();
    drop(previous);
    assert!(
        current
            .write_accountant(1)
            .account_row(&[tidb_datatype::Datum::Int(1)])
            .is_err(),
        "retiring an old result must not clear the new statement's OOM action"
    );
}

#[test]
fn dml_batch_live_quota_cancels_all_physical_write_sources_without_changes() {
    let mut session = Session::new();
    cancel_on_oom(&mut session);
    // Else the joins' build side starts a spill first, and the statement may
    // end before that is done and the quota is looked at again.
    session.run("SET GLOBAL tidb_enable_tmp_storage_on_oom = 0").unwrap();
    session
        .run("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)")
        .unwrap();
    session.run("INSERT INTO t VALUES (1,42)").unwrap();
    for sql in [
        "UPDATE t a JOIN t b ON a.id=b.id SET a.v=a.v+1",
        "INSERT INTO t SELECT id+1,v FROM t",
        "DELETE a FROM t a JOIN t b ON a.id=b.id",
    ] {
        session.run("SET tidb_mem_quota_query=1").unwrap();
        let error = session
            .run(sql)
            .expect_err("physical source must enforce the live quota");
        assert_eq!(error.to_mysql_error().code, 8175, "{sql}");
        session.run("SET tidb_mem_quota_query=1073741824").unwrap();
        assert_eq!(
            crate::tests_support::row_text(session.run("SELECT id,v FROM t")),
            vec![vec!["1".to_owned(), "42".to_owned()]],
            "{sql}"
        );
    }
}

#[test]
fn dml_batch_text_set_after_oom_retires_the_previous_statement() {
    let mut session = Session::new();
    cancel_on_oom(&mut session);
    session
        .run("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)")
        .unwrap();
    session.run("INSERT INTO t VALUES (1,42)").unwrap();
    session.run("SET tidb_mem_quota_query=1").unwrap();
    assert_eq!(
        session
            .run("UPDATE t SET v=v+1")
            .unwrap_err()
            .to_mysql_error()
            .code,
        8175
    );
    let stmt = session
        .parse_at_statement_boundary("SET tidb_mem_quota_query=1073741824")
        .unwrap();
    session
        .apply_set_stmt(&stmt)
        .expect("the next text command must recover from the preceding OOM");
    assert_eq!(
        crate::tests_support::row_text(session.run("SELECT id,v FROM t")),
        vec![vec!["1".to_owned(), "42".to_owned()]]
    );
}

/// Go `TestPanicOnRollbackKilledTxn` (with b127b9ab2b9's "commit cleanup"
/// case): once the session tracker's root has been killed, committing or
/// closing a transaction must not panic while the MemDB's memory is
/// released -- the transaction end swaps in a dummy footprint hook.
#[test]
fn test_panic_on_rollback_killed_txn() {
    let killed_root = |tk: &Session| {
        let tracker = tidb_memory::Tracker::new(-1, -1);
        tracker
            .is_root_tracker_of_sess
            .store(true, std::sync::atomic::Ordering::SeqCst);
        tk.session_memory.session_tracker().attach_to(&tracker);
        tracker
            .killer
            .send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);
        tracker
    };

    // commit cleanup
    let mut tk = Session::new();
    tk.run("create table t(id int)").unwrap();
    tk.run("begin pessimistic").unwrap();
    tk.run("insert into t values(1)").unwrap();
    for _ in 0..6 {
        tk.run("insert into t select * from t").unwrap();
    }
    let tracker = killed_root(&tk);
    let committed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| tk.run("commit")));
    let committed = committed.unwrap_or_else(|panic| panic!("commit panicked: {panic:?}"));
    committed.unwrap();
    tracker.killer.reset();
    assert_eq!(crate::tests_support::row_text(tk.run("select count(*) from t")), [["64"]]);

    // rollback when the session closes
    let mut tk = Session::new();
    tk.run("create table t(id int)").unwrap();
    tk.run("begin pessimistic").unwrap();
    tk.run("insert into t values(1);").unwrap();
    for _ in 0..6 {
        tk.run("insert into t select * from t").unwrap();
    }
    let _tracker = killed_root(&tk);
    let closed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(tk)));
    assert!(closed.is_ok(), "closing the session panicked");
}


#[test]
fn consecutive_statements_reuse_cached_stmt_ctx_trackers_with_process_registry() {
    let registry = tidb_sessmgr::ProcessRegistry::default();
    let mut session = Session::new();
    session.attach_process(88, registry.register_internal(88, String::new()));
    session.run("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)").unwrap();
    session.run("INSERT INTO t VALUES (1, 10)").unwrap();

    let run_and_capture = |session: &mut Session, sql: &str| {
        session.run(sql).unwrap();
        let authority = session.statement_result_authority.borrow();
        let memory = authority.as_ref().expect("statement authority").statement_memory();
        (
            std::sync::Arc::as_ptr(memory.stmt_tracker()),
            std::sync::Arc::as_ptr(memory.stmt_disk_tracker()),
        )
    };

    // Two-slot alternation: ProcessRegistry holds the preceding statement's
    // tracker while the next statement runs, so statements 1 & 2 use slots 0 & 1
    // and statements 3 & 4 re-initialize slots 0 & 1 in place.
    let s1 = run_and_capture(&mut session, "SELECT v FROM t WHERE id = 1");
    let s2 = run_and_capture(&mut session, "SELECT v FROM t WHERE id = 1");
    assert_ne!(s1.0, s2.0);
    assert_ne!(s1.1, s2.1);

    let s3 = run_and_capture(&mut session, "SELECT v FROM t WHERE id = 1");
    assert_eq!(s3, s1, "statement 3 must reuse slot 0 trackers in place");
    let s4 = run_and_capture(&mut session, "SELECT v FROM t WHERE id = 1");
    assert_eq!(s4, s2, "statement 4 must reuse slot 1 trackers in place");

    // A retained handle (e.g. an open cursor or ProcessInfo snapshot) prevents
    // mutating that slot and falls back to fresh trackers.
    let held_s4 = session
        .statement_result_authority
        .borrow()
        .as_ref()
        .unwrap()
        .statement_memory()
        .clone();
    let s5 = run_and_capture(&mut session, "SELECT v FROM t WHERE id = 1");
    assert_eq!(s5, s1, "slot 0 remains reusable while slot 1 is held");
    let s6 = run_and_capture(&mut session, "SELECT v FROM t WHERE id = 1");
    assert_ne!(s6.0, s4.0, "held slot 1 mem tracker must not be mutated");
    assert_ne!(s6.1, s4.1, "held slot 1 disk tracker must not be mutated");
    drop(held_s4);
}
