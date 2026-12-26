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

//! SQL bindings, against captures taken from real TiDB through `gorun` on
//! this branch.
//!
//! # Why a match assertion is never alone here
//!
//! `@@last_plan_from_binding = 1` says a binding was FOUND. It says nothing
//! about whether the binding's hints reached the plan, and a binding that
//! stores a hint no planner reads is the accept-then-discard shape this
//! project has been bitten by. So the tests that matter pair the flag with
//! either the ROWS the bound plan returns or the ACCESS PATH it chose, over a
//! fixture where the two differ visibly.

use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use crate::tests_support::{query_text, scalar_text};
use crate::*;

/// `t(a int, b int, key kb(b))` in database `test`, the shape every capture
/// in this file was taken against.
fn binding_session() -> Session {
    let mut session = Session::new();
    session
        .run("create table t (a int, b int, key kb(b))")
        .expect("create");
    session
        .run("insert into t values (1,10),(2,20),(3,30)")
        .expect("insert");
    session
}

/// Reads `@@last_plan_from_binding`, which reports the PRECEDING statement.
fn matched(session: &mut Session) -> String {
    scalar_text(session, "select @@last_plan_from_binding").unwrap_or_default()
}

/// The result rows joined the way `gorun` prints them (`|` between columns,
/// `;` between rows), so a capture pastes in as one string.
fn joined(session: &mut Session, sql: &str) -> String {
    query_text(session, sql)
        .1
        .into_iter()
        .map(|row| row.join("|"))
        .collect::<Vec<_>>()
        .join(";")
}

/// Go `TestBatchCreateBindingFromHistory`'s `CreateGlobalBindingNthFail`: one
/// digest's failure fails the whole batch, and no binding is left.
#[test]
fn a_failed_digest_fails_the_whole_history_batch() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    session.run("CREATE TABLE t1(a INT, b INT, c INT, INDEX ia(a))").unwrap();
    session.run("CREATE TABLE t2(a INT, b INT, c INT, INDEX ia(a))").unwrap();
    session.run("INSERT INTO t1 SELECT * FROM t2 WHERE a = 1").unwrap();
    session.run("UPDATE /*+ INL_JOIN(t2) */ t1, t2 SET t1.a = 1 WHERE t1.b = t2.a").unwrap();
    session.run("DELETE /*+ HASH_JOIN(t1) */ t1 FROM t1 JOIN t2 WHERE t1.b = t2.a").unwrap();
    session.run("SELECT * FROM t1 WHERE t1.a IN (SELECT a FROM t2)").unwrap();
    session
        .run(
            "SELECT @digests:=GROUP_CONCAT(plan_digest) FROM information_schema.statements_summary \
             WHERE table_names LIKE '%test.t1%' AND stmt_type != 'CreateTable'",
        )
        .unwrap();
    {
        let _guard =
            tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/bindinfo/CreateGlobalBindingNthFail", "return(3)");
        let error = session.run("CREATE GLOBAL BINDING FROM HISTORY USING PLAN DIGEST @digests").unwrap_err();
        assert!(error.to_string().contains("An injected error"), "{error}");
        assert_eq!(joined(&mut session, "SHOW GLOBAL BINDINGS"), "");
    }
}

/// A fresh session reports 0, which is the floor every other assertion here
/// is measured against.
///
/// Captured from real TiDB: `select @@last_plan_from_binding` before any
/// binding exists answers `0`.
#[test]
fn a_session_with_no_binding_reports_no_match() {
    let mut session = binding_session();
    session.run("select * from t where a = 1").expect("select");
    assert_eq!(matched(&mut session), "0");
}

/// Go's `CreateBindingStmt` check takes an INSERT or REPLACE only with a SELECT
/// source, and the matcher (`mayHaveSQLBinding`) skips the VALUES forms.
#[test]
fn insert_values_have_no_binding() {
    let mut session = binding_session();
    for values in ["insert into t values (4,40)", "replace into t values (5,50)"] {
        let error = session
            .run(&format!("create session binding for {values} using {values}"))
            .unwrap_err()
            .to_mysql_error();
        assert_eq!(
            (error.code, error.message.as_str()),
            (1105, "create binding only supports INSERT / REPLACE INTO SELECT")
        );
        session.run(values).expect(values);
        assert_eq!(matched(&mut session), "0");
    }
    session
        .run("explain insert into t values (6,60)")
        .expect("explain insert");
    assert_eq!(matched(&mut session), "0");
}

/// Pinned Go `pkg/planner/core/hint_test.go`:
/// `TestSetVarTimestampHintsWorksWithBindings` and
/// `TestSetVarInQueriesAndBindingsWorkTogether`.
///
/// A binding's SET_VAR is applied after the query's own SET_VAR and both
/// overlays restore the one persistent value captured before either hint.
#[test]
fn binding_set_var_overrides_the_query_hint_and_restores_the_persistent_value() {
    let mut session = binding_session();
    session.run("set sql_select_limit = 3").unwrap();
    session
        .run(
            "create session binding for select * from t \
             using select /*+ set_var(sql_select_limit=1) */ * from t",
        )
        .unwrap();

    let (_, rows) = query_text(
        &mut session,
        "select /*+ set_var(sql_select_limit=2) */ * from t",
    );
    assert_eq!(rows.len(), 1);
    // Go ResetContextOfStmt restores the overlay at the NEXT statement,
    // after the preceding record set has finished and closed.
    assert_eq!(
        session.vars.get_system("sql_select_limit").as_deref(),
        Ok("1"),
    );
    assert_eq!(matched(&mut session), "1");
    assert_eq!(
        session.vars.get_system("sql_select_limit").as_deref(),
        Ok("3")
    );
}

/// The central capture. Real TiDB, `gorun`, database `bt3`:
///
/// ```text
/// create table t (a int, b int, key kb(b))
/// create session binding for select * from t where a = 1
///        using select * from t use index(kb) where a = 1   -> OK
/// select * from t where a = 5                              -> RS:
/// select @@last_plan_from_binding                          -> RS:1
/// select * from t use index(kb) where a = 5                -> RS:
/// select @@last_plan_from_binding                          -> RS:1
/// select * from t ignore index(kb) where a = 5             -> RS:
/// select @@last_plan_from_binding                          -> RS:1
/// ```
///
/// All THREE spellings match one binding, which is the measured consequence
/// of `reduceOptimizerHint` erasing `use`/`force`/`ignore index (...)` from
/// the normalized text -- not an approximation made here.
#[test]
fn an_index_hint_binding_matches_the_query_whatever_index_hint_the_query_wrote() {
    let mut session = binding_session();
    session
        .run(
            "create session binding for select * from t where a = 1 \
             using select * from t use index(kb) where a = 1",
        )
        .expect("create binding");
    for query in [
        "select * from t where a = 2",
        "select * from t use index(kb) where a = 2",
        "select * from t ignore index(kb) where a = 2",
    ] {
        session
            .run(query)
            .unwrap_or_else(|e| panic!("{query}: {e:?}"));
        assert_eq!(matched(&mut session), "1", "{query}");
    }
}

/// The binding's hints reach the PLAN, not just the match flag.
///
/// `select * from t where b = 20` costs the index and the table scan on its
/// own; a binding that forces the table path must move `EXPLAIN` off the
/// index, and the rows must stay identical either way. Both halves are
/// asserted, because a binding that changed the rows would be a far worse
/// bug than one that changed nothing.
#[test]
fn a_binding_moves_the_access_path_and_leaves_the_rows_alone() {
    let mut session = binding_session();
    let unbound_rows = query_text(&mut session, "select * from t where b = 20").1;
    let unbound_plan = query_text(&mut session, "explain select * from t where b = 20")
        .1
        .concat()
        .concat();
    assert!(
        unbound_plan.contains("kb"),
        "the unbound plan must use the index for this test to be able to move it: {unbound_plan}"
    );
    session
        .run(
            "create session binding for select * from t where b = 20 \
             using select * from t use index() where b = 20",
        )
        .expect("create binding");
    let bound_rows = query_text(&mut session, "select * from t where b = 20").1;
    assert_eq!(matched(&mut session), "1");
    assert_eq!(
        bound_rows, unbound_rows,
        "a binding must not change the rows"
    );
    let bound_plan = query_text(&mut session, "explain select * from t where b = 20")
        .1
        .concat()
        .concat();
    assert!(
        !bound_plan.contains("index:kb"),
        "USE INDEX () in the binding must take the index path away: {bound_plan}"
    );
}

/// Go's `in`-list collapse, which is what makes one binding cover a family of
/// literals. Captured from `tests/integrationtest/t/bindinfo/bind.test`'s own
/// first block: a binding created with `in (1)` is expected to take effect for
/// `in (1, 2, 3)` and `in (1, 2)` alike.
#[test]
fn one_in_list_binding_covers_every_in_list_length() {
    let mut session = binding_session();
    session
        .run(
            "create session binding for select a from t where a in (1) \
             using select a from t where a in (1)",
        )
        .expect("create binding");
    for query in [
        "select a from t where a in (1, 2, 3)",
        "select a from t where a in (1, 2)",
        "select a from t where a in (1)",
    ] {
        session
            .run(query)
            .unwrap_or_else(|e| panic!("{query}: {e:?}"));
        assert_eq!(matched(&mut session), "1", "{query}");
    }
}

/// A binding for a DIFFERENT statement must not match. This is the control
/// for every positive assertion above: without it, a matcher that answered
/// "yes" unconditionally would pass all of them.
#[test]
fn a_binding_for_another_statement_does_not_match() {
    let mut session = binding_session();
    session
        .run(
            "create session binding for select * from t where a = 1 \
             using select * from t use index(kb) where a = 1",
        )
        .expect("create binding");
    session
        .run("select * from t where b = 10")
        .expect("other statement");
    assert_eq!(matched(&mut session), "0");
}

/// Dropping removes the match, and dropping again is not an error.
///
/// Captured from real TiDB: two consecutive `drop session binding for ...`
/// for the same statement both answer OK, and so does a drop for a statement
/// that never had one.
#[test]
fn dropping_a_binding_stops_the_match_and_dropping_twice_is_not_an_error() {
    let mut session = binding_session();
    session
        .run("drop session binding for select * from t where a = 1")
        .expect("drop with nothing bound is OK");
    session
        .run(
            "create session binding for select * from t where a = 1 \
             using select * from t use index(kb) where a = 1",
        )
        .expect("create binding");
    session
        .run("drop session binding for select * from t where a = 1")
        .expect("drop");
    session
        .run("drop session binding for select * from t where a = 1")
        .expect("second drop is OK");
    session.run("select * from t where a = 2").expect("select");
    assert_eq!(matched(&mut session), "0");
}

/// `SHOW SESSION BINDINGS`' eleven columns and the NORMALIZED text they
/// carry. Captured from real TiDB (database `bt2`):
///
/// ```text
/// RS:select * from `bt2` . `t` where `b` = ?|SELECT * FROM `bt2`.`t` USE INDEX (`kb`) WHERE `b` = 1|bt2|enabled|<ts>|<ts>|utf8mb4|utf8mb4_bin|manual|b3a94ec6...|
/// ```
///
/// The first column is the normalizer's output -- spaces around the dot, `?`
/// for the literal -- and the second is the restore, with none of that.
#[test]
fn show_bindings_prints_the_normalized_origin_and_the_restored_hinted_sql() {
    let mut session = binding_session();
    session
        .run(
            "create session binding for select * from t where b = 1 \
             using select * from t use index(kb) where b = 1",
        )
        .expect("create binding");
    let rows = query_text(&mut session, "show session bindings").1;
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.len(), 11, "Go prints eleven columns");
    assert_eq!(row[0], "select * from `test` . `t` where `b` = ?");
    assert_eq!(
        row[1],
        "SELECT * FROM `test`.`t` USE INDEX (`kb`) WHERE `b` = 1"
    );
    assert_eq!(row[2], "test");
    assert_eq!(row[3], "enabled");
    assert_eq!(row[6], "utf8mb4");
    assert_eq!(row[7], "utf8mb4_bin");
    assert_eq!(row[8], "manual");
    assert_eq!(row[9].len(), 64, "a SHA-256 digest in hex");
    assert_eq!(row[10], "", "a manual binding has no plan digest");
}

/// Binding the same normalized statement twice REPLACES rather than
/// accumulates. Captured from real TiDB: after two `create session binding`
/// for `a = 1` and `a = 2` -- which normalize identically -- `show session
/// bindings` returned ONE row, carrying the second binding's `bind_sql`.
#[test]
fn creating_a_second_binding_for_the_same_normalized_statement_replaces_the_first() {
    let mut session = binding_session();
    session
        .run(
            "create session binding for select * from t where b = 1 \
             using select * from t use index(kb) where b = 1",
        )
        .expect("first");
    session
        .run(
            "create session binding for select * from t where b = 2 \
             using select * from t use index() where b = 2",
        )
        .expect("second");
    let rows = query_text(&mut session, "show session bindings").1;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0][1],
        "SELECT * FROM `test`.`t` USE INDEX () WHERE `b` = 2"
    );
}

/// Go's preprocessor check, message included. Captured from real TiDB:
///
/// ```text
/// create session binding for select * from t where a = 1 using select * from t where b = 1
///   -> Error|1105|hinted sql and origin sql don't match when hinted sql erase the hint
///      info, after erase hint info, originSQL:select * from `bt5` . `t` where `a` = ?,
///      hintedSQL:select * from `bt5` . `t` where `b` = ?
/// ```
#[test]
fn an_origin_and_hinted_pair_that_differ_in_more_than_hints_is_refused_with_gos_message() {
    let mut session = binding_session();
    let error = session
        .run(
            "create session binding for select * from t where a = 1 \
             using select * from t where b = 1",
        )
        .expect_err("must be refused");
    let reported = error.to_mysql_error();
    assert_eq!(reported.code, 1105);
    assert_eq!(
        reported.message,
        "hinted sql and origin sql don't match when hinted sql erase the hint info, \
         after erase hint info, originSQL:select * from `test` . `t` where `a` = ?, \
         hintedSQL:select * from `test` . `t` where `b` = ?"
    );
}

/// Go's `checkBindingValidation` reaches the catalog. Captured from real
/// TiDB: a binding over a missing table is `Error|1146|Table 'bt5.nosuchtbl'
/// doesn't exist`, and one naming a missing index is `Error|1176|Key
/// 'nosuchidx' doesn't exist in table 't'`.
///
/// MEASURED DIVERGENCE, and not a binding one: this tier answers a missing
/// table on the read path with its own `1105 table not found in catalog`
/// rather than 1146 -- the same cascade `tests_system_schemas` documents. The assertion here
/// therefore pins the tier's code and names the Go code it should become, so
/// closing that cascade turns this red at the right place.
#[test]
fn a_binding_whose_statement_cannot_plan_is_refused_at_create_time() {
    let mut session = binding_session();
    let missing_table = session
        .run(
            "create session binding for select * from nosuchtbl where a = 1 \
             using select * from nosuchtbl where a = 1",
        )
        .expect_err("must be refused")
        .to_mysql_error();
    assert_eq!(
        (missing_table.code, missing_table.message.as_str()),
        (1146, "Table 'test.nosuchtbl' doesn't exist"),
        "the read path now reports Go's own ErrTableNotExists"
    );

    let missing_index = session
        .run(
            "create session binding for select * from t where a = 1 \
             using select * from t use index(nosuchidx) where a = 1",
        )
        .expect_err("must be refused")
        .to_mysql_error();
    assert_eq!(missing_index.code, 1176, "{}", missing_index.message);
}

/// The GLOBAL lifecycle, end to end, against the bootstrapped
/// `mysql.bind_info`. This test REPLACES the pinned refusal that measured the
/// table's absence: the table is bootstrapped now (`crate::bootstrap`), so
/// the refusal's own tripwire fired and the refusal is gone.
///
/// Captured from real TiDB (`gorun`, 2026-08-03), the exact rows:
///
/// ```text
/// create global binding for select * from t where a = 1
///   using select * from t use index(kb) where a = 1;      -> OK
/// select * from t where a = 2; select @@last_plan_from_binding; -> 1
/// select original_sql, bind_sql, default_db, status, charset, collation,
///        source from mysql.bind_info order by create_time;
///   builtin_pseudo_sql_for_bind_lock|builtin_pseudo_sql_for_bind_lock|mysql|builtin|||builtin
///   select * from `test` . `t` where `a` = ?|SELECT * FROM `test`.`t` USE INDEX (`kb`) WHERE `a` = 1|test|enabled|utf8mb4|utf8mb4_bin|manual
/// drop global binding for select * from t where a = 1;    -> OK
/// select * from t where a = 2; select @@last_plan_from_binding; -> 0
/// select original_sql, status from mysql.bind_info order by create_time;
///   builtin_pseudo_sql_for_bind_lock|builtin
///   select * from `test` . `t` where `a` = ?|deleted
/// ```
#[test]
fn a_global_binding_is_a_row_every_session_on_the_catalog_reads() {
    let mut session = binding_session();
    session
        .run(
            "create global binding for select * from t where a = 1 \
             using select * from t use index(kb) where a = 1",
        )
        .expect("create global binding");

    // The storage rows, byte for byte as Go stores them.
    assert_eq!(
        joined(
            &mut session,
            "select original_sql, bind_sql, default_db, status, charset, collation, source \
             from mysql.bind_info order by create_time",
        ),
        concat!(
            "builtin_pseudo_sql_for_bind_lock|builtin_pseudo_sql_for_bind_lock",
            "|mysql|builtin|||builtin;",
            "select * from `test` . `t` where `a` = ?",
            "|SELECT * FROM `test`.`t` USE INDEX (`kb`) WHERE `a` = 1",
            "|test|enabled|utf8mb4|utf8mb4_bin|manual",
        )
    );

    // The creating session matches it...
    session.run("select * from t where a = 2").expect("select");
    assert_eq!(matched(&mut session), "1");

    // ...and so does a PEER session over the same catalog, which is the whole
    // difference between GLOBAL and SESSION scope.
    let mut peer = Session::with_catalog(session.shared_catalog());
    peer.run("use test").expect("use");
    peer.run("select * from t where a = 2").expect("select");
    assert_eq!(
        matched(&mut peer),
        "1",
        "a peer session reads the global row"
    );

    // SHOW GLOBAL BINDINGS lists it (the builtin lock row is hidden).
    let shown = joined(&mut peer, "show global bindings");
    assert!(
        shown.starts_with("select * from `test` . `t` where `a` = ?|"),
        "got {shown}"
    );

    // DROP marks the row deleted (Go's UPDATE, not a DELETE), and the match
    // stops for both sessions.
    session
        .run("drop global binding for select * from t where a = 1")
        .expect("drop global binding");
    assert_eq!(
        joined(
            &mut session,
            "select original_sql, status from mysql.bind_info order by create_time",
        ),
        "builtin_pseudo_sql_for_bind_lock|builtin;select * from `test` . `t` where `a` = ?|deleted"
    );
    session.run("select * from t where a = 2").expect("select");
    assert_eq!(matched(&mut session), "0");
    peer.run("select * from t where a = 2").expect("select");
    assert_eq!(matched(&mut peer), "0");
    assert_eq!(joined(&mut peer, "show global bindings"), "");
}

/// Go `newBindingFromStorage`: a row of an old version's `using` status is an
/// enabled binding.
#[test]
fn a_using_binding_is_enabled() {
    let mut session = binding_session();
    session
        .run("create global binding for select * from t where a = 1 using select * from t use index(kb) where a = 1")
        .unwrap();
    session.run("update mysql.bind_info set status = 'using' where status = 'enabled'").unwrap();
    let mut peer = Session::with_catalog(session.shared_catalog());
    let status = query_text(&mut peer, "show global bindings").1.into_iter().map(|row| row[3].clone()).collect::<Vec<_>>();
    assert_eq!(status, ["enabled"]);
}

/// A SESSION binding shadows a GLOBAL one for the session that holds it,
/// which is Go's lookup order in `planner.optimize`.
#[test]
fn a_session_binding_shadows_the_global_one() {
    let mut session = binding_session();
    session
        .run(
            "create global binding for select * from t where a = 1 \
             using select * from t use index(kb) where a = 1",
        )
        .expect("create global");
    session
        .run(
            "create session binding for select * from t where a = 1 \
             using select * from t ignore index(kb) where a = 1",
        )
        .expect("create session");
    session.run("select * from t where a = 2").expect("select");
    assert_eq!(matched(&mut session), "1");
    // Dropping the session binding uncovers the global one.
    session
        .run("drop session binding for select * from t where a = 1")
        .expect("drop session");
    session.run("select * from t where a = 2").expect("select");
    assert_eq!(
        matched(&mut session),
        "1",
        "the global binding still matches"
    );
}

/// `tidb_use_plan_baselines = OFF` turns matching off wholesale, which is
/// Go's `SessionVars.UsePlanBaselines` gate in `planner.optimize`.
#[test]
fn turning_plan_baselines_off_stops_the_match() {
    let mut session = binding_session();
    session
        .run(
            "create session binding for select * from t where a = 1 \
             using select * from t use index(kb) where a = 1",
        )
        .expect("create binding");
    session.run("select * from t where a = 2").expect("select");
    assert_eq!(matched(&mut session), "1", "the control: matching is on");
    session
        .run("set @@tidb_use_plan_baselines = 0")
        .expect("set");
    session.run("select * from t where a = 2").expect("select");
    assert_eq!(matched(&mut session), "0");
}

/// Go `bindingOperator.SetBindingStatus`, end to end. Captured from real
/// TiDB (`gorun`, 2026-08-15):
///
/// ```text
/// set binding disabled for <stmt>;      -> OK
/// show global bindings;                 -> ...|disabled|... (still listed)
/// select * from t where a = 2; select @@last_plan_from_binding; -> 0
/// set binding enabled for <stmt>;       -> OK
/// select * from t where a = 2; select @@last_plan_from_binding; -> 1
/// set binding disabled for sql digest 'deadbeef'; show warnings;
///   -> Warning|1105|There are no bindings can be set the status. Please
///      check the SQL text
/// ```
///
/// A statement form whose literals differ (`a = 99999`) normalizes to the
/// SAME digest, so it flips the binding rather than warning.
#[test]
fn set_binding_flips_the_global_row_between_disabled_and_enabled() {
    let mut session = binding_session();
    session
        .run(
            "create global binding for select * from t where a = 1 \
             using select * from t use index(kb) where a = 1",
        )
        .expect("create global binding");

    session
        .run("set binding disabled for select * from t where a = 99999")
        .expect("set binding disabled");
    assert_eq!(joined(&mut session, "show warnings"), "");
    let shown = joined(&mut session, "show global bindings");
    assert!(
        shown.contains("|disabled|"),
        "a disabled binding is still listed: {shown}"
    );
    session.run("select * from t where a = 2").expect("select");
    assert_eq!(matched(&mut session), "0", "disabled bindings never match");

    // A peer session over the same catalog sees the flip both ways.
    let mut peer = Session::with_catalog(session.shared_catalog());
    peer.run("use test").expect("use");
    peer.run("set binding enabled for select * from t where a = 1")
        .expect("set binding enabled");
    session.run("select * from t where a = 2").expect("select");
    assert_eq!(matched(&mut session), "1", "re-enabled bindings match");

    // Nothing holds the digest: the measured warning, not an error.
    session
        .run("set binding disabled for sql digest 'deadbeef'")
        .expect("set binding by digest");
    assert_eq!(
        joined(&mut session, "show warnings"),
        "Warning|1105|There are no bindings can be set the status. \
         Please check the SQL text"
    );
}

/// `SHOW [GLOBAL] BINDINGS LIKE / WHERE`, captured from real TiDB
/// (`gorun`, 2026-08-15) over two bindings whose `Original_sql` are
/// `... where `a` = ?` and `... where `b` = ?`:
///
/// ```text
/// show global bindings like '%b%';   -> the `b` row alone
/// show global bindings like '%B%';   -> empty (the LIKE is CASE-SENSITIVE,
///                                       unlike SHOW DATABASES' folded match)
/// show global bindings where default_db = 'test'; -> both rows
/// ```
#[test]
fn show_bindings_filters_on_original_sql_case_sensitively() {
    let mut session = binding_session();
    for statement in [
        "create global binding for select * from t where a = 1 \
         using select * from t use index(kb) where a = 1",
        "create global binding for select * from t where b = 5 \
         using select * from t ignore index(kb) where b = 5",
    ] {
        session.run(statement).expect("create global binding");
    }

    let liked = joined(&mut session, "show global bindings like '%b%'");
    assert!(
        liked.starts_with("select * from `test` . `t` where `b` = ?|") && !liked.contains(';'),
        "LIKE keeps exactly the row whose Original_sql matches: {liked}"
    );
    assert_eq!(
        joined(&mut session, "show global bindings like '%B%'"),
        "",
        "the LIKE is case-sensitive"
    );
    let both = joined(
        &mut session,
        "show global bindings where default_db = 'test'",
    );
    assert_eq!(both.matches("|test|enabled|").count(), 2, "{both}");
    assert_eq!(
        joined(
            &mut session,
            "show global bindings where default_db = 'other'"
        ),
        ""
    );

    // The same filter layer serves SESSION scope.
    session
        .run(
            "create session binding for select * from t where a = 1 \
             using select * from t use index(kb) where a = 1",
        )
        .expect("create session binding");
    let liked = joined(&mut session, "show bindings like '%a%'");
    assert!(
        liked.starts_with("select * from `test` . `t` where `a` = ?|"),
        "{liked}"
    );
}

/// `SHOW BINDING_CACHE STATUS`, byte for byte against real TiDB (`gorun`,
/// 2026-08-15): a fresh store answers `0|0|0 Bytes|64 MB`; one binding is
/// `1|1|156 Bytes|64 MB` (Go `Binding.size()`: the string fields plus two
/// 16-byte `types.Time` stamps); DISABLING it empties both counts but the
/// row still holds cache memory -- `0|0|157 Bytes|64 MB`, one byte more
/// because `disabled` outweighs `enabled`.
#[test]
fn binding_cache_status_reports_counts_and_gos_size_formula() {
    let mut session = binding_session();
    assert_eq!(
        joined(&mut session, "show binding_cache status"),
        "0|0|0 Bytes|64 MB"
    );
    session
        .run(
            "create global binding for select * from t where a = 1 \
             using select * from t use index(kb) where a = 1",
        )
        .expect("create global binding");
    assert_eq!(
        joined(&mut session, "show binding_cache status"),
        "1|1|156 Bytes|64 MB"
    );
    session
        .run("set binding disabled for select * from t where a = 1")
        .expect("set binding disabled");
    assert_eq!(
        joined(&mut session, "show binding_cache status"),
        "0|0|157 Bytes|64 MB"
    );
}

/// The cross-DB (`*.t`) binding, captured from real TiDB (`gorun`,
/// 2026-08-15): CREATE is accepted with the switch OFF, the row stores an
/// EMPTY `Default_db` and keeps the `*` in both SQL texts, and the match
/// obeys `@@tidb_opt_enable_fuzzy_binding` AT MATCH TIME -- the same
/// binding answers `@@last_plan_from_binding` 0/1/0 as the switch flips
/// off/on/off, and matches from any schema while on.
#[test]
fn a_wildcard_binding_matches_only_under_the_fuzzy_switch() {
    let mut session = binding_session();
    session
        .run("create global binding using select * from *.t use index(kb) where a = 1")
        .expect("create wildcard binding");
    let shown = joined(&mut session, "show global bindings");
    assert!(
        shown.starts_with(
            "select * from `*` . `t` where `a` = ?\
             |SELECT * FROM `*`.`t` USE INDEX (`kb`) WHERE `a` = 1||enabled|"
        ),
        "empty Default_db, `*` kept: {shown}"
    );

    session.run("select * from t where a = 2").expect("select");
    assert_eq!(matched(&mut session), "0", "the switch defaults OFF");

    session
        .run("set tidb_opt_enable_fuzzy_binding = 1")
        .expect("set");
    session.run("select * from t where a = 2").expect("select");
    assert_eq!(matched(&mut session), "1", "the switch turns the match on");

    // ... from another schema too: the `*` is the whole point.
    session.run("create database d2").expect("create db");
    session
        .run("create table d2.t (a int, b int, key kb(b))")
        .expect("create table");
    session.run("use d2").expect("use");
    session.run("select * from t where a = 2").expect("select");
    assert_eq!(matched(&mut session), "1", "any schema matches");

    session
        .run("set tidb_opt_enable_fuzzy_binding = 0")
        .expect("set");
    session.run("select * from t where a = 2").expect("select");
    assert_eq!(matched(&mut session), "0", "off again stops the match");
}

#[test]
fn cte_scope_batch_pinning_respects_definition_order_and_query_boundaries() {
    let cases = [
        ("WITH t AS (SELECT a FROM t) SELECT a FROM t", vec![vec!["test", "t"], vec!["t"]]),
        ("WITH c AS (SELECT a FROM t), t AS (SELECT 2 AS a) SELECT a FROM c", vec![vec!["test", "t"], vec!["c"]]),
        ("SELECT * FROM (WITH t AS (SELECT 1 AS a) SELECT a FROM t) d JOIN t ON TRUE", vec![vec!["t"], vec!["test", "t"]]),
        ("WITH RECURSIVE t AS (SELECT 1 AS a UNION ALL SELECT a+1 FROM t WHERE a<2) SELECT a FROM t", vec![vec!["t"], vec!["t"]]),
        ("WITH t AS (SELECT 1 AS a), u AS (SELECT a FROM t) SELECT a FROM u", vec![vec!["t"], vec!["u"]]),
        ("WITH t AS (SELECT 1 AS a) SELECT a FROM test.t", vec![vec!["test", "t"]]),
    ];
    for (sql, expected) in cases {
        let session = Session::new();
        let mut stmt = session.parse_statement(sql).unwrap();
        tidb_planner::preprocess::pin_current_database(&mut stmt, "test").unwrap();
        let actual = tidb_bindinfo::binding::collect_table_names(&stmt);
        let expected: Vec<(String, String)> = expected
            .into_iter()
            .map(|p| {
                if p.len() == 2 {
                    (p[0].into(), p[1].into())
                } else {
                    (String::new(), p[0].into())
                }
            })
            .collect();
        assert_eq!(actual, expected, "{sql}");
    }
}

/// planner/core/integration TestIssue40910 (Go recording): a query that
/// writes hints of its own but matches a binding is told the binding's
/// replace them, quoting the bind SQL with the hint names as written.
#[test]
fn binding_warns_that_it_replaces_the_querys_own_hints() {
    let mut session = Session::new();
    session
        .run("create table t(a int, b int, index idx_a(a), index idx_b(b))")
        .unwrap();
    session
        .run(
            "create session binding for select * from t where a > 1 and a < 10 order by b \
             using select /*+ use_index(t, idx_a) */ * from t where a > 1 and a < 10 order by b",
        )
        .unwrap();
    session
        .run("select /*+ use_index(t, idx_b) */ * from t where a > 1 and a < 10 order by b")
        .unwrap();
    assert_eq!(
        crate::tests_support::warnings_of(&session),
        [(
            1105,
            "The system ignores the hints in the current query and uses the hints specified in \
             the bindSQL: SELECT /*+ use_index(`t` `idx_a`)*/ * FROM `test`.`t` WHERE `a` > 1 \
             AND `a` < 10 ORDER BY `b`"
                .to_owned()
        )]
    );
    session
        .run("select * from t where a > 1 and a < 10 order by b")
        .unwrap();
    assert!(crate::tests_support::warnings_of(&session).is_empty());
}

/// planner/core/integration TestSplitJoinHint (Go recording): without
/// advanced join hints, conflicting join methods warn once while the join is
/// built; with them, the reorder phase warns per rebuilt join.
#[test]
fn join_hint_conflict_follows_tidb_opt_advanced_join_hint() {
    let mut session = Session::new();
    session
        .run("create table t(a int, b int, index idx_a(a), index idx_b(b))")
        .unwrap();
    let sql = "select /*+ hash_join(t1) merge_join(t2) */ * from t t1 join t t2 join t t3 \
               where t1.a = t2.a and t2.a=t3.a";
    session.run("set @@tidb_opt_advanced_join_hint=0").unwrap();
    session.run(sql).unwrap();
    assert_eq!(
        crate::tests_support::warnings_of(&session),
        [(
            1815,
            "Join hints are conflict, you can only specify one type of join".to_owned()
        )]
    );
    session.run("set @@tidb_opt_advanced_join_hint=1").unwrap();
    session.run(sql).unwrap();
    let reorder = (
        1815,
        "Join hints conflict after join reorder phase, you can only specify one type of join"
            .to_owned(),
    );
    assert_eq!(
        crate::tests_support::warnings_of(&session),
        [reorder.clone(), reorder]
    );
}

/// bindinfo/session_handle (Go recording): Go's `ExtractTableList` includes
/// an INSERT's target, so a binding over `INSERT INTO <temporary> SELECT` is
/// refused like one reading a temporary table.
#[test]
fn binding_over_an_insert_into_a_temporary_table_is_refused() {
    let mut session = Session::new();
    session
        .run(
            "create global temporary table t(a int, b int, key(a), key(b)) \
             on commit delete rows",
        )
        .unwrap();
    session
        .run("create table t2(a int, b int, key(a), key(b))")
        .unwrap();
    for verb in ["insert", "replace"] {
        let error = session
            .run(&format!(
                "create binding for {verb} into t select * from t2 where t2.b = 1 and t2.c > 1 \
                 using {verb} into t select /*+ use_index(t2,c) */ * from t2 \
                 where t2.b = 1 and t2.c > 1"
            ))
            .expect_err("must be refused")
            .to_mysql_error();
        assert_eq!(
            (error.code, error.message.as_str()),
            (8006, "`create binding` is unsupported on temporary tables.")
        );
    }
}

/// Go `TestPrepareCacheWithBinding`'s issue 57992 case (5ccce269d2b): a
/// global binding matches the prepared statement after the SELECT alias
/// used in GROUP BY is resolved, as it matches the query itself.
#[test]
fn test_prepare_cache_with_binding_issue_57992() {
    let mut session = binding_session();
    session.run("create table t_issue57992(d datetime)").expect("create");
    let query = "select hour(`d`) as `hour` from t_issue57992 group by `hour`";
    session
        .run(&format!("create global binding for {query} using {query}"))
        .expect("create binding");
    assert!(query_text(&mut session, query).1.is_empty());
    assert_eq!(matched(&mut session), "1");
    session
        .run(&format!("prepare stmt_issue57992 from '{query}'"))
        .expect("prepare");
    session.run("execute stmt_issue57992").expect("execute");
    assert_eq!(matched(&mut session), "1");
}

/// Go `TestIssue68550` (8c9b48508c8): a binding that overrides the hints an
/// EXPLAINed statement wrote warns as it does for the statement itself; no
/// hint, or no binding, no warning.
#[test]
fn test_issue_68550() {
    let mut session = Session::new();
    session.run("create table t (a int, b int, key(a), key(b))").expect("create");
    let expected = "Warning 1105 The system ignores the hints in the current query and uses the hints \
                    specified in the bindSQL: SELECT /*+ use_index(`t` `a`)*/ * FROM `test`.`t` WHERE `a` = 1 AND `b` = 1";
    let warnings = |session: &mut Session| -> Vec<String> {
        query_text(session, "show warnings").1.into_iter().map(|row| row.join(" ")).collect()
    };
    session
        .run("create global binding using select /*+ use_index(t, a) */ * from t where a=1 and b=1")
        .expect("create binding");
    query_text(&mut session, "explain select /*+ use_index(t, b) */ * from t where a=1 and b=1");
    assert_eq!(warnings(&mut session), [expected]);
    query_text(&mut session, "select /*+ use_index(t, b) */ * from t where a=1 and b=1");
    assert_eq!(warnings(&mut session), [expected]);
    query_text(&mut session, "explain select * from t where a=1 and b=1");
    assert!(warnings(&mut session).is_empty());
    session.run("drop global binding for select * from t where a=1 and b=1").expect("drop");
    query_text(&mut session, "explain select /*+ use_index(t, b) */ * from t where a=1 and b=1");
    assert!(warnings(&mut session).is_empty());
}
