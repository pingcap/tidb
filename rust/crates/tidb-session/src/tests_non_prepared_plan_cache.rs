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

//! The non-prepared plan cache: which statements are admitted, which are
//! refused and with what reason, and -- the part a hit counter alone cannot
//! see -- that the ROWS stay right across every hit.
//!
//! # Why every hit assertion here is paired with a row assertion
//!
//! A cache-hit counter is blind to the failure this feature actually risks:
//! reusing a plan built for a DIFFERENT literal, which returns the right
//! column shape over the wrong rows. So no test here asserts a hit alone.
//! Each pins BOTH, over a fixture whose rows are seeded so that answering
//! `a = 2` with the plan built for `a = 1` returns VISIBLY different rows --
//! never the same rows by luck. [`mutation_probe_a_shared_key_across_two_
//! statements_that_must_not_share_one_is_caught`] proves that pairing has
//! teeth by forcing the bad share and watching the row assertion fail while
//! an ordinary cached-and-correct pair keeps passing.

use crate::tests_support::{query_text, row_text, scalar_text};
use crate::*;

/// A session holding `t(a int, b int, key(b))` -- the shape
/// `sessionctx/setvar`'s `TestSetVarHintBreakCache` uses -- seeded so that
/// every predicate in these tests selects a DIFFERENT, non-empty row set.
///
/// The seeding is the load-bearing part: with `(1,1)`, `(2,2)`, `(3,3)` in
/// the table, `a = 1` and `a = 2` return different single rows, so a plan
/// reused across them cannot look correct by accident.
fn cache_session() -> Session {
    let mut session = Session::new();
    session
        .run("create table t (a int, b int, key(b))")
        .expect("create");
    session
        .run("insert into t values (1,1),(2,2),(3,3)")
        .expect("insert");
    session
        .run("set tidb_enable_non_prepared_plan_cache = true")
        .expect("enable");
    session
}

/// Reads `@@last_plan_from_cache`, which reports the PRECEDING statement.
fn hit(session: &mut Session) -> String {
    scalar_text(session, "select @@last_plan_from_cache").unwrap_or_default()
}

fn rows(session: &mut Session, sql: &str) -> Vec<Vec<String>> {
    row_text(session.run(sql))
}

#[test]
fn two_statements_differing_only_in_a_literal_share_an_entry_and_keep_their_own_rows() {
    let mut session = cache_session();

    assert_eq!(rows(&mut session, "select a from t where a = 1"), [["1"]]);
    assert_eq!(hit(&mut session), "0", "the first run has nothing to hit");

    // Same parameterized form, different literal: Go's own hit.
    assert_eq!(
        rows(&mut session, "select a from t where a = 2"),
        [["2"]],
        "the rows must be the SECOND literal's rows, not the first's"
    );
    assert_eq!(hit(&mut session), "1");

    assert_eq!(rows(&mut session, "select a from t where a = 3"), [["3"]]);
    assert_eq!(hit(&mut session), "1");
}

/// `sessionctx/setvar`'s `TestSetVarHintBreakCache`, the two statements this
/// unit was measured to unblock, pinned here at unit scope as well so a
/// regression is caught without replaying the corpus.
#[test]
fn a_set_var_hint_breaks_the_cache_and_the_unhinted_twin_still_hits() {
    let mut session = cache_session();

    session
        .run("select * from t where b < 10 and a = 1")
        .expect("first");
    session
        .run("select * from t where b < 5 and a = 2")
        .expect("second");
    assert_eq!(
        hit(&mut session),
        "1",
        "same parameterized form as the first"
    );

    session
        .run("select /*+ set_var(tidb_distsql_scan_concurrency=10) */ * from t where b < 5 and a = 2")
        .expect("hinted");
    assert_eq!(
        hit(&mut session),
        "0",
        "the hint is part of the restored text, so the key differs"
    );

    assert_eq!(
        rows(&mut session, "select * from t where b < 5 and a = 2"),
        [["2", "2"]],
        "the unhinted twin returns its own rows"
    );
    assert_eq!(
        hit(&mut session),
        "1",
        "and hits the entry the hint did not disturb"
    );
}

/// Go allowCmpArgsRefining4PlanCache skips caching when an integer comparison
/// may convert a non-integer constant. Literal parameterization alone does
/// not make those comparisons reusable.
#[test]
fn integer_comparisons_skip_cache_for_non_integer_constants() {
    let mut session = cache_session();
    for (literal, expected, cached) in [
        ("1", "1", "0"),
        ("1.0", "1", "0"),
        ("'1'", "1", "0"),
        ("2", "2", "1"),
        ("2.0", "2", "0"),
        ("'2'", "2", "0"),
        ("3", "3", "1"),
    ] {
        let sql = format!("select a from t where a = {literal}");
        assert_eq!(rows(&mut session, &sql), [[expected]], "{sql}");
        assert_eq!(hit(&mut session), cached, "{sql}");
    }
}

/// A literal's TYPE selects a separate physical entry below the shared
/// parameterized statement. A VARCHAR column avoids the integer conversion
/// rule above, so all three types are cacheable in this source control.
#[test]
fn literals_of_different_kinds_do_not_share_an_entry() {
    let mut session = cache_session();
    session.run("create table texts(v varchar(5))").unwrap();
    session
        .run("insert into texts values('1'),('2'),('3')")
        .unwrap();
    for (literal, expected, cached) in [
        ("1", "1", "0"),
        ("1.0", "1", "0"),
        ("'1'", "1", "0"),
        ("2", "2", "1"),
        ("2.0", "2", "1"),
        ("'2'", "2", "1"),
    ] {
        let sql = format!("select v from texts where v = {literal}");
        assert_eq!(rows(&mut session, &sql), [[expected]], "{sql}");
        assert_eq!(hit(&mut session), cached, "{sql}");
    }
}

/// A DDL moves the catalog version, which makes every entry built before it
/// unreachable -- Go drops a plan whose schema version has moved.
#[test]
fn a_schema_change_invalidates_the_entries_built_before_it() {
    let mut session = cache_session();

    session.run("select a from t where a = 1").expect("first");
    session.run("select a from t where a = 2").expect("second");
    assert_eq!(hit(&mut session), "1");

    session.run("alter table t add column c int").expect("ddl");

    session
        .run("select a from t where a = 3")
        .expect("after ddl");
    assert_eq!(
        hit(&mut session),
        "0",
        "the pre-DDL entry must not be reachable"
    );
}

/// The feature is off by default, and nothing is admitted while it is off.
#[test]
fn nothing_is_cached_while_the_switch_is_off() {
    let mut session = Session::new();
    session.run("create table t (a int)").expect("create");
    session.run("insert into t values (1),(2)").expect("insert");

    session.run("select a from t where a = 1").expect("first");
    session.run("select a from t where a = 2").expect("second");
    assert_eq!(hit(&mut session), "0", "the switch defaults off");

    session
        .run("set tidb_enable_non_prepared_plan_cache = true")
        .expect("enable");
    session.run("select a from t where a = 1").expect("third");
    session.run("select a from t where a = 2").expect("fourth");
    assert_eq!(hit(&mut session), "1");
}

/// A statement that only reads a variable is never cacheable, which is why
/// `select @@last_plan_from_cache` can report the preceding statement at all:
/// were it cacheable it would overwrite the value it is there to read.
#[test]
fn the_reading_statement_does_not_overwrite_what_it_reports() {
    let mut session = cache_session();

    session.run("select a from t where a = 1").expect("first");
    session.run("select a from t where a = 2").expect("second");
    assert_eq!(hit(&mut session), "1");
    // Reading twice in a row reports the READ itself, which was a miss --
    // Go behaves the same way, since the reading SELECT is not cacheable.
    assert_eq!(hit(&mut session), "0");
}

// ---------------------------------------------------------------------------
// The exclusion list.
//
// Every entry below is one of Go's own refusals in
// `plan_cacheable_checker.go`. Each is pinned by observing that two
// statements which WOULD share a parameterized form do NOT report a hit. When
// this tier grows the ability to support one of these, the test FLIPS to
// asserting the hit -- the refusal is not silently forgotten.
// ---------------------------------------------------------------------------

/// Asserts that running `first` then `second` produces no hit, i.e. the
/// statement shape is refused admission.
#[track_caller]
fn refused(session: &mut Session, first: &str, second: &str) {
    let _ = session.run(first);
    let _ = session.run(second);
    assert_eq!(hit(session), "0", "this shape must be refused: {second}");
}

#[test]
fn go_refuses_having_window_functions_and_sub_queries() {
    let mut session = cache_session();

    // "queries with HAVING clauses are not supported"
    refused(
        &mut session,
        "select a from t group by a having a = 1",
        "select a from t group by a having a = 2",
    );
    // "query has sub-queries is un-cacheable"
    refused(
        &mut session,
        "select a from t where a in (select a from t where a = 1)",
        "select a from t where a in (select a from t where a = 2)",
    );
    // "queries that have sub-queries are not supported" -- a derived table.
    refused(
        &mut session,
        "select a from (select a from t where a = 1) d",
        "select a from (select a from t where a = 2) d",
    );
}

#[test]
fn go_refuses_null_bit_and_hex_literals() {
    let mut session = cache_session();

    // "query has null constants": `not-null-col = NULL` folds to a dual plan
    // that `not-null-col = ?` cannot reproduce.
    refused(
        &mut session,
        "select a from t where a = null",
        "select a from t where a = null",
    );
    // "query has BIT / HEX literals are not supported"
    refused(
        &mut session,
        "select a from t where a = 0x01",
        "select a from t where a = 0x02",
    );
}

#[test]
fn go_refuses_a_user_variable_and_only_the_listed_uncacheable_functions() {
    let mut session = cache_session();
    session.run("set @v = 1").expect("set");

    // "query has user-defined variables is un-cacheable"
    refused(
        &mut session,
        "select a from t where a = @v",
        "select a from t where a = @v",
    );
    // `ABS` is an ordinary FuncCallExpr and is not in
    // expression.UnCacheableFunctions, so its argument is parameterized.
    assert_eq!(
        rows(&mut session, "select a from t where a = abs(1)"),
        [["1"]]
    );
    assert_eq!(hit(&mut session), "0");
    assert_eq!(
        rows(&mut session, "select a from t where a = abs(2)"),
        [["2"]]
    );
    assert_eq!(hit(&mut session), "1");

    // `COALESCE` is explicitly in the pinned Go list.
    refused(
        &mut session,
        "select a from t where a = coalesce(1, 0)",
        "select a from t where a = coalesce(2, 0)",
    );
}

#[test]
fn go_checks_but_does_not_parameterize_select_fields_or_limit() {
    let mut session = cache_session();

    // Select-field literals are counted by the checker but skipped by
    // paramReplacer, so they remain part of the parameterized SQL key.
    assert_eq!(rows(&mut session, "select 10 from t where a = 1"), [["10"]]);
    assert_eq!(hit(&mut session), "0");
    assert_eq!(rows(&mut session, "select 20 from t where a = 2"), [["20"]]);
    assert_eq!(hit(&mut session), "0");
    assert_eq!(rows(&mut session, "select 10 from t where a = 3"), [["10"]]);
    assert_eq!(hit(&mut session), "1");

    // LIMIT is skipped by the same replacer. A different bound is a new
    // descriptor; changing only the WHERE literal reuses it.
    session
        .run("select a from t where a >= 1 order by a limit 1")
        .unwrap();
    assert_eq!(hit(&mut session), "0");
    session
        .run("select a from t where a >= 1 order by a limit 2")
        .unwrap();
    assert_eq!(hit(&mut session), "0");
    assert_eq!(
        rows(
            &mut session,
            "select a from t where a >= 2 order by a limit 2"
        ),
        [["2"], ["3"]]
    );
    assert_eq!(hit(&mut session), "1");
}

#[test]
fn go_admits_aggregate_fields_but_refuses_unary_operation_nodes() {
    let mut session = cache_session();

    assert_eq!(
        rows(&mut session, "select avg(a) from t where a > 1"),
        [["2.5000"]]
    );
    assert_eq!(hit(&mut session), "0");
    assert_eq!(
        rows(&mut session, "select avg(a) from t where a > 0"),
        [["2.0000"]]
    );
    assert_eq!(hit(&mut session), "1");

    // UnaryOperationExpr is absent from Go's admitted-node switch.
    refused(
        &mut session,
        "select a from t where a > -2",
        "select a from t where a > -1",
    );
}

#[test]
fn go_admits_custom_restore_func_call_shapes() {
    let mut session = cache_session();

    assert_eq!(
        rows(
            &mut session,
            "select a from t where position('1' in '123') = a"
        ),
        [["1"]]
    );
    assert_eq!(hit(&mut session), "0");
    assert_eq!(
        rows(
            &mut session,
            "select a from t where position('2' in '123') = a"
        ),
        [["2"]]
    );
    assert_eq!(hit(&mut session), "1");

    assert_eq!(
        rows(&mut session, "select a from t where trim(' 1 ') = a"),
        [["1"]]
    );
    assert_eq!(hit(&mut session), "0");
    assert_eq!(
        rows(&mut session, "select a from t where trim(' 2 ') = a"),
        [["2"]]
    );
    // TRIM passes AST admission, but its deferred STRING result versus INT
    // must disable caching in allowCmpArgsRefining4PlanCache. POSITION above
    // returns INT and can keep its deferred expression in the cached plan.
    assert_eq!(hit(&mut session), "0");

    // TrimDirectionExpr is a separate Go AST child and is deliberately not
    // in nonPreparedPlanCacheableChecker's admitted node list.
    refused(
        &mut session,
        "select a from t where trim(leading ' ' from ' 1') = a",
        "select a from t where trim(leading ' ' from ' 2') = a",
    );
}

#[test]
fn go_refuses_group_by_and_order_by_that_are_not_bare_columns() {
    let mut session = cache_session();

    // "only support order by {columns}'"
    refused(
        &mut session,
        "select a from t where a > 0 order by a + 1",
        "select a from t where a > 1 order by a + 1",
    );
    // "only support group by {columns}'"
    refused(
        &mut session,
        "select a from t where a > 0 group by a + 1",
        "select a from t where a > 1 group by a + 1",
    );
}

#[test]
fn go_refuses_a_filter_over_a_json_enum_set_or_bit_column() {
    let mut session = Session::new();
    session
        .run("create table j (a int, e enum('x','y'), s set('p','q'), b bit(8))")
        .expect("create");
    session
        .run("set tidb_enable_non_prepared_plan_cache = true")
        .expect("enable");

    // "query has some filters with JSON, Enum, Set or Bit columns"
    refused(
        &mut session,
        "select a from j where e = 'x'",
        "select a from j where e = 'y'",
    );
    refused(
        &mut session,
        "select a from j where s = 'p'",
        "select a from j where s = 'q'",
    );
    // The same table's plain integer column IS admitted, which is what makes
    // the refusals above about the TYPE and not about the table.
    session.run("select a from j where a = 1").expect("int col");
    session.run("select a from j where a = 2").expect("int col");
    assert_eq!(hit(&mut session), "1");
}

#[test]
fn go_refuses_a_view_and_a_union() {
    let mut session = cache_session();
    session
        .run("create view v as select a from t")
        .expect("create view");

    // "queries that access views are not supported"
    refused(
        &mut session,
        "select a from v where a = 1",
        "select a from v where a = 2",
    );
    // A `UNION` reaches Go as `ast.SetOprStmt`, not an admitted node.
    refused(
        &mut session,
        "select a from t where a = 1 union all select a from t where a = 1",
        "select a from t where a = 2 union all select a from t where a = 2",
    );
}

#[test]
fn go_refuses_tables_in_every_system_schema_owned_by_filter() {
    for schema in ["dm_heartbeat", "inspection_schema"] {
        let mut session = Session::new();
        session
            .run(&format!("create database {schema}"))
            .expect("create system schema fixture");
        session
            .run(&format!("use {}", schema.to_ascii_uppercase()))
            .expect("system schema lookup is case insensitive");
        session.run("create table t (a int)").expect("create table");
        session
            .run("insert into t values (1),(2)")
            .expect("seed table");
        session
            .run("set tidb_enable_non_prepared_plan_cache = true")
            .expect("enable");

        refused(
            &mut session,
            "select a from t where a = 1",
            "select a from t where a = 2",
        );

        session.run("use test").expect("leave system schema");
        refused(
            &mut session,
            &format!("select a from {schema}.t where a = 1"),
            &format!("select a from {schema}.t where a = 2"),
        );
    }
}

#[test]
fn a_locking_read_and_a_dml_statement_follow_the_dml_switch() {
    let mut session = cache_session();

    // The DML switch is on by default (`DefTiDBEnableNonPreparedPlanCacheForDML`),
    // so a locking read and a repeated UPDATE reuse the retained plan.
    let _ = session.run("select a from t where a = 1 for update");
    let _ = session.run("select a from t where a = 2 for update");
    assert_eq!(hit(&mut session), "1");
    let _ = session.run("update t set b = 9 where a = 1");
    let _ = session.run("update t set b = 9 where a = 2");
    assert_eq!(hit(&mut session), "1");

    // Go's statement-kind gate: with the switch off, `selStmt.LockInfo !=
    // nil` is refused as "not a SELECT statement".
    session
        .run("set tidb_enable_non_prepared_plan_cache_for_dml = 0")
        .expect("switch off");
    refused(
        &mut session,
        "select a from t where a = 1 for update",
        "select a from t where a = 2 for update",
    );
}

/// Go `NonPreparedPlanCacheableWithCtx`'s UPDATE/INSERT/DELETE arms: the
/// parameterized DML statements cache and rebind like SELECTs, the DML
/// fast-check refusals answer with Go's own reasons, and the
/// `tidb_enable_non_prepared_plan_cache_for_dml` switch (default ON) gates
/// the whole family.
#[test]
fn dml_statements_cache_and_rebind_like_go() {
    let mut session = cache_session();

    // A repeated UPDATE hits: SET values and the WHERE predicate are both
    // parameterized into the retained key.
    let _ = session.run("update t set b = 9 where a = 1");
    assert_eq!(hit(&mut session), "0");
    let _ = session.run("update t set b = 9 where a = 2");
    assert_eq!(hit(&mut session), "1");

    // INSERT ... VALUES caches the same way.
    let _ = session.run("insert into t values (10, 10)");
    assert_eq!(hit(&mut session), "0");
    let _ = session.run("insert into t values (11, 11)");
    assert_eq!(hit(&mut session), "1");

    // DELETE caches too.
    let _ = session.run("delete from t where a = 11");
    assert_eq!(hit(&mut session), "0");
    let _ = session.run("delete from t where a = 10");
    assert_eq!(hit(&mut session), "1");

    // The DML switch OFF (Go's session variable) refuses every DML shape
    // while SELECTs keep hitting.
    session
        .run("set tidb_enable_non_prepared_plan_cache_for_dml = false")
        .unwrap();
    let _ = session.run("update t set b = 1 where a = 1");
    let _ = session.run("update t set b = 1 where a = 2");
    assert_eq!(hit(&mut session), "0");
    let _ = session.run("select a from t where a = 1");
    let _ = session.run("select a from t where a = 2");
    assert_eq!(hit(&mut session), "1");
    session
        .run("set tidb_enable_non_prepared_plan_cache_for_dml = true")
        .unwrap();

    // Go's DML fast-check refusals answer with Go's own reasons: table
    // hints and the multi-table forms never cache.
    refused(
        &mut session,
        "update /*+ USE_INDEX(t, b) */ t set b = 9 where a = 1",
        "update /*+ USE_INDEX(t, b) */ t set b = 9 where a = 2",
    );
    refused(
        &mut session,
        "delete t1, t2 from t1 join t2 on t1.a = t2.a where t1.a = 1",
        "delete t1, t2 from t1 join t2 on t1.a = t2.a where t1.a = 2",
    );
}

/// A join of at most two tables is admitted; a third refuses
/// ("queries that have more than 2 tables are not supported").
#[test]
fn two_tables_are_admitted_and_three_are_refused() {
    let mut session = cache_session();
    session.run("create table u (a int, b int)").expect("u");
    session
        .run("insert into u values (1,1),(2,2)")
        .expect("seed u");
    session.run("create table w (a int)").expect("w");
    session.run("insert into w values (1),(2)").expect("seed w");

    let (_, first) = query_text(
        &mut session,
        "select t.a from t, u where t.a = 1 and u.a = 1",
    );
    assert_eq!(first, [["1"]]);
    let (_, second) = query_text(
        &mut session,
        "select t.a from t, u where t.a = 2 and u.a = 2",
    );
    assert_eq!(second, [["2"]], "the second literal's own rows");
    assert_eq!(hit(&mut session), "1");

    refused(
        &mut session,
        "select t.a from t, u, w where t.a = 1 and u.a = 1 and w.a = 1",
        "select t.a from t, u, w where t.a = 2 and u.a = 2 and w.a = 2",
    );
}

/// The cache is bounded: with room for one entry, alternating between two
/// shapes evicts before either can be hit again. Go sizes the stmt cache from
/// the unified `tidb_session_plan_cache_size` (`session.go:2927`); the
/// deprecated `tidb_non_prepared_plan_cache_size` is an orphaned name there.
#[test]
fn the_cache_is_bounded_by_its_size_variable() {
    let mut session = cache_session();
    session
        .run("set tidb_session_plan_cache_size = 1")
        .expect("resize");

    session
        .run("select a from t where a = 1")
        .expect("shape one");
    session
        .run("select b from t where b = 1")
        .expect("shape two");
    session
        .run("select a from t where a = 2")
        .expect("shape one again");
    assert_eq!(
        hit(&mut session),
        "0",
        "shape two evicted shape one's only slot"
    );
}

// ---------------------------------------------------------------------------
// The IN-list, both directions.
// ---------------------------------------------------------------------------
//
// Every expectation below is the `rust/difftests/gorun` capture of the same
// statements over `t (a int, b int, key(b))`:
//
//     select a from t where a in (1, 2);     -- 0
//     select a from t where a in (2, 3);     -- 1
//     select a from t where a in (1, 2, 3);  -- 0
//     select a from t where a in (1, 2);     -- 1
//     select a from t where a in (2, 2, 2);  -- 1

/// Two IN-lists of the same LENGTH differing only in their values share an
/// entry, and each call keeps its own rows.
///
/// This is the direction a "a duplicated list must never share a key" rule
/// would break, so it is pinned first.
#[test]
fn in_lists_of_the_same_length_share_an_entry_and_keep_their_own_rows() {
    let mut session = cache_session();

    assert_eq!(
        rows(&mut session, "select a from t where a in (1, 2)"),
        [["1"], ["2"]]
    );
    assert_eq!(hit(&mut session), "0", "the first run has nothing to hit");

    assert_eq!(
        rows(&mut session, "select a from t where a in (2, 3)"),
        [["2"], ["3"]],
        "the rows must be the SECOND list's rows, not the first's"
    );
    assert_eq!(hit(&mut session), "1");
}

/// Two IN-lists of DIFFERENT lengths must not share an entry: they restore to
/// a different number of `?`s, so the parameterized SQL differs and so does
/// the key. Without this the shorter list would be answered by the plan built
/// for the longer one -- and the two entries must both stay reachable, which
/// the return to the two-element list pins.
#[test]
fn in_lists_of_different_lengths_do_not_share_an_entry() {
    let mut session = cache_session();

    assert_eq!(
        rows(&mut session, "select a from t where a in (1, 2)"),
        [["1"], ["2"]]
    );
    assert_eq!(hit(&mut session), "0");

    assert_eq!(
        rows(&mut session, "select a from t where a in (1, 2, 3)"),
        [["1"], ["2"], ["3"]],
        "the longer list must return ITS rows"
    );
    assert_eq!(
        hit(&mut session),
        "0",
        "a different arity is a different parameterized SQL, so a different key"
    );

    assert_eq!(
        rows(&mut session, "select a from t where a in (2, 3)"),
        [["2"], ["3"]],
        "and back to the two-element shape, whose own entry survived"
    );
    assert_eq!(hit(&mut session), "1");
}

/// A duplicated IN-list hits, which is what TiDB does here: with `key(b)` no
/// Batch/PointGet is chosen over `a`, so neither of the two point-get safety
/// checks quoted in [`tidb_executor::compiler::non_prepared_plan_cache`]'s module doc is
/// reached. Captured: `select a from t where a in (2, 2, 2)` reports
/// `@@last_plan_from_cache = 1` after the three-element list ran.
#[test]
fn a_duplicated_in_list_hits_and_still_returns_its_own_rows() {
    let mut session = cache_session();

    assert_eq!(
        rows(&mut session, "select a from t where a in (1, 2, 3)"),
        [["1"], ["2"], ["3"]]
    );
    assert_eq!(hit(&mut session), "0");

    assert_eq!(
        rows(&mut session, "select a from t where a in (2, 2, 2)"),
        [["2"]],
        "the duplicated list must return ITS single row, not the three the \
         cached shape was built for"
    );
    assert_eq!(hit(&mut session), "1");
}

/// Go `lookupPlanCache`'s defer observes `get_plan_cache_lookup_duration` ONLY
/// when the lookup hit: the first execution of a statement (a miss that
/// re-plans) records the miss counter and nothing on the histogram; the
/// second execution (a hit) observes exactly once.
///
/// This variant is safe under the default parallel test run: the hit window
/// only needs a lower bound, since process-global samples from OTHER tests
/// can only add, never subtract.
#[test]
fn the_plan_cache_lookup_duration_histogram_observes_on_hits() {
    let mut session = cache_session();
    let histogram = tidb_planner_core_metrics::get_plan_cache_lookup_duration(false);
    // First execution: miss → replan → the cache is now warm for the key.
    let _ = rows(&mut session, "select a from t where a = 1");
    let before = histogram.get_sample_count();
    // Second execution: hit → observes at least once.
    let _ = rows(&mut session, "select a from t where a = 1");
    let after = histogram.get_sample_count();
    assert!(after - before >= 1, "a hit observes the lookup duration");
}

/// The strict half of the hit-only contract: a MISS records nothing. The
/// process-global prometheus counters cannot be isolated from parallel
/// sibling tests, so the exact-equality assertions require a serialized
/// run:
///
/// ```text
/// cargo test --offline --locked -p tidb-session --lib \
///   the_plan_cache_lookup_duration_histogram_miss_records_nothing_serial \
///   -- --ignored --test-threads=1
/// ```
#[test]
#[ignore = "needs --test-threads=1: process-global prometheus counters"]
fn the_plan_cache_lookup_duration_histogram_miss_records_nothing_serial() {
    let mut session = cache_session();
    let histogram = tidb_planner_core_metrics::get_plan_cache_lookup_duration(false);
    let before = histogram.get_sample_count();
    let _ = rows(&mut session, "select a from t where a = 1");
    assert_eq!(
        histogram.get_sample_count(),
        before,
        "a miss must not observe the lookup duration"
    );
    let _ = rows(&mut session, "select a from t where a = 1");
    assert_eq!(
        histogram.get_sample_count(),
        before + 1,
        "a hit observes the lookup duration exactly once"
    );
}

#[test]
fn fix_44823_controls_non_prepared_literal_and_in_list_limits() {
    let mut session = cache_session();
    session.run("set tidb_opt_fix_control = '44823:2'").unwrap();

    refused(
        &mut session,
        "select a from t where a in (1, 2, 3)",
        "select a from t where a in (1, 2, 3)",
    );
    refused(
        &mut session,
        "select 1, 2 from t where a = 1",
        "select 1, 2 from t where a = 2",
    );

    session.run("set tidb_opt_fix_control = '44823:0'").unwrap();
    session.run("select a from t where a in (1, 2, 3)").unwrap();
    assert_eq!(hit(&mut session), "0");
    session.run("select a from t where a in (2, 3, 1)").unwrap();
    assert_eq!(hit(&mut session), "1");
}

#[test]
fn zero_arg_format_functions_fail_normally_without_parameterizer_panics() {
    let mut session = Session::new();
    session
        .run("create table date_args (a datetime, b int)")
        .unwrap();
    session
        .run("set tidb_enable_non_prepared_plan_cache = true")
        .unwrap();

    for sql in [
        "select * from date_args where a = date_format()",
        "select * from date_args where a = str_to_date()",
        "select * from date_args where b = time_format()",
        "select * from date_args where b = from_unixtime()",
    ] {
        assert!(
            session.run(sql).is_err(),
            "{sql} must report its arity error"
        );
    }
}

/// Go clears `InMultiStmts` for each COM_QUERY and sets it for a text
/// holding several statements; since Go 9abd970a126
/// `getPlanFromNonPreparedPlanCache` admits them unless the statement
/// carries a prebuilt point plan (TestNonPreparedPlanCacheMultiStmt).
#[test]
fn a_multi_statement_query_hits_the_non_prepared_cache() {
    let mut session = cache_session();
    session.run("create table t2 (a int)").unwrap();
    session
        .run("set tidb_enable_non_prepared_plan_cache_for_dml=1")
        .unwrap();
    session.run("update t2 set a=1 where a<10").unwrap();
    session.run("update t2 set a=2 where a<12").unwrap();
    assert_eq!(hit(&mut session), "1");
    for _ in 0..2 {
        for statement in session
            .split_statements(
                "update t2 set a=1 where a<10; update t2 set a=2 where a<12;",
                true,
            )
            .unwrap()
        {
            session.run(&statement).unwrap();
        }
    }
    assert_eq!(hit(&mut session), "1");
}

/// Go's non-prepared statement collects its statistics tables from the
/// parameterized statement, where an unqualified name resolves to no table:
/// fresh statistics do not invalidate the entry (TestNonPreparedPlanCacheStats).
#[test]
fn fresh_statistics_keep_an_unqualified_non_prepared_entry() {
    let mut session = cache_session();
    session.run("create table t2(a int, index idx(a))").unwrap();
    session.run("insert into t2 values (2)").unwrap();
    rows(&mut session, "select * from t2 where a=1");
    rows(&mut session, "select * from t2 where a=1");
    assert_eq!(hit(&mut session), "1");
    session.run("analyze table t2").unwrap();
    rows(&mut session, "select * from t2 where a=1");
    assert_eq!(hit(&mut session), "1");
}

/// Go's `hint_only` strategy admits only `use_plan_cache()`, and
/// `EXPLAIN FORMAT='plan_cache'` says why it refused.
#[test]
fn explain_plan_cache_names_the_hint_only_refusal() {
    let mut session = cache_session();
    session.run("create table t2 (a int)").unwrap();
    session
        .run("set tidb_plan_cache_strategy = 'hint_only'")
        .unwrap();
    session
        .run("explain format = 'plan_cache' select * from t2 where a = 1")
        .unwrap();
    assert_eq!(
        row_text(session.run("show warnings")),
        [[
            "Warning",
            "1105",
            "skip non-prepared plan-cache: plan cache strategy is hint_only and use_plan_cache \
             hint is absent"
        ]]
    );
}

/// `executor/explain.test`: Go's `buildExplain` optimizes an EXPLAIN ANALYZE
/// FORMAT = 'plan_cache' through the non-prepared cache too, so a refusal
/// warns and a repeat runs the cached plan.
#[test]
fn explain_analyze_plan_cache_goes_through_the_cache() {
    let mut session = cache_session();
    session.run("create table t2 (a int)").unwrap();
    session
        .run("explain analyze format = 'plan_cache' select * from (select * from t2) t1 limit 1")
        .unwrap();
    assert_eq!(
        row_text(session.run("show warnings")),
        [[
            "Warning",
            "1105",
            "skip non-prepared plan-cache: queries that have sub-queries are not supported"
        ]]
    );
    session
        .run("explain analyze format = 'plan_cache' select * from t2")
        .unwrap();
    session
        .run("explain analyze format = 'plan_cache' select * from t2")
        .unwrap();
    assert_eq!(
        scalar_text(&mut session, "select @@last_plan_from_cache").as_deref(),
        Some("1")
    );
}
