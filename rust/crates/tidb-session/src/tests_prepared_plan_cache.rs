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

//! The PREPARED plan cache's observable contract: what
//! `@@last_plan_from_cache` reports across `EXECUTE`s. See
//! [`tidb_executor::compiler::plan_cacheable_checker`] for what is and is not modelled.

use tidb_planner::optimize::PlanCacheContext as _;
use tidb_executor::compiler::PreparedAstCompile;
use tidb_datatype::Datum;

use crate::tests_support::row_text;
use crate::Session;

#[test]
fn binary_prepared_execution_reuses_select_plan() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE authority_cache (id BIGINT PRIMARY KEY, v BIGINT)")
        .unwrap();
    session
        .run("INSERT INTO authority_cache VALUES (1,10),(2,20)")
        .unwrap();
    let prepared = crate::tests_support::prepare_binary(
        &mut session,
        "SELECT id,v,v FROM authority_cache WHERE id=?",
    );
    for (id, expected_hit) in [(1, 0), (2, 1)] {
        let crate::StmtOutput::Rows { rows, .. } =
            crate::tests_support::execute_binary(&mut session, &prepared, &[id])
        else {
            panic!("expected rows");
        };
        assert_eq!(
            rows,
            vec![vec![
                Datum::Int(id),
                Datum::Int(id * 10),
                Datum::Int(id * 10)
            ]]
        );
        assert_eq!(
            session.run("SELECT @@last_plan_from_cache").unwrap(),
            crate::StmtResult::Rows(vec![vec![Datum::Int(expected_hit)]])
        );
    }
    session
        .run("SET tidb_enable_prepared_plan_cache=OFF")
        .unwrap();
    crate::tests_support::execute_binary(&mut session, &prepared, &[1]);
    assert_eq!(
        session.run("SELECT @@last_plan_from_cache").unwrap(),
        crate::StmtResult::Rows(vec![vec![Datum::Int(0)]])
    );
}

/// An execution without a matched binding keys the cache by the session's
/// memoized environment itself, not a copy of it.
#[test]
fn an_unbound_execution_key_is_the_shared_environment() {
    let mut session = Session::new();
    session.run("SELECT 1").unwrap();
    let shared = session.prepared_plan_cache_environment().unwrap();
    let unbound = session.prepared_plan_cache_environment_for_binding(None).unwrap();
    assert!(std::sync::Arc::ptr_eq(&shared, &unbound));
    let empty = session.prepared_plan_cache_environment_for_binding(Some("")).unwrap();
    assert!(std::sync::Arc::ptr_eq(&shared, &empty));
    let bound = session.prepared_plan_cache_environment_for_binding(Some("SELECT 1")).unwrap();
    assert!(!std::sync::Arc::ptr_eq(&shared, &bound));
    assert!(*bound != *shared);
}

#[test]
fn unchanged_session_reuses_the_prepared_plan_cache_environment() {
    let mut session = Session::new();
    // The session's first statement takes its copy of the global tier (Go
    // `loadCommonGlobalVariablesIfNeeded`); the environment is stable after.
    session.run("SELECT 1").unwrap();
    let first = session.prepared_plan_cache_environment().unwrap();
    let second = session.prepared_plan_cache_environment().unwrap();
    assert!(std::sync::Arc::ptr_eq(&first, &second));

    session.run("SELECT 1").unwrap();
    let after_ordinary_statement = session.prepared_plan_cache_environment().unwrap();
    assert!(std::sync::Arc::ptr_eq(&second, &after_ordinary_statement));

    session.run("SET time_zone = '+00:00'").unwrap();
    let changed = session.prepared_plan_cache_environment().unwrap();
    assert!(!std::sync::Arc::ptr_eq(&second, &changed));
    assert!(std::sync::Arc::ptr_eq(
        &changed,
        &session.prepared_plan_cache_environment().unwrap()
    ));

    session.run("BEGIN").unwrap();
    let transaction = session.prepared_plan_cache_environment().unwrap();
    assert!(!std::sync::Arc::ptr_eq(&changed, &transaction));

    session
        .run("SET sql_select_limit = 100")
        .expect("set a select limit");
    // Go `NewPlanCacheKey` keys on `vars.SelectLimit`.
    let limited = session.prepared_plan_cache_environment().unwrap();
    assert!(*transaction != *limited);
}

#[test]
fn cached_dml_binding_refuses_a_pinned_historical_read() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (id int primary key, v int)")
        .unwrap();
    let prepared = session
        .prepare_ast("UPDATE t SET v = ? WHERE id = ?")
        .unwrap();
    let plan = prepared.plan_cache_stmt().cloned().expect("prepared point UPDATE plan");

    assert!(session
        .bind_cached_prepared(&plan, &[Datum::Int(20), Datum::Int(1)])
        .is_some());
    session.run("SET tidb_read_staleness = -1").unwrap();
    assert!(session
        .bind_cached_prepared(&plan, &[Datum::Int(20), Datum::Int(1)])
        .is_none());
}

fn cache_flag(session: &mut Session) -> String {
    row_text(session.run("SELECT @@last_plan_from_cache"))[0][0].clone()
}

fn cache_and_binding_flags(session: &mut Session) -> [String; 2] {
    let row =
        row_text(session.run("SELECT @@last_plan_from_cache, @@last_plan_from_binding")).remove(0);
    [row[0].clone(), row[1].clone()]
}

/// The second `EXECUTE` of a cacheable statement is a HIT.
///
/// Go decides cacheability at PREPARE (`IsASTCacheable`) and serves the
/// second execute from the cache (`GetPlanFromPlanCache`); the statement is
/// the corpus's own (`planner/core/rule_result_reorder`).
#[test]
fn the_second_execute_of_a_cacheable_statement_reports_a_hit() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a int primary key, b int, c int, d int, key(b))")
        .unwrap();
    session
        .run("PREPARE s1 FROM 'select * from t where a > ? limit 10'")
        .unwrap();
    session.run("SET @a = 10").unwrap();

    session.run("EXECUTE s1 USING @a").unwrap();
    assert_eq!(cache_flag(&mut session), "0", "the first execute plans");
    session.run("EXECUTE s1 USING @a").unwrap();
    assert_eq!(cache_flag(&mut session), "1", "the second is served");
    // A different parameter VALUE still hits: the value is bound at
    // execution, not baked into the plan.
    session.run("SET @a = 20").unwrap();
    session.run("EXECUTE s1 USING @a").unwrap();
    assert_eq!(cache_flag(&mut session), "1");

    // Go derives access-path statistics with the current ranger context.
    // Parameterized equality must cost the same range as its literal form;
    // retaining a full-table estimate can cache a scan+sort for an index read.
    let registry = tidb_sessmgr::ProcessRegistry::default();
    session.attach_process(
        41,
        registry.register(41, "root".into(), "local".into(), "test".into(), None),
    );
    session.run("CREATE TABLE range_customer(c_id INT NOT NULL,c_d_id INT NOT NULL,c_w_id INT NOT NULL,c_first VARCHAR(16),c_last VARCHAR(16),PRIMARY KEY(c_w_id,c_d_id,c_id) CLUSTERED,INDEX idx_customer(c_w_id,c_d_id,c_last,c_first))").unwrap();
    let rows = (1..=20)
        .map(|id| {
            format!(
                "({id},1,1,'C{id:02}','{}')",
                if id <= 2 { "match" } else { "other" }
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    session
        .run(&format!("INSERT INTO range_customer VALUES {rows}"))
        .unwrap();
    session.run("ANALYZE TABLE range_customer").unwrap();
    session.run("SET @w=1,@d=1,@last='match'").unwrap();
    let literal = row_text(session.run("EXPLAIN SELECT c_id FROM range_customer WHERE c_w_id=1 AND c_d_id=1 AND c_last='match' ORDER BY c_first"));
    let expected = literal
        .iter()
        .find(|row| row[0].contains("IndexRangeScan"))
        .unwrap()[1]
        .clone();
    session.run("PREPARE range_cost FROM 'SELECT c_id FROM range_customer WHERE c_w_id=? AND c_d_id=? AND c_last=? ORDER BY c_first'").unwrap();
    for _ in 0..2 {
        session.run("EXECUTE range_cost USING @w,@d,@last").unwrap();
        let info =
            tidb_sessmgr::processinfo::SessionManager::get_process_info(&registry, 41).unwrap();
        let plan = tidb_plancodec::decode_binary_plan_for_connection(
            info.brief_binary_plan.get().to_string(),
            "row",
            true,
        )
        .unwrap();
        let actual = &plan
            .iter()
            .find(|row| row[0].contains("IndexRangeScan"))
            .unwrap()[1];
        assert_eq!(actual, &expected, "prepared range estimate: {plan:?}");
    }
}

#[test]
fn prepared_set_operation_reuses_the_general_physical_plan_cache() {
    let mut session = Session::new();
    session.run("CREATE TABLE union_cache (a int)").unwrap();
    session
        .run("INSERT INTO union_cache VALUES (1), (2), (3), (9)")
        .unwrap();
    session
        .run(
            "PREPARE union_stmt FROM 'SELECT a FROM union_cache WHERE a > ? AND a < 9 UNION ALL SELECT a FROM union_cache WHERE a = 9'",
        )
        .unwrap();
    session.run("SET @a = 1").unwrap();

    // Go's union workers race, so the terms' rows interleave in any order.
    let sorted = |session: &mut Session| {
        let mut rows = row_text(session.run("EXECUTE union_stmt USING @a"));
        rows.sort();
        rows
    };
    assert_eq!(sorted(&mut session), [["2"], ["3"], ["9"]]);
    assert_eq!(cache_flag(&mut session), "0");
    assert_eq!(
        sorted(&mut session),
        [["2"], ["3"], ["9"]]
    );
    assert_eq!(cache_flag(&mut session), "1");

    session.run("SET @a = 2").unwrap();
    assert_eq!(
        sorted(&mut session),
        [["3"], ["9"]]
    );
    assert_eq!(cache_flag(&mut session), "1");
}

/// Go `pkg/executor/prepared_test.go::TestPlanCacheWithDifferentVariableTypes`:
/// a parameterized `TableDual` executes normally but is never cached, while a
/// parameterized join retains and rebuilds one general physical tree.
#[test]
fn table_dual_is_uncached_and_a_parameterized_join_is_cached() {
    let mut session = Session::new();
    session.run("PREPARE dual_stmt FROM 'SELECT ?, ?'").unwrap();
    session.run("SET @a = 1, @b = 2").unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE dual_stmt USING @a, @b")),
        [["1", "2"]]
    );
    assert_eq!(cache_flag(&mut session), "0");
    session.run("SET @a = 10, @b = 'cba'").unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE dual_stmt USING @a, @b")),
        [["10", "cba"]]
    );
    assert_eq!(cache_flag(&mut session), "0");

    session
        .run("CREATE TABLE t1(a varchar(20), b int, c float, key(b, a))")
        .unwrap();
    session
        .run("CREATE TABLE t2(a varchar(20), b int, c float, key(b, a))")
        .unwrap();
    session
        .run("INSERT INTO t1 VALUES('1',1,1.1),('2',2,222),('3',3,333)")
        .unwrap();
    session
        .run("INSERT INTO t2 VALUES('3',3,3.3),('2',2,222),('3',3,333)")
        .unwrap();
    session
        .run(
            "PREPARE joined FROM 'SELECT t1.c, t2.c FROM t1 JOIN t2 \
             ON t1.b = t2.b AND t1.a = t2.a WHERE t1.b = ?'",
        )
        .unwrap();
    session.run("SET @b = 1").unwrap();
    assert!(row_text(session.run("EXECUTE joined USING @b")).is_empty());
    assert_eq!(cache_flag(&mut session), "0");
    session.run("SET @b = 2").unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE joined USING @b")),
        [["222", "222"]]
    );
    assert_eq!(cache_flag(&mut session), "1");
}

/// Go `pkg/executor/prepared_test.go::TestParameterPushDown`: marker values
/// inside scalar and aggregate expressions are read from the retained
/// constants on every recursive rebuild.
#[test]
fn expression_and_aggregate_parameters_rebuild_on_cache_hits() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE push (a int, b int, c int, key(a))")
        .unwrap();
    session
        .run(
            "INSERT INTO push VALUES (1,1,1),(2,2,2),(3,3,3),\
             (4,4,4),(5,5,5),(6,6,6)",
        )
        .unwrap();
    session
        .run("PREPARE filtered FROM 'SELECT a FROM push USE INDEX(a) WHERE a+0>? ORDER BY a'")
        .unwrap();
    session.run("SET @x = 1").unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE filtered USING @x")),
        [["2"], ["3"], ["4"], ["5"], ["6"]]
    );
    assert_eq!(cache_flag(&mut session), "0");
    session.run("SET @x = 5").unwrap();
    assert_eq!(row_text(session.run("EXECUTE filtered USING @x")), [["6"]]);
    assert_eq!(cache_flag(&mut session), "1");

    session
        .run(
            "PREPARE pair_stmt FROM 'SELECT a,b,c FROM push USE INDEX(a) \
             WHERE a+0>? AND b>? ORDER BY a'",
        )
        .unwrap();
    session.run("SET @x = 1, @y = 1").unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE pair_stmt USING @x, @y")),
        [
            ["2", "2", "2"],
            ["3", "3", "3"],
            ["4", "4", "4"],
            ["5", "5", "5"],
            ["6", "6", "6"]
        ]
    );
    assert_eq!(cache_flag(&mut session), "0");
    session.run("SET @x = 5, @y = 5").unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE pair_stmt USING @x, @y")),
        [["6", "6", "6"]]
    );
    assert_eq!(cache_flag(&mut session), "1");

    session
        .run(
            "PREPARE aggregated FROM 'SELECT b, SUM(c+?) FROM push \
             GROUP BY b ORDER BY b'",
        )
        .unwrap();
    session.run("SET @x = 1").unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE aggregated USING @x")),
        [
            ["1", "2"],
            ["2", "3"],
            ["3", "4"],
            ["4", "5"],
            ["5", "6"],
            ["6", "7"]
        ]
    );
    assert_eq!(cache_flag(&mut session), "0");
    session.run("SET @x = 5").unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE aggregated USING @x")),
        [
            ["1", "6"],
            ["2", "7"],
            ["3", "8"],
            ["4", "9"],
            ["5", "10"],
            ["6", "11"]
        ]
    );
    assert_eq!(cache_flag(&mut session), "1");
}

/// Go places execute-time LIMIT values in the cache key. Different bounds
/// therefore enumerate separate plans instead of rebuilding one hit.
#[test]
fn parameterized_limit_values_are_distinct_cache_entries() {
    let mut session = Session::new();
    session.run("CREATE TABLE limited (a int)").unwrap();
    session
        .run("INSERT INTO limited VALUES (1),(2),(3),(4),(5),(6)")
        .unwrap();
    session
        .run("PREPARE top_stmt FROM 'SELECT a FROM limited ORDER BY a LIMIT ?'")
        .unwrap();
    session.run("SET @n = 1").unwrap();
    assert_eq!(row_text(session.run("EXECUTE top_stmt USING @n")), [["1"]]);
    assert_eq!(cache_flag(&mut session), "0");
    session.run("SET @n = 5").unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE top_stmt USING @n")),
        [["1"], ["2"], ["3"], ["4"], ["5"]]
    );
    assert_eq!(cache_flag(&mut session), "0");
    session.run("EXECUTE top_stmt USING @n").unwrap();
    assert_eq!(cache_flag(&mut session), "1");
}

/// Go `checkTypesCompatibility4PC` compares the complete parameter field
/// type. Decimal precision/scale are asymmetric, while string collation is
/// exact.
#[test]
fn parameter_type_compatibility_matches_go() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE typed (d DECIMAL(20,6), s VARCHAR(20))")
        .unwrap();
    session
        .run("INSERT INTO typed VALUES (1.2, 'a'), (123.45, 'b'), (1234.567, 'c')")
        .unwrap();
    session
        .run("PREPARE decimal_stmt FROM 'SELECT d FROM typed WHERE d >= ? ORDER BY d'")
        .unwrap();

    session.run("SET @p = 123.45").unwrap();
    session.run("EXECUTE decimal_stmt USING @p").unwrap();
    assert_eq!(cache_flag(&mut session), "0");
    session.run("SET @p = 1.2").unwrap();
    session.run("EXECUTE decimal_stmt USING @p").unwrap();
    assert_eq!(
        cache_flag(&mut session),
        "1",
        "a plan built for wider precision and scale accepts a narrower decimal"
    );
    session.run("SET @p = 1234.567").unwrap();
    session.run("EXECUTE decimal_stmt USING @p").unwrap();
    assert_eq!(
        cache_flag(&mut session),
        "0",
        "a wider decimal must enumerate another physical entry"
    );

    session
        .run("PREPARE string_stmt FROM 'SELECT s FROM typed WHERE s = ?'")
        .unwrap();
    session
        .run("SET collation_connection = 'utf8mb4_bin'")
        .unwrap();
    session.run("SET @p = 'a'").unwrap();
    session.run("EXECUTE string_stmt USING @p").unwrap();
    assert_eq!(cache_flag(&mut session), "0");
    session
        .run("SET collation_connection = 'utf8mb4_general_ci'")
        .unwrap();
    session.run("SET @p = 'a'").unwrap();
    session.run("EXECUTE string_stmt USING @p").unwrap();
    assert_eq!(
        cache_flag(&mut session),
        "0",
        "a different string collation is an incompatible parameter type"
    );
}

/// Go caches the physical UPDATE root itself, then rebuilds its `SelectPlan`
/// for new parameter values and hands both misses and hits to the ordinary
/// DML executor.
#[test]
fn prepared_update_rebuilds_and_executes_its_cached_physical_source() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE cached_update (id int primary key, v int)")
        .unwrap();
    session
        .run("INSERT INTO cached_update VALUES (1, 10), (2, 20)")
        .unwrap();
    session
        .run("PREPARE update_cached FROM 'UPDATE cached_update SET v = ? WHERE id = ?'")
        .unwrap();

    session.run("SET @v = 11, @id = 1").unwrap();
    session.run("EXECUTE update_cached USING @v, @id").unwrap();
    assert_eq!(cache_flag(&mut session), "0");

    session.run("SET @v = 22, @id = 2").unwrap();
    session.run("EXECUTE update_cached USING @v, @id").unwrap();
    assert_eq!(cache_flag(&mut session), "1");
    assert_eq!(
        row_text(session.run("SELECT id, v FROM cached_update ORDER BY id")),
        vec![vec!["1", "11"], vec!["2", "22"]]
    );
}

/// Go `GetPlanFromPlanCache` sets the cache entry's `PlanDigest` on the
/// hit's `StmtCtx` (`SetPlanDigest`): a cached UPDATE takes its normalized
/// plan and digest from the entry instead of normalizing the plan again.
#[test]
fn a_cached_update_takes_its_plan_digest_from_the_cache_entry() {
    let mut session = Session::new();
    session.run("CREATE TABLE cached_digest (id int primary key, v int)").unwrap();
    session.run("INSERT INTO cached_digest VALUES (1, 10)").unwrap();
    session.run("PREPARE update_digest FROM 'UPDATE cached_digest SET v = ? WHERE id = ?'").unwrap();
    session.run("SET @v = 11, @id = 1").unwrap();
    session.run("EXECUTE update_digest USING @v, @id").unwrap();
    session.run("EXECUTE update_digest USING @v, @id").unwrap();
    let digest = session
        .stmt_ctx_shared
        .plan_digest()
        .expect("the cached UPDATE recorded the cache entry's digest cell");
    let facts = digest.get().expect("the statement filled the entry's digest");
    assert!(!facts.normalized_plan.is_empty() && !facts.plan_digest.is_empty());
    assert_eq!(cache_flag(&mut session), "1");
}

#[test]
fn prepared_insert_select_rebuilds_and_executes_its_cached_select_plan() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE cached_insert_source (id int primary key)")
        .unwrap();
    session
        .run("CREATE TABLE cached_insert_target (id int primary key, v int)")
        .unwrap();
    session
        .run("INSERT INTO cached_insert_source VALUES (1), (2)")
        .unwrap();
    session
        .run(
            "PREPARE insert_cached FROM 'INSERT INTO cached_insert_target \
             SELECT id, ? FROM cached_insert_source WHERE id = ?'",
        )
        .unwrap();

    session.run("SET @v = 11, @id = 1").unwrap();
    session.run("EXECUTE insert_cached USING @v, @id").unwrap();
    assert_eq!(cache_flag(&mut session), "0");

    session.run("SET @v = 22, @id = 2").unwrap();
    session.run("EXECUTE insert_cached USING @v, @id").unwrap();
    assert_eq!(cache_flag(&mut session), "1");
    assert_eq!(
        row_text(session.run("SELECT id, v FROM cached_insert_target ORDER BY id")),
        vec![vec!["1", "11"], vec!["2", "22"]]
    );
}

/// Go caches an INSERT's value expressions (`Insert.Lists`) with its
/// parameters as marker constants: every hit evaluates the cached
/// expressions over its own values.
#[test]
fn prepared_insert_values_evaluate_their_cached_expressions_over_each_execution() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE cached_insert_values (id int primary key, v int, s varchar(20))")
        .unwrap();
    session
        .run("PREPARE insert_values FROM 'INSERT INTO cached_insert_values VALUES (?, ? + 1, CONCAT(?, ''x''))'")
        .unwrap();
    for (id, v, s, cached) in [(1, 10, "a", "0"), (2, 20, "b", "1"), (3, 30, "c", "1")] {
        session.run(&format!("SET @id = {id}, @v = {v}, @s = '{s}'")).unwrap();
        session.run("EXECUTE insert_values USING @id, @v, @s").unwrap();
        assert_eq!(cache_flag(&mut session), cached, "execution {id}");
    }
    assert_eq!(
        row_text(session.run("SELECT id, v, s FROM cached_insert_values ORDER BY id")),
        vec![vec!["1", "11", "ax"], vec!["2", "21", "bx"], vec!["3", "31", "cx"]]
    );
}

#[test]
fn prepared_delete_rebuilds_and_executes_its_cached_physical_source() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE cached_delete (id int primary key, v int)")
        .unwrap();
    session
        .run("INSERT INTO cached_delete VALUES (1, 10), (2, 20), (3, 30)")
        .unwrap();
    session
        .run("PREPARE delete_cached FROM 'DELETE FROM cached_delete WHERE id = ?'")
        .unwrap();

    session.run("SET @id = 1").unwrap();
    session.run("EXECUTE delete_cached USING @id").unwrap();
    assert_eq!(cache_flag(&mut session), "0");

    session.run("SET @id = 2").unwrap();
    session.run("EXECUTE delete_cached USING @id").unwrap();
    assert_eq!(cache_flag(&mut session), "1");
    assert_eq!(
        row_text(session.run("SELECT id, v FROM cached_delete ORDER BY id")),
        vec![vec!["3", "30"]]
    );
}

#[test]
fn a_matched_binding_is_part_of_the_prepared_plan_cache_key() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a int, b int, key kb(b))")
        .unwrap();
    session
        .run(
            "CREATE SESSION BINDING FOR SELECT * FROM t WHERE a = 1 \
             USING SELECT * FROM t USE INDEX(kb) WHERE a = 1",
        )
        .unwrap();
    session
        .run("PREPARE s FROM 'SELECT * FROM t WHERE a = ?'")
        .unwrap();
    session.run("SET @a = 1").unwrap();

    session.run("EXECUTE s USING @a").unwrap();
    assert_eq!(cache_and_binding_flags(&mut session), ["0", "1"]);
    session.run("EXECUTE s USING @a").unwrap();
    assert_eq!(cache_and_binding_flags(&mut session), ["1", "1"]);
}

#[test]
fn a_prepared_binding_is_published_when_the_plan_cache_is_disabled() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a int, b int, key kb(b))")
        .unwrap();
    session
        .run(
            "CREATE SESSION BINDING FOR SELECT * FROM t WHERE a = 1 \
             USING SELECT * FROM t USE INDEX(kb) WHERE a = 1",
        )
        .unwrap();
    session
        .run("SET tidb_enable_prepared_plan_cache = OFF")
        .unwrap();
    session
        .run("PREPARE s FROM 'SELECT * FROM t WHERE a = ?'")
        .unwrap();
    session.run("SET @a = 1").unwrap();

    session.run("EXECUTE s USING @a").unwrap();
    assert_eq!(cache_and_binding_flags(&mut session), ["0", "1"]);
}

#[test]
fn disabling_the_cache_disables_retained_range_execution() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (id int primary key, v int)")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
        .unwrap();
    session
        .run("SET tidb_enable_prepared_plan_cache = OFF")
        .unwrap();
    session
        .run("PREPARE s FROM 'SELECT v FROM t WHERE id BETWEEN ? AND ? ORDER BY v'")
        .unwrap();
    session.run("SET @lo = 1, @hi = 2").unwrap();

    for _ in 0..2 {
        assert_eq!(row_text(session.run("EXECUTE s USING @lo, @hi"))[0], ["10"]);
        assert_eq!(cache_flag(&mut session), "0");
    }
}

#[test]
fn disabling_the_cache_disables_retained_point_execution() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (id int primary key, v int)")
        .unwrap();
    session.run("INSERT INTO t VALUES (1, 10)").unwrap();
    session
        .run("SET tidb_enable_prepared_plan_cache = OFF")
        .unwrap();
    session
        .run("PREPARE s FROM 'SELECT v FROM t WHERE id = ?'")
        .unwrap();
    session.run("SET @id = 1").unwrap();

    for _ in 0..2 {
        assert_eq!(row_text(session.run("EXECUTE s USING @id"))[0], ["10"]);
        assert_eq!(cache_flag(&mut session), "0");
    }
}

/// DDL on the statement's table between two executes is a MISS: its
/// revision is in Go's cache key (`NewPlanCacheKey`), which keeps a cached
/// plan from reading a dropped column; at repeatable read an unrelated DDL
/// is not (40c5806c3f6).
#[test]
fn ddl_between_executes_invalidates() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a int)").unwrap();
    session
        .run("PREPARE s FROM 'select * from t where a > ?'")
        .unwrap();
    session.run("SET @a = 1").unwrap();
    session.run("EXECUTE s USING @a").unwrap();
    session.run("CREATE TABLE other (x int)").unwrap();
    session.run("EXECUTE s USING @a").unwrap();
    // Go master 40c5806c3f6: at repeatable read a read-only statement keys
    // its entry by its tables' revisions, so an unrelated DDL keeps it.
    assert_eq!(cache_flag(&mut session), "1", "an unrelated DDL keeps the plan");
    session.run("ALTER TABLE t ADD INDEX ia (a)").unwrap();
    session.run("EXECUTE s USING @a").unwrap();
    assert_eq!(cache_flag(&mut session), "0", "a DDL on the statement's table invalidates");
    session.run("EXECUTE s USING @a").unwrap();
    assert_eq!(
        cache_flag(&mut session),
        "1",
        "and the next pair hits again"
    );
}

/// `ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST` is a MISS: Go stamps
/// `ExprPushDownBlackListReloadTimeStamp` on every reload and mixes it into
/// the plan-cache key (`plan_cache_utils.go:443`), because a cached plan may
/// push an expression the new blacklist refuses. The corpus reads this
/// directly (`planner/core/plan_cache`'s `TestPlanCacheExprBlacklistCompatibility`).
#[test]
fn a_blacklist_reload_invalidates() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a int)").unwrap();
    session
        .run("PREPARE st FROM 'select * from t where mod(a, 2)=1'")
        .unwrap();
    session.run("EXECUTE st").unwrap();
    session.run("EXECUTE st").unwrap();
    assert_eq!(cache_flag(&mut session), "1");
    session
        .run("INSERT INTO mysql.expr_pushdown_blacklist(name) VALUES ('mod')")
        .unwrap();
    session.run("ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST").unwrap();
    session.run("EXECUTE st").unwrap();
    assert_eq!(cache_flag(&mut session), "0", "the reload moved the key");
    session.run("EXECUTE st").unwrap();
    assert_eq!(cache_flag(&mut session), "1");
}

/// A statement with a USER VARIABLE is never cached: the variable's value is
/// not in the key (`cacheableChecker`'s `*ast.VariableExpr` arm).
#[test]
fn a_user_variable_statement_never_hits() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a int)").unwrap();
    session
        .run("PREPARE s FROM 'select * from t where a > ? and a < @ub'")
        .unwrap();
    session.run("SET @a = 1").unwrap();
    session.run("SET @ub = 100").unwrap();
    for _ in 0..2 {
        session.run("EXECUTE s USING @a").unwrap();
        assert_eq!(cache_flag(&mut session), "0");
    }
}

/// Go's `IsASTCacheable` reads this switch while visiting `ast.Limit`.
/// With it disabled, a parameterized LIMIT executes normally but never
/// enters the prepared plan cache.
#[test]
fn a_parameterized_limit_never_hits_when_its_cache_switch_is_off() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a int)").unwrap();
    session.run("INSERT INTO t VALUES (1), (2)").unwrap();
    session
        .run("SET tidb_enable_plan_cache_for_param_limit = OFF")
        .unwrap();
    session
        .run("PREPARE s FROM 'select a from t order by a limit ?'")
        .unwrap();
    session.run("SET @n = 1").unwrap();

    for _ in 0..2 {
        assert_eq!(row_text(session.run("EXECUTE s USING @n"))[0], ["1"]);
        assert_eq!(cache_flag(&mut session), "0");
    }
}

#[test]
fn ignore_plan_cache_hint_never_hits() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a int)").unwrap();
    session
        .run("PREPARE s FROM 'select /*+ ignore_plan_cache() */ * from t where a > ?'")
        .unwrap();
    session.run("SET @a = 0").unwrap();

    for _ in 0..2 {
        session.run("EXECUTE s USING @a").unwrap();
        assert_eq!(cache_flag(&mut session), "0");
    }
}

/// Go's `hint_only` strategy admits only statements carrying
/// `USE_PLAN_CACHE`; it is evaluated at EXECUTE time rather than frozen when
/// PREPARE parses the statement.
#[test]
fn hint_only_strategy_requires_use_plan_cache() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a int)").unwrap();
    session
        .run("SET tidb_plan_cache_strategy = 'hint_only'")
        .unwrap();
    session
        .run("PREPARE plain FROM 'select * from t where a > ?'")
        .unwrap();
    session
        .run("PREPARE hinted FROM 'select /*+ use_plan_cache() */ * from t where a > ?'")
        .unwrap();
    session.run("SET @a = 0").unwrap();

    for _ in 0..2 {
        session.run("EXECUTE plain USING @a").unwrap();
        assert_eq!(cache_flag(&mut session), "0");
    }
    session.run("EXECUTE hinted USING @a").unwrap();
    assert_eq!(cache_flag(&mut session), "0");
    session.run("EXECUTE hinted USING @a").unwrap();
    assert_eq!(cache_flag(&mut session), "1");
}

#[test]
fn plan_cache_max_plan_size_is_checked_after_physical_planning() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a int)").unwrap();
    session
        .run("SET tidb_plan_cache_max_plan_size = 1")
        .unwrap();
    session
        .run("PREPARE s FROM 'select * from t where a > ?'")
        .unwrap();
    session.run("SET @a = 0").unwrap();

    for _ in 0..2 {
        session.run("EXECUTE s USING @a").unwrap();
        assert_eq!(cache_flag(&mut session), "0");
    }
}

/// A plan containing an APPLY is never cached: Go's
/// `isPhysicalPlanCacheable` refuses `PhysicalApply` on the BUILT plan, after
/// the AST checker said yes -- a per-outer-row executor cannot be reused
/// across parameter sets. The statement is the corpus's own
/// (`executor/parallel_apply`), whose recording expects 0 after two executes.
#[test]
fn a_correlated_apply_plan_never_hits() {
    let mut session = Session::new();
    session.run("CREATE TABLE t1 (a int, b int)").unwrap();
    session.run("CREATE TABLE t2 (a int, b int)").unwrap();
    session.run("INSERT INTO t1 VALUES (1, 2), (2, 1)").unwrap();
    session
        .run("INSERT INTO t2 VALUES (0, 1), (2, -1)")
        .unwrap();
    session
        .run(
            "PREPARE stmt FROM 'select * from t1 where t1.b >= \
             (select sum(t2.b) from t2 where t2.a > t1.a and t2.a > ?)'",
        )
        .unwrap();
    session.run("SET @a = 1").unwrap();
    for _ in 0..2 {
        session.run("EXECUTE stmt USING @a").unwrap();
        assert_eq!(cache_flag(&mut session), "0");
    }
}

/// Go requires a source-supported fulltext index/reader. MATCH cannot be
/// replaced with LIKE and then used to manufacture a cache hit.
#[test]
fn fulltext_without_a_source_index_never_manufactures_a_like_cache_plan() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE articles (id int primary key, title varchar(200), body text)")
        .unwrap();
    session
        .run("INSERT INTO articles VALUES (1, 'MySQL Tutorial', 'basic')")
        .unwrap();
    let result = session.run("PREPARE st FROM 'select id, title from articles where match(title) against(''MySQL'')'")
        .and_then(|_| session.run("EXECUTE st"));
    assert!(
        result.is_err(),
        "a table without source fulltext indexing is not a LIKE substitute"
    );
    assert_eq!(cache_flag(&mut session), "0");
}

#[test]
fn range_quota_fallback_is_visible_to_sql_and_prepared_cache() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE range_quota (a INT, b INT, KEY ab(a,b))")
        .unwrap();
    session
        .run("INSERT INTO range_quota VALUES (1,9),(2,7),(3,5)")
        .unwrap();
    session.run("SET tidb_opt_range_max_size = 1").unwrap();
    session
        .run("PREPARE rq FROM 'SELECT MAX(b), MIN(b) FROM range_quota WHERE a = ?'")
        .unwrap();
    session.run("SET @a = 1").unwrap();
    for _ in 0..2 {
        assert_eq!(
            row_text(session.run("EXECUTE rq USING @a")),
            vec![vec!["9", "9"]]
        );
        assert!(
            !session.vars.found_in_plan_cache,
            "fallback plan must not be cached"
        );
        let warnings = row_text(session.run("SHOW WARNINGS"));
        assert!(
            warnings
                .iter()
                .flatten()
                .any(|value| value.contains("skip prepared plan-cache: in-list is too long")),
            "{warnings:?}"
        );

        assert!(
            warnings
                .iter()
                .flatten()
                .any(|value| value.contains("tidb_opt_range_max_size")),
            "{warnings:?}"
        );
    }
}

#[test]
fn range_quota_max_min_respects_filtered_index_paths() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE quota_hints (a INT, b INT, KEY ab(a,b))")
        .unwrap();
    session
        .run("INSERT INTO quota_hints VALUES (1,9),(1,7),(2,5)")
        .unwrap();
    session.run("SET tidb_opt_range_max_size = 1").unwrap();
    for hint in ["IGNORE INDEX(ab)", "USE INDEX()"] {
        assert_eq!(
            row_text(session.run(&format!(
                "SELECT MAX(b), MIN(b) FROM quota_hints {hint} WHERE a=1"
            ))),
            vec![vec!["9", "7"]]
        );
        let warnings = row_text(session.run("SHOW WARNINGS"));
        // Index hints remove physical candidates, but Go Selectivity still
        // builds the ordinary-column histogram range for a=1.
        assert_eq!(
            warnings
                .iter()
                .flatten()
                .filter(|text| text.contains("tidb_opt_range_max_size"))
                .count(),
            1,
            "{warnings:?}"
        );
    }
    assert_eq!(
        row_text(session.run("SELECT MAX(b), MIN(b) FROM quota_hints FORCE INDEX(ab) WHERE a=1")),
        vec![vec!["9", "7"]]
    );
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(
        warnings
            .iter()
            .filter(|row| row
                .iter()
                .any(|text| text.contains("tidb_opt_range_max_size")))
            .count(),
        1
    );
    session.run("SET tidb_opt_range_max_size = 0").unwrap();
    assert_eq!(
        row_text(session.run("SELECT MAX(b), MIN(b) FROM quota_hints FORCE INDEX(ab) WHERE a=1")),
        vec![vec!["9", "7"]]
    );
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert!(
        !warnings
            .iter()
            .flatten()
            .any(|text| text.contains("tidb_opt_range_max_size")),
        "{warnings:?}"
    );
}

#[test]
fn forced_range_fallback_warning_reaches_sql() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE forced_quota (a INT, b INT, KEY ab(a,b))")
        .unwrap();
    session
        .run("INSERT INTO forced_quota VALUES (1,9),(1,7)")
        .unwrap();
    session.run("SET tidb_opt_range_max_size = 1").unwrap();
    session
        .run("SET tidb_opt_fix_control = '49736:ON'")
        .unwrap();
    session
        .run("PREPARE fq FROM 'SELECT MAX(b), MIN(b) FROM forced_quota WHERE a = ?'")
        .unwrap();
    session.run("SET @a = 1").unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE fq USING @a")),
        vec![vec!["9", "7"]]
    );
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert!(
        warnings
            .iter()
            .flatten()
            .any(|text| text.contains("force plan-cache: may use risky cached plan")),
        "{warnings:?}"
    );
    assert_eq!(
        row_text(session.run("EXECUTE fq USING @a")),
        vec![vec!["9", "7"]]
    );
    assert!(
        session.vars.found_in_plan_cache,
        "forced fallback plan should be reused"
    );
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert!(
        warnings.is_empty(),
        "cached execution replayed planning warnings: {warnings:?}"
    );
}

#[test]
fn forced_range_fallback_dml_warning_reaches_sql() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE quota_src (a INT, b INT, KEY ab(a,b))")
        .unwrap();
    session
        .run("CREATE TABLE quota_dst (hi INT, lo INT)")
        .unwrap();
    session
        .run("INSERT INTO quota_src VALUES (1,9),(1,7)")
        .unwrap();
    session.run("SET tidb_opt_range_max_size = 1").unwrap();
    session
        .run("SET tidb_opt_fix_control = '49736:ON'")
        .unwrap();
    session.run("PREPARE fd FROM 'INSERT INTO quota_dst SELECT MAX(b), MIN(b) FROM quota_src WHERE a = ?'").unwrap();
    session.run("SET @a = 1").unwrap();
    session.run("EXECUTE fd USING @a").unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert!(
        warnings
            .iter()
            .flatten()
            .any(|text| text.contains("force plan-cache: may use risky cached plan")),
        "{warnings:?}"
    );
    session.run("EXECUTE fd USING @a").unwrap();
    assert!(
        session.vars.found_in_plan_cache,
        "forced DML plan should be reused"
    );
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert!(
        warnings.is_empty(),
        "cached DML replayed planning warnings: {warnings:?}"
    );
    assert_eq!(
        row_text(session.run("SELECT * FROM quota_dst")),
        vec![vec!["9", "7"], vec!["9", "7"]]
    );
}

#[test]
fn forced_range_planning_warning_precedes_dml_execution_warning() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE order_src (a INT, b INT, KEY ab(a,b))")
        .unwrap();
    session
        .run("CREATE TABLE order_dst (hi TINYINT UNSIGNED, lo INT)")
        .unwrap();
    session
        .run("INSERT INTO order_src VALUES (1,300),(1,7)")
        .unwrap();
    session.run("SET tidb_opt_range_max_size = 1").unwrap();
    session
        .run("SET tidb_opt_fix_control = '49736:ON'")
        .unwrap();
    session.run("PREPARE od FROM 'INSERT IGNORE INTO order_dst SELECT MAX(b), MIN(b) FROM order_src WHERE a = ?'").unwrap();
    session.run("SET @a = 1").unwrap();
    session.run("EXECUTE od USING @a").unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    let planning = warnings
        .iter()
        .position(|row| {
            row.iter()
                .any(|s| s.contains("force plan-cache: may use risky cached plan"))
        })
        .expect("planning warning");
    // Go `InsertValues.getRow` keeps a selected row's cast warning raw.
    let execution = warnings
        .iter()
        .position(|row| {
            row.iter()
                .any(|s| s.contains("constant 300 overflows tinyint"))
        })
        .expect("execution warning");
    assert!(planning < execution, "{warnings:?}");
    assert_eq!(
        row_text(session.run("SELECT * FROM order_dst")),
        vec![vec!["255", "7"]]
    );
}

#[test]
fn rejected_range_dml_retains_planning_warnings_without_caching() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE reject_src (a INT, b INT, KEY ab(a,b))")
        .unwrap();
    session
        .run("CREATE TABLE reject_dst (hi INT, lo INT)")
        .unwrap();
    session
        .run("INSERT INTO reject_src VALUES (1,9),(1,7)")
        .unwrap();
    session.run("SET tidb_opt_range_max_size = 1").unwrap();
    session.run("PREPARE rd FROM 'INSERT INTO reject_dst SELECT MAX(b), MIN(b) FROM reject_src WHERE a = ?'").unwrap();
    session.run("SET @a = 1").unwrap();
    for _ in 0..2 {
        session.run("EXECUTE rd USING @a").unwrap();
        assert!(!session.vars.found_in_plan_cache);
        let warnings = row_text(session.run("SHOW WARNINGS"));
        assert!(
            warnings
                .iter()
                .flatten()
                .any(|s| s.contains("skip prepared plan-cache: in-list is too long")),
            "{warnings:?}"
        );
        assert_eq!(
            warnings
                .iter()
                .flatten()
                .filter(|s| s.contains("tidb_opt_range_max_size"))
                .count(),
            1,
            "{warnings:?}"
        );
    }
    assert_eq!(
        row_text(session.run("SELECT * FROM reject_dst")),
        vec![vec!["9", "7"], vec!["9", "7"]]
    );
}

#[test]
fn static_partition_pruning_respects_range_quota() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE partition_quota (a INT) PARTITION BY HASH(a) PARTITIONS 4")
        .unwrap();
    session
        .run("INSERT INTO partition_quota VALUES (1),(2),(3)")
        .unwrap();
    session
        .run("SET tidb_partition_prune_mode = 'static'")
        .unwrap();
    session.run("SET tidb_opt_range_max_size = 1").unwrap();
    assert_eq!(
        row_text(session.run("SELECT a FROM partition_quota WHERE a IN (1,2) ORDER BY a")),
        vec![vec!["1"], vec!["2"]]
    );
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert!(
        warnings
            .iter()
            .flatten()
            .any(|s| s.contains("tidb_opt_range_max_size")),
        "{warnings:?}"
    );
}

#[test]
fn static_list_columns_quota_preserves_recursive_predicates() {
    let mut session = Session::new();
    session.run("CREATE TABLE list_quota (a INT, b INT) PARTITION BY LIST COLUMNS(a,b) (PARTITION p0 VALUES IN ((1,1),(2,2)), PARTITION p1 VALUES IN ((3,3),(4,4)))").unwrap();
    session
        .run("INSERT INTO list_quota VALUES (1,1),(2,2),(3,3),(4,4)")
        .unwrap();
    session
        .run("SET tidb_partition_prune_mode = 'static'")
        .unwrap();
    let sql = "SELECT a,b FROM list_quota WHERE (a IN (1,2) AND b IN (1,2)) OR (a IN (3,4) AND b=3) ORDER BY a";
    for quota in [1, 0] {
        session
            .run(&format!("SET tidb_opt_range_max_size = {quota}"))
            .unwrap();
        assert_eq!(
            row_text(session.run(sql)),
            vec![vec!["1", "1"], vec!["2", "2"], vec!["3", "3"]]
        );
        let warnings = row_text(session.run("SHOW WARNINGS"));
        assert_eq!(
            warnings
                .iter()
                .flatten()
                .filter(|s| s.contains("tidb_opt_range_max_size"))
                .count(),
            usize::from(quota != 0),
            "{warnings:?}"
        );
    }
}

#[test]
fn static_partition_quota_rejects_prepared_cache_and_keeps_rows() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE prepared_partition_quota (a INT) PARTITION BY HASH(a) PARTITIONS 4")
        .unwrap();
    session
        .run("INSERT INTO prepared_partition_quota VALUES (1),(2),(3),(4)")
        .unwrap();
    session
        .run("SET tidb_partition_prune_mode = 'static'")
        .unwrap();
    session.run("SET tidb_opt_range_max_size = 1").unwrap();
    session
        .run("PREPARE pq FROM 'SELECT a FROM prepared_partition_quota WHERE a IN (?,?) ORDER BY a'")
        .unwrap();
    for (a, b) in [(1, 2), (3, 4)] {
        session.run(&format!("SET @a={a}, @b={b}")).unwrap();
        assert_eq!(
            row_text(session.run("EXECUTE pq USING @a,@b")),
            vec![vec![a.to_string()], vec![b.to_string()]]
        );
        assert!(!session.vars.found_in_plan_cache);
        let warnings = row_text(session.run("SHOW WARNINGS"));
        assert_eq!(
            warnings
                .iter()
                .flatten()
                .filter(|s| s.contains("tidb_opt_range_max_size"))
                .count(),
            1,
            "{warnings:?}"
        );
    }
}

#[test]
fn static_partition_quota_covers_partition_kinds() {
    for partition in [
        "KEY(a) PARTITIONS 4",
        "RANGE(a) (PARTITION p0 VALUES LESS THAN (3), PARTITION p1 VALUES LESS THAN MAXVALUE)",
        "RANGE COLUMNS(a) (PARTITION p0 VALUES LESS THAN (3), PARTITION p1 VALUES LESS THAN MAXVALUE)",
        "LIST(a) (PARTITION p0 VALUES IN (1,2), PARTITION p1 VALUES IN (3,4))",
    ] {
        let mut session = Session::new();
        session.run(&format!("CREATE TABLE kind_quota (a INT) PARTITION BY {partition}")).unwrap();
        session.run("INSERT INTO kind_quota VALUES (1),(2),(3),(4)").unwrap();
        session.run("SET tidb_partition_prune_mode = 'static'").unwrap();
        for quota in [1,0] {
            session.run(&format!("SET tidb_opt_range_max_size = {quota}")).unwrap();
            assert_eq!(row_text(session.run("SELECT a FROM kind_quota WHERE a IN (1,2) ORDER BY a")), vec![vec!["1"],vec!["2"]], "{partition}, quota={quota}");
            let warnings = row_text(session.run("SHOW WARNINGS"));
            assert_eq!(warnings.iter().flatten().filter(|s| s.contains("tidb_opt_range_max_size")).count(), usize::from(quota != 0), "{partition}, quota={quota}: {warnings:?}");
        }
    }
}

#[test]
fn physical_index_range_quota_preserves_rows_and_warns() {
    for key in ["KEY k(a,b)", "PRIMARY KEY(a,b) CLUSTERED"] {
        let mut session = Session::new();
        session
            .run(&format!(
                "CREATE TABLE physical_quota (a INT, b INT, {key})"
            ))
            .unwrap();
        session
            .run("INSERT INTO physical_quota VALUES (1,1),(2,2),(3,3),(4,4)")
            .unwrap();
        for quota in [1, 0] {
            session
                .run(&format!("SET tidb_opt_range_max_size = {quota}"))
                .unwrap();
            assert_eq!(
                row_text(session.run(
                    "SELECT a,b FROM physical_quota WHERE a IN (1,2) AND b IN (1,2) ORDER BY a"
                )),
                vec![vec!["1", "1"], vec!["2", "2"]]
            );
            let warnings = row_text(session.run("SHOW WARNINGS"));
            assert_eq!(
                warnings
                    .iter()
                    .flatten()
                    .filter(|s| s.contains("tidb_opt_range_max_size"))
                    .count(),
                usize::from(quota != 0),
                "{key}, quota={quota}: {warnings:?}"
            );
        }
    }
}

#[test]
fn physical_index_range_quota_rejects_prepared_cache() {
    for key in ["KEY k(a,b)", "PRIMARY KEY(a,b) CLUSTERED"] {
        let mut session = Session::new();
        session
            .run(&format!(
                "CREATE TABLE prepared_physical_quota (a INT, b INT, {key})"
            ))
            .unwrap();
        session
            .run("INSERT INTO prepared_physical_quota VALUES (1,1),(2,2),(3,3),(4,4)")
            .unwrap();
        session.run("SET tidb_opt_range_max_size = 1").unwrap();
        session.run("PREPARE pq FROM 'SELECT a,b FROM prepared_physical_quota WHERE a IN (?,?) ORDER BY a'").unwrap();
        for (a, b) in [(1, 2), (3, 4)] {
            session.run(&format!("SET @a={a}, @b={b}")).unwrap();
            assert_eq!(
                row_text(session.run("EXECUTE pq USING @a,@b")),
                vec![
                    vec![a.to_string(), a.to_string()],
                    vec![b.to_string(), b.to_string()]
                ]
            );
            assert!(!session.vars.found_in_plan_cache, "{key}");
            let warnings = row_text(session.run("SHOW WARNINGS"));
            assert_eq!(
                warnings
                    .iter()
                    .flatten()
                    .filter(|s| s.contains("tidb_opt_range_max_size"))
                    .count(),
                1,
                "{key}: {warnings:?}"
            );
        }
    }
}

#[test]
fn integer_handle_range_quota_preserves_filters_and_rejects_cache() {
    for tp in ["INT", "BIGINT UNSIGNED"] {
        let mut session = Session::new();
        session
            .run(&format!(
                "CREATE TABLE integer_quota (a {tp} PRIMARY KEY CLUSTERED, b INT)"
            ))
            .unwrap();
        session
            .run("INSERT INTO integer_quota VALUES (1,1),(2,2),(3,3),(4,4)")
            .unwrap();
        for quota in [1, 0] {
            session
                .run(&format!("SET tidb_opt_range_max_size = {quota}"))
                .unwrap();
            assert_eq!(
                row_text(session.run("SELECT a FROM integer_quota WHERE a IN (1,2) AND b=2")),
                vec![vec!["2"]]
            );
            let warnings = row_text(session.run("SHOW WARNINGS"));
            assert_eq!(
                warnings
                    .iter()
                    .flatten()
                    .filter(|s| s.contains("tidb_opt_range_max_size"))
                    .count(),
                usize::from(quota != 0),
                "{tp}: {warnings:?}"
            );
        }
        session.run("SET tidb_opt_range_max_size = 1").unwrap();
        session
            .run("PREPARE iq FROM 'SELECT a FROM integer_quota WHERE a IN (?,?) ORDER BY a'")
            .unwrap();
        for (a, b) in [(1, 2), (3, 4)] {
            session.run(&format!("SET @a={a}, @b={b}")).unwrap();
            assert_eq!(
                row_text(session.run("EXECUTE iq USING @a,@b")),
                vec![vec![a.to_string()], vec![b.to_string()]]
            );
            assert!(!session.vars.found_in_plan_cache);
            let warnings = row_text(session.run("SHOW WARNINGS"));
            assert_eq!(
                warnings
                    .iter()
                    .flatten()
                    .filter(|s| s.contains("tidb_opt_range_max_size"))
                    .count(),
                1,
                "{tp}: {warnings:?}"
            );
        }
    }
}

#[test]
fn logical_column_range_quota_warns_without_an_index() {
    // Go cardinality.getMaskAndRanges builds ordinary-column ranges with
    // RangeMaxSize even when physical planning can only use a table scan.
    let mut session = Session::new();
    session.run("CREATE TABLE logical_quota (a INT)").unwrap();
    session
        .run("INSERT INTO logical_quota VALUES (1),(2),(3),(4)")
        .unwrap();
    for quota in [1, 0] {
        session
            .run(&format!("SET tidb_opt_range_max_size = {quota}"))
            .unwrap();
        assert_eq!(
            row_text(session.run("SELECT a FROM logical_quota WHERE a IN (1,2) ORDER BY a")),
            vec![vec!["1"], vec!["2"]]
        );
        let warnings = row_text(session.run("SHOW WARNINGS"));
        assert_eq!(
            warnings
                .iter()
                .flatten()
                .filter(|s| s.contains("tidb_opt_range_max_size"))
                .count(),
            usize::from(quota != 0),
            "quota={quota}: {warnings:?}"
        );
    }
}

#[test]
fn logical_range_quota_rejects_unindexed_prepared_cache() {
    let mut session = Session::new();
    session.run("CREATE TABLE unindexed_quota (a INT)").unwrap();
    session
        .run("INSERT INTO unindexed_quota VALUES (1),(2),(3),(4)")
        .unwrap();
    session.run("SET tidb_opt_range_max_size = 1").unwrap();
    session
        .run("PREPARE uq FROM 'SELECT a FROM unindexed_quota WHERE a IN (?,?) ORDER BY a'")
        .unwrap();
    for (a, b) in [(1, 2), (3, 4)] {
        session.run(&format!("SET @a={a}, @b={b}")).unwrap();
        assert_eq!(
            row_text(session.run("EXECUTE uq USING @a,@b")),
            vec![vec![a.to_string()], vec![b.to_string()]]
        );
        assert!(!session.vars.found_in_plan_cache);
        let warnings = row_text(session.run("SHOW WARNINGS"));
        assert_eq!(
            warnings
                .iter()
                .flatten()
                .filter(|s| s.contains("tidb_opt_range_max_size"))
                .count(),
            1,
            "{warnings:?}"
        );
    }
}

#[test]
fn logical_range_quota_reaches_join_and_cte_statistics() {
    let mut session = Session::new();
    session.run("CREATE TABLE nested_quota (a INT)").unwrap();
    session
        .run("INSERT INTO nested_quota VALUES (1),(2),(3),(4)")
        .unwrap();
    for quota in [1, 0] {
        session
            .run(&format!("SET tidb_opt_range_max_size = {quota}"))
            .unwrap();
        for query in [
            "SELECT t.a FROM nested_quota t JOIN nested_quota u ON t.a=u.a WHERE t.a IN (1,2) ORDER BY t.a",
            "WITH q AS (SELECT a FROM nested_quota WHERE a IN (1,2) LIMIT 2) SELECT a FROM q ORDER BY a",
        ] {
            assert_eq!(row_text(session.run(query)), vec![vec!["1"],vec!["2"]], "{query}");
            let warnings = row_text(session.run("SHOW WARNINGS"));
            assert_eq!(warnings.iter().flatten().filter(|s| s.contains("tidb_opt_range_max_size")).count(), usize::from(quota != 0), "{query}: {warnings:?}");
        }
    }
}

#[test]
fn held_prepared_execution_reuses_published_digest() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE digest_reuse (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session
        .run("INSERT INTO digest_reuse VALUES (1,10)")
        .unwrap();
    let sql = "SELECT v FROM digest_reuse WHERE id=?";
    let prepared = crate::tests_support::prepare_binary(&mut session, sql);
    let registry = tidb_sessmgr::ProcessRegistry::default();
    session.attach_process(
        91,
        registry.register(91, "root".into(), "local".into(), "test".into(), None),
    );
    let digest = std::sync::Arc::clone(tidb_parser::normalize_digest(sql).1.shared_str());
    let hold = session
        .retain_process_statement_with_digest(sql, &digest)
        .unwrap();
    let output = crate::tests_support::execute_binary(&mut session, &prepared, &[1]);
    assert!(matches!(output, crate::StmtOutput::Rows { .. }));
    // Statement summary now legitimately materializes normalized SQL too.
    // Assert the published PREPARE identity, not a zero-normalizer-call count.
    assert_eq!(
        tidb_sessmgr::processinfo::SessionManager::get_process_info(&registry, 91)
            .unwrap()
            .digest,
        &*digest
    );
    assert_eq!(registry.snapshot()[0].info.as_deref(), Some(sql));
    drop(hold);
    assert_eq!(registry.snapshot()[0].info, None);
    tidb_sessmgr::STATEMENT_DIGEST_CALLS.with(|count| count.set(0));
    session.run("SELECT 2").unwrap();
    assert_eq!(
        tidb_sessmgr::STATEMENT_DIGEST_CALLS.with(|count| count.get()),
        1,
        "an ordinary statement still derives its process digest exactly once"
    );
}

#[test]
fn prepared_execute_reuses_prepare_time_normalized_sql_and_digest() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE digest_zero (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session
        .run("INSERT INTO digest_zero VALUES (1, 10), (2, 20)")
        .unwrap();

    let sel = crate::tests_support::prepare_binary(
        &mut session,
        "SELECT v FROM digest_zero WHERE id=?",
    );
    let upd = crate::tests_support::prepare_binary(
        &mut session,
        "UPDATE digest_zero SET v=? WHERE id=?",
    );

    // Warm plan cache
    assert!(matches!(
        crate::tests_support::execute_binary(&mut session, &sel, &[1]),
        crate::StmtOutput::Rows { .. }
    ));
    assert_eq!(
        crate::tests_support::execute_binary(&mut session, &upd, &[11, 1]),
        crate::StmtOutput::Affected(1)
    );

    // Subsequent binary EXECUTE (both SELECT and DML) must reuse PREPARE-time
    // NormalizedSQL and SQLDigest with zero normalizer calls.
    tidb_sessmgr::STATEMENT_DIGEST_CALLS.with(|count| count.set(0));
    assert!(matches!(
        crate::tests_support::execute_binary(&mut session, &sel, &[2]),
        crate::StmtOutput::Rows { .. }
    ));
    assert_eq!(
        tidb_sessmgr::STATEMENT_DIGEST_CALLS.with(|count| count.get()),
        0,
        "binary prepared SELECT EXECUTE must not re-normalize SQL"
    );

    tidb_sessmgr::STATEMENT_DIGEST_CALLS.with(|count| count.set(0));
    assert_eq!(
        crate::tests_support::execute_binary(&mut session, &upd, &[22, 2]),
        crate::StmtOutput::Affected(1)
    );
    assert_eq!(
        tidb_sessmgr::STATEMENT_DIGEST_CALLS.with(|count| count.get()),
        0,
        "binary prepared DML EXECUTE must not re-normalize SQL"
    );

    // Text EXECUTE normalizes only the outer EXECUTE text once, not the
    // prepared statement body a second time when retargeting observation.
    session
        .run("PREPARE p_zero FROM 'SELECT v FROM digest_zero WHERE id=?'")
        .unwrap();
    session.run("SET @id = 1").unwrap();
    tidb_sessmgr::STATEMENT_DIGEST_CALLS.with(|count| count.set(0));
    session.run("EXECUTE p_zero USING @id").unwrap();
    assert_eq!(
        tidb_sessmgr::STATEMENT_DIGEST_CALLS.with(|count| count.get()),
        1,
        "text EXECUTE must reuse PREPARE-time normalized SQL when retargeting"
    );
}

#[test]
fn nonclustered_primary_retains_prepared_point_plan() {
    let mut session = Session::new();
    session.run("CREATE TABLE ycsb_point (id VARCHAR(64) PRIMARY KEY NONCLUSTERED, v VARCHAR(100)) COLLATE utf8mb4_bin").unwrap();
    session
        .run("INSERT INTO ycsb_point VALUES ('user1','one'),('user2','two')")
        .unwrap();
    // Go plans a nonclustered unique primary key as a PointGet through the
    // unique index, and caches it for the next EXECUTE.
    let explain = row_text(session.run("EXPLAIN FORMAT='brief' SELECT * FROM ycsb_point WHERE id='user1'"));
    assert!(explain[0][0].starts_with("Point_Get"), "{explain:?}");
    session
        .run("PREPARE s FROM 'SELECT * FROM ycsb_point WHERE id=?'")
        .unwrap();
    for (position, (key, expected)) in [("user1", "one"), ("user2", "two"), ("missing", "")]
        .into_iter()
        .enumerate()
    {
        session.run(&format!("SET @k = '{key}'")).unwrap();
        let rows = row_text(session.run("EXECUTE s USING @k"));
        if expected.is_empty() {
            assert!(rows.is_empty());
        } else {
            assert_eq!(rows, vec![vec![key.to_owned(), expected.to_owned()]]);
        }
        assert_eq!(cache_flag(&mut session), if position == 0 { "0" } else { "1" });
    }
}

#[test]
fn nonclustered_point_plan_requires_complete_visible_unique_key() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE heap_point (a INT, b INT, v INT, UNIQUE KEY uk(a,b), KEY iv(v))")
        .unwrap();
    session
        .run("INSERT INTO heap_point VALUES (1,2,9),(NULL,2,10)")
        .unwrap();
    let is_point_get = |session: &mut Session, filter: &str| {
        row_text(session.run(&format!("EXPLAIN FORMAT='brief' SELECT * FROM heap_point WHERE {filter}")))[0][0]
            .starts_with("Point_Get")
    };
    // A prefix of the unique key, or a non-unique index, is no point read.
    assert!(!is_point_get(&mut session, "a=1"));
    assert!(!is_point_get(&mut session, "v=1"));
    assert!(is_point_get(&mut session, "a=1 AND b=2"));
    session
        .run("PREPARE s FROM 'SELECT * FROM heap_point WHERE a=? AND b=?'")
        .unwrap();
    session.run("SET @b = 2").unwrap();
    for (a, expected) in [("1", vec![vec!["1", "2", "9"]]), ("NULL", vec![])] {
        session.run(&format!("SET @a = {a}")).unwrap();
        assert_eq!(row_text(session.run("EXECUTE s USING @a, @b")), expected);
    }
    session
        .run("ALTER TABLE heap_point ALTER INDEX uk INVISIBLE")
        .unwrap();
    assert!(!is_point_get(&mut session, "a=1 AND b=2"));
    session.run("SET @a = 1").unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE s USING @a, @b")),
        vec![vec!["1", "2", "9"]]
    );
}

#[test]
fn prepared_dml_lock_environment_tracks_explicit_transaction_mode() {
    let mut session = Session::new();
    session.run("BEGIN OPTIMISTIC").unwrap();
    let optimistic = session.prepared_plan_cache_environment().unwrap();
    session.run("ROLLBACK").unwrap();
    session.run("BEGIN PESSIMISTIC").unwrap();
    let pessimistic = session.prepared_plan_cache_environment().unwrap();
    assert_ne!(optimistic, pessimistic);
    // The active transaction, rather than a changed default, owns the mode.
    session.run("SET tidb_txn_mode='optimistic'").unwrap();
    assert_eq!(
        pessimistic,
        session.prepared_plan_cache_environment().unwrap()
    );
    session.run("ROLLBACK").unwrap();
}

#[test]
fn session_plan_cache_shares_prepared_select_and_dml_capacity() {
    let mut session = Session::new();
    for sql in [
        "CREATE TABLE shared_cache (id INT PRIMARY KEY, v INT)",
        "INSERT INTO shared_cache VALUES (1,10)",
        "SET tidb_session_plan_cache_size=1",
        "PREPARE a FROM 'SELECT v FROM shared_cache WHERE id=?'",
        "PREPARE b FROM 'UPDATE shared_cache SET v=v+1 WHERE id=?'",
        "SET @id=1",
    ] {
        session.run(sql).unwrap();
    }
    for (sql, hit) in [
        ("EXECUTE a USING @id", 0),
        ("EXECUTE a USING @id", 1),
        ("EXECUTE b USING @id", 0),
        ("EXECUTE a USING @id", 0),
    ] {
        session.run(sql).unwrap();
        assert_eq!(
            session.run("SELECT @@last_plan_from_cache").unwrap(),
            crate::StmtResult::Rows(vec![vec![Datum::Int(hit)]]),
            "{sql}"
        );
    }
    assert_eq!(
        session.run("SELECT v FROM shared_cache").unwrap(),
        crate::StmtResult::Rows(vec![vec![Datum::Int(11)]])
    );
}

#[test]
fn session_plan_cache_counts_parameter_variants_as_entries() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE variant_cache (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session
        .run("INSERT INTO variant_cache VALUES (1,10)")
        .unwrap();
    session.run("SET tidb_session_plan_cache_size=1").unwrap();
    let prepared = session
        .prepare_ast("SELECT v FROM variant_cache WHERE id=?")
        .unwrap();
    for value in [Datum::Int(1), Datum::UInt(1), Datum::Int(1)] {
        let execution = session
            .bind_cached_prepared(prepared.plan_cache_stmt().unwrap(), &[value])
            .unwrap();
        assert!(
            !execution.cache_hit(),
            "the previous parameter variant must have been evicted"
        );
    }
}

#[test]
fn session_plan_cache_shares_prepared_and_non_prepared_capacity() {
    let mut session = Session::new();
    for sql in [
        "CREATE TABLE mixed_cache (id INT PRIMARY KEY, v INT)",
        "INSERT INTO mixed_cache VALUES (1,10)",
        "SET tidb_session_plan_cache_size=1",
        "SET tidb_enable_non_prepared_plan_cache=ON",
        "SET @id=1",
        "PREPARE a FROM 'SELECT v FROM mixed_cache WHERE id=?'",
    ] {
        session.run(sql).unwrap();
    }
    for sql in [
        "EXECUTE a USING @id",
        "SELECT id FROM mixed_cache WHERE v=10",
        "EXECUTE a USING @id",
    ] {
        session.run(sql).unwrap();
        assert_eq!(
            session.run("SELECT @@last_plan_from_cache").unwrap(),
            crate::StmtResult::Rows(vec![vec![Datum::Int(0)]])
        );
    }
}

#[test]
fn session_plan_cache_flush_discards_physical_entries_but_keeps_prepared_statements() {
    let mut session = Session::new();
    for sql in [
        "CREATE TABLE flush_cache (id INT PRIMARY KEY, v INT)",
        "INSERT INTO flush_cache VALUES (1,10)",
        "SET @id=1",
        "PREPARE a FROM 'SELECT v FROM flush_cache WHERE id=?'",
        "EXECUTE a USING @id",
    ] {
        session.run(sql).unwrap();
    }
    session.run("ADMIN FLUSH SESSION PLAN_CACHE").unwrap();
    assert_eq!(
        session.run("EXECUTE a USING @id").unwrap(),
        crate::StmtResult::Rows(vec![vec![Datum::Int(10)]])
    );
    assert_eq!(
        session.run("SELECT @@last_plan_from_cache").unwrap(),
        crate::StmtResult::Rows(vec![vec![Datum::Int(0)]])
    );
}

fn shared_cache_session(capacity: usize) -> Session {
    let mut session = Session::new();
    for sql in [
        "CREATE TABLE cache_lifecycle (id INT PRIMARY KEY, v INT)",
        "INSERT INTO cache_lifecycle VALUES (1,10),(2,20)",
        "SET @id=1",
    ] {
        session.run(sql).unwrap();
    }
    session
        .run(&format!("SET tidb_session_plan_cache_size={capacity}"))
        .unwrap();
    session
}

fn assert_cache_hit(session: &mut Session, sql: &str, hit: i64) {
    session.run(sql).unwrap();
    assert_eq!(
        session.run("SELECT @@last_plan_from_cache").unwrap(),
        crate::StmtResult::Rows(vec![vec![Datum::Int(hit)]]),
        "{sql}"
    );
}

#[test]
fn session_plan_cache_recency_is_shared_and_capacity_is_captured_once() {
    let mut session = shared_cache_session(2);
    for sql in [
        "PREPARE a FROM 'SELECT v FROM cache_lifecycle WHERE id=?'",
        "PREPARE b FROM 'UPDATE cache_lifecycle SET v=v+1 WHERE id=?'",
        "PREPARE c FROM 'SELECT id FROM cache_lifecycle WHERE v=?'",
    ] {
        session.run(sql).unwrap();
    }
    assert_cache_hit(&mut session, "EXECUTE a USING @id", 0);
    // Go GetSessionPlanCache creates the LRU once. Changing the variable
    // afterward does not resize an already-existing physical cache.
    session.run("SET tidb_session_plan_cache_size=1").unwrap();
    assert_cache_hit(&mut session, "EXECUTE b USING @id", 0);
    assert_cache_hit(&mut session, "EXECUTE a USING @id", 1);
    assert_cache_hit(&mut session, "EXECUTE c USING @id", 0);
    assert_cache_hit(&mut session, "EXECUTE a USING @id", 1);
    assert_cache_hit(&mut session, "EXECUTE b USING @id", 0);
    assert_eq!(session.plan_cache_rebuild.size(), 2);
    assert_eq!(
        session
            .run("SELECT v FROM cache_lifecycle WHERE id=1")
            .unwrap(),
        crate::StmtResult::Rows(vec![vec![Datum::Int(12)]])
    );
}

#[test]
fn session_plan_cache_non_prepared_dml_uses_the_same_budget() {
    let mut session = shared_cache_session(1);
    session
        .run("SET tidb_enable_non_prepared_plan_cache=ON")
        .unwrap();
    session
        .run("SET tidb_enable_non_prepared_plan_cache_for_dml=ON")
        .unwrap();
    session
        .run("PREPARE a FROM 'SELECT v FROM cache_lifecycle WHERE id=?'")
        .unwrap();
    assert_cache_hit(&mut session, "EXECUTE a USING @id", 0);
    assert_cache_hit(
        &mut session,
        "UPDATE cache_lifecycle SET v=11 WHERE id=1",
        0,
    );
    assert_cache_hit(
        &mut session,
        "UPDATE cache_lifecycle SET v=12 WHERE id=1",
        1,
    );
    assert_cache_hit(&mut session, "EXECUTE a USING @id", 0);
    assert_eq!(
        session
            .run("SELECT v FROM cache_lifecycle WHERE id=1")
            .unwrap(),
        crate::StmtResult::Rows(vec![vec![Datum::Int(12)]])
    );
}

#[test]
fn session_plan_cache_session_and_instance_flush_have_distinct_lifetimes() {
    let mut first = shared_cache_session(2);
    let mut peer = Session::with_catalog(first.shared_catalog());
    let mut other_instance = shared_cache_session(2);
    for session in [&mut first, &mut peer, &mut other_instance] {
        session.run("SET @id=1").unwrap();
        session
            .run("PREPARE a FROM 'SELECT v FROM cache_lifecycle WHERE id=?'")
            .unwrap();
        assert_cache_hit(session, "EXECUTE a USING @id", 0);
    }
    first.run("ADMIN FLUSH SESSION PLAN_CACHE").unwrap();
    assert_eq!(first.plan_cache_rebuild.memory_usage(), 0);
    assert_cache_hit(&mut first, "EXECUTE a USING @id", 0);
    assert_cache_hit(&mut peer, "EXECUTE a USING @id", 1);
    first.run("ADMIN FLUSH INSTANCE PLAN_CACHE").unwrap();
    assert_cache_hit(&mut first, "EXECUTE a USING @id", 0);
    assert_cache_hit(&mut peer, "EXECUTE a USING @id", 0);
    assert_cache_hit(&mut other_instance, "EXECUTE a USING @id", 1);
}

#[test]
fn session_plan_cache_flush_preserves_gos_disabled_and_global_policy() {
    let mut session = shared_cache_session(2);
    session
        .run("PREPARE a FROM 'SELECT v FROM cache_lifecycle WHERE id=?'")
        .unwrap();
    assert_cache_hit(&mut session, "EXECUTE a USING @id", 0);
    session
        .run("SET tidb_enable_prepared_plan_cache=OFF")
        .unwrap();
    session.run("ADMIN FLUSH SESSION PLAN_CACHE").unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        vec![vec![
            "Warning".to_owned(),
            "1105".to_owned(),
            "The plan cache is disable. So there no need to flush the plan cache".to_owned(),
        ]]
    );
    assert!(session
        .run("ADMIN FLUSH GLOBAL PLAN_CACHE")
        .unwrap_err()
        .to_string()
        .contains("Do not support the 'admin flush global scope.'"));
    session
        .run("SET tidb_enable_prepared_plan_cache=ON")
        .unwrap();
    assert_cache_hit(&mut session, "EXECUTE a USING @id", 1);
}

#[test]
fn session_plan_cache_sql_and_binary_close_share_gos_retention_policy() {
    for (setting, expected_hit) in [("OFF", 0), ("ON", 1)] {
        let mut session = shared_cache_session(2);
        session
            .run(&format!(
                "SET tidb_ignore_prepared_cache_close_stmt={setting}"
            ))
            .unwrap();
        session
            .run("PREPARE a FROM 'SELECT v FROM cache_lifecycle WHERE id=?'")
            .unwrap();
        session
            .run("PREPARE b FROM 'SELECT v FROM cache_lifecycle WHERE id=?'")
            .unwrap();
        assert_cache_hit(&mut session, "EXECUTE a USING @id", 0);
        assert_cache_hit(&mut session, "EXECUTE b USING @id", 1);
        session.run("DEALLOCATE PREPARE a").unwrap();
        assert_cache_hit(&mut session, "EXECUTE b USING @id", expected_hit);
        let prepared = session
            .prepare_ast("SELECT v FROM cache_lifecycle WHERE id=?")
            .unwrap();
        let plan = prepared.plan_cache_stmt().cloned().unwrap();
        let execution = session
            .bind_cached_prepared(&plan, &[Datum::Int(1)])
            .unwrap();
        assert!(execution.cache_hit());
        session.close_prepared(&prepared);
        assert_cache_hit(&mut session, "EXECUTE b USING @id", expected_hit);
    }
}

#[test]
fn session_plan_cache_eviction_does_not_destroy_an_open_execution() {
    let mut session = shared_cache_session(1);
    let prepared = session
        .prepare_ast("SELECT v FROM cache_lifecycle WHERE id=?")
        .unwrap();
    let execution = session
        .bind_cached_prepared(prepared.plan_cache_stmt().unwrap(), &[Datum::Int(2)])
        .unwrap();
    assert!(session.plan_cache_rebuild.memory_usage() > 0);
    let other = session
        .prepare_ast("SELECT id FROM cache_lifecycle WHERE id=?")
        .unwrap();
    session
        .bind_cached_prepared(other.plan_cache_stmt().unwrap(), &[Datum::Int(1)])
        .unwrap();
    session.bind_committed_snapshot().unwrap();
    let output = session
        .open_cached_for_test(&execution, &prepared)
        .unwrap();
    let crate::StmtOutput::Rows { rows, .. } = crate::tests_support::collect_record_set(output)
    else {
        panic!("cached select must return rows");
    };
    assert_eq!(rows, vec![vec![Datum::Int(20)]]);
    assert!(!session
        .bind_cached_prepared(prepared.plan_cache_stmt().unwrap(), &[Datum::Int(1)])
        .unwrap()
        .cache_hit());
}

#[test]
fn session_plan_cache_flush_and_close_initialize_the_configured_capacity() {
    for initialize in [
        "ADMIN FLUSH SESSION PLAN_CACHE",
        "DEALLOCATE PREPARE unused",
    ] {
        let mut session = shared_cache_session(2);
        session
            .run("PREPARE unused FROM 'SELECT v FROM cache_lifecycle WHERE id=?'")
            .unwrap();
        session.run(initialize).unwrap();
        session.run("SET tidb_session_plan_cache_size=1").unwrap();
        session
            .run("PREPARE a FROM 'SELECT v FROM cache_lifecycle WHERE id=?'")
            .unwrap();
        session
            .run("PREPARE b FROM 'SELECT id FROM cache_lifecycle WHERE v=?'")
            .unwrap();
        assert_cache_hit(&mut session, "EXECUTE a USING @id", 0);
        assert_cache_hit(&mut session, "EXECUTE b USING @id", 0);
        assert_cache_hit(&mut session, "EXECUTE a USING @id", 1);
    }
}

#[test]
fn session_plan_cache_close_deletes_only_the_current_environment_bucket() {
    let mut session = shared_cache_session(4);
    session.run("SET sql_mode=''").unwrap();
    for name in ["a", "b"] {
        session
            .run(&format!(
                "PREPARE {name} FROM 'SELECT v FROM cache_lifecycle WHERE id=?'"
            ))
            .unwrap();
    }
    assert_cache_hit(&mut session, "EXECUTE a USING @id", 0);
    session.run("SET sql_mode='NO_BACKSLASH_ESCAPES'").unwrap();
    assert_cache_hit(&mut session, "EXECUTE b USING @id", 0);
    session.run("DEALLOCATE PREPARE b").unwrap();
    assert_cache_hit(&mut session, "EXECUTE a USING @id", 0);
    session.run("SET sql_mode=''").unwrap();
    assert_cache_hit(&mut session, "EXECUTE a USING @id", 1);
}

#[test]
fn instance_plan_cache_shares_read_only_plans_across_sessions() {
    let mut first = shared_cache_session(2);
    let mut peer = Session::with_catalog(first.shared_catalog());
    for session in [&mut first, &mut peer] {
        session
            .run("SET GLOBAL tidb_enable_instance_plan_cache=ON")
            .unwrap();
        session
            .run("PREPARE a FROM 'SELECT v FROM cache_lifecycle WHERE id=?'")
            .unwrap();
        session.run("SET @id=1").unwrap();
    }
    assert_cache_hit(&mut first, "EXECUTE a USING @id", 0);
    peer.run("SET @id=2").unwrap();
    assert_cache_hit(&mut peer, "EXECUTE a USING @id", 1);
    assert_eq!(
        peer.run("EXECUTE a USING @id").unwrap(),
        crate::StmtResult::Rows(vec![vec![Datum::Int(20)]])
    );
    assert_eq!(
        first.run("EXECUTE a USING @id").unwrap(),
        crate::StmtResult::Rows(vec![vec![Datum::Int(10)]])
    );
    first.run("DEALLOCATE PREPARE a").unwrap();
    assert_cache_hit(&mut peer, "EXECUTE a USING @id", 1);
    first.run("ADMIN FLUSH SESSION PLAN_CACHE").unwrap();
    assert_cache_hit(&mut peer, "EXECUTE a USING @id", 1);
    first.run("ADMIN FLUSH INSTANCE PLAN_CACHE").unwrap();
    // Current Go expires session LRUs, not the shared instance owner.
    assert_cache_hit(&mut peer, "EXECUTE a USING @id", 1);
}

#[test]
fn parallel_apply_session_switch_reaches_execution_workers() {
    let mut session = shared_cache_session(2);
    session.run("SET tidb_enable_parallel_apply=ON").unwrap();
    session.run("SET tidb_executor_concurrency=4").unwrap();
    let rows = crate::tests_support::row_text(session.run("EXPLAIN ANALYZE SELECT t1.id FROM cache_lifecycle t1 WHERE t1.v > (SELECT /*+ NO_DECORRELATE() */ MAX(t2.v) FROM cache_lifecycle t2 WHERE t2.id < t1.id) ORDER BY t1.id"));
    assert!(
        rows.iter()
            .flatten()
            .any(|cell| cell.contains("Concurrency:4")),
        "actual runtime {rows:?}"
    );
}

#[test]
fn instance_cache_bindings_do_not_invalidate_another_sessions_open_execution() {
    let mut first = shared_cache_session(2);
    let mut peer = Session::with_catalog(first.shared_catalog());
    for session in [&mut first, &mut peer] {
        session
            .run("SET GLOBAL tidb_enable_instance_plan_cache=ON")
            .unwrap();
    }
    let a = first
        .prepare_ast("SELECT v FROM cache_lifecycle WHERE id=?")
        .unwrap();
    let b = peer
        .prepare_ast("SELECT v FROM cache_lifecycle WHERE id=?")
        .unwrap();
    let first_bound = first
        .bind_cached_prepared(a.plan_cache_stmt().unwrap(), &[Datum::Int(1)])
        .unwrap();
    let peer_bound = peer
        .bind_cached_prepared(b.plan_cache_stmt().unwrap(), &[Datum::Int(2)])
        .unwrap();
    first.bind_committed_snapshot().unwrap();
    let first_rows = crate::tests_support::collect_record_set(
        first
            .open_cached_for_test(&first_bound, &a)
            .unwrap(),
    );
    peer.bind_committed_snapshot().unwrap();
    let peer_rows = crate::tests_support::collect_record_set(
        peer.open_cached_for_test(&peer_bound, &b)
            .unwrap(),
    );
    for (rows, expected) in [(first_rows, 10), (peer_rows, 20)] {
        let crate::StmtOutput::Rows { rows, .. } = rows else {
            panic!("rows");
        };
        assert_eq!(rows, vec![vec![Datum::Int(expected)]]);
    }
}

#[test]
fn instance_cache_dml_and_non_prepared_consumers_share_the_same_owner() {
    let mut first = shared_cache_session(2);
    let mut peer = Session::with_catalog(first.shared_catalog());
    for session in [&mut first, &mut peer] {
        session
            .run("SET GLOBAL tidb_enable_instance_plan_cache=ON")
            .unwrap();
        session
            .run("PREPARE a FROM 'UPDATE cache_lifecycle SET v=? WHERE id=?'")
            .unwrap();
        session.run("SET @v=30,@id=1").unwrap();
        session
            .run("SET tidb_enable_non_prepared_plan_cache=ON")
            .unwrap();
    }
    assert_cache_hit(&mut first, "EXECUTE a USING @v,@id", 0);
    peer.run("SET @v=40,@id=2").unwrap();
    assert_cache_hit(&mut peer, "EXECUTE a USING @v,@id", 1);
    assert_cache_hit(&mut first, "SELECT v FROM cache_lifecycle WHERE id=1", 0);
    assert_cache_hit(&mut peer, "SELECT v FROM cache_lifecycle WHERE id=2", 1);
    assert_eq!(
        first
            .run("SELECT v FROM cache_lifecycle ORDER BY id")
            .unwrap(),
        crate::StmtResult::Rows(vec![vec![Datum::Int(30)], vec![Datum::Int(40)]])
    );
}

#[test]
fn instance_cache_refuses_session_local_temporary_tables_like_go() {
    let mut session = Session::new();
    session
        .run("SET GLOBAL tidb_enable_instance_plan_cache=ON")
        .unwrap();
    session
        .run("CREATE TEMPORARY TABLE cache_temp (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session.run("INSERT INTO cache_temp VALUES (1,10)").unwrap();
    session
        .run("PREPARE p FROM 'SELECT v FROM cache_temp WHERE id=?'")
        .unwrap();
    session.run("SET @id=1").unwrap();
    for _ in 0..2 {
        assert_cache_hit(&mut session, "EXECUTE p USING @id", 0);
    }
}

#[test]
fn instance_plan_cache_global_limits_use_typed_byte_getters() {
    let mut session = Session::new();
    session
        .run("SET GLOBAL tidb_instance_plan_cache_max_size='128MiB'")
        .unwrap();
    assert_eq!(
        row_text(session.run("SELECT @@global.tidb_instance_plan_cache_max_size")),
        vec![vec!["134217728"]]
    );
    let error = session
        .run("SET GLOBAL tidb_instance_plan_cache_max_size='99MiB'")
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("tidb_instance_plan_cache_max_mem_size should be at least 100MiB"));
    assert_eq!(
        row_text(session.run("SELECT @@global.tidb_instance_plan_cache_max_size")),
        vec![vec!["134217728"]]
    );
    session
        .run("SET GLOBAL tidb_instance_plan_cache_max_size=DEFAULT")
        .unwrap();
    assert_eq!(
        row_text(session.run("SELECT @@global.tidb_instance_plan_cache_max_size")),
        vec![vec!["104857600"]]
    );
}

fn last_plan_from_cache(session: &mut Session) -> Vec<Vec<String>> {
    row_text(session.run("select @@last_plan_from_cache"))
}

/// Go's `SessionExtendedInfoSchema` keeps the shared `SchemaMetaVersion`, so
/// a session's LOCAL temporary table moves no plan-cache key: a statement
/// that does not read it hits as before. Attaching the table around every
/// statement had moved the key, so nothing in such a session ever hit.
#[test]
fn a_local_temporary_table_does_not_stop_other_statements_hitting() {
    let mut session = Session::new();
    session.run("create table t (a int)").unwrap();
    session.run("create temporary table tt (a int)").unwrap();
    session.run("set tidb_enable_non_prepared_plan_cache = 1").unwrap();
    session.run("select * from t where a = 1").unwrap();
    session.run("select * from t where a = 2").unwrap();
    assert_eq!(last_plan_from_cache(&mut session), [["1"]]);
    session.run("prepare st from 'select * from t where a = ?'").unwrap();
    session.run("set @a = 1").unwrap();
    session.run("execute st using @a").unwrap();
    session.run("execute st using @a").unwrap();
    assert_eq!(last_plan_from_cache(&mut session), [["1"]]);
    // A statement reading the temporary table is refused by the cache.
    session.run("select * from tt where a = 1").unwrap();
    session.run("select * from tt where a = 2").unwrap();
    assert_eq!(last_plan_from_cache(&mut session), [["0"]]);
}

/// Go `NewPlanCacheKey` reads `tidb_enable_plan_cache_for_param_limit` and
/// `tidb_enable_plan_cache_for_subquery` at every EXECUTE: turning one off
/// after PREPARE stops the statement it covers from hitting.
#[test]
fn the_limit_and_subquery_switches_apply_at_each_execute() {
    let mut session = Session::new();
    session.run("create table t (a int)").unwrap();
    session.run("create table s (a int)").unwrap();
    session.run("prepare l from 'select * from t limit ?'").unwrap();
    session.run("prepare q from 'select * from t where a in (select a from s)'").unwrap();
    session.run("set @n = 1").unwrap();
    session.run("set tidb_enable_plan_cache_for_param_limit = off").unwrap();
    session.run("set tidb_enable_plan_cache_for_subquery = off").unwrap();
    session.run("execute l using @n").unwrap();
    session.run("execute l using @n").unwrap();
    assert_eq!(last_plan_from_cache(&mut session), [["0"]]);
    session.run("execute q").unwrap();
    session.run("execute q").unwrap();
    assert_eq!(last_plan_from_cache(&mut session), [["0"]]);
    session.run("set tidb_enable_plan_cache_for_param_limit = on").unwrap();
    session.run("set tidb_enable_plan_cache_for_subquery = on").unwrap();
    session.run("execute l using @n").unwrap();
    session.run("execute l using @n").unwrap();
    assert_eq!(last_plan_from_cache(&mut session), [["1"]]);
    session.run("execute q").unwrap();
    session.run("execute q").unwrap();
    assert_eq!(last_plan_from_cache(&mut session), [["1"]]);
}

/// A cached plan's rebuild evaluates a deferred `NOW()` under the executing
/// statement's clock, as Go's does; it had been evaluated with no session,
/// failed, and dropped the entry, so such a statement never hit.
#[test]
fn a_plan_reading_now_is_reused() {
    let mut session = Session::new();
    session.run("create table t (a int, c datetime, key(a))").unwrap();
    session.run("set tidb_enable_non_prepared_plan_cache = 1").unwrap();
    session.run("select * from t where c < now()").unwrap();
    session.run("select * from t where c < now()").unwrap();
    assert_eq!(last_plan_from_cache(&mut session), [["1"]]);
    session.run("prepare st from 'select * from t where c < now() and a > ?'").unwrap();
    session.run("set @a = 1").unwrap();
    session.run("execute st using @a").unwrap();
    session.run("execute st using @a").unwrap();
    assert_eq!(last_plan_from_cache(&mut session), [["1"]]);
}

fn warnings(session: &mut Session) -> Vec<Vec<String>> {
    row_text(session.run("show warnings"))
}

/// Go's `PlanCacheTracker.SetSkipPlanCache` warns why an EXECUTE skipped the
/// prepared plan cache; the reason had been recorded silently.
#[test]
fn a_skipped_execute_says_why() {
    let mut session = Session::new();
    session.run("create table t (a int)").unwrap();
    session.run("prepare l from 'select * from t limit ?'").unwrap();
    session.run("set @n = 1").unwrap();
    session.run("set tidb_enable_plan_cache_for_param_limit = off").unwrap();
    session.run("execute l using @n").unwrap();
    assert_eq!(
        warnings(&mut session),
        [[
            "Warning",
            "1105",
            "skip prepared plan-cache: the switch 'tidb_enable_plan_cache_for_param_limit' is off",
        ]]
    );
}

/// Go `ExplainFormatPlanCache`: the statement is planned through the
/// non-prepared plan cache, a refusal warns its reason, and a repeat hits.
/// The format had been unknown.
#[test]
fn explain_format_plan_cache_plans_through_the_cache() {
    let mut session = Session::new();
    session.run("create table t (a int)").unwrap();
    session.run("set tidb_enable_non_prepared_plan_cache = 1").unwrap();
    session.run("explain format = 'plan_cache' select * from t where a = 1").unwrap();
    let plan = row_text(session.run("explain format = 'plan_cache' select * from t where a = 1"));
    assert!(plan.iter().any(|row| row[4] == "eq(test.t.a, 1)"), "{plan:?}");
    assert_eq!(last_plan_from_cache(&mut session), [["1"]]);
    session
        .run("explain format = 'plan_cache' select * from (select * from t) tx")
        .unwrap();
    assert_eq!(
        warnings(&mut session),
        [[
            "Warning",
            "1105",
            "skip non-prepared plan-cache: queries that have sub-queries are not supported",
        ]]
    );
}

/// Runs `EXECUTE stmt USING <vars>` and returns its rows and the cache flag.
fn execute_and_flag(session: &mut Session, vars: &str) -> (Vec<Vec<String>>, String) {
    let rows = row_text(session.run(&format!("EXECUTE stmt USING {vars}")));
    (rows, cache_flag(session))
}

/// Go `ExtractEqAndInCondition` merges `c2>=? and c2<=?` into `c2=?` when the
/// two parameters are equal and calls `SetSkipPlanCache("some parameters may
/// be overwritten")`: the merged point is only right for those values. A
/// cached point built from `'9999','9999'` answered `'0000','9999'` with no
/// row (`planner/core/tests/prepare/prepare`).
#[test]
fn merged_parameter_ranges_are_not_cached() {
    let mut session = Session::new();
    session
        .run("set tidb_enable_prepared_plan_cache=1")
        .unwrap();
    session
        .run("create table t1(c1 varchar(20), c2 varchar(20), c3 bigint(20), primary key(c1, c2))")
        .unwrap();
    session
        .run("insert into t1 values('0000','7777',1)")
        .unwrap();
    session
        .run("prepare stmt from 'select * from t1 where c1=? and c2>=? and c2<=?'")
        .unwrap();
    session.run("set @a1='0000', @b1='9999'").unwrap();
    assert_eq!(
        execute_and_flag(&mut session, "@a1, @b1, @b1"),
        (Vec::<Vec<String>>::new(), "0".to_owned())
    );
    assert_eq!(
        execute_and_flag(&mut session, "@a1, @a1, @b1"),
        (
            vec![vec!["0000".into(), "7777".into(), "1".into()]],
            "0".to_owned()
        )
    );
}

/// Go `rebuildRange` re-detaches every IndexMerge partial path on a hit, and
/// `isSafeRange` refuses an index partial that rebuilt to no range. A partial
/// that kept its first ranges answered `c1 >= 3 and c1 <= 1` with a row. An
/// integer handle checks its OLD ranges (`buildRangeForTableScan`), so the
/// empty rebuild is served from the cache and the execute after it replans
/// (`planner/core/tests/prepare/prepare`).
#[test]
fn index_merge_partials_rebuild_their_ranges() {
    let mut session = Session::new();
    session
        .run("set tidb_enable_prepared_plan_cache=1")
        .unwrap();
    let row = vec![vec!["2".to_owned(), "1".to_owned(), "1".to_owned()]];
    let none = Vec::<Vec<String>>::new();
    for (table, expected) in [
        (
            "create table t(c1 int, c2 int, c3 int, unique key(c1), key(c2))",
            ["0", "0", "0", "1"],
        ),
        (
            "create table t(c1 int primary key, c2 int, c3 int, key(c2))",
            ["0", "0", "1", "0"],
        ),
    ] {
        session.run("drop table if exists t").unwrap();
        session.run(table).unwrap();
        session.run("insert into t values(2,1,1)").unwrap();
        let prepare = "prepare stmt from 'select /*+ use_index_merge(t) */ * from t where (c1 >= ? and c1 <= ?) or c2 > 1'";
        session.run(prepare).unwrap();
        session.run("set @a=1, @b=3").unwrap();
        assert_eq!(
            execute_and_flag(&mut session, "@a, @a"),
            (none.clone(), expected[0].into())
        );
        assert_eq!(
            execute_and_flag(&mut session, "@a, @b"),
            (row.clone(), expected[1].into())
        );
        session.run(prepare).unwrap();
        assert_eq!(
            execute_and_flag(&mut session, "@b, @a"),
            (none.clone(), expected[2].into())
        );
        assert_eq!(
            execute_and_flag(&mut session, "@a, @b"),
            (row.clone(), expected[3].into())
        );
    }
}

/// Go `inFunctionClass.verifyArgs` drops a negative member of a BIT column's
/// IN list and calls `SetSkipPlanCache("Bit Column in (-21188)")`. The cached
/// plan otherwise kept the dropped parameter's position and read one row
/// twice for the next values (`planner/core/tests/prepare/issue`).
#[test]
fn bit_column_in_drops_a_negative_parameter_without_caching() {
    let mut session = Session::new();
    session
        .run("set tidb_enable_prepared_plan_cache=1")
        .unwrap();
    session
        .run("CREATE TABLE t (COL1 char(20), COL2 bit(16), COL3 date, KEY U_M_COL5 (COL3, COL2))")
        .unwrap();
    session
        .run("insert into t values ('','>d','9901-06-17')")
        .unwrap();
    session
        .run("prepare stmt from 'select col3 from t where col1 is not null and col2 not in (?, ?, ?) and col3 in (?, ?, ?)'")
        .unwrap();
    session
        .run(r#"set @a=-21188, @b=26824, @c=31855, @d="5597-1-4", @e="5755-12-6", @f="1253-7-12""#)
        .unwrap();
    session.run("EXECUTE stmt USING @a,@b,@c,@d,@e,@f").unwrap();
    assert_eq!(
        warnings(&mut session),
        [[
            "Warning",
            "1105",
            "skip prepared plan-cache: Bit Column in (-21188)"
        ]]
    );
    session
        .run(r#"set @a=-5360, @b=-11715, @c=9399, @d="9213-09-13", @e="4705-12-24", @f="9901-06-17""#)
        .unwrap();
    assert_eq!(
        execute_and_flag(&mut session, "@a,@b,@c,@d,@e,@f"),
        (vec![vec!["9901-06-17".into()]], "0".to_owned())
    );
}

/// A cached integer-handle scan whose parameters admit no handle keeps the
/// plan with an empty range, as Go's `buildRangeForTableScan` does, and reads
/// nothing. The empty range had lowered to a full scan and answered
/// `min(col1)` with the smallest stored key (`planner/core/tests/prepare/issue`).
#[test]
fn an_empty_rebuilt_handle_range_reads_nothing() {
    let mut session = Session::new();
    session
        .run("set tidb_enable_prepared_plan_cache=1")
        .unwrap();
    session
        .run("CREATE TABLE t (COL1 bigint(45) NOT NULL, COL2 varchar(20), PRIMARY KEY (COL1))")
        .unwrap();
    session
        .run("insert into t(col1) values (-9223372036854775808), (9223372036854775807)")
        .unwrap();
    session.run("set @a=9223372036854775807, @b=1").unwrap();
    session
        .run("prepare stmt from 'select min(col1) from t where col1 > ?'")
        .unwrap();
    assert_eq!(execute_and_flag(&mut session, "@a").0, [["NULL"]]);
    assert_eq!(
        execute_and_flag(&mut session, "@b"),
        (vec![vec!["9223372036854775807".into()]], "0".to_owned())
    );
    assert_eq!(
        execute_and_flag(&mut session, "@a"),
        (vec![vec!["NULL".into()]], "1".to_owned())
    );
}

/// Go `optimize` tries `TryFastPlan` before the optimizer for a cached
/// statement too, and the point plan keeps its markers (`HandleConstant`,
/// `IndexConstants`, `HandleParams`): a hit moves each execution's parameter
/// into the key column's domain (`convertConstant2Datum`), and a parameter
/// that no longer equals itself there replans. The ordinary planner's
/// comparison refine had refused every DECIMAL or string parameter on an
/// integer key ("may be converted to INT"), so none was ever cached
/// (`planner/core/tests/prepare/prepare`).
#[test]
fn fast_point_plans_cache_parameters_of_any_type() {
    let mut session = Session::new();
    session
        .run("set tidb_enable_prepared_plan_cache=1")
        .unwrap();
    let one = vec![vec!["1".to_owned()]];
    let none = Vec::<Vec<String>>::new();
    for table in [
        "create table t(pk int primary key)",
        "create table t(pk int, unique index idx(pk))",
    ] {
        session.run("drop table if exists t").unwrap();
        session.run(table).unwrap();
        session.run("insert into t values(1)").unwrap();
        session
            .run("prepare stmt from 'select * from t where pk = ?'")
            .unwrap();
        session
            .run("set @a0=1.1, @a1='1.1', @a2=1, @a3=1.0, @a4='1.0'")
            .unwrap();
        for (vars, expected) in [
            ("@a2", (one.clone(), "0")),
            ("@a2", (one.clone(), "1")),
            ("@a3", (one.clone(), "0")),
            ("@a3", (one.clone(), "1")),
            ("@a0", (none.clone(), "0")),
            ("@a4", (one.clone(), "0")),
            ("@a4", (one.clone(), "1")),
            ("@a1", (none.clone(), "0")),
        ] {
            assert_eq!(
                execute_and_flag(&mut session, vars),
                (expected.0, expected.1.to_owned()),
                "{table}: EXECUTE USING {vars}"
            );
        }
    }

    // A batch keeps its literal and parameter keys alike.
    session.run("drop table if exists t").unwrap();
    session.run("create table t(pk int primary key)").unwrap();
    session
        .run("insert into t values (1), (2), (3), (4), (5)")
        .unwrap();
    session
        .run("prepare stmt from 'select * from t where pk in (1, ?, ?)'")
        .unwrap();
    session
        .run("set @a0=0, @a2=2, @a3=3, @a1_1=1.1, @a4=4, @a5=5")
        .unwrap();
    let rows = |keys: &[&str]| -> Vec<Vec<String>> {
        keys.iter().map(|key| vec![(*key).to_owned()]).collect()
    };
    assert_eq!(
        execute_and_flag(&mut session, "@a2, @a3"),
        (rows(&["1", "2", "3"]), "0".to_owned())
    );
    assert_eq!(
        execute_and_flag(&mut session, "@a2, @a3"),
        (rows(&["1", "2", "3"]), "1".to_owned())
    );
    assert_eq!(
        execute_and_flag(&mut session, "@a0, @a4"),
        (rows(&["1", "4"]), "1".to_owned())
    );
    assert_eq!(
        execute_and_flag(&mut session, "@a1_1, @a5"),
        (rows(&["1", "5"]), "0".to_owned())
    );
}

/// Go `derivePathStatsAndTryHeuristics` selects a path whose ranges came
/// out empty before any pruning, and `findBestTask` answers it with a
/// `TableDual` it keeps out of the plan cache. `col3 = '545:50:46.85487'`
/// rounds in a `time(0)` column, so the `(col3, col2)` index range is empty;
/// that path had been pruned for its missing access conditions, and the
/// cached full scan was served to the next parameters
/// (`planner/core/tests/prepare/issue`, TestIssue31280).
#[test]
fn an_empty_index_range_plans_a_table_dual() {
    let mut session = Session::new();
    session
        .run("set tidb_enable_prepared_plan_cache=1")
        .unwrap();
    session
        .run("CREATE TABLE t (COL1 varbinary(20), COL2 bit(16), COL3 time, COL4 int, UNIQUE KEY U_M_COL4 (COL1(10),COL2), UNIQUE KEY U_M_COL5 (COL3,COL2))")
        .unwrap();
    session
        .run("insert into t values(0x1C4FDBA09B42D999AC3019B6A9C0C787FBA08446, 0xCA74, '-836:46:08', 735655453)")
        .unwrap();
    let plan = row_text(session.run(
        "explain select col4 from t where col2 >= -32373 and col1 is not null and col3 = '545:50:46.85487'",
    ));
    assert!(
        plan.iter()
            .any(|row| row[0].contains("TableDual") && row[4] == "rows:0"),
        "{plan:?}"
    );
    session
        .run("prepare stmt from 'select col4 from t where col2 >= ? and col1 is not null and col3 = ?'")
        .unwrap();
    session.run("set @a=-32373, @b='545:50:46.85487'").unwrap();
    session.run("execute stmt using @a, @b").unwrap();
    assert_eq!(
        warnings(&mut session),
        [[
            "Warning",
            "1105",
            "skip prepared plan-cache: get a TableDual plan"
        ]]
    );
    session.run("set @a=-27225, @b='-836:46:08'").unwrap();
    assert_eq!(
        execute_and_flag(&mut session, "@a, @b"),
        (vec![vec!["735655453".into()]], "0".to_owned())
    );
    assert_eq!(
        execute_and_flag(&mut session, "@a, @b"),
        (vec![vec!["735655453".into()]], "1".to_owned())
    );
}

/// A cache hit rebuilds a function of a parameter (`FROM_UNIXTIME(?)`) in
/// the executing statement, which carries the session time zone. The
/// context-free probe had evaluated it without one and the cached scan
/// matched no row (`expression/issues`, TestIssue17287).
#[test]
fn a_cached_function_of_a_parameter_reads_the_session_time_zone() {
    let mut session = Session::new();
    session
        .run("set tidb_enable_prepared_plan_cache=1")
        .unwrap();
    session.run("set time_zone = '+08:00'").unwrap();
    session.run("create table t(a datetime)").unwrap();
    session
        .run("insert into t values(from_unixtime(1589873945)), (from_unixtime(1589873946))")
        .unwrap();
    session
        .run("prepare stmt from 'SELECT unix_timestamp(a) FROM t WHERE a = from_unixtime(?)'")
        .unwrap();
    session
        .run("set @val1 = 1589873945, @val2 = 1589873946")
        .unwrap();
    assert_eq!(
        execute_and_flag(&mut session, "@val1"),
        (vec![vec!["1589873945".into()]], "0".to_owned())
    );
    assert_eq!(
        execute_and_flag(&mut session, "@val2"),
        (vec![vec!["1589873946".into()]], "1".to_owned())
    );
}

/// Go `RebuildPlan4CachedPlan` refuses a hit when the rebuild itself calls
/// `SetSkipPlanCache`: here the index join's `col2 BETWEEN ? AND ?` merges
/// into a point for two equal parameters (`planner/core/tests/prepare/issue`).
#[test]
fn a_rebuild_that_skips_the_cache_refuses_the_hit() {
    let mut session = Session::new();
    session
        .run("set tidb_enable_prepared_plan_cache=1")
        .unwrap();
    session
        .run("CREATE TABLE t (COL1 blob NOT NULL, COL2 char(1) NOT NULL, PRIMARY KEY (COL1(5),COL2) CLUSTERED)")
        .unwrap();
    session.run("INSERT INTO t VALUES ('a', 'x')").unwrap();
    session
        .run("prepare stmt from 'SELECT/*+ INL_JOIN(t1, t2) */ t1.col2 FROM t t1 JOIN t t2 ON t1.col1 = t2.col1 WHERE t2.col2 BETWEEN ? AND ? AND t1.col2 BETWEEN ? AND ?'")
        .unwrap();
    session.run("set @a='a', @b='z'").unwrap();
    assert_eq!(
        execute_and_flag(&mut session, "@a, @b, @a, @b"),
        (vec![vec!["x".into()]], "0".to_owned())
    );
    session.run("set @x='x'").unwrap();
    session.run("execute stmt using @x, @x, @x, @x").unwrap();
    assert_eq!(
        warnings(&mut session),
        [[
            "Warning",
            "1105",
            "skip prepared plan-cache: some parameters may be overwritten"
        ]]
    );
    assert_eq!(last_plan_from_cache(&mut session), [["0"]]);
}

/// Go `Optimize` skips the cache for an `ignore_plan_cache()` hint and names
/// where it came from: the statement or its matched binding.
#[test]
fn ignore_plan_cache_hints_say_where_they_came_from() {
    let mut session = Session::new();
    session
        .run("set tidb_enable_prepared_plan_cache=1")
        .unwrap();
    session.run("create table t (a int, key(a))").unwrap();
    session
        .run("prepare st from 'select * from t where a<?'")
        .unwrap();
    session.run("set @a=1").unwrap();
    session
        .run("create binding for select * from t where a<1 using select /*+ ignore_plan_cache() */ * from t where a<1")
        .unwrap();
    session.run("execute st using @a").unwrap();
    assert_eq!(
        warnings(&mut session),
        [[
            "Warning",
            "1105",
            "skip prepared plan-cache: ignore_plan_cache hint used in SQL binding"
        ]]
    );
    session
        .run("prepare st from 'select /*+ ignore_plan_cache() */ * from t where a>?'")
        .unwrap();
    session.run("execute st using @a").unwrap();
    assert_eq!(
        warnings(&mut session),
        [[
            "Warning",
            "1105",
            "skip prepared plan-cache: ignore_plan_cache hint used in SQL query"
        ]]
    );
}

/// Go `generateNewPlan` caches the tree it optimized without rebuilding it.
/// A prefix index keeps its condition as a filter, so every hit fails
/// `isSafeRange` and replans with a warning; the publish-time rebuild had
/// kept such a plan out of the cache silently.
#[test]
fn a_prefix_index_plan_fails_its_rebuild_on_the_next_hit() {
    let mut session = Session::new();
    session
        .run("set tidb_enable_prepared_plan_cache=1")
        .unwrap();
    session
        .run("create table t (a varchar(10), key(a(5)))")
        .unwrap();
    session
        .run("prepare st from 'select a from t use index(a) where a=?'")
        .unwrap();
    session.run("set @a='a'").unwrap();
    session.run("execute st using @a").unwrap();
    session.run("execute st using @a").unwrap();
    assert_eq!(
        warnings(&mut session),
        [[
            "Warning",
            "1105",
            "skip plan-cache: plan rebuild failed, rebuild to get an unsafe range"
        ]]
    );
}

/// Go `accessPathsForConds` keeps an IndexMerge partial whose ranges came
/// out empty (an enum IN of no member), and `isPlanCacheable` refuses the
/// IndexMerge it reads as a full scan (TestIssue41828).
#[test]
fn an_empty_index_merge_partial_is_a_full_scan_the_cache_refuses() {
    let mut session = Session::new();
    session
        .run("set tidb_enable_prepared_plan_cache=1")
        .unwrap();
    session
        .run("CREATE TABLE t (COL1 enum('aa', 'zzz'), COL2 smallint(6), COL3 date, KEY U_M_COL4 (COL1,COL2), KEY U_M_COL5 (COL3,COL2))")
        .unwrap();
    session
        .run("prepare stmt from 'select * from t where col3 <=> ? or col1 in (?, ?, ?) and col2 not between ? and ?'")
        .unwrap();
    session
        .run(r#"set @a="0051-12-23", @b="none", @c="none", @d="none", @e=-32757, @f=-32757"#)
        .unwrap();
    session.run("execute stmt using @a,@b,@c,@d,@e,@f").unwrap();
    assert_eq!(
        warnings(&mut session),
        [[
            "Warning",
            "1105",
            "skip prepared plan-cache: IndexMerge plan with full-scan is un-cacheable"
        ]]
    );
}

/// Go's `isPhysicalPlanCacheable` walks `Children()`, and a `PhysicalCTE`'s
/// seed and recursive plans are fields, not children: the `select ? c1` seed
/// plans a TableDual without refusing the statement.
#[test]
fn a_recursive_cte_seed_over_a_parameter_is_cached() {
    let mut session = Session::new();
    session
        .run("set tidb_enable_prepared_plan_cache=1")
        .unwrap();
    session
        .run("prepare stmt from 'with recursive cte1 as (select ? c1 union all select c1 + 1 c1 from cte1 where c1 < ?) select * from cte1'")
        .unwrap();
    session.run("set @a=5, @b=4, @d=1").unwrap();
    assert_eq!(
        row_text(session.run("execute stmt using @d, @a")),
        [["1"], ["2"], ["3"], ["4"], ["5"]]
    );
    assert!(warnings(&mut session).is_empty());
    assert_eq!(
        row_text(session.run("execute stmt using @d, @b")),
        [["1"], ["2"], ["3"], ["4"]]
    );
    assert_eq!(cache_flag(&mut session), "1");
}

/// Go keys a prepared plan by `PlanCacheStmt.StmtDB`, the database PREPARE
/// pinned its table names to, so a `USE` between EXECUTEs keeps the entry.
#[test]
fn a_use_between_executes_keeps_the_prepared_entry() {
    let mut session = Session::new();
    session
        .run("set tidb_enable_prepared_plan_cache=1")
        .unwrap();
    session.run("create table t(a int)").unwrap();
    session.run("insert into t values (7)").unwrap();
    session.run("prepare stmt from 'select * from t'").unwrap();
    session.run("create database use_between").unwrap();
    session.run("use use_between").unwrap();
    session.run("create table t(a int)").unwrap();
    assert_eq!(row_text(session.run("execute stmt")), [["7"]]);
    assert_eq!(cache_flag(&mut session), "0");
    assert_eq!(row_text(session.run("execute stmt")), [["7"]]);
    assert_eq!(cache_flag(&mut session), "1");
}

/// Go builds an IndexMerge partial's key ranges from its `Ranges`, so a
/// partial whose ranges came out empty reads nothing. A cached plan rebuilt
/// to that range warns the ranger's skip and then the unsafe range:
/// `RebuildPlan4CachedPlan` keeps rebuilding after `SetSkipPlanCache`.
#[test]
fn an_empty_index_merge_partial_reads_nothing() {
    let mut session = Session::new();
    session
        .run("set tidb_enable_prepared_plan_cache=1")
        .unwrap();
    session
        .run("create table t3(c1 int, c2 int, c3 int, unique key(c1), key(c2))")
        .unwrap();
    session.run("insert into t3 values(2,1,1)").unwrap();
    assert!(row_text(
        session.run(
            "select /*+ use_index_merge(t3) */ * from t3 where (c1 >= 3 and c1 <= 1) or c2 > 1"
        )
    )
    .is_empty());
    session
        .run("prepare s3 from 'select /*+ use_index_merge(t3) */ * from t3 where (c1 >= ? and c1 <= ?) or c2 > 1'")
        .unwrap();
    session.run("set @a3=1,@b3=3").unwrap();
    session.run("execute s3 using @a3,@b3").unwrap();
    assert_eq!(
        row_text(session.run("execute s3 using @a3,@b3")),
        [["2", "1", "1"]]
    );
    assert_eq!(cache_flag(&mut session), "1");
    assert!(row_text(session.run("execute s3 using @b3,@a3")).is_empty());
    assert_eq!(
        warnings(&mut session),
        [
            [
                "Warning",
                "1105",
                "skip prepared plan-cache: some parameters may be overwritten"
            ],
            [
                "Warning",
                "1105",
                "skip plan-cache: plan rebuild failed, rebuild to get an unsafe range"
            ]
        ]
    );
}

/// Go `colNames2ResultFields`' inputs: a table column names its schema, its
/// visible and original table and its original column; a computed column
/// names only itself (buildProjectionField). A prepared point get names its
/// columns as buildSchemaFromFields does: the alias when there is one.
#[test]
fn result_output_names_carry_each_column_origin() {
    fn spelled(names: &[tidb_datatype::FieldNameMetadata]) -> Vec<[String; 5]> {
        names
            .iter()
            .map(|name| {
                [
                    name.database.original.to_string(),
                    name.table.original.to_string(),
                    name.original_table.original.to_string(),
                    name.column.original.to_string(),
                    name.original_column.original.to_string(),
                ]
            })
            .collect()
    }
    let row = |cells: [&str; 5]| cells.map(str::to_owned);
    let mut session = Session::new();
    session
        .run("CREATE TABLE origin_t (id INT PRIMARY KEY, d DOUBLE(7,4))")
        .unwrap();
    session
        .run("INSERT INTO origin_t VALUES (1, 123.45)")
        .unwrap();
    session
        .run("SELECT d, IFNULL(d, 0) AS e FROM origin_t AS x")
        .unwrap();
    let (names, current_db) = session.last_result_output_names();
    assert_eq!(current_db, "test");
    assert_eq!(
        spelled(&names.to_vec()),
        [
            row(["test", "x", "origin_t", "d", "d"]),
            row(["", "", "", "e", ""])
        ]
    );
    session.run("CREATE TABLE other (a INT)").unwrap();
    assert!(
        session.last_result_output_names().0.is_empty(),
        "a statement without a query result leaves no names"
    );

    session
        .run("PREPARE s FROM 'SELECT d FROM origin_t AS x WHERE id = ?'")
        .unwrap();
    session.run("SET @id = 1").unwrap();
    for _ in 0..2 {
        session.run("EXECUTE s USING @id").unwrap();
        let (names, current_db) = session.last_result_output_names();
        assert_eq!(current_db, "test");
        assert_eq!(spelled(&names.to_vec()), [row(["test", "x", "origin_t", "d", "d"])]);
    }
    // The second EXECUTE served the cached plan.
    assert_eq!(cache_flag(&mut session), "1");
}

/// Go keys a prepared plan by the statement's dirty tables
/// (`NewPlanCacheKey`'s `TblInfo2UnionScan`): a plan built over a table this
/// transaction has written is a different cache entry. Expected
/// `@@last_plan_from_cache` sequence: Go 1.27 on this branch (`TestZZ`
/// probe `DK1`).
#[test]
fn a_prepared_plan_over_a_dirty_table_is_a_separate_cache_entry() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE dirty_key (a INT PRIMARY KEY, b INT, KEY ib (b))")
        .unwrap();
    session.run("CREATE TABLE dirty_other (a INT PRIMARY KEY, b INT)").unwrap();
    session
        .run("INSERT INTO dirty_key VALUES (1,1),(2,2),(3,3)")
        .unwrap();
    session
        .run("PREPARE dirty_stmt FROM 'SELECT * FROM dirty_key WHERE b > ?'")
        .unwrap();
    session.run("SET @dirty_x = 0").unwrap();
    let hit = |session: &mut Session| {
        session.run("EXECUTE dirty_stmt USING @dirty_x").unwrap();
        cache_flag(session)
    };
    let mut observed = vec![hit(&mut session), hit(&mut session)];
    session.run("BEGIN").unwrap();
    observed.push(hit(&mut session));
    session.run("INSERT INTO dirty_key VALUES (4,4)").unwrap();
    observed.push(hit(&mut session));
    observed.push(hit(&mut session));
    session.run("INSERT INTO dirty_other VALUES (1,1)").unwrap();
    observed.push(hit(&mut session));
    session.run("ROLLBACK").unwrap();
    observed.push(hit(&mut session));
    assert_eq!(observed, ["0", "1", "0", "0", "1", "1", "1"]);
}

/// Go `PrepareExec` plans against the latest schema outside a transaction:
/// a binary PREPARE on a connection names a table another connection
/// created after this one's last statement.
#[test]
fn binary_prepare_sees_a_table_created_by_another_connection() {
    let mut session = Session::new();
    let mut peer = Session::with_catalog(session.shared_catalog());
    peer.run("CREATE TABLE created_by_peer (id INT PRIMARY KEY)")
        .unwrap();
    peer.run("INSERT INTO created_by_peer VALUES (7)").unwrap();
    let prepared =
        crate::tests_support::prepare_binary(&mut session, "SELECT id FROM created_by_peer WHERE id = ?");
    let crate::StmtOutput::Rows { rows, .. } =
        crate::tests_support::execute_binary(&mut session, &prepared, &[7])
    else {
        panic!("expected rows");
    };
    assert_eq!(rows, vec![vec![Datum::Int(7)]]);
}

/// Go `SessionVars.AddPreparedStmt`: a PREPARE past the GLOBAL
/// `max_prepared_stmt_count` is refused (oracle at 0: `[variable:1461]
/// Can't create more than maxPreparedStmtCount statements (current value:
/// 0)`); -1 is unbounded. 0 refuses whatever other sessions of this process
/// hold, so the check cannot race them.
#[test]
fn max_prepared_stmt_count_bounds_prepare() {
    let mut session = Session::new();
    session.run("set global max_prepared_stmt_count = 0").unwrap();
    let error = session.run("prepare s from 'select 1'").unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Can't create more than maxPreparedStmtCount statements (current value: 0)"),
        "{error}"
    );
    session.run("set global max_prepared_stmt_count = -1").unwrap();
    session.run("prepare s from 'select 1'").unwrap();
    session.run("deallocate prepare s").unwrap();
}

/// Go `LazyTxn`'s activation sets `kv.SizeLimits` from the session's
/// `tidb_txn_entry_size_limit` when above 0 (oracle at 1024: `[kv:8025]
/// entry too large, the max entry size is 1024, the size of data is 2028`).
#[test]
fn txn_entry_size_limit_bounds_one_entry() {
    let mut session = Session::new();
    session.run("create table t (a int primary key, b longtext)").unwrap();
    session.run("set tidb_txn_entry_size_limit = 1024").unwrap();
    let error = session
        .run("insert into t values (1, repeat('x', 2000))")
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("entry too large, the max entry size is 1024, the size of data is 2028"),
        "{error}"
    );
    // An explicit transaction keeps the limit it activated with.
    session.run("begin").unwrap();
    let error = session
        .run("insert into t values (3, repeat('x', 2000))")
        .unwrap_err();
    assert!(error.to_string().contains("entry too large"), "{error}");
    session.run("rollback").unwrap();
    session.run("set tidb_txn_entry_size_limit = 0").unwrap();
    session.run("insert into t values (2, repeat('x', 2000))").unwrap();
}

/// Go `TestTableModeResolveContext` (zzprobe/d01): an internal optimizer
/// invocation whose NodeW was not preprocessed has no resolved table names.
#[test]
fn test_table_mode_resolve_context() {
    let catalog = tidb_infoschema::SessionExtendedInfoSchema::init_with_db_infos(
        Vec::new(),
        Vec::new(),
        Vec::new(),
        1,
    );
    let ctx = tidb_sessionctx::StmtContext::for_query();
    tidb_executor::table_privilege::check_plan_privilege(&ctx, &catalog, &[]).unwrap();
    let ctx = ctx.with_protected_table_mode(Some(("t".to_owned(), tidb_model::TableMode::RESTORE)));
    let error = tidb_executor::table_privilege::check_plan_privilege(&ctx, &catalog, &[])
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 8258);
    assert_eq!(error.message, "Table t is in mode Restore");
}

/// Go `pessimistictest.TestForShareWithPromotionPlanCache`: the transaction
/// boundary and SharedLockPromotion each select a different cached plan.
#[test]
fn test_for_share_with_promotion_plan_cache() {
    let mut session = Session::new();
    for sql in [
        "create table t(a int key, b int)",
        "insert into t values(1, 10)",
        "set @pk=1",
        "set @@tidb_enable_noop_functions = 1",
        "prepare st from 'select * from t where a=? for share'",
        "execute st using @pk",
        "begin",
        "execute st using @pk",
    ] { session.run(sql).unwrap(); }
    assert_eq!(session.run("select @@last_plan_from_cache").unwrap(), crate::StmtResult::Rows(vec![vec![Datum::Int(0)]]));
    session.run("rollback").unwrap();
    session.run("execute st using @pk").unwrap();
    session.run("set @@tidb_enable_shared_lock_promotion = 1").unwrap();
    session.run("execute st using @pk").unwrap();
    assert_eq!(session.run("select @@last_plan_from_cache").unwrap(), crate::StmtResult::Rows(vec![vec![Datum::Int(0)]]));
    session.run("execute st using @pk").unwrap();
    assert_eq!(session.run("select @@last_plan_from_cache").unwrap(), crate::StmtResult::Rows(vec![vec![Datum::Int(1)]]));
    session.run("begin").unwrap();
    session.run("execute st using @pk").unwrap();
    assert_eq!(session.run("select @@last_plan_from_cache").unwrap(), crate::StmtResult::Rows(vec![vec![Datum::Int(0)]]));
    session.run("rollback").unwrap();
}

/// Go `buildSchemaFromFields`: the point plans `TryFastPlan` builds carry
/// their output names, so a point read's result fields name their origin as
/// any other query's do (plain, prepared, BatchPointGet).
#[test]
fn point_plans_carry_output_names() {
    let mut session = Session::new();
    session.run("CREATE TABLE Origin_P (id INT PRIMARY KEY, d INT)").unwrap();
    session.run("INSERT INTO Origin_P VALUES (1, 1), (2, 2)").unwrap();
    let spelled = |session: &Session| {
        let (names, db) = session.last_result_output_names();
        let names: Vec<[String; 5]> = names
            .iter()
            .map(|name| {
                [
                    name.database.original.to_string(),
                    name.table.original.to_string(),
                    name.original_table.original.to_string(),
                    name.column.original.to_string(),
                    name.original_column.original.to_string(),
                ]
            })
            .collect();
        (db.to_owned(), names)
    };
    let expected = |column: &str| {
        (
            "test".to_owned(),
            vec![["test", "x", "Origin_P", column, "d"].map(str::to_owned)],
        )
    };
    session.run("SELECT d FROM origin_p AS x WHERE id = 1").unwrap();
    assert_eq!(spelled(&session), expected("d"));
    session.run("SELECT d AS e FROM origin_p AS x WHERE id IN (1, 2)").unwrap();
    assert_eq!(spelled(&session), expected("e"));
    session
        .run("PREPARE p FROM 'SELECT d FROM origin_p AS x WHERE id = ?'")
        .unwrap();
    session.run("SET @id = 1").unwrap();
    for _ in 0..2 {
        session.run("EXECUTE p USING @id").unwrap();
        assert_eq!(spelled(&session), expected("d"));
    }
}

/// Go `TestNullSafeDurationPlanCache` (239252b4e97): `time_col <=> ?` needs
/// the value-dependent refinement of an invalid TIME parameter (an invalid
/// non-NULL value must not match a NULL), so it never caches; ordinary TIME
/// equality still does.
#[test]
fn test_null_safe_duration_plan_cache() {
    let mut tk = Session::new();
    tk.run("create table t(tm time null)").unwrap();
    tk.run("insert into t values (null),('12:00:00')").unwrap();
    let cell = |tk: &mut Session, sql: &str| crate::tests_support::row_text(tk.run(sql)).remove(0).remove(0);
    for enabled in ["1", "0"] {
        tk.run(&format!("set tidb_enable_prepared_plan_cache={enabled}")).unwrap();
        for predicate in ["tm <=> ?", "? <=> tm"] {
            tk.run(&format!("prepare s from 'select count(*) from t where {predicate}'")).unwrap();
            for (value, count) in [("'12:00:00'", "1"), ("'not-a-time'", "0"), ("NULL", "1"), ("'00:00:00'", "0"), ("'12:00:00'", "1")] {
                tk.run(&format!("set @p={value}")).unwrap();
                assert_eq!(cell(&mut tk, "execute s using @p"), count, "cache={enabled} {predicate} {value}");
            }
            assert_eq!(cell(&mut tk, "select @@last_plan_from_cache"), "0", "cache={enabled} {predicate}");
        }
        // Ordinary TIME equality must remain cacheable.
        tk.run("prepare s from 'select count(*) from t where tm = ?'").unwrap();
        tk.run("set @p='12:00:00'").unwrap();
        assert_eq!(cell(&mut tk, "execute s using @p"), "1");
        tk.run("set @p='13:00:00'").unwrap();
        assert_eq!(cell(&mut tk, "execute s using @p"), "0");
        assert_eq!(cell(&mut tk, "select @@last_plan_from_cache"), enabled);
    }
}

/// Go caches a multi-table DELETE's plan as a single table's (Go master
/// 4239629bdd's `TestPreparedMultiDeleteDatabaseBinding` hits it), and its
/// miss plans with the cache on: an uncorrelated subquery evaluated during
/// the build skips the cache rather than freezing its value (oracle:
/// gorun-master, 2026-12-11).
#[test]
fn a_multi_table_delete_is_cached_unless_a_subquery_is_evaluated() {
    let mut session = Session::new();
    for sql in [
        "set tidb_enable_prepared_plan_cache = 1",
        "create table t(id int primary key)",
        "create table u(id int primary key)",
        "create table w(id int primary key)",
        "insert into t values (1), (2), (3)",
        "insert into u values (1), (2), (3)",
        "insert into w values (1)",
        "prepare plain from 'delete t from t join u on t.id = u.id where t.id = ?'",
        "prepare sub from 'delete t from t join u on t.id = u.id where t.id = (select max(id) from w) and t.id > ?'",
        "set @id = 3",
        "set @a = 0",
    ] {
        session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    session.run("execute plain using @id").unwrap();
    assert_eq!(cache_flag(&mut session), "0");
    session.run("insert into t values (3)").unwrap();
    session.run("execute plain using @id").unwrap();
    assert_eq!(cache_flag(&mut session), "1");

    let skipped = [["Warning", "1105", "skip prepared plan-cache: query has uncorrelated sub-queries is un-cacheable"]];
    session.run("execute sub using @a").unwrap();
    assert_eq!(row_text(session.run("show warnings")), skipped);
    session.run("insert into w values (2)").unwrap();
    session.run("execute sub using @a").unwrap();
    assert_eq!(row_text(session.run("show warnings")), skipped);
    assert_eq!(cache_flag(&mut session), "0");
    assert!(row_text(session.run("select * from t")).is_empty());
}

/// Go caches a multi-table UPDATE's plan too, and a hit binds the new
/// parameter (oracle: gorun-master, 2026-12-11).
#[test]
fn a_multi_table_update_is_cached_and_rebinds_its_parameters() {
    let mut session = Session::new();
    for sql in [
        "set tidb_enable_prepared_plan_cache = 1",
        "create table t(id int primary key, v int)",
        "create table u(id int primary key, v int)",
        "insert into t values (1, 1), (2, 2)",
        "insert into u values (1, 1), (2, 2)",
        "prepare s from 'update t join u on t.id = u.id set t.v = u.v + ? where t.id = 1'",
        "set @a = 10",
        "execute s using @a",
        "execute s using @a",
    ] {
        session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    assert_eq!(cache_flag(&mut session), "1");
    session.run("set @a = 20").unwrap();
    session.run("execute s using @a").unwrap();
    assert_eq!(cache_flag(&mut session), "1");
    assert_eq!(row_text(session.run("select * from t")), [["1", "21"], ["2", "2"]]);
}

/// Go rebinds a cached DML statement's one `PreparedAst` for every
/// execution: an execution rebinds the tree the previous one ran, through a
/// failed execution and a schema change, with the same results as a fresh
/// copy and fewer allocations.
#[test]
fn cached_prepared_dml_rebinds_the_previous_execution_tree() {
    use tidb_param::PreparedValue::SignedLongLong as Int;
    let rebound = || crate::dispatch::REBOUND_DML_TREES.with(std::cell::Cell::get);
    let mut session = Session::new();
    session
        .run("create table recycle (id int primary key, v int, u int, unique key uk (u))")
        .unwrap();
    session
        .run("insert into recycle values (1, 0, 10), (2, 0, 20), (3, 0, 30)")
        .unwrap();
    let rows = |session: &mut Session| {
        crate::tests_support::row_text(session.run("select id, v, u from recycle order by id"))
    };
    let update = session.prepare_stmt("update recycle set v = ?, u = ? where id = ?").unwrap();
    // The first execution plans and keeps its walked tree; the second runs
    // the kept plan and hands its tree back.
    for round in 0..2 {
        session.execute_prepared_stmt(&update, &[Int(round), Int(10), Int(1)]).unwrap();
    }
    let before = rebound();
    for round in 0..8 {
        let id = round % 3 + 1;
        session
            .execute_prepared_stmt(&update, &[Int(100 + round), Int(id * 10), Int(id)])
            .unwrap();
    }
    assert_eq!(rebound() - before, 8, "every steady execution rebinds the previous tree");
    assert_eq!(
        rows(&mut session),
        [["1", "106", "10"], ["2", "107", "20"], ["3", "105", "30"]].map(|row| row.map(str::to_owned).to_vec())
    );

    // A duplicate key fails the statement, and the next execution binds the
    // same tree to other values.
    let error = session
        .execute_prepared_stmt(&update, &[Int(1), Int(20), Int(1)])
        .unwrap_err();
    assert!(error.to_string().contains("Duplicate entry '20'"), "{error}");
    let before = rebound();
    session.execute_prepared_stmt(&update, &[Int(7), Int(11), Int(1)]).unwrap();
    assert_eq!(rebound() - before, 1, "the failed execution handed its tree back");
    assert_eq!(rows(&mut session)[0], ["1", "7", "11"]);

    // A schema change replans; the new plan's executions rebind again.
    session.run("alter table recycle add column z int default 5").unwrap();
    for round in 0..3 {
        session.execute_prepared_stmt(&update, &[Int(200 + round), Int(12), Int(1)]).unwrap();
    }
    assert_eq!(
        crate::tests_support::row_text(session.run("select v, u, z from recycle where id = 1")),
        [["202", "12", "5"]].map(|row| row.map(str::to_owned).to_vec())
    );
    let before = rebound();
    session.execute_prepared_stmt(&update, &[Int(9), Int(13), Int(1)]).unwrap();
    assert_eq!(rebound() - before, 1, "the replanned statement rebinds its tree");

    // The steady state allocates less than executions that copy the kept
    // tree, with the same result.
    let measure = |session: &mut Session| {
        for _ in 0..3 {
            session.execute_prepared_stmt(&update, &[Int(1), Int(30), Int(3)]).unwrap();
        }
        let start = tidb_jemalloc::thread_allocations();
        for _ in 0..20 {
            session.execute_prepared_stmt(&update, &[Int(1), Int(30), Int(3)]).unwrap();
        }
        (tidb_jemalloc::thread_allocations() - start) / 20
    };
    let recycled = measure(&mut session);
    crate::dispatch::REBIND_DML_TREES.with(|rebind| rebind.set(false));
    let copied = measure(&mut session);
    crate::dispatch::REBIND_DML_TREES.with(|rebind| rebind.set(true));
    assert!(recycled < copied, "recycled {recycled} allocations, copied {copied}");
    eprintln!("allocations per execution: recycled {recycled}, copied {copied}");
    assert_eq!(rows(&mut session)[2], ["3", "1", "30"]);
}

/// Go evaluates `PhysPlanPartInfo.PruningConds` against the current execute's
/// `PlanCacheParams` on every plan-cache hit. Rebinding the scan ranges alone
/// leaves `pruning_conds` pinned to the first execution's parameters and drops
/// rows from newly targeted partitions.
#[test]
fn cached_dynamic_partition_plan_rebinds_pruning_conds() {
    let mut session = Session::new();
    for sql in [
        "set tidb_enable_prepared_plan_cache = 1",
        "set tidb_partition_prune_mode = 'dynamic'",
        "create table t1 (c_int int, c_str varchar(40), primary key (c_int), key idx_str (c_str)) \
         partition by range (c_int) ( \
           partition p0 values less than (10), \
           partition p1 values less than (20), \
           partition p2 values less than maxvalue \
         )",
        "create table t2 (c_int int, c_str varchar(40), primary key (c_int)) \
         partition by range (c_int) ( \
           partition p0 values less than (10), \
           partition p1 values less than (20), \
           partition p2 values less than maxvalue \
         )",
        "insert into t1 values (1, 'a'), (5, 'b'), (6, 'c'), (8, 'd'), (11, 'e'), (25, 'f')",
        "insert into t2 values (1, 'x'), (2, 'y'), (5, 'z'), (12, 'w')",
        "prepare s_table from 'select c_int from t1 where c_int in (?, ?, ?) order by c_int'",
        "prepare s_join from 'select /*+ INL_JOIN(t1, t2) */ t1.c_int, t2.c_int from t1, t2 where t2.c_int in (?, ?, ?) and t1.c_int in (?, ?, ?) order by t1.c_int, t2.c_int'",
        "prepare s_idx from 'select c_int, c_str from t1 use index (idx_str) where c_int in (?, ?) and c_str > ? order by c_int'",
    ] {
        session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }

    // 1. TableReader: warm in p0 (1, 5, 2), then hit crossing p0 + p1 + p2 (11, 6, 25).
    session.run("set @a=1, @b=5, @c=2").unwrap();
    assert_eq!(row_text(session.run("execute s_table using @a, @b, @c")), [["1"], ["5"]]);
    assert_eq!(cache_flag(&mut session), "0");
    session.run("set @a=11, @b=6, @c=25").unwrap();
    assert_eq!(
        row_text(session.run("execute s_table using @a, @b, @c")),
        [["6"], ["11"], ["25"]]
    );
    assert_eq!(cache_flag(&mut session), "1");

    // 2. IndexJoin on two partitioned tables (exact shape from tp-test plan-cache-multitable).
    session.run("set @p1=1, @p2=5, @p3=2, @p4=1, @p5=5, @p6=6").unwrap();
    let _ = row_text(session.run("execute s_join using @p1, @p2, @p3, @p4, @p5, @p6"));
    assert_eq!(cache_flag(&mut session), "0");
    session.run("set @p1=1, @p2=5, @p3=12, @p4=11, @p5=6, @p6=8").unwrap();
    assert_eq!(
        row_text(session.run("execute s_join using @p1, @p2, @p3, @p4, @p5, @p6")),
        [
            ["6", "1"],
            ["6", "5"],
            ["6", "12"],
            ["8", "1"],
            ["8", "5"],
            ["8", "12"],
            ["11", "1"],
            ["11", "5"],
            ["11", "12"],
        ]
    );
    assert_eq!(cache_flag(&mut session), "1");

    // 3. IndexLookUpReader on a partitioned table.
    session.run("set @a=1, @b=5, @s=''").unwrap();
    assert_eq!(
        row_text(session.run("execute s_idx using @a, @b, @s")),
        [["1", "a"], ["5", "b"]]
    );
    assert_eq!(cache_flag(&mut session), "0");
    session.run("set @a=11, @b=25, @s=''").unwrap();
    assert_eq!(
        row_text(session.run("execute s_idx using @a, @b, @s")),
        [["11", "e"], ["25", "f"]]
    );
    assert_eq!(cache_flag(&mut session), "1");

    // 4. Dirty partitioned table in an open transaction must miss the clean
    //    cached plan (so UnionScan is planned) and see the uncommitted row.
    session.run("begin").unwrap();
    session.run("set @p1=1, @p2=5, @p3=2, @p4=6, @p5=8, @p6=13").unwrap();
    let clean_rows = [
        ["6", "1"],
        ["6", "2"],
        ["6", "5"],
        ["8", "1"],
        ["8", "2"],
        ["8", "5"],
    ];
    assert_eq!(row_text(session.run("execute s_join using @p1, @p2, @p3, @p4, @p5, @p6")), clean_rows);
    assert_eq!(row_text(session.run("execute s_join using @p1, @p2, @p3, @p4, @p5, @p6")), clean_rows);
    assert_eq!(cache_flag(&mut session), "1");
    session.run("insert into t1 values (13, 'staged')").unwrap();
    assert_eq!(
        row_text(session.run("execute s_join using @p1, @p2, @p3, @p4, @p5, @p6")),
        [
            ["6", "1"],
            ["6", "2"],
            ["6", "5"],
            ["8", "1"],
            ["8", "2"],
            ["8", "5"],
            ["13", "1"],
            ["13", "2"],
            ["13", "5"],
        ]
    );
    assert_eq!(cache_flag(&mut session), "0");
    session.run("rollback").unwrap();
}

/// Go `planCacheStmtProcessor` (`pkg/planner/core/plan_cache_utils.go:701`)
/// walks the entire query AST to collect every referenced `TableName`,
/// including tables inside `WHERE` / `SELECT` / `HAVING` subqueries and CTEs.
/// Collecting only top-level `FROM` tables omits subquery tables from
/// `PlanCacheStmt.table_keys`, so modifying a subquery table inside an open
/// transaction erroneously hits the cached clean plan and misses staged rows.
#[test]
fn prepared_plan_cache_invalidates_on_dirty_subquery_table() {
    let mut session = Session::new();
    for sql in [
        "set tidb_enable_prepared_plan_cache = 1",
        "create table sub_t1 (c_int int primary key, c_str varchar(20))",
        "create table sub_t2 (c_int int primary key, c_str varchar(20))",
        "insert into sub_t1 values (1, 'a'), (2, 'b'), (3, 'c')",
        "insert into sub_t2 values (1, 'x')",
        "prepare s from 'select c_int from sub_t1 where c_int != all (select c_int from sub_t2 where c_str != ?) order by c_int'",
        "set @p = 'zzz'",
    ] {
        session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }

    // Warm the cache inside an open transaction so `in_txn` matches on the
    // subsequent execution after modifying only `sub_t2`.
    session.run("begin").unwrap();
    assert_eq!(row_text(session.run("execute s using @p")), [["2"], ["3"]]);
    assert_eq!(cache_flag(&mut session), "0");
    assert_eq!(row_text(session.run("execute s using @p")), [["2"], ["3"]]);
    assert_eq!(cache_flag(&mut session), "1");

    // Modify ONLY the subquery table sub_t2 inside the same transaction:
    // the cached clean plan must miss so UnionScan sees the staged row (2).
    session.run("insert into sub_t2 values (2, 'y')").unwrap();
    assert_eq!(row_text(session.run("execute s using @p")), [["3"]]);
    assert_eq!(cache_flag(&mut session), "0");
    session.run("rollback").unwrap();
}

/// Go keys a prepared plan on the tables its PREPARE build resolved
/// (`StmtCtx.RelatedTableIDs`), so a statement over a VIEW keys on the view's
/// base table: writing that table in the open transaction makes the next
/// EXECUTE miss and plan its `UnionScan`, while writing an unrelated table
/// still hits (gorun-master: `@@last_plan_from_cache` 1, then 0).
#[test]
fn prepared_plan_cache_invalidates_on_dirty_view_underlying_table() {
    let mut session = Session::new();
    for sql in [
        "set tidb_enable_prepared_plan_cache = 1",
        "create table view_unrelated_t (a int)",
        "create table view_base_t (c_int int, c_k int, c_str varchar(20), primary key (c_int, c_k))",
        "create view view_over_t as select * from view_base_t",
        "insert into view_base_t values (1, 1, 'a'), (2, 2, 'b')",
        "prepare s from 'select c_int, c_str from view_over_t where c_int in (?, ?) order by c_int'",
        "set @a = 1, @b = 21",
    ] {
        session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }

    // Warm the cache inside an open transaction so `in_txn` matches after the
    // subsequent write to the underlying table.
    session.run("begin").unwrap();
    assert_eq!(row_text(session.run("execute s using @a, @b")), [["1", "a"]]);
    assert_eq!(cache_flag(&mut session), "0");
    assert_eq!(row_text(session.run("execute s using @a, @b")), [["1", "a"]]);
    assert_eq!(cache_flag(&mut session), "1");

    // A table the view does not read is dirty: the clean plan still serves.
    session.run("insert into view_unrelated_t values (1)").unwrap();
    assert_eq!(row_text(session.run("execute s using @a, @b")), [["1", "a"]]);
    assert_eq!(cache_flag(&mut session), "1");

    // Modify the underlying table inside the same transaction: the cached clean
    // plan (without UnionScan) must miss so the staged row (21) is visible.
    session.run("insert into view_base_t values (21, 21, 'new_row')").unwrap();
    assert_eq!(
        row_text(session.run("execute s using @a, @b")),
        [["1", "a"], ["21", "new_row"]]
    );
    assert_eq!(cache_flag(&mut session), "0");
    session.run("rollback").unwrap();
}

/// Go `ExecStmt.PointGet`: an autocommit prepared point get reading at
/// `math.MaxUint64` keeps its executor (`PsStmt.PointGet.Executor`) and
/// `Recreated`s it for the next execution, which reads the newly bound key.
/// A read through a secondary unique index does not read at `MaxUint64`
/// (Go `IsPointGetWithPKOrUniqueKeyByAutoCommit`), so it builds every time
/// in autocommit. Inside an explicit transaction, where Go builds anew, the
/// kept tree is recreated over the transaction's snapshot: it reads the
/// transaction's own writes and not another session's later commit. A
/// schema change replans, whose first execution builds anew.
#[test]
fn autocommit_prepared_point_get_recreates_its_kept_executor() {
    use tidb_param::PreparedValue::{SignedLongLong, String as Text};
    let mut session = Session::new();
    session
        .run("CREATE TABLE kept_point (id INT PRIMARY KEY, u INT, v VARCHAR(10), UNIQUE KEY uu(u))")
        .unwrap();
    session
        .run("INSERT INTO kept_point VALUES (1, 10, 'one'), (2, 20, 'two'), (3, 30, 'three')")
        .unwrap();
    session
        .run("CREATE TABLE kept_common (k VARCHAR(10) PRIMARY KEY CLUSTERED, v VARCHAR(10))")
        .unwrap();
    session
        .run("INSERT INTO kept_common VALUES ('1', 'one'), ('2', 'two'), ('3', 'three')")
        .unwrap();
    let recreated = || tidb_executor::POINT_GET_EXECUTORS_RECREATED.with(std::cell::Cell::get);
    let rows = |session: &mut Session, prepared: &crate::domain::session_api::PreparedGeneral, key: tidb_param::PreparedValue| {
        match session.execute_prepared_stmt(prepared, &[key]).unwrap() {
            tidb_executor::StmtOutput::Rows { rows, .. } => rows
                .iter()
                .map(|row| row.iter().map(crate::tests_support::cell_text).collect::<Vec<_>>())
                .collect::<Vec<_>>(),
            other => panic!("expected rows, got {other:?}"),
        }
    };
    let expect = |value: Option<&str>| value.map(|value| vec![vec![value.to_owned()]]).unwrap_or_default();
    let values = [Some("one"), Some("three"), None, Some("two"), Some("one")];
    // A handle read, a clustered primary key read, and a unique-index read.
    for (sql, keys, kept) in [
        ("SELECT v FROM kept_point WHERE id = ?", [1, 3, 4, 2, 1].map(SignedLongLong), 4),
        ("SELECT v FROM kept_common WHERE k = ?", ["1", "3", "4", "2", "1"].map(|key| Text(key.as_bytes().to_vec())), 4),
        ("SELECT v FROM kept_point WHERE u = ?", [10, 30, 40, 20, 10].map(SignedLongLong), 0),
    ] {
        let prepared = session.prepare_stmt(sql).unwrap();
        let before = recreated();
        for (key, value) in keys.into_iter().zip(values) {
            let shown = format!("{key:?}");
            assert_eq!(rows(&mut session, &prepared, key), expect(value), "{sql} with {shown}");
        }
        // The first execution builds; each later one runs the kept tree.
        assert_eq!(recreated() - before, kept, "{sql}");
    }
    let prepared = session.prepare_stmt("SELECT v FROM kept_point WHERE id = ?").unwrap();
    let by_unique = session.prepare_stmt("SELECT v FROM kept_point WHERE u = ?").unwrap();
    assert_eq!(rows(&mut session, &prepared, SignedLongLong(2)), expect(Some("two")));
    let domain = crate::domain::mock_store::domain_of(&session).expect("a mock store session");
    let mut other = domain.new_session().expect("a second session");
    other.run("use test").unwrap();
    session.run("BEGIN").unwrap();
    assert_eq!(rows(&mut session, &prepared, SignedLongLong(1)), expect(Some("one")));
    // Another session's commit after the snapshot stays unseen, read
    // through the tree the previous execution kept.
    other.run("UPDATE kept_point SET v = 'eins' WHERE id = 3").unwrap();
    let before = recreated();
    assert_eq!(rows(&mut session, &prepared, SignedLongLong(3)), expect(Some("three")));
    assert_eq!(recreated(), before + 1, "a transaction's repeated point get runs the kept tree");
    // The transaction's own write is read through the kept tree.
    session.run("UPDATE kept_point SET v = 'uno' WHERE id = 1").unwrap();
    assert_eq!(rows(&mut session, &prepared, SignedLongLong(2)), expect(Some("two")));
    let before = recreated();
    assert_eq!(rows(&mut session, &prepared, SignedLongLong(1)), expect(Some("uno")));
    assert_eq!(recreated(), before + 1);
    // A unique-index read is kept inside the transaction too.
    assert_eq!(rows(&mut session, &by_unique, SignedLongLong(10)), expect(Some("uno")));
    let before = recreated();
    assert_eq!(rows(&mut session, &by_unique, SignedLongLong(30)), expect(Some("three")));
    assert_eq!(recreated(), before + 1);
    session.run("COMMIT").unwrap();
    assert_eq!(rows(&mut session, &prepared, SignedLongLong(3)), expect(Some("eins")));
    let before = recreated();
    // A schema change replans; the new plan's first execution builds.
    session.run("ALTER TABLE kept_point ADD COLUMN w INT").unwrap();
    assert_eq!(rows(&mut session, &prepared, SignedLongLong(1)), expect(Some("uno")));
    assert_eq!(recreated(), before, "a replanned statement builds its executor");
    assert_eq!(rows(&mut session, &prepared, SignedLongLong(2)), expect(Some("two")));
    assert_eq!(recreated(), before + 1);
}

/// Go `SetParameterValuesIntoSCtx` sets each marker's datum for the
/// execution. A cached statement's markers take each execution's values in
/// their order, wherever they sit (a subquery, an IN list, LIMIT, ON
/// DUPLICATE KEY UPDATE), and a later execution never sees an earlier one's;
/// a value count that does not match the markers is still 8112.
#[test]
fn cached_statements_bind_each_executions_values_in_marker_order() {
    use tidb_param::PreparedValue::SignedLongLong as V;
    let mut session = Session::new();
    session.run("CREATE TABLE bind_order (id INT PRIMARY KEY, c INT)").unwrap();
    session.run("INSERT INTO bind_order VALUES (1, 10), (2, 20), (3, 30), (4, 40)").unwrap();
    let text = |output: tidb_executor::StmtOutput| match output {
        tidb_executor::StmtOutput::Rows { rows, .. } => rows
            .iter()
            .map(|row| row.iter().map(crate::tests_support::cell_text).collect::<Vec<_>>().join(","))
            .collect::<Vec<_>>(),
        other => panic!("expected rows, got {other:?}"),
    };
    let select = session
        .prepare_stmt(
            "SELECT id FROM bind_order WHERE c > ? AND id IN (?, ?, ?) \
             AND id <> (SELECT MIN(id) + ? FROM bind_order) ORDER BY id LIMIT ?",
        )
        .unwrap();
    for (values, expected) in [
        ([V(0), V(1), V(2), V(3), V(0), V(5)], vec!["2", "3"]),
        ([V(15), V(2), V(3), V(4), V(2), V(1)], vec!["2"]),
        ([V(0), V(1), V(2), V(4), V(9), V(2)], vec!["1", "2"]),
    ] {
        assert_eq!(text(session.execute_prepared_stmt(&select, &values).unwrap()), expected, "{values:?}");
    }
    let upsert = session
        .prepare_stmt("INSERT INTO bind_order VALUES (?, ?) ON DUPLICATE KEY UPDATE c = c + ?")
        .unwrap();
    for values in [[V(1), V(0), V(5)], [V(5), V(50), V(7)], [V(1), V(0), V(100)]] {
        session.execute_prepared_stmt(&upsert, &values).unwrap();
    }
    assert_eq!(
        row_text(session.run("SELECT id, c FROM bind_order WHERE id IN (1, 5) ORDER BY id")),
        vec![vec!["1".to_owned(), "115".to_owned()], vec!["5".to_owned(), "50".to_owned()]]
    );
    let error = session.execute_prepared_stmt(&upsert, &[V(1), V(2)]).unwrap_err().to_mysql_error();
    assert_eq!(error.code, 8112, "{error:?}");
    let error = session.execute_prepared_stmt(&select, &[V(1)]).unwrap_err().to_mysql_error();
    assert_eq!(error.code, 8112, "{error:?}");
}

/// Go sets a cached statement's markers through `PlanCacheStmt.Params`,
/// without walking the statement. Once a cached SELECT and a cached UPDATE
/// have run, their executions bind with no marker walk, and each still
/// reads its own values.
#[test]
fn cached_executions_bind_without_walking_the_statement() {
    use tidb_param::PreparedValue::SignedLongLong as V;
    let mut session = Session::new();
    session.run("CREATE TABLE bind_walk (id INT PRIMARY KEY, c INT)").unwrap();
    session.run("INSERT INTO bind_walk VALUES (1, 10), (2, 20), (3, 30)").unwrap();
    let select = session.prepare_stmt("SELECT c FROM bind_walk WHERE id = ?").unwrap();
    let update = session.prepare_stmt("UPDATE bind_walk SET c = c + ? WHERE id = ?").unwrap();
    let selected = |session: &mut Session, id: i64| match session.execute_prepared_stmt(&select, &[V(id)]).unwrap() {
        tidb_executor::StmtOutput::Rows { rows, .. } => {
            rows.iter().map(|row| crate::tests_support::cell_text(&row[0])).collect::<Vec<_>>()
        }
        other => panic!("expected rows, got {other:?}"),
    };
    for id in 1..=3 {
        selected(&mut session, id);
        session.execute_prepared_stmt(&update, &[V(0), V(id)]).unwrap();
    }
    let walks = tidb_planner::plan_cache::marker_walks();
    for id in 1..=3 {
        session.execute_prepared_stmt(&update, &[V(id * 100), V(id)]).unwrap();
        assert_eq!(selected(&mut session, id), vec![(id * 10 + id * 100).to_string()]);
    }
    assert_eq!(tidb_planner::plan_cache::marker_walks(), walks, "a cached execution walked its statement");
}

/// Go `PlanCacheStmt.tbls` are kept between EXECUTEs and resolved again when
/// the schema moves: a table dropped and created again under its name (a new
/// table id) is the one the next execution reads, and an added column too.
#[test]
fn a_prepared_statement_resolves_its_tables_again_after_ddl() {
    let mut session = Session::new();
    session.run("CREATE TABLE resolved_again (id BIGINT PRIMARY KEY, v BIGINT)").unwrap();
    session.run("INSERT INTO resolved_again VALUES (1, 10)").unwrap();
    let prepared = crate::tests_support::prepare_binary(&mut session, "SELECT * FROM resolved_again WHERE id=?");
    let rows = |session: &mut Session| {
        let crate::StmtOutput::Rows { rows, .. } = crate::tests_support::execute_binary(session, &prepared, &[1]) else {
            panic!("expected rows");
        };
        rows
    };
    assert_eq!(rows(&mut session), vec![vec![Datum::Int(1), Datum::Int(10)]]);
    assert_eq!(rows(&mut session), vec![vec![Datum::Int(1), Datum::Int(10)]]);
    assert_eq!(cache_flag(&mut session), "1");
    session.run("DROP TABLE resolved_again").unwrap();
    session.run("CREATE TABLE resolved_again (id BIGINT PRIMARY KEY, v BIGINT)").unwrap();
    session.run("INSERT INTO resolved_again VALUES (1, 99)").unwrap();
    assert_eq!(rows(&mut session), vec![vec![Datum::Int(1), Datum::Int(99)]]);
    session.run("ALTER TABLE resolved_again ADD COLUMN w BIGINT DEFAULT 7").unwrap();
    assert_eq!(rows(&mut session), vec![vec![Datum::Int(1), Datum::Int(99), Datum::Int(7)]]);
}

/// BEGIN and COMMIT repeat on every transaction: their normalized text and
/// digest (a pure function of the text) are computed once while they stay
/// among the session's recent texts.
#[test]
fn repeated_transaction_control_texts_are_digested_once() {
    let mut session = Session::new();
    session.run("create table t (id int primary key, c int)").unwrap();
    for _ in 0..2 {
        session.run("begin").unwrap();
        session.run("commit").unwrap();
    }
    tidb_sessmgr::STATEMENT_DIGEST_CALLS.with(|count| count.set(0));
    for _ in 0..10 {
        session.run("begin").unwrap();
        session.run("commit").unwrap();
    }
    assert_eq!(tidb_sessmgr::STATEMENT_DIGEST_CALLS.with(|count| count.get()), 0);
}

/// The session's memo of MDL table IDs by name answers from the catalog
/// image it resolved in: once a DDL gives the name a new table, the next
/// statement resolves the new ID.
#[test]
fn mdl_name_ids_follow_the_catalog() {
    let mut session = Session::new();
    session.run("create table mdl_memo_t (a int)").unwrap();
    let resolve = |session: &Session| {
        let catalog = session.lock_catalog().unwrap();
        session.statement_handles.mdl_name_ids.borrow_mut().resolve(&catalog, "test", "mdl_memo_t")
    };
    let first = resolve(&session).expect("the table exists").expect("a stored table");
    assert_eq!(resolve(&session), Some(Some(first)), "an unchanged image answers from the memo");
    session.run("drop table mdl_memo_t").unwrap();
    assert_eq!(resolve(&session), None, "a dropped table resolves to nothing");
    session.run("create table mdl_memo_t (a int)").unwrap();
    let second = resolve(&session).expect("the table exists again").expect("a stored table");
    assert_ne!(first, second, "the recreated table has a new ID");
}

/// A transaction still on the latest schema image takes the table it already
/// resolved, without looking the name up again; once the latest schema has
/// moved, the name is looked up there.
#[test]
fn the_mdl_schema_check_looks_up_only_a_moved_schema() {
    struct Latest(std::sync::Arc<tidb_infoschema::SessionExtendedInfoSchema>);
    impl crate::LatestInfoSchema for Latest {
        fn latest(&self) -> std::sync::Arc<tidb_infoschema::SessionExtendedInfoSchema> {
            std::sync::Arc::clone(&self.0)
        }
        fn table_from_meta(&self, _: &tidb_model::TableInfo, _: i64) -> Result<tidb_table::tables::TableCommon, String> {
            unreachable!("no index changed")
        }
    }
    let mut session = Session::new();
    session.run("create table mdl_same_t (a int)").unwrap();
    let mut own = session.lock_catalog().unwrap().clone();
    let id = own.related_table_id_for_mdl("test", "mdl_same_t").unwrap().unwrap();
    // An ID no table has: an answer that carries it was not looked up.
    let unresolved = i64::MAX;
    let check = |own: &mut tidb_infoschema::SessionExtendedInfoSchema, latest: &Latest| {
        crate::dispatch::update_schema_if_necessary(own, latest, "test", "mdl_same_t", unresolved, false).unwrap()
    };
    let latest = Latest(std::sync::Arc::new(own.clone()));
    let version = latest.0.schema_meta_version();
    assert_eq!(check(&mut own, &latest), (unresolved, version, false));

    session.run("create table mdl_other_t (a int)").unwrap();
    let latest = Latest(std::sync::Arc::new(session.lock_catalog().unwrap().clone()));
    let version = latest.0.schema_meta_version();
    assert_eq!(check(&mut own, &latest), (id, version, false));
}

/// Go's binary-protocol PREPARE begins with `ResetContextOfStmt`, so a
/// statement is prepared over its own tables alone: neither what the
/// transaction wrote elsewhere nor a temporary table another statement read
/// says anything about its plan.
#[test]
fn a_prepared_statement_does_not_inherit_the_tables_of_the_ones_before_it() {
    let mut session = Session::new();
    session.run("CREATE TABLE own_a (id int primary key, v int)").unwrap();
    session.run("CREATE TABLE own_b (id int primary key, v int)").unwrap();
    session.run("CREATE TEMPORARY TABLE own_tmp (id int primary key)").unwrap();
    session.prepare_ast("SELECT id FROM own_tmp WHERE id = ?").unwrap();
    session.prepare_ast("DELETE FROM own_a WHERE id = ?").unwrap();
    let delete = session.prepare_ast("DELETE FROM own_b WHERE id = ?").unwrap();
    let plan = delete.plan_cache_stmt().cloned().unwrap();
    assert_eq!(plan.table_keys, [tidb_infoschema::CatalogTableKey::new("test", "own_b")]);

    session.run("BEGIN").unwrap();
    assert!(!session.bind_cached_prepared(&plan, &[Datum::Int(1)]).unwrap().cache_hit());
    session.run("INSERT INTO own_a VALUES (1, 1)").unwrap();
    assert!(session.bind_cached_prepared(&plan, &[Datum::Int(1)]).unwrap().cache_hit());
    session.run("ROLLBACK").unwrap();
}

/// The reasons Go's planner gives (`EvaluateExprWithNull`,
/// `SplitCorColAccessCondFromFilters`, `convertPointInPlace`) for a plan that
/// holds for this execution's parameters only.
#[test]
fn a_plan_chosen_by_a_parameters_value_names_why_it_is_not_cached() {
    let mut session = Session::new();
    for sql in [
        "create table t1 (a int primary key, b int)",
        "create table t2 (a int, b int, key (b))",
        "create table r (d decimal(4,2), f float, ts timestamp, key (d), key (f), key (ts))",
        "insert into t1 values (1, 1), (2, 2)",
        "insert into t2 values (2, 2)",
        "set tidb_enable_prepared_plan_cache = 1",
    ] {
        session.run(sql).unwrap();
    }
    for (query, value, reason) in [
        // Pulled above the join, this aggregate reads NULL for a row without
        // a match; `if(0, a, 1)` would answer 1 there.
        ("select t1.a, (select sum(if(?, t2.a, 1)) from t2 where t2.b = t1.b) from t1", "1", "if(1, test.t2.a, 1) affects null check"),
        ("select t1.a, (select sum(if(?, t2.a, 1)) from t2 where t2.b = t1.b) from t1", "0", "if(0, test.t2.a, 1) affects null check"),
        ("select t1.a, x.c from t1 left join lateral (select t2.a + ? c from t2 where t2.b = t1.b) x on true", "1", "plus(test.t2.a, 1) affects null check"),
        ("select t1.a, (select t2.a + ? from t2 where t2.b = t1.b limit 1) from t1", "1", "Correlated subquery is not cached currently"),
        ("select * from r use index (d) where d = ?", "1000", "[types:1690]DECIMAL value is out of range in '(4, 2)' when converting KindMysqlDecimal 1000"),
        ("select * from r use index (f) where f = ?", "1e39", "[types:1690]constant 1e+39 overflows float when converting KindFloat64 1e+39"),
        ("select * from r use index (ts) where ts = ?", "'1960-01-01'", "[types:1292]Incorrect timestamp value: '1960-01-01 00:00:00.000000' when converting KindMysqlTime 1960-01-01 00:00:00.000000"),
    ] {
        session.run(&format!("prepare p from '{query}'")).unwrap();
        session.run(&format!("set @x = {value}")).unwrap();
        session.run("execute p using @x").unwrap();
        let warnings = crate::tests_support::query_text(&mut session, "show warnings").1;
        assert_eq!(
            warnings,
            [["Warning", "1105", &format!("skip prepared plan-cache: {reason}")]],
            "{query} using {value}"
        );
    }
}

impl Session {
    /// Opens `execution`, a plan the cache answered for `prepared`.
    fn open_cached_for_test<'a>(
        &'a mut self,
        execution: &tidb_executor::PlanCacheExecution,
        prepared: &crate::PreparedAst,
    ) -> Result<crate::StatementExecution<'a>, crate::DriverError> {
        self.begin_statement_execution(prepared.sql())?;
        let result = self.open_cached_prepared_select(execution, prepared);
        Ok(self.return_opened_record_set(result)?.attach(self))
    }
}
