//! Go `pkg/planner/core/casetest/rule/rule_predicate_pushdown_test.go`.

use crate::support::testkit::TestKit;

/// Go `TestPredicatePushdownSuite/nested_in_non_null_keys` (a1d6054838a): an
/// outer key filter propagates through IN subqueries whose keys are NOT NULL,
/// so the nested IN inputs are range-restricted too.
#[test]
fn test_predicate_pushdown_suite_nested_in_non_null_keys() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (id bigint primary key)");
    tk.must_exec("create table a (id bigint primary key auto_increment, t_id bigint, key(t_id))");
    tk.must_exec("create table b (id bigint primary key auto_increment, t_id bigint, key(t_id))");
    tk.must_exec("insert into t values (1),(2),(3),(4),(5),(6),(7),(8),(9),(10),(11),(12),(13),(14),(15),(16),(17),(18),(19),(20)");
    tk.must_exec("insert into a(t_id) values (1),(3),(3),(5),(7),(null)");
    tk.must_exec("insert into b(t_id) values (2),(3),(8),(11),(15),(null)");
    let cases: [(&str, &str, &[&str]); 3] = [
        ("single_value", "o.id in (3)", &["3"]),
        ("multiple_values", "o.id in (3,7,11,17)", &["3", "7", "11"]),
        ("range", "o.id between 3 and 8", &["3", "5", "7", "8"]),
    ];
    for rewrite in ["ON", "OFF"] {
        for (name, filter, rows) in cases {
            let mut tk = tk.new_tk();
            tk.must_exec("use test");
            tk.must_exec(&format!("set tidb_opt_insubq_to_join_and_agg = {rewrite}"));
            let sql = format!(
                "select o.id from t o where {filter} and (o.id in (select i.id from t i where i.id in (select t_id from a)) or o.id in (select i.id from t i where i.id in (select t_id from b))) order by o.id"
            );
            tk.must_query(&sql).check(rows.iter().copied());
            let plan = plan_text(&mut tk, &sql);
            assert!(
                !plan.contains("FullScan"),
                "{rewrite}_{name}: the outer key filter must also restrict the nested IN inputs:\n{plan}"
            );
        }
    }
    let sql = "select count(*) from t o where o.id between 3 and 8 and (o.id in (select i.id from t i where i.id in (select t_id from a)) or o.id in (select i.id from t i where i.id in (select t_id from b)))";
    tk.must_query(sql).check(["4"]);
    let plan = plan_text(&mut tk, sql);
    assert!(
        !plan.contains("FullScan"),
        "the COUNT query must also restrict the nested IN inputs:\n{plan}"
    );
}

/// Go `TestPredicatePushdownSuite/scalar_in_null_semantics` (a1d6054838a):
/// null-sensitive joins propagate only over NOT NULL plain-equality keys, so
/// IN / NOT IN keep their three-valued answers.
#[test]
fn test_predicate_pushdown_suite_scalar_in_null_semantics() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (id bigint primary key)");
    tk.must_exec("create table n (id bigint, key(id))");
    tk.must_exec("create table p (id bigint)");
    tk.must_exec("create table pairs_outer (id bigint not null, k bigint)");
    tk.must_exec("create table pairs_inner (id bigint not null, k bigint, key(id))");
    tk.must_exec("insert into t values (1),(2),(3),(7),(9)");
    tk.must_exec("insert into n values (null),(3)");
    tk.must_exec("insert into p values (null),(3),(7),(8)");
    tk.must_exec("insert into pairs_outer values (3,1),(7,1)");
    tk.must_exec("insert into pairs_inner values (3,null),(99,null)");
    let cases: [(&str, &str, &[&str]); 8] = [
        (
            "nullable_inner_key",
            "select o.id, o.id in (select id from n), o.id not in (select id from n) from t o where o.id in (3,7) order by o.id",
            &["3 1 0", "7 <nil> <nil>"],
        ),
        (
            "nullable_outer_key",
            "select o.id, o.id in (select id from t), o.id not in (select id from t) from p o where o.id is null or o.id in (3,8) order by o.id",
            &["<nil> <nil> <nil>", "3 1 0", "8 0 1"],
        ),
        (
            "null_extended_primary_key",
            "select o.id, i.id in (select id from t), i.id not in (select id from t) from t o left join t i on i.id = o.id + 100 where o.id in (3,7) order by o.id",
            &["3 <nil> <nil>", "7 <nil> <nil>"],
        ),
        (
            "empty_inner",
            "select o.id, o.id in (select id from n where id < 0), o.id not in (select id from n where id < 0) from p o where o.id is null or o.id in (3,7) order by o.id",
            &["<nil> 0 1", "3 0 1", "7 0 1"],
        ),
        (
            "mixed_nullable_row_keys",
            "select o.id, (o.id,o.k) in (select id,k from pairs_inner), (o.id,o.k) not in (select id,k from pairs_inner) from pairs_outer o where o.id in (3,7) and o.k in (1,2) order by o.id",
            &["3 <nil> <nil>", "7 0 1"],
        ),
        (
            "non_null_scalar_in",
            "select o.id, o.id in (select id from t where id < 5), o.id not in (select id from t where id < 5) from t o where o.id in (3,7) order by o.id",
            &["3 1 0", "7 0 1"],
        ),
        (
            "keep_limit_boundary",
            "select o.id, o.id in (select id from t order by id limit 2), o.id not in (select id from t order by id limit 2) from t o where o.id in (3,7) order by o.id",
            &["3 0 1", "7 0 1"],
        ),
        (
            "null_safe_equality",
            "select o.id, exists (select 1 from n where n.id <=> o.id) from p o where o.id is null or o.id in (3,7) order by o.id",
            &["<nil> 1", "3 1", "7 0"],
        ),
    ];
    // The same null semantics with the outer filter above the null-sensitive
    // join, where propagation sees it (Go master's rows, gorun-master).
    let filter_above: [(&str, &str, &[&str]); 3] = [
        (
            "filter_above_nullable_inner_key",
            "select * from (select o.id oid, o.id in (select id from n) x, o.id not in (select id from n) y from t o) s where s.oid in (3,7) order by oid",
            &["3 1 0", "7 <nil> <nil>"],
        ),
        (
            "filter_above_nullable_outer_key",
            "select * from (select o.id oid, o.id in (select id from t) x, o.id not in (select id from t) y from p o) s where s.oid is null or s.oid in (3,8) order by oid",
            &["<nil> <nil> <nil>", "3 1 0", "8 0 1"],
        ),
        (
            "filter_above_null_extended_primary_key",
            "select * from (select o.id oid, i.id iid, i.id in (select id from t) x, i.id not in (select id from t) y from t o left join t i on i.id = o.id + 100) s where s.iid is null order by oid",
            &["1 <nil> <nil> <nil>", "2 <nil> <nil> <nil>", "3 <nil> <nil> <nil>", "7 <nil> <nil> <nil>", "9 <nil> <nil> <nil>"],
        ),
    ];
    for (name, sql, rows) in cases.into_iter().chain(filter_above) {
        let mut tk = tk.new_tk();
        tk.must_exec("use test");
        let got = tk.must_query(sql);
        assert_eq!(
            got.rows()
                .iter()
                .map(|row| row.join(" "))
                .collect::<Vec<_>>(),
            rows.iter()
                .map(|row| (*row).to_string())
                .collect::<Vec<_>>(),
            "{name}"
        );
    }
}

fn plan_text(tk: &mut TestKit, sql: &str) -> String {
    tk.must_query(&format!("explain format = 'plan_tree' {sql}"))
        .rows()
        .iter()
        .map(|row| row.join(" "))
        .collect::<Vec<_>>()
        .join("\n")
}
