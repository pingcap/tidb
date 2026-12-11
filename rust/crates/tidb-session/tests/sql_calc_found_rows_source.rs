//! Go `pkg/executor/sql_calc_found_rows_test.go` (2bb0d68d5da, 17da27f1213)
//! and `select_test.go`'s `TestFoundRowsAfterShowAndExplain`.

use crate::support::testkit::TestKit;

/// Go `TestSQLCalcFoundRowsPlanCache`.
#[test]
fn test_sql_calc_found_rows_plan_cache() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("set tidb_enable_prepared_plan_cache=ON");
    tk.must_exec("set tidb_enable_plan_cache_for_param_limit=ON");
    tk.must_exec("create table found_rows (id int primary key, category int, key(category))");
    tk.must_exec("insert into found_rows values (1, 1), (2, 1), (3, 2)");
    tk.must_exec("create table found_meta (id int, value int)");
    tk.must_exec("insert into found_meta values (1,1),(1,2),(2,1)");
    tk.must_exec("prepare st from 'select SQL_CALC_FOUND_ROWS id from found_rows force index(category) where category >= ? order by id limit ? offset ?'");
    tk.must_exec("set @category=1, @count=1, @offset=0");
    tk.must_query("execute st using @category, @count, @offset")
        .check(["1"]);
    tk.must_query("select found_rows(), @@last_plan_from_cache")
        .check(["3 0"]);
    tk.must_query("execute st using @category, @count, @offset")
        .check(["1"]);
    tk.must_query("select found_rows(), @@last_plan_from_cache")
        .check(["3 1"]);
    tk.must_exec("prepare joined from 'select SQL_CALC_FOUND_ROWS distinct t.id from found_rows t join found_meta m on t.id=m.id where m.value>=? order by t.id limit ?'");
    tk.must_exec("set @value=1, @count=1");
    tk.must_query("execute joined using @value,@count")
        .check(["1"]);
    tk.must_query("select found_rows()").check(["2"]);
    tk.must_query("execute joined using @value,@count")
        .check(["1"]);
    tk.must_query("select found_rows(),@@last_plan_from_cache")
        .check(["2 1"]);
    tk.must_exec("set @value=2");
    tk.must_query("execute joined using @value,@count")
        .check(["1"]);
    tk.must_query("select found_rows(),@@last_plan_from_cache")
        .check(["1 1"]);

    tk.must_exec("insert into found_rows values (4, 1)");
    tk.must_query("execute st using @category, @count, @offset")
        .check(["1"]);
    tk.must_query("select found_rows(), @@last_plan_from_cache")
        .check(["4 1"]);
    tk.must_exec("set @category=2");
    tk.must_query("execute st using @category, @count, @offset")
        .check(["3"]);
    tk.must_query("select found_rows(), @@last_plan_from_cache")
        .check(["1 1"]);
    tk.must_exec("set @category=1, @count=2, @offset=1");
    tk.must_query("execute st using @category, @count, @offset")
        .check(["2", "3"]);
    tk.must_query("select found_rows()").check(["4"]);
    tk.must_query("execute st using @category, @count, @offset")
        .check(["2", "3"]);
    tk.must_query("select found_rows(), @@last_plan_from_cache")
        .check(["4 1"]);
    tk.must_exec("delete from found_rows where id=4");
    tk.must_query("execute st using @category, @count, @offset")
        .check(["2", "3"]);
    tk.must_query("select found_rows(), @@last_plan_from_cache")
        .check(["3 1"]);
    tk.must_exec("alter table found_rows add column extra int default 0");
    tk.must_query("execute st using @category, @count, @offset")
        .check(["2", "3"]);
    tk.must_query("select found_rows(), @@last_plan_from_cache")
        .check(["3 0"]);
    tk.must_query("execute st using @category, @count, @offset")
        .check(["2", "3"]);
    tk.must_query("select found_rows(), @@last_plan_from_cache")
        .check(["3 1"]);
}

/// Go `TestSQLCalcFoundRows`.
#[test]
fn test_sql_calc_found_rows() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table found_rows (id int primary key, category int)");
    tk.must_exec("insert into found_rows values (1, 1), (2, 1), (3, 2)");
    tk.must_exec("create table found_meta (id int, value int)");
    tk.must_exec("insert into found_meta values (1, 1), (1, 2), (2, 1)");
    let cases: &[(&str, &[&str], &str)] = &[
        ("select SQL_CALC_FOUND_ROWS * from found_rows order by id limit 1", &["1 1"], "3"),
        ("select SQL_CALC_FOUND_ROWS * from found_rows order by field(id,3,1,2) limit 1", &["3 2"], "3"),
        ("select SQL_CALC_FOUND_ROWS id from found_rows order by id limit 0", &[], "3"),
        ("select SQL_CALC_FOUND_ROWS id from found_rows order by id limit 20, 1", &[], "3"),
        ("select SQL_CALC_FOUND_ROWS id from found_rows where id > 10 limit 1", &[], "0"),
        ("select SQL_CALC_FOUND_ROWS id from found_rows where id > 1 order by id", &["2", "3"], "2"),
        ("select SQL_CALC_FOUND_ROWS distinct category from found_rows order by category limit 1", &["1"], "2"),
        ("select SQL_CALC_FOUND_ROWS category, count(*) as n from found_rows group by category having n >= 2 order by n limit 1", &["1 2"], "1"),
        ("select SQL_CALC_FOUND_ROWS count(*) from found_rows limit 1", &["3"], "1"),
        ("select SQL_CALC_FOUND_ROWS id,(select sum(t.id)) from found_rows t group by id order by id limit 1", &["1 1"], "3"),
        ("select SQL_CALC_FOUND_ROWS id from (select id from found_rows order by id limit 2) s order by id limit 1", &["1"], "2"),
        ("select SQL_CALC_FOUND_ROWS id from (select id from found_rows where id=1 union all select id from found_rows where id>1) s order by id limit 1", &["1"], "3"),
        ("select SQL_CALC_FOUND_ROWS id from found_rows where exists (select 1 from found_meta m where m.id=found_rows.id) order by id limit 1", &["1"], "2"),
        ("select SQL_CALC_FOUND_ROWS id from found_rows where id in (select id from found_meta) order by id limit 1", &["1"], "2"),
        ("select SQL_CALC_FOUND_ROWS t.id from found_rows t join found_meta m on t.id=m.id order by t.id limit 1", &["1"], "3"),
        ("select SQL_CALC_FOUND_ROWS distinct t.id from found_rows t join found_meta m on t.id=m.id order by t.id limit 1", &["1"], "2"),
        ("select SQL_CALC_FOUND_ROWS t.id, count(*) as n from found_rows t join found_meta m on t.id=m.id group by t.id having n>1 order by n limit 1", &["1 2"], "1"),
        ("select SQL_CALC_FOUND_ROWS 1 limit 0", &[], "1"),
    ];
    for (query, rows, total) in cases {
        let result = tk.must_query(query);
        assert_eq!(
            result
                .rows()
                .iter()
                .map(|row| row.join(" "))
                .collect::<Vec<_>>(),
            rows.to_vec(),
            "{query}"
        );
        tk.must_query("select found_rows()").check([*total]);
    }
    let result =
        tk.must_query("select SQL_CALC_FOUND_ROWS id from found_rows order by rand() limit 1");
    assert_eq!(result.rows().len(), 1);
    tk.must_query("select found_rows()").check(["3"]);
    tk.must_query("select SQL_CALC_FOUND_ROWS id from found_rows limit 1");
    tk.must_query("show warnings");
    tk.must_query("select found_rows()").check(["3"]);
    tk.must_exec("set sql_mode=''");
    tk.must_query(
        "select SQL_CALC_FOUND_ROWS distinct category from found_rows order by id limit 1",
    )
    .check(["1"]);
    tk.must_query("select found_rows()").check(["2"]);
    // aggregate-order-by
    {
        let mut tk = tk.new_tk();
        tk.must_exec("use test");
        tk.must_exec("set sql_mode=''");
        for predicate in ["", " where id>10"] {
            tk.must_query(&format!(
                "select SQL_CALC_FOUND_ROWS 1 from found_rows{predicate} order by count(*) limit 5"
            ))
            .check(["1"]);
            tk.must_query("select found_rows()").check(["1"]);
        }
    }
    // rollup-derived-and-cte
    {
        let mut tk = tk.new_tk();
        tk.must_exec("use test");
        tk.must_query("select SQL_CALC_FOUND_ROWS dayname('2026-01-01') as d, count(*) from (select dayname('2026-01-01') as d from found_rows) s where s.d is not null group by dayname('2026-01-01') with rollup order by d limit 1").check(["<nil> 3"]);
        tk.must_query("select found_rows()").check(["2"]);
        tk.must_query("with s as (select dayname('2026-01-01') as d from found_rows) select SQL_CALC_FOUND_ROWS dayname('2026-01-01') as d, count(*) from s where s.d is not null group by dayname('2026-01-01') with rollup order by d limit 1").check(["<nil> 3"]);
        tk.must_query("select found_rows()").check(["2"]);
    }
}

/// Go `runPessimisticSelectForUpdate` drains the executor into a
/// `chunkRowRecordSet` whose inner `recordSet` carries no statement, so a
/// pessimistic `FOR UPDATE` publishes no count: `FOUND_ROWS()` keeps the
/// preceding statement's (Go master's rows, gorun-master).
#[test]
fn a_pessimistic_for_update_keeps_the_preceding_found_rows() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table fr (id int primary key)");
    tk.must_exec("insert into fr values (1),(2),(3)");
    tk.must_exec("begin");
    tk.must_query("select * from fr").check(["1", "2", "3"]);
    tk.must_query("select id from fr where id >= 2 for update")
        .check(["2", "3"]);
    tk.must_query("select found_rows()").check(["3"]);
    tk.must_exec("rollback");
}

/// Go `TestSQLCalcFoundRowsNonPreparedCache`.
#[test]
fn test_sql_calc_found_rows_non_prepared_cache() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("set tidb_enable_non_prepared_plan_cache=ON");
    tk.must_exec("create table found_rows (id int primary key, category int, key(category))");
    tk.must_exec("insert into found_rows values (1, 1), (2, 1), (3, 2)");
    let sql =
        "select SQL_CALC_FOUND_ROWS id from found_rows where category > 1 order by id limit 1";
    tk.must_query(sql).check(["3"]);
    tk.must_query("select found_rows()").check(["1"]);
    tk.must_query(sql).check(["3"]);
    tk.must_query("select found_rows(), @@last_plan_from_cache")
        .check(["1 1"]);
    tk.must_query(
        "select SQL_CALC_FOUND_ROWS id from found_rows where category > 0 order by id limit 1",
    )
    .check(["1"]);
    tk.must_query("select found_rows(), @@last_plan_from_cache")
        .check(["3 1"]);
}

/// Go `TestSQLCalcFoundRowsStatementSnapshot`: the count branch reads the
/// statement's snapshot even when a write commits between the branches.
#[test]
fn test_sql_calc_found_rows_statement_snapshot() {
    let mut reader = TestKit::new();
    let writer = std::sync::Arc::new(std::sync::Mutex::new(reader.new_tk()));
    reader.must_exec("use test");
    writer.lock().unwrap().must_exec("use test");
    reader.must_exec("create table found_rows (id int primary key)");
    let cases: &[(&str, &str, &str, &[&str])] = &[
        ("ordinary", "select SQL_CALC_FOUND_ROWS id from found_rows order by id limit 4", "3", &["1", "2", "3"]),
        ("inline", "with c as (select id from found_rows) select SQL_CALC_FOUND_ROWS id from c order by id limit 1", "3", &["1"]),
        ("materialized", "with c as (select id from found_rows) select SQL_CALC_FOUND_ROWS a.id,b.id from c a join c b on a.id<b.id order by a.id,b.id limit 1", "3", &["1 2"]),
        ("recursive", "with recursive c(id) as (select id from found_rows union all select id+10 from c where id<4) select SQL_CALC_FOUND_ROWS id from c order by id limit 1", "6", &["1"]),
    ];
    for isolation in ["READ-COMMITTED", "REPEATABLE-READ"] {
        for (name, sql, total, rows) in cases {
            reader.must_exec("delete from found_rows");
            reader.must_exec("insert into found_rows values (1), (2), (3)");
            reader.must_exec(&format!("set transaction_isolation='{isolation}'"));
            reader.must_exec("set tidb_opt_force_inline_cte=OFF");
            let writer_in_call = std::sync::Arc::clone(&writer);
            let _guard = tidb_failpoint::enable_call_for_test(
                "github.com/pingcap/tidb/pkg/executor/afterCalcFoundRowsData",
                move |_| {
                    writer_in_call
                        .lock()
                        .unwrap()
                        .must_exec("insert into found_rows values (4)")
                },
            );
            let result = reader.must_query(sql);
            assert_eq!(
                result
                    .rows()
                    .iter()
                    .map(|row| row.join(" "))
                    .collect::<Vec<_>>(),
                rows.to_vec(),
                "{isolation}/{name}"
            );
            reader.must_query("select found_rows()").check([*total]);
            drop(_guard);
            reader
                .must_query("select count(*) from found_rows")
                .check(["4"]);
        }
    }
}

const NOOP_WARN: &str = "Warning 1235 function SQL_CALC_FOUND_ROWS has only noop implementation in tidb now, use tidb_enable_noop_functions to enable these functions";

#[track_caller]
fn check_noop_warnings(tk: &mut TestKit, mode: &str) {
    if mode == "WARN" {
        tk.must_query("show warnings").check([NOOP_WARN]);
    } else {
        tk.must_query("show warnings").check_empty();
    }
}

/// Go `TestSQLCalcFoundRowsUnsupported`.
#[test]
fn test_sql_calc_found_rows_unsupported() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table found_rows (id int primary key)");
    tk.must_exec("set tidb_enable_noop_functions=OFF");
    for sql in [
        "select * from (select SQL_CALC_FOUND_ROWS 1 as id) c",
        "select (select SQL_CALC_FOUND_ROWS 1)",
        "select SQL_CALC_FOUND_ROWS * from (select SQL_CALC_FOUND_ROWS 1 as id) c",
        "with c as (select SQL_CALC_FOUND_ROWS 1 as id) select SQL_CALC_FOUND_ROWS * from c",
        "with c as (select SQL_CALC_FOUND_ROWS 1 as id) select * from c",
        "explain select * from (select SQL_CALC_FOUND_ROWS 1 as id) c",
        "select 1 union all select SQL_CALC_FOUND_ROWS 2",
        "insert into found_rows select * from (select SQL_CALC_FOUND_ROWS 1 as id) c",
        "create view found_rows_bad as select * from (select SQL_CALC_FOUND_ROWS 1 as id) c",
        "trace select (select SQL_CALC_FOUND_ROWS 1)",
        "plan replayer dump explain select (select SQL_CALC_FOUND_ROWS 1)",
    ] {
        tk.must_get_err_code(sql, 1234);
        if !sql.starts_with("trace ") && !sql.starts_with("plan replayer ") {
            tk.must_get_err_code(&format!("prepare invalid_found_rows from '{sql}'"), 1234);
        }
    }
    // Outer query blocks can still belong to unsupported statement shapes.
    for sql in [
        "select SQL_CALC_FOUND_ROWS 1 union all select 2 limit 1",
        "(select SQL_CALC_FOUND_ROWS 1 union all select 2) union all select 3",
        "explain select SQL_CALC_FOUND_ROWS 1 union all select 2 limit 1",
        "select SQL_CALC_FOUND_ROWS * from found_rows lock in share mode",
        "insert into found_rows select SQL_CALC_FOUND_ROWS 1",
        "replace into found_rows select SQL_CALC_FOUND_ROWS 1",
        "explain insert into found_rows select SQL_CALC_FOUND_ROWS 1",
        "create view found_rows_view as select SQL_CALC_FOUND_ROWS 1 as id",
        "create or replace view found_rows_view as select SQL_CALC_FOUND_ROWS 1 as id",
        "insert into found_rows select SQL_CALC_FOUND_ROWS 1 union all select 2",
        "trace select SQL_CALC_FOUND_ROWS 1",
        "trace plan select SQL_CALC_FOUND_ROWS 1",
        "plan replayer dump explain select SQL_CALC_FOUND_ROWS 1",
    ] {
        tk.must_get_err_code(sql, 1235);
    }
    // CREATE TABLE ... SELECT is rejected before modifier validation.
    tk.must_contain_err_msg(
        "create table found_rows_copy as select SQL_CALC_FOUND_ROWS 1 as id",
        "'CREATE TABLE ... SELECT' is not implemented yet",
    );
    for sql in [
        "select SQL_CALC_FOUND_ROWS * from found_rows for update",
        "select SQL_CALC_FOUND_ROWS * from found_rows where rand()<0.5 limit 1",
        "select SQL_CALC_FOUND_ROWS random_bytes(1) from found_rows limit 1",
        "select SQL_CALC_FOUND_ROWS @n:=id from found_rows limit 1",
        "select SQL_CALC_FOUND_ROWS id from found_rows where last_insert_id(id)>0 limit 1",
        "select SQL_CALC_FOUND_ROWS id from found_rows where is_free_lock('found_rows') limit 1",
        "select SQL_CALC_FOUND_ROWS row_number() over(order by id) from found_rows limit 1",
    ] {
        tk.must_contain_err_msg(sql, "SQL_CALC_FOUND_ROWS");
    }
    for mode in ["OFF", "ON", "WARN"] {
        tk.must_exec(&format!("set tidb_enable_noop_functions={mode}"));
        tk.must_query("with c as (select 1 as id union all select 2) select SQL_CALC_FOUND_ROWS * from c order by id limit 1").check(["1"]);
        tk.must_query("select found_rows()").check(["2"]);
        tk.must_query("show warnings").check_empty();
        tk.must_get_err_code("select (select SQL_CALC_FOUND_ROWS 1)", 1234);
        let union_sql = "select SQL_CALC_FOUND_ROWS 1 as id union all select 2 order by id limit 1";
        if mode == "OFF" {
            tk.must_get_err_code(union_sql, 1235);
            continue;
        }
        tk.must_query(union_sql).check(["1"]);
        check_noop_warnings(&mut tk, mode);
        tk.must_query("select found_rows()").check(["1"]);
    }
    noop_fallback_shapes(&mut tk.new_tk());
}

/// Go `TestSQLCalcFoundRowsUnsupported/noop-fallback-shapes`.
fn noop_fallback_shapes(tk: &mut TestKit) {
    tk.must_exec("use test");
    tk.must_exec("create table fr_t(id int primary key, g int, key(g))");
    tk.must_exec("create table fr_u(id int primary key)");
    tk.must_exec("create table fr_d(id int)");
    tk.must_exec("insert into fr_t values (1,1),(2,1),(3,2),(4,2)");
    tk.must_exec("insert into fr_u values (5),(6)");
    tk.must_exec("set tidb_enable_non_prepared_plan_cache=ON");
    tk.must_exec("set tidb_enable_prepared_plan_cache=ON");
    for mode in ["ON", "WARN"] {
        tk.must_exec(&format!("set tidb_enable_noop_functions={mode}"));
        // Supported query stays native with no warning.
        tk.must_query("select SQL_CALC_FOUND_ROWS id from fr_t order by id limit 1")
            .check(["1"]);
        tk.must_query("show warnings").check_empty();
        tk.must_query("select found_rows()").check(["4"]);
        // Unsupported shapes fall back to noop.
        let union_sql = "select SQL_CALC_FOUND_ROWS id from fr_t union all select id from fr_u order by id limit 1";
        tk.must_query(union_sql).check(["1"]);
        check_noop_warnings(tk, mode);
        tk.must_query("select found_rows()").check(["1"]);
        tk.must_not_have_plan(union_sql, "CalcFoundRows");
        let win_sql = "select SQL_CALC_FOUND_ROWS id, row_number() over (order by id) rn from fr_t order by id limit 1";
        for _ in 0..2 {
            tk.must_query(win_sql).check(["1 1"]);
            check_noop_warnings(tk, mode);
            tk.must_query("select found_rows()").check(["1"]);
        }
        tk.must_exec("begin");
        tk.must_query("select SQL_CALC_FOUND_ROWS id from fr_t order by id limit 1 for update")
            .check(["1"]);
        check_noop_warnings(tk, mode);
        tk.must_query("select found_rows()").check(["1"]);
        tk.must_query("select SQL_CALC_FOUND_ROWS id from fr_t where id = 1 for update")
            .check(["1"]);
        check_noop_warnings(tk, mode);
        tk.must_query("select found_rows()").check(["1"]);
        tk.must_exec("rollback");

        tk.must_exec("delete from fr_d");
        tk.must_exec(
            "insert into fr_d select SQL_CALC_FOUND_ROWS id from fr_t order by id limit 1",
        );
        check_noop_warnings(tk, mode);
        tk.must_query("select id from fr_d").check(["1"]);

        tk.must_exec("create or replace view fr_v1 as select SQL_CALC_FOUND_ROWS id from fr_t order by id limit 2");
        check_noop_warnings(tk, mode);
        let create = tk.must_query("show create view fr_v1");
        assert!(
            create.rows()[0][1].contains("SQL_CALC_FOUND_ROWS"),
            "{:?}",
            create.rows()
        );
        tk.must_query("select id from fr_v1").check(["1", "2"]);

        tk.must_query(
            "select SQL_CALC_FOUND_ROWS id from fr_t where rand() < 2 order by id limit 1",
        )
        .check(["1"]);
        check_noop_warnings(tk, mode);
        tk.must_query("select found_rows()").check(["1"]);

        tk.must_query("select SQL_CALC_FOUND_ROWS @fr_v := id from fr_t order by id limit 1")
            .check(["1"]);
        check_noop_warnings(tk, mode);
        tk.must_query("select found_rows()").check(["1"]);
        tk.must_query("select @fr_v").check(["1"]);
    }

    // Prepared statements must re-check tidb_enable_noop_functions on EXECUTE.
    tk.must_exec("set tidb_enable_noop_functions=ON");
    tk.must_exec("prepare st_union from 'select SQL_CALC_FOUND_ROWS id from fr_t union all select id from fr_u order by id limit 1'");
    tk.must_exec("prepare st_win from 'select SQL_CALC_FOUND_ROWS id, row_number() over (order by id) rn from fr_t where id >= ? order by id limit 1'");
    tk.must_exec(
        "prepare st_lock from 'select SQL_CALC_FOUND_ROWS id from fr_t where id = ? for update'",
    );
    tk.must_exec("set @p = 1");
    tk.must_query("execute st_union").check(["1"]);
    tk.must_query("select found_rows()").check(["1"]);
    tk.must_query("execute st_win using @p").check(["1 1"]);
    tk.must_query("select found_rows()").check(["1"]);
    tk.must_query("execute st_lock using @p").check(["1"]);
    tk.must_query("select found_rows()").check(["1"]);
    tk.must_query("select @@last_plan_from_cache").check(["0"]);
    tk.must_query("execute st_lock using @p").check(["1"]);
    tk.must_query("show warnings").check_empty();
    tk.must_query("select found_rows(), @@last_plan_from_cache")
        .check(["1 0"]);

    tk.must_exec("set tidb_enable_noop_functions=WARN");
    tk.must_query("execute st_union").check(["1"]);
    tk.must_query("show warnings").check([NOOP_WARN]);
    tk.must_query("execute st_win using @p").check(["1 1"]);
    tk.must_query("show warnings").check([NOOP_WARN]);
    tk.must_query("execute st_lock using @p").check(["1"]);
    tk.must_query("show warnings").check([NOOP_WARN]);
    tk.must_query("select @@last_plan_from_cache").check(["0"]);

    tk.must_exec("set tidb_enable_noop_functions=OFF");
    tk.must_get_err_code("execute st_union", 1235);
    tk.must_get_err_code("execute st_win using @p", 1235);
    tk.must_get_err_code("execute st_lock using @p", 1235);
    // Views created earlier under ON remain readable when OFF, while recreating is rejected.
    tk.must_query("select id from fr_v1").check(["1", "2"]);
    tk.must_get_err_code(
        "create view fr_v2 as select SQL_CALC_FOUND_ROWS id from fr_t limit 2",
        1235,
    );

    // View expansion fallback (including nested views) must not poison prepared ASTs.
    tk.must_exec("create view fr_v_rand as select id from fr_t where rand() < 2");
    tk.must_exec("create view fr_v_rand_nested as select id from fr_v_rand");
    // A discarded alternative round must not leave IgnoreCalcFoundRows set.
    tk.must_exec("create table fr_fts(id int primary key, txt varchar(32))");
    tk.must_exec("insert into fr_fts values (1, 'hello world'), (2, 'hello tidb')");
    tk.must_exec("set tidb_opt_enable_alternative_logical_plans=ON");
    let alt_view_sql = "select SQL_CALC_FOUND_ROWS f.id from fr_fts f join fr_v_rand_nested v on f.id = v.id where match(f.txt) against ('hello') order by f.id limit 1";
    tk.must_get_err_code(alt_view_sql, 1235);
    tk.must_exec("set tidb_enable_noop_functions=WARN");
    tk.must_query(alt_view_sql).check(["1"]);
    tk.must_query("show warnings").check([NOOP_WARN]);
    tk.must_query("select found_rows()").check(["1"]);
    tk.must_exec("set tidb_enable_noop_functions=ON");
    tk.must_query(alt_view_sql).check(["1"]);
    tk.must_query("show warnings").check_empty();
    tk.must_query("select found_rows()").check(["1"]);
    tk.must_exec("prepare st_view from 'select SQL_CALC_FOUND_ROWS id from fr_v_rand_nested order by id limit 1'");
    tk.must_query("execute st_view").check(["1"]);
    tk.must_query("show warnings").check_empty();
    tk.must_query("select found_rows()").check(["1"]);
    tk.must_exec("set tidb_enable_noop_functions=WARN");
    for _ in 0..2 {
        tk.must_query("execute st_view").check(["1"]);
        tk.must_query("show warnings").check([NOOP_WARN]);
        tk.must_query("select found_rows()").check(["1"]);
    }
    tk.must_exec("set tidb_enable_noop_functions=OFF");
    tk.must_get_err_code("execute st_view", 1235);
    // A volatile view referenced only in outer ORDER BY is expanded during the
    // data branch (the count drops ORDER BY) and must also fall back cleanly.
    let order_by_view_sql = "select SQL_CALC_FOUND_ROWS t.id from fr_t t order by (select v.id from fr_v_rand_nested v where v.id = t.id limit 1), t.id limit 1";
    tk.must_get_err_code(order_by_view_sql, 1235);
    for mode in ["ON", "WARN"] {
        tk.must_exec(&format!("set tidb_enable_noop_functions={mode}"));
        tk.must_query(order_by_view_sql).check(["1"]);
        check_noop_warnings(tk, mode);
        tk.must_query("select found_rows()").check(["1"]);
    }
    // A non-correlated scalar or EXISTS subquery over a side-effecting view
    // evaluates only once when falling back to noop (and zero times when OFF).
    tk.must_exec("create sequence fr_seq");
    tk.must_exec("create view fr_v_seq as select nextval(fr_seq) as n");
    tk.must_exec(
        "create view fr_v_seq_exists as select 1 as ok from dual where nextval(fr_seq) > 0",
    );
    tk.must_exec("set tidb_enable_noop_functions=OFF");
    tk.must_get_err_code("select SQL_CALC_FOUND_ROWS (select n from fr_v_seq)", 1235);
    tk.must_get_err_code("select SQL_CALC_FOUND_ROWS 1 from fr_t where exists (select 1 from fr_v_seq_exists) limit 1", 1235);
    tk.must_exec("set tidb_enable_noop_functions=ON");
    tk.must_query("select SQL_CALC_FOUND_ROWS (select n from fr_v_seq)")
        .check(["1"]);
    tk.must_query("show warnings").check_empty();
    tk.must_query("select found_rows()").check(["1"]);
    tk.must_query("select SQL_CALC_FOUND_ROWS 1 from fr_t where exists (select 1 from fr_v_seq_exists) order by id limit 1").check(["1"]);
    tk.must_query("show warnings").check_empty();
    tk.must_query("select found_rows()").check(["1"]);
    tk.must_exec("set tidb_enable_noop_functions=WARN");
    tk.must_query("select SQL_CALC_FOUND_ROWS (select n from fr_v_seq)")
        .check(["3"]);
    tk.must_query("show warnings").check([NOOP_WARN]);
    tk.must_query("select found_rows()").check(["1"]);
    tk.must_query("select SQL_CALC_FOUND_ROWS 1 from fr_t where exists (select 1 from fr_v_seq_exists) order by id limit 1").check(["1"]);
    tk.must_query("show warnings").check([NOOP_WARN]);
    tk.must_query("select found_rows()").check(["1"]);
    tk.must_query("select nextval(fr_seq)").check(["5"]);
    // Replacing the view with a repeatable definition restores native
    // counting in both OFF and ON modes.
    tk.must_exec("create or replace view fr_v_rand as select id from fr_t");
    for mode in ["OFF", "ON"] {
        tk.must_exec(&format!("set tidb_enable_noop_functions={mode}"));
        tk.must_query("execute st_view").check(["1"]);
        tk.must_query("show warnings").check_empty();
        tk.must_query("select found_rows()").check(["4"]);
    }
}

/// Go `TestFoundRowsAfterShowAndExplain` (`select_test.go`). The `EXPLAIN FOR
/// CONNECTION` entry needs Go's `MockSessionManager` and is not ported.
#[test]
fn test_found_rows_after_show_and_explain() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int)");
    tk.must_exec("insert into t values (1), (2), (2)");
    // found rows after explain
    {
        let mut tk = tk.new_tk();
        tk.must_exec("use test");
        for sql in [
            "explain select * from t limit 1",
            "describe select * from t limit 1",
        ] {
            tk.must_query("select * from t");
            tk.must_query(sql);
            tk.must_query("select found_rows()").check(["3"]);
        }
        tk.must_query("select * from t");
        tk.must_query("describe t");
        tk.must_query("select found_rows()").check(["1"]);
        tk.must_exec("prepare explain_found_rows from 'explain select * from t limit 1'");
        for _ in 0..2 {
            tk.must_query("select * from t");
            tk.must_query("execute explain_found_rows");
            tk.must_query("select found_rows()").check(["3"]);
        }
        tk.must_exec("deallocate prepare explain_found_rows");
    }
    // found rows after show
    {
        let mut tk = tk.new_tk();
        tk.must_exec("use test");
        tk.must_exec("create view found_rows_view as select a from t");
        tk.must_exec("create sequence found_rows_seq");
        tk.must_exec("create placement policy found_rows_policy followers=1");
        tk.must_exec("create user 'found_rows_show'@'localhost'");
        let cases = [
            ("show warnings", true),
            ("show errors", true),
            ("show create table t", true),
            ("show create view found_rows_view", true),
            ("show create sequence found_rows_seq", true),
            ("show create placement policy found_rows_policy", true),
            ("show create resource group default", true),
            ("show create database test", true),
            ("show create user 'found_rows_show'@'localhost'", true),
            ("show grants for 'found_rows_show'@'localhost'", true),
            ("show privileges", true),
            ("show profiles", true),
            ("show master status", true),
            ("show binary log status", true),
            ("show processlist", true),
            ("show session_states", true),
            ("show count(*) warnings", false),
            ("show count(*) errors", false),
            ("show tables like 't'", false),
            ("show columns from t", false),
            ("show variables like 'autocommit'", false),
            ("show status like 'Threads_connected'", false),
            ("show engines", false),
            ("show plugins", false),
        ];
        for (query, preserve) in cases {
            let mut tk = tk.new_tk();
            tk.must_exec("use test");
            tk.must_query("select * from t")
                .sort()
                .check(["1", "2", "2"]);
            let rows = tk.must_query(query).rows().len();
            let expected = if preserve { 3 } else { rows };
            let found = tk.must_query("select found_rows()");
            assert_eq!(found.rows(), [vec![expected.to_string()]], "{query}");
            // Reading FOUND_ROWS() itself is a one-row SELECT, even after a preserving SHOW.
            tk.must_query("select found_rows()").check(["1"]);
        }
        // Nonempty diagnostics preserve both the previous count and the warning area.
        tk.must_query("select if(a=1, cast('bad' as signed), a) from t");
        assert_eq!(tk.must_query("show warnings").rows().len(), 1);
        tk.must_query("select found_rows()").check(["3"]);
        tk.must_query("select if(a=1, cast('bad' as signed), a) from t");
        assert_eq!(tk.must_query("show warnings").rows().len(), 1);
        tk.must_query("show count(*) warnings").check(["1"]);
        tk.must_query("select found_rows()").check(["1"]);
        // EXECUTE must classify the prepared SHOW, rather than the ExecuteStmt wrapper.
        tk.must_exec("prepare show_found_rows from 'show create table t'");
        for _ in 0..2 {
            tk.must_query("select * from t");
            tk.must_query("execute show_found_rows");
            tk.must_query("select found_rows()").check(["3"]);
        }
        tk.must_exec("deallocate prepare show_found_rows");
        tk.must_exec("drop user 'found_rows_show'@'localhost'");
    }
    // mysql tester warning polling
    {
        let mut tk = tk.new_tk();
        tk.must_exec("use test");
        tk.must_query("select count(*) from t").check(["3"]);
        tk.must_query("show warnings").check_empty();
        tk.must_query("select found_rows()").check(["1"]);
        tk.must_query("select count(*) from t limit 2,3")
            .check_empty();
        tk.must_query("show warnings").check_empty();
        tk.must_query("select found_rows()").check(["0"]);
        tk.must_exec("prepare stmt from 'select found_rows()'");
        for expected in ["0", "1"] {
            tk.must_query(&format!("select a from t where a = {expected}"));
            tk.must_query("show warnings").check_empty();
            tk.must_query("execute stmt").check([expected]);
            tk.must_query("show warnings").check_empty();
            tk.must_query("execute stmt").check(["1"]);
        }
        tk.must_exec("deallocate prepare stmt");
    }
}

/// Go `TestSQLCalcFoundRowsCTE`'s cases and `count-recursion-error`.
#[test]
fn test_sql_calc_found_rows_cte() {
    let mut setup = TestKit::new();
    setup.must_exec("use test");
    setup.must_exec("create table cte_probe(id int primary key,x int)");
    setup.must_exec("insert into cte_probe values(1,1),(2,1),(3,2),(4,2)");
    let cases: &[(&str, &str, &[&str], &str, bool)] = &[
        ("inline", "with c as (select id from cte_probe where id<=3) select SQL_CALC_FOUND_ROWS id from c order by id limit 1", &["1"], "3", false),
        ("inline-internal-limit", "with c as (select id from cte_probe order by id limit 2) select SQL_CALC_FOUND_ROWS id from c order by id limit 1", &["1"], "2", false),
        ("nested-definitions", "with c as (select id from cte_probe where id<=3),d as (select id from c where id>=2) select SQL_CALC_FOUND_ROWS id from d order by id limit 1", &["2"], "2", false),
        ("grouped", "with c as (select x,count(*) as n from cte_probe group by x) select SQL_CALC_FOUND_ROWS x from c where n>=2 order by x limit 1", &["1"], "2", false),
        ("materialized-reused", "with c as (select id from cte_probe where id<=3) select SQL_CALC_FOUND_ROWS a.id,b.id from c a join c b on a.id<b.id order by a.id,b.id limit 1", &["1 2"], "3", true),
        ("materialized-internal-limit", "with c as (select id from cte_probe order by id limit 3) select SQL_CALC_FOUND_ROWS a.id,b.id from c a join c b on a.id<b.id order by a.id,b.id limit 1", &["1 2"], "3", true),
        ("recursive", "with recursive c(n) as (select 1 union all select n+1 from c where n<5) select SQL_CALC_FOUND_ROWS n from c order by n limit 2", &["1", "2"], "5", true),
        ("recursive-internal-limit", "with recursive c(n) as (select 1 union all select n+1 from c limit 3) select SQL_CALC_FOUND_ROWS n from c order by n limit 1", &["1"], "3", true),
        ("materialized-empty-page", "with c as (select id from cte_probe where id<=3) select SQL_CALC_FOUND_ROWS a.id,b.id from c a join c b on a.id<b.id order by a.id,b.id limit 20,1", &[], "3", true),
        ("recursive-limit-zero", "with recursive c(n) as (select 1 union all select n+1 from c where n<5) select SQL_CALC_FOUND_ROWS n from c limit 0", &[], "5", true),
    ];
    for (name, sql, rows, total, materialized) in cases {
        let mut tk = setup.new_tk();
        tk.must_exec("use test");
        tk.must_exec("set tidb_opt_force_inline_cte=OFF");
        let plain = sql.replacen("SQL_CALC_FOUND_ROWS ", "", 1);
        let joined =
            |result: &[Vec<String>]| result.iter().map(|row| row.join(" ")).collect::<Vec<_>>();
        assert_eq!(
            joined(tk.must_query(&plain).rows()),
            rows.to_vec(),
            "{name}"
        );
        assert_eq!(joined(tk.must_query(sql).rows()), rows.to_vec(), "{name}");
        tk.must_query("select found_rows()").check([*total]);
        if *materialized {
            let plan = format!("{:?}", tk.must_query(&format!("explain {sql}")).rows());
            assert!(plan.contains("CTEFullScan"), "{name}: {plan}");
        }
    }
    // count-recursion-error
    let mut tk = setup.new_tk();
    tk.must_exec("use test");
    tk.must_exec("set cte_max_recursion_depth=2");
    let sql = "with recursive c(n) as (select 1 union all select n+1 from c where n<5) select SQL_CALC_FOUND_ROWS n from c limit 0";
    // LIMIT 0 skips the data branch; only the count can hit the recursion limit.
    let err = tk.must_exec_to_err(sql);
    assert!(err.to_string().contains("Recursive query aborted"), "{err}");
    tk.must_query("select 1");
    tk.must_query("select found_rows()").check(["1"]);
    tk.must_exec("set cte_max_recursion_depth=1000");
    tk.must_query(sql).check_empty();
    tk.must_query("select found_rows()").check(["5"]);
}

/// Go `TestSQLCalcFoundRowsCTEPlanCache` with the session plan cache (the
/// instance-cache half needs Go's context switch).
#[test]
fn test_sql_calc_found_rows_cte_plan_cache() {
    let mut setup = TestKit::new();
    setup.must_exec("use test");
    setup.must_exec("create table cte_cache_probe(id int primary key)");
    setup.must_exec("insert into cte_cache_probe values(1),(2),(3),(4)");
    let cases: &[(&str, &str, &[&str], &[&str], &str, &str)] = &[
        ("inline", "with c as (select id from cte_cache_probe where id>=?) select SQL_CALC_FOUND_ROWS id from c order by id limit 1", &["2"], &["3"], "3", "2"),
        ("materialized", "with c as (select id from cte_cache_probe where id>=?) select SQL_CALC_FOUND_ROWS a.id,b.id from c a join c b on a.id<b.id order by a.id,b.id limit 1", &["2 3"], &["3 4"], "3", "1"),
        ("recursive", "with recursive c(n) as (select 1 union all select n+1 from c where n<?) select SQL_CALC_FOUND_ROWS n from c order by n desc limit 1", &["2"], &["3"], "2", "3"),
    ];
    for (name, sql, rows2, rows3, total2, total3) in cases {
        let mut tk = setup.new_tk();
        tk.must_exec("use test");
        tk.must_exec("set tidb_enable_prepared_plan_cache=ON");
        tk.must_exec("set tidb_enable_plan_cache_for_subquery=ON");
        tk.must_exec("set tidb_opt_force_inline_cte=OFF");
        tk.must_exec(&format!(
            "prepare plain from '{}'",
            sql.replacen("SQL_CALC_FOUND_ROWS ", "", 1)
        ));
        tk.must_exec(&format!("prepare counted from '{sql}'"));
        for value in [2, 2, 3, 3] {
            // Go skips this one: materialized CTE parameter rebinding is
            // blocked by #73112, including ordinary SELECT.
            if *name == "materialized" && value == 3 {
                continue;
            }
            tk.must_exec(&format!("set @v={value}"));
            let (rows, total) = if value == 3 {
                (rows3, total3)
            } else {
                (rows2, total2)
            };
            let joined =
                |result: &[Vec<String>]| result.iter().map(|row| row.join(" ")).collect::<Vec<_>>();
            let plain_rows = joined(tk.must_query("execute plain using @v").rows());
            let plain_hit = tk.must_query("select @@last_plan_from_cache").rows()[0][0].clone();
            let counted_rows = joined(tk.must_query("execute counted using @v").rows());
            let actual = tk
                .must_query("select found_rows(),@@last_plan_from_cache")
                .rows()
                .to_vec();
            assert_eq!(plain_rows, rows.to_vec(), "{name} {value}");
            assert_eq!(counted_rows, rows.to_vec(), "{name} {value}");
            assert_eq!(&actual[0][0], total, "{name} {value}");
            assert_eq!(
                actual[0][1], plain_hit,
                "{name} {value}: SQL_CALC_FOUND_ROWS must not reduce cache eligibility"
            );
        }
    }
}

/// Go `PlanBuilder.Init` reads the session's variables for every build,
/// PREPARE's included: a FULL OUTER JOIN is refused at PREPARE while
/// `tidb_enable_full_outer_join` is off and prepared once it is on
/// (gorun-master). (The privilege visit-info build, whose errors
/// `required_table_privileges` ignores, initializes the same way.)
#[test]
fn prepare_builds_with_the_sessions_planner_variables() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table a(x int)");
    tk.must_exec("create table b(x int)");
    tk.must_exec("set tidb_enable_full_outer_join=OFF");
    tk.must_exec_to_err("prepare s1 from 'select * from a full outer join b on a.x=b.x'");
    tk.must_exec("set tidb_enable_full_outer_join=ON");
    tk.must_exec("prepare s2 from 'select * from a full outer join b on a.x=b.x'");
}

/// Go master 72f98c5258b (`sessionctx/setvar`): `tidb_paging_size_bytes` is
/// a GLOBAL-only budget. A session SET is refused with 1229, a SET_VAR hint
/// cannot overlay it (3637, then 1229 from each of the statement's passes),
/// and every session reads the global value.
#[test]
fn tidb_paging_size_bytes_is_global_only() {
    let mut tk = TestKit::new();
    tk.must_exec("set global tidb_paging_size_bytes=4194304");
    tk.must_query("select @@global.tidb_paging_size_bytes, @@tidb_paging_size_bytes")
        .check(["4194304 4194304"]);
    tk.must_get_err_code("set session tidb_paging_size_bytes=0", 1229);
    tk.must_get_err_code("set @@tidb_paging_size_bytes=0", 1229);
    tk.must_query("select /*+ set_var(tidb_paging_size_bytes=1048576) */ @@tidb_paging_size_bytes")
        .check(["4194304"]);
    let warnings: Vec<String> = tk
        .must_query("show warnings")
        .rows()
        .iter()
        .map(|row| row[1].clone())
        .collect();
    assert_eq!(warnings, ["3637", "1229", "1229"]);
    tk.must_exec("set global tidb_paging_size_bytes=default");
    tk.must_query("select @@tidb_paging_size_bytes")
        .check(["0"]);
}
