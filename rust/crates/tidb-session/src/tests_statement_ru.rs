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

//! Statement RU through the session's terminal (Go
//! `statement_ru_plan_walk_integration_test.go`, which like these runs only
//! under the NextGen kernel: `--features tidb-config-kerneltype/nextgen`).

use crate::Session;

fn run(session: &mut Session, sql: &str) {
    session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
}

/// Go `statement_ru_test.go`'s setup: the RU formulas until the guard drops.
struct FormulaGuard(Option<std::sync::Arc<tidb_resourcegroup_ruv2::CompiledFormula>>);

fn use_formula(formula: &tidb_config::config_tree::sections::RuFormula) -> FormulaGuard {
    let calculator = std::sync::Arc::new(formula.compile().unwrap());
    FormulaGuard(tidb_executor::statement_ru_calculator::set_statement_ru_formula_calculator(Some(calculator)))
}

impl Drop for FormulaGuard {
    fn drop(&mut self) {
        tidb_executor::statement_ru_calculator::set_statement_ru_formula_calculator(self.0.take());
    }
}

/// Every unit counting once, and ten times on TiFlash.
fn unit_formula() -> tidb_config::config_tree::sections::RuFormula {
    let units = "(cpuwork + scanbyte + netbyte + frontendcompilebyte + hashstaterow + joinoutputrow \
                 + writestatement + operatornum + writekey + writebyte)";
    tidb_config::config_tree::sections::RuFormula {
        total_ru: "tidbRU + tikvRU + tiflashRU".to_owned(),
        tidb_ru: units.to_owned(),
        tikv_ru: units.to_owned(),
        tiflash_ru: format!("{units} * 10"),
    }
}

/// The statement RU the last statement left in `LastQueryInfo`.
fn last_statement_ru(session: &Session) -> f64 {
    session.vars.last_query_info.ru_v2_consumption
}

// Go `TestStatementRU*`: a finished read, write and COMMIT each reach the
// terminal with their RU.
#[test]
fn statement_ru_reaches_the_terminal_for_reads_writes_and_commit() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Go: "statement RU collection requires NextGen".
        return;
    }
    let _formula = use_formula(&unit_formula());
    let mut session = Session::new();
    run(&mut session, "create table t (a int primary key, b int, key idx_b (b))");

    let total_before = tidb_metrics::ru_v2::RUV2_TOTAL.get();
    run(&mut session, "insert into t values (1, 10), (2, 20), (3, 30)");
    let insert_ru = last_statement_ru(&session);
    assert!(insert_ru > 0.0, "insert {insert_ru}");

    run(&mut session, "select * from t where b > 5");
    let select_ru = last_statement_ru(&session);
    assert!(select_ru > 0.0, "select {select_ru}");
    assert!(tidb_metrics::ru_v2::RUV2_TOTAL.get() >= total_before + insert_ru + select_ru - 1e-9);

    // Go: UniStore Get responses carry no scan details, so a point lookup's
    // scan evidence is incomplete and its RU is not calculated...
    run(&mut session, "select * from t where a = 2");
    assert_eq!(last_statement_ru(&session), 0.0, "point get without scan details");
    // ...until the response hook supplies them (Go
    // TestStatementRUWrappedStatements' `responseHook`).
    session.set_store_response_hook(Some(std::sync::Arc::new(|_, response| {
        if let Some(get) = response.downcast_mut::<tikv_client::proto::kvrpcpb::GetResponse>() {
            get.exec_details_v2 = Some(Box::new(tikv_client::proto::kvrpcpb::ExecDetailsV2 {
                scan_detail_v2: Some(tikv_client::proto::kvrpcpb::ScanDetailV2 {
                    total_versions: 2,
                    processed_versions: 1,
                    processed_versions_size: 37,
                    ..Default::default()
                }),
                ..Default::default()
            }));
        }
    })));
    run(&mut session, "select * from t where a = 2");
    let point_ru = last_statement_ru(&session);
    session.set_store_response_hook(None);
    assert!(point_ru > 0.0, "point get {point_ru}");

    run(&mut session, "begin");
    run(&mut session, "update t set b = b + 1 where a = 1");
    run(&mut session, "commit");

    // Go TestStatementRUWrappedStatements "prepared analyze": ANALYZE is
    // eligible and reports under its own statement type.
    let analyze_before = tidb_metrics::ru_v2::RUV2_BY_SQL_TYPE.with_label_values(&["analyze"]).get();
    run(&mut session, "analyze table t");
    assert!(tidb_metrics::ru_v2::RUV2_BY_SQL_TYPE.with_label_values(&["analyze"]).get() > analyze_before);

    // The explicit transaction's write units are accounted on COMMIT.
    let commit_before = tidb_metrics::ru_v2::RUV2_BY_SQL_TYPE.with_label_values(&["commit"]).get();
    run(&mut session, "begin");
    run(&mut session, "update t set b = b + 1 where a = 2");
    run(&mut session, "commit");
    assert!(tidb_metrics::ru_v2::RUV2_BY_SQL_TYPE.with_label_values(&["commit"]).get() > commit_before);
}

/// Go `handleNoDelayExecutor` records the end of ANALYZE's executor, whatever
/// ran before it in the session.
#[test]
fn a_first_analyze_reports_its_statement_ru() {
    if !tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let _formula = use_formula(&unit_formula());
    let mut session = Session::new();
    run(&mut session, "create table t (a int primary key, b int, key idx_b (b))");
    let analyzed = || tidb_metrics::ru_v2::RUV2_BY_SQL_TYPE.with_label_values(&["analyze"]).get();
    let before = analyzed();
    run(&mut session, "analyze table t");
    assert!(analyzed() > before);
}

/// A write over a cached plan completes in its only Next as one over a fresh
/// plan does (Go `handleNoDelayExecutor`), so each execution reports its RU.
#[test]
fn a_write_from_the_plan_cache_reports_its_statement_ru() {
    if !tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let _formula = use_formula(&unit_formula());
    let mut session = Session::new();
    run(&mut session, "create table t (a int primary key, b int, key idx_b (b))");
    run(&mut session, "prepare w1 from 'insert into t values (?, ?)'");
    run(&mut session, "prepare w2 from 'update t set b = b + ? where b > 0'");
    run(&mut session, "prepare w3 from 'delete from t where b > ?'");
    for (statement, cached, params) in [
        ("w1", false, "@a, @a"),
        ("w1", true, "@b, @b"),
        ("w2", false, "@a"),
        ("w2", true, "@b"),
        ("w3", false, "@c"),
        ("w3", true, "@d"),
    ] {
        run(&mut session, "set @a = 1, @b = 2, @c = 4, @d = 0");
        run(&mut session, &format!("execute {statement} using {params}"));
        assert_eq!(session.vars.found_in_plan_cache, cached, "{statement} {params}");
        assert!(last_statement_ru(&session) > 0.0, "{statement} {params}");
    }
}

/// Go `TestTTLJobRUAttribution`'s counters: a TTL job's restricted statement
/// adds its RU to the total and to the TTL counter; without a job, or from
/// another internal source, it adds to neither.
#[test]
fn a_ttl_jobs_statements_count_as_statement_ru() {
    if !tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let _formula = use_formula(&unit_formula());
    let mut session = Session::new();
    run(&mut session, "create table ttl_ru (id int primary key, v int)");
    run(&mut session, "insert into ttl_ru values (1, 10), (2, 20)");
    session.set_restricted_sql(true);
    let counters = || (tidb_metrics::ru_v2::RUV2_TOTAL.get(), tidb_metrics::ru_v2::RUV2_TTL_TOTAL.get());
    for (source, job_id, sql, counted) in [
        (tidb_kv::INTERNAL_TXN_TTL, "", "select * from ttl_ru", false),
        (tidb_kv::INTERNAL_TXN_OTHERS, "job-1", "select * from ttl_ru", false),
        (tidb_kv::INTERNAL_TXN_TTL, "job-1", "select * from ttl_ru", true),
        (tidb_kv::INTERNAL_TXN_TTL, "job-1", "delete from ttl_ru where id = 1", true),
    ] {
        session.set_internal_request_source(source);
        session.vars.ttl_job_id = job_id.to_owned();
        let before = counters();
        run(&mut session, sql);
        let after = counters();
        let (total, ttl) = (after.0 - before.0, after.1 - before.1);
        assert_eq!(total > 0.0, counted, "{source} {job_id:?} {sql}: {total}");
        assert!((total - ttl).abs() < 1e-9, "{source} {job_id:?} {sql}: {total} {ttl}");
    }
}

/// Go `tests/integrationtest/r/executor/ru_write_units.result`: the
/// replay cannot compare EXPLAIN ANALYZE rows, so the RU rows are pinned
/// here: the recorded ones, zero under the default formulas, and those of
/// the unit formula Go's tests use.
#[test]
fn explain_analyze_ru_format_matches_go_recording() {
    let default_formula = use_formula(&tidb_config::config_tree::sections::RuFormula::default());
    let mut session = Session::new();
    let rows = |session: &mut Session, sql: &str| -> Vec<String> {
        let (columns, rows) = crate::tests_support::query_rows(session, sql);
        assert_eq!(columns, ["id", "task", "actRows", "selfRU", "cumRU", "cumRU%", "detail"], "{sql}");
        rows.iter()
            .map(|row| {
                row.iter().map(crate::tests_support::cell_text).collect::<Vec<_>>().join("\t")
            })
            .collect()
    };
    assert_eq!(
        rows(&mut session, "explain analyze format='ru' select 1"),
        ["Projection_3\troot\t1\t0.00\t0.00\t0.00%\t", "\u{2514}\u{2500}TableDual_4\troot\t1\t0.00\t0.00\t0.00%\t"]
    );
    // Without a formula (Go's nil calculator) the RU fields are blank.
    drop(default_formula);
    assert_eq!(
        rows(&mut session, "explain analyze format='ru' select 1"),
        ["Projection_3\troot\t1\t\t\t\t", "\u{2514}\u{2500}TableDual_4\troot\t1\t\t\t\t"]
    );
    let _formula = use_formula(&unit_formula());
    run(&mut session, "create table ru_write_units (id int primary key, v varchar(10000))");
    for (sql, want) in [
        (
            "explain analyze format='ru' select 1",
            &["Projection_3\troot\t1\t10.00\t11.00\t100.00%\t", "\u{2514}\u{2500}TableDual_4\troot\t1\t1.00\t1.00\t9.09%\t"][..],
        ),
        (
            "explain analyze format='ru' insert into ru_write_units values (1, repeat('x', 10000))",
            &["Insert_1\troot\t0\t10090.00\t10090.00\t100.00%\t"][..],
        ),
        (
            "explain analyze format='ru' update ru_write_units set v = 'short' where id = 1",
            &["Update_3\troot\t0\t87.00\t88.00\t100.00%\t", "\u{2514}\u{2500}Point_Get_1\troot\t1\t1.00\t1.00\t1.14%\t"][..],
        ),
        (
            "explain analyze format='ru' delete from ru_write_units where id = 1",
            &["Delete_2\troot\t0\t66.00\t67.00\t100.00%\t", "\u{2514}\u{2500}Point_Get_1\troot\t1\t1.00\t1.00\t1.49%\t"][..],
        ),
        (
            "explain analyze format='ru' update ru_write_units set v = 'none' where id = 99",
            // NextGen's autocommit write is pessimistic: the missing row's
            // key is locked, and its LOCK record is a write.
            if tidb_config_kerneltype::is_next_gen() {
                &["Update_3\troot\t0\t72.00\t73.00\t100.00%\t", "\u{2514}\u{2500}Point_Get_1\troot\t0\t1.00\t1.00\t1.37%\t"][..]
            } else {
                &["Update_3\troot\t0\t52.00\t53.00\t100.00%\t", "\u{2514}\u{2500}Point_Get_1\troot\t0\t1.00\t1.00\t1.89%\t"][..]
            },
        ),
    ] {
        assert_eq!(rows(&mut session, sql), want, "{sql}");
    }
    // An explicit transaction's write payload is not committed yet.
    run(&mut session, "begin");
    assert_eq!(
        rows(&mut session, "explain analyze format='ru' insert into ru_write_units values (2, 'explicit')"),
        ["Insert_1\troot\t0\t46.00\t46.00\t100.00%\t"]
    );
    run(&mut session, "commit");
    // Go `buildExplainPlan`.
    let error = session.run("explain format='ru' select 1").unwrap_err();
    assert!(
        format!("{error:?}").contains("'explain format=ru' cannot work without 'analyze', please use 'explain analyze format=ru'"),
        "{error:?}"
    );
}

/// The rows a join's `ON` clause accepted are its `joinoutputrow` units (Go
/// `registerJoinedRowsRuntimeStats`), under each of the root join operators.
/// The figures are Go master's.
#[test]
fn a_joins_accepted_pairs_are_its_output_units() {
    let _formula = use_formula(&tidb_config::config_tree::sections::RuFormula {
        total_ru: "tidbRU + tikvRU + tiflashRU".to_owned(),
        tidb_ru: "joinoutputrow".to_owned(),
        tikv_ru: "joinoutputrow".to_owned(),
        tiflash_ru: "joinoutputrow".to_owned(),
    });
    let mut session = Session::new();
    run(&mut session, "create table mj1 (a int primary key, b int)");
    run(&mut session, "create table mj2 (a int, b int, key(a))");
    run(&mut session, "insert into mj1 values (1,1),(2,2),(3,3),(4,4)");
    run(&mut session, "insert into mj2 values (1,1),(1,2),(2,3),(2,4),(3,5),(9,9)");
    run(&mut session, "set tidb_hash_join_version = 'legacy'");
    for (sql, want) in [
        (
            "select /*+ MERGE_JOIN(mj1, mj2) */ * from mj1 join mj2 on mj1.a = mj2.a",
            ("MergeJoin", "5", "5.00"),
        ),
        (
            "select /*+ MERGE_JOIN(mj1, mj2) */ * from mj1 left join mj2 on mj1.a = mj2.a and mj1.b + mj2.b > 4",
            ("MergeJoin", "5", "5.00"),
        ),
        (
            "select /*+ MERGE_JOIN(mj1, mj2) */ * from mj1 where a in (select a from mj2 where mj2.b > 1)",
            ("MergeJoin", "3", "3.00"),
        ),
        // The version 1 hash join, by the setting or by the join's shape.
        ("select /*+ HASH_JOIN(mj1, mj2) */ * from mj1 join mj2 on mj1.a = mj2.a", ("HashJoin", "5", "5.00")),
        (
            "select /*+ HASH_JOIN(mj1, mj2) */ * from mj1 left join mj2 on mj1.a = mj2.a and mj1.b + mj2.b > 4",
            ("HashJoin", "5", "5.00"),
        ),
        ("select * from mj1 join mj2 on mj1.a < mj2.a", ("HashJoin", "8", "24.00")),
        ("select * from mj1 where a not in (select a from mj2)", ("HashJoin", "1", "3.00")),
    ] {
        let (_, rows) =
            crate::tests_support::query_rows(&mut session, &format!("explain analyze format='ru' {sql}"));
        let rows: Vec<Vec<String>> =
            rows.iter().map(|row| row.iter().map(crate::tests_support::cell_text).collect()).collect();
        let join = rows.iter().find(|row| row[0].contains("Join_")).unwrap_or_else(|| panic!("{sql}: {rows:?}"));
        let operator = join[0].trim_start_matches(|character: char| !character.is_alphabetic());
        let operator = operator.split('_').next().unwrap();
        assert_eq!((operator, &*join[2], &*join[3]), want, "{sql}");
    }
}
