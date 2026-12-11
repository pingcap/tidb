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

//! Go `TestGeneratedColumnWeekModeSessionVars` (3189a0ef128): every
//! submitted DDL job records the session's `default_week_format` in
//! `Job.SessionVars` (`DoDDLJobWrapper`'s `AddSystemVars`), read here from
//! the history job's JSON as Go reads `GetHistoryDDLJob`.

use crate::support::testkit::TestKit;

/// The latest history job's `(query, session_vars)`.
fn latest_job(tk: &mut TestKit) -> (String, String) {
    let rows = tk
        .must_query(
            "select json_unquote(json_extract(convert(job_meta using utf8mb4), '$.query')), \
             json_extract(convert(job_meta using utf8mb4), '$.session_vars') \
             from mysql.tidb_ddl_history order by job_id desc limit 1",
        )
        .rows()
        .to_vec();
    (rows[0][0].clone(), rows[0][1].clone())
}

fn check_job(tk: &mut TestKit, query: &str, mode: &str) {
    let (job_query, session_vars) = latest_job(tk);
    assert_eq!(job_query, query);
    assert!(
        session_vars.contains(&format!(r#""default_week_format": "{mode}""#)),
        "{query}: {session_vars}"
    );
}

fn generated_texts(tk: &mut TestKit) -> Vec<(String, String)> {
    tk.must_query(
        "select column_name, generation_expression from information_schema.columns \
         where table_schema = 'test' and table_name = 't' and generation_expression != '' order by ordinal_position",
    )
    .rows()
    .iter()
    .map(|row| (row[0].clone(), row[1].clone()))
    .collect()
}

#[test]
fn prepared_statement_reuse_records_each_execution_mode() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    let query = "create table t(d date, w int as (week(d)))";
    tk.must_exec("set default_week_format=0");
    tk.must_exec(&format!("prepare week_ddl from '{query}'"));
    for mode in ["3", "0"] {
        tk.must_exec("drop table if exists t");
        tk.must_exec(&format!("set default_week_format={mode}"));
        tk.must_exec("execute week_ddl");
        check_job(&mut tk, query, mode);
        assert_eq!(
            generated_texts(&mut tk),
            [("w".to_owned(), format!("week(`d`, {mode})"))]
        );
    }
    tk.must_exec("deallocate prepare week_ddl");
}

#[test]
fn every_generated_week_ddl_records_the_session_mode() {
    // Go sets `Experimental.AllowsExpressionIndex` (nextest runs each test in
    // its own process).
    let mut config = (*tidb_config::config_tree::config::get_global_config()).clone();
    config.experimental.allows_expression_index = true;
    tidb_config::config_tree::config::store_global_config(config);
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    for (setup, ddl) in [
        ("", "create table t(d date, w int as (week(d)), key idx(w))"),
        ("", "create table t(d date, w int as (week(d)) stored)"),
        ("create table t(d date)", "alter table t add column w int as (week(d))"),
        ("create table t(d date, w int as (dayofmonth(d)))", "alter table t modify column w int as (week(d))"),
        ("create table t(d date, old_w int as (dayofmonth(d)))", "alter table t change column old_w w int as (week(d))"),
        ("", "create table t(d date, key idx((week(d))))"),
        ("create table t(d date)", "alter table t add index idx((week(d)))"),
        ("create table t(d date)", "create index idx on t((week(d)))"),
        (
            "create table t(d date)",
            "alter table t add column w int as (week(d)), add column explicit_w int as (week(d,0)), add index idx((week(d)))",
        ),
        ("", "CREATE TABLE t(d date, w int AS (WEEK(d /* ) */)), tag varchar(20) DEFAULT 'week(d)')"),
    ] {
        for mode in ["0", "3"] {
            tk.must_exec("drop table if exists t");
            tk.must_exec(&format!("set default_week_format={mode}"));
            if !setup.is_empty() {
                tk.must_exec(setup);
            }
            tk.must_exec(ddl);
            check_job(&mut tk, ddl, mode);
            for (name, expression) in generated_texts(&mut tk) {
                if name.starts_with("_v$") {
                    continue;
                }
                let expected = if name == "explicit_w" { "0" } else { mode };
                assert_eq!(expression, format!("week(`d`, {expected})"), "{ddl} / {mode}: {name}");
            }
        }
    }
}
