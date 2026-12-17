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

//! Go `pkg/planner/core/masking_policy_projection_test.go`: masking policies
//! applied to query results (AT RESULT), with predicates, joins, grouping and
//! set operators comparing raw values.

use super::table_mode::refusal;
use super::*;

fn text(session: &mut Session, sql: &str) -> Vec<String> {
    displayed(rows(session, sql))
        .into_iter()
        .map(|row| row.join(" "))
        .collect()
}

fn sorted(session: &mut Session, sql: &str) -> Vec<String> {
    let mut rows = text(session, sql);
    rows.sort();
    rows
}

fn run(session: &mut Session, sql: &str) {
    assert_eq!(refusal(session, sql), None, "{sql}");
}

fn refused(session: &mut Session, sql: &str) -> String {
    refusal(session, sql).unwrap_or_else(|| panic!("{sql} ran"))
}

fn open() -> (UnistoreClusterStack, Session) {
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(2131)).unwrap();
    rows(&mut session, "CREATE DATABASE IF NOT EXISTS test");
    rows(&mut session, "USE test");
    (stack, session)
}

/// Go `TestMaskingPolicyResultShapes`.
#[test]
fn masking_policy_result_shapes() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_shapes(id int primary key, c varchar(10))");
    run(&mut tk, "insert into t_shapes values (1, 'aa'), (2, 'bb'), (3, 'aa')");
    run(&mut tk, "create masking policy p_shapes on t_shapes(c) as concat('[', c, ']') enable");
    for sql in [
        "select concat(c, '-') from t_shapes limit 1",
        "select concat(c, '-') from t_shapes order by c limit 1",
        "select concat(c, '-') from t_shapes where c = 'aa' limit 1",
        "select concat(d, '-') from (select concat(c, '') as d from t_shapes) s where d = 'aa' limit 1",
    ] {
        assert_eq!(text(&mut tk, sql), ["[aa]-"], "{sql}");
    }
    assert_eq!(text(&mut tk, "select concat(c, '-') from t_shapes order by c desc limit 1"), ["[bb]-"]);
    assert_eq!(text(&mut tk, "select *, concat(c, '-') from t_shapes where id = 1 limit 1"), ["1 [aa] [aa]-"]);
    assert_eq!(
        text(&mut tk, "select concat(c, '-') as d from t_shapes having d = 'bb-' order by d limit 1"),
        ["[bb]-"]
    );
    assert_eq!(
        text(&mut tk, "with s as (select c from t_shapes) select /*+ no_merge(s) */ concat(c, '-') from s where c = 'bb' limit 1"),
        ["[bb]-"]
    );
    assert_eq!(
        text(&mut tk, "with s as (select c from t_shapes) select concat(s1.c, '-') from s s1 join s s2 on s1.c = s2.c where s1.c = 'bb' limit 1"),
        ["[bb]-"]
    );
    assert_eq!(
        text(&mut tk, "select concat(s.c, '-') from (select c from t_shapes where id = 2) s left join t_shapes t on s.c = t.c limit 1"),
        ["[bb]-"]
    );
    assert_eq!(text(&mut tk, "select max(c), min(c) from t_shapes"), ["[bb] [aa]"]);

    // ROLLUP grouping-set rows keep NULL instead of masking the raw value.
    assert_eq!(
        text(&mut tk, "select c, count(*) from t_shapes group by c with rollup order by c"),
        ["NULL 3", "[aa] 2", "[bb] 1"]
    );
    assert_eq!(
        text(&mut tk, "select c, id from t_shapes where id < 3 group by c, id with rollup order by c, id"),
        ["NULL NULL", "[aa] NULL", "[aa] 1", "[bb] NULL", "[bb] 2"]
    );
    // A NULL that is present in the data still goes through the policy.
    run(&mut tk, "create table t_rollup_null(id int primary key, c varchar(10))");
    run(&mut tk, "insert into t_rollup_null values (1, 'aa'), (2, null)");
    run(&mut tk, "create masking policy p_rollup_null on t_rollup_null(c) as ifnull(c, 'N/A') enable");
    assert_eq!(
        text(&mut tk, "select c, count(*) from t_rollup_null group by c with rollup order by grouping(c), c"),
        ["N/A 1", "aa 1", "NULL 2"]
    );

    // DISTINCT compares raw result values, even when they have the same masked display.
    run(&mut tk, "alter table t_shapes modify masking policy p_shapes set expression = mask_full(c)");
    assert_eq!(text(&mut tk, "select distinct concat(c, '-') from t_shapes order by 1 limit 2"), ["XX-", "XX-"]);
    assert_eq!(text(&mut tk, "select concat(c, '-') from t_shapes group by c having c = 'bb' limit 1"), ["XX-"]);
}

/// Go `TestMaskingPolicyUnionOrigins`.
#[test]
fn masking_policy_union_origins() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_union_origins(c varchar(10))");
    run(&mut tk, "insert into t_union_origins values ('aa'), ('bb')");
    run(&mut tk, "create masking policy p_union_origins on t_union_origins(c) as mask_full(c) enable");
    run(&mut tk, "create table t_other_origins(c varchar(10))");
    run(&mut tk, "insert into t_other_origins values ('cc')");
    run(&mut tk, "create masking policy p_other_origins on t_other_origins(c) as concat('[', c, ']') enable");
    for sql in [
        "select 'public' as c union all select c from t_union_origins",
        "select c from t_union_origins union all select 'public'",
        "select 'public' as c union select c from t_union_origins",
        "select c from t_union_origins union select c from t_other_origins",
        "select c from t_union_origins union select concat(c, '-') from t_union_origins",
        "select c from (select 'public' as c union all select c from t_union_origins) s",
        "with s as (select 'public' as c union all select c from t_union_origins) select s1.c from s s1 join s s2 on s1.c = s2.c",
    ] {
        let error = refused(&mut tk, sql);
        assert!(error.contains("masking policy cannot be preserved through UNION"), "{sql}: {error}");
    }
    assert_eq!(text(&mut tk, "select c from t_union_origins union select c from t_union_origins"), ["XX", "XX"]);
    assert_eq!(text(&mut tk, "select c from t_union_origins intersect select 'bb'"), ["XX"]);
    assert_eq!(text(&mut tk, "select c from t_union_origins except select 'bb'"), ["XX"]);
    assert_eq!(text(&mut tk, "select 'bb' intersect select c from t_union_origins"), ["bb"]);
    assert_eq!(
        text(&mut tk, "select count(*) from (select 'public' as c union all select c from t_union_origins) s"),
        ["3"]
    );
    run(&mut tk, "alter table t_union_origins disable masking policy p_union_origins");
    assert_eq!(
        sorted(&mut tk, "select 'public' as c union all select c from t_union_origins"),
        ["aa", "bb", "public"]
    );
}

/// Go `TestMaskingPolicyProjection`.
#[test]
fn masking_policy_projection() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t(id int primary key, c varchar(10))");
    run(&mut tk, "insert into t values (1, 'a'), (2, 'b')");
    run(&mut tk, "create masking policy p on t(c) as concat(c, 'x') enable");
    assert_eq!(text(&mut tk, "select c from t order by id"), ["ax", "bx"]);
    assert_eq!(text(&mut tk, "select concat(c, '-') from t where c = 'a'"), ["ax-"]);
    // Predicate should still use original value.
    assert!(text(&mut tk, "select c from t where c = 'ax'").is_empty());
    // Exercise the masking builtin, DDL cache invalidation, and both fast paths together.
    run(&mut tk, "alter table t modify masking policy p set expression = mask_full(c)");
    assert_eq!(text(&mut tk, "select c from t order by id"), ["X", "X"]);
    assert_eq!(text(&mut tk, "select c from t where id = 1"), ["X"]);
    assert_eq!(text(&mut tk, "select c from t where id in (1, 2)"), ["X", "X"]);
    run(&mut tk, "alter table t disable masking policy p");
    assert_eq!(text(&mut tk, "select c from t order by id"), ["a", "b"]);
    run(&mut tk, "alter table t enable masking policy p");
    assert_eq!(text(&mut tk, "select c from t order by id"), ["X", "X"]);
}

/// Go `TestMaskingPolicyPointGet`.
#[test]
fn masking_policy_point_get() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_pointget(id int primary key, c varchar(10))");
    run(&mut tk, "insert into t_pointget values (1, 'secret'), (2, 'hidden')");
    run(&mut tk, "create masking policy p_pointget on t_pointget(c) as concat('***', c) enable");
    assert_eq!(text(&mut tk, "select c from t_pointget where id = 1"), ["***secret"]);
    assert_eq!(text(&mut tk, "select c from t_pointget where id = 2"), ["***hidden"]);
    assert_eq!(text(&mut tk, "select id, c from t_pointget where id = 1"), ["1 ***secret"]);
    assert_eq!(text(&mut tk, "select concat(c, '-') from t_pointget where id = 1"), ["***secret-"]);
    run(&mut tk, "create unique index idx_c on t_pointget(c)");
    assert_eq!(text(&mut tk, "select c from t_pointget where c = 'secret'"), ["***secret"]);
    // Predicate should still use original value
    assert!(text(&mut tk, "select c from t_pointget where c = '***secret'").is_empty());
}

/// Go `TestMaskingPolicyBatchPointGet`.
#[test]
fn masking_policy_batch_point_get() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_batch_pointget(id int primary key, c varchar(10))");
    run(&mut tk, "insert into t_batch_pointget values (1, 'secret'), (2, 'hidden'), (3, 'masked')");
    run(&mut tk, "create masking policy p_batch on t_batch_pointget(c) as concat('***', c) enable");
    assert_eq!(text(&mut tk, "select c from t_batch_pointget where id in (1, 2)"), ["***secret", "***hidden"]);
    assert_eq!(
        text(&mut tk, "select c from t_batch_pointget where id in (1, 2, 3)"),
        ["***secret", "***hidden", "***masked"]
    );
    assert_eq!(
        text(&mut tk, "select id, c from t_batch_pointget where id in (1, 2)"),
        ["1 ***secret", "2 ***hidden"]
    );
    assert_eq!(text(&mut tk, "select concat(c, '-') from t_batch_pointget where id in (1)"), ["***secret-"]);
    run(&mut tk, "create unique index idx_c on t_batch_pointget(c)");
    assert_eq!(
        sorted(&mut tk, "select c from t_batch_pointget where c in ('secret', 'hidden')"),
        ["***hidden", "***secret"]
    );
    assert!(text(&mut tk, "select c from t_batch_pointget where c in ('***secret')").is_empty());
    assert_eq!(text(&mut tk, "select c from t_batch_pointget where id in (1)"), ["***secret"]);
}

/// Go `TestMaskingPolicyFastPathTypes`: a masked value of the column's own
/// representation stays on the fast path; any other falls back to the
/// ordinary plan, with the same results.
#[test]
fn masking_policy_fast_path_types() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_mask_types(id int primary key, c int, f float)");
    run(&mut tk, "insert into t_mask_types values (1, 123456789, 1.5), (2, 987654321, 2.5)");
    run(&mut tk, "create masking policy p_mask_types on t_mask_types(c) as concat('x', c) enable");
    run(&mut tk, "create masking policy p_mask_float on t_mask_types(f) as f + 1 enable");
    for suffix in ["", " where id = 1", " where id in (1, 2)"] {
        let want: &[&str] = if suffix == " where id = 1" {
            &["x123456789 2.5"]
        } else {
            &["x123456789 2.5", "x987654321 3.5"]
        };
        assert_eq!(sorted(&mut tk, &format!("select c, f from t_mask_types{suffix}")), want, "{suffix}");
    }
    assert_eq!(text(&mut tk, "select f from t_mask_types where id = 1"), ["2.5"]);
    assert_eq!(sorted(&mut tk, "select f from t_mask_types where id in (1, 2)"), ["2.5", "3.5"]);
    run(&mut tk, "alter table t_mask_types modify masking policy p_mask_types set expression = c + 1");
    assert_eq!(text(&mut tk, "select c from t_mask_types where id = 1"), ["123456790"]);
    assert_eq!(sorted(&mut tk, "select c from t_mask_types where id in (1, 2)"), ["123456790", "987654322"]);
}

/// Go `TestMaskingPolicyViewIgnoresTemporaryShadow`.
#[test]
fn masking_policy_view_ignores_temporary_shadow() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table view_source(c varchar(20))");
    run(&mut tk, "insert into view_source values ('secret')");
    run(&mut tk, "create view masked_view as select c from view_source");
    run(&mut tk, "create masking policy p on view_source(c) as mask_full(c)");
    assert_eq!(text(&mut tk, "select c from masked_view"), ["XXXXXX"]);
    run(&mut tk, "create temporary table view_source(c varchar(20))");
    run(&mut tk, "insert into view_source values ('public')");
    assert_eq!(text(&mut tk, "select c from masked_view"), ["XXXXXX"]);
    assert_eq!(text(&mut tk, "select c from view_source"), ["public"]);
}

/// Go `infoSchema.loadMaskingPoliciesIfNeeded` runs on a pool session: a
/// statement whose plan loads a cold policy cache keeps its own warnings.
#[test]
fn a_cold_masking_policy_load_keeps_the_statement_warnings() {
    let _skip = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/infoschema/issyncer/skipLoadMaskingPolicies",
        "return(true)",
    );
    let (_stack, mut tk) = open();
    run(&mut tk, "create table cd(id int)");
    run(&mut tk, "insert into cd values (1)");
    assert_eq!(text(&mut tk, "select cast('abcdef' as char(3)) from cd"), ["abc"]);
    assert_eq!(text(&mut tk, "show warnings"), ["Warning 1406 Data Too Long, field len 3, data len 6"]);
}

/// Go `TestMaskingPolicyNotNullResultExpressions`' shape, pinned by
/// `./gorun-master`: a policy can make a NOT NULL column NULL, so the select
/// list keeps `n IS NULL` until the policy is substituted, where Go's
/// ordinary folding would have made it 0.
#[test]
fn masking_policy_keeps_not_null_dependencies_in_results() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t(id int primary key, c varchar(20), n int not null)");
    run(&mut tk, "insert into t values (1, 'alice', 10), (2, 'bob', 20)");
    run(&mut tk, "create masking policy pc on t(c) as mask_full(c) enable");
    run(&mut tk, "create masking policy pn on t(n) as null enable");
    assert_eq!(text(&mut tk, "select * from t order by id"), ["1 XXXXX NULL", "2 XXX NULL"]);
    assert_eq!(text(&mut tk, "select c, n is null from t where id = 1"), ["XXXXX 1"]);
    assert_eq!(text(&mut tk, "select c from t where c = 'alice'"), ["XXXXX"]);
    assert_eq!(text(&mut tk, "select count(*), max(c) from t"), ["2 XXX"]);
}

/// Go `TestMaskingPolicyTypeChangingResultExpressions`: an expression over a
/// column whose policy returns another type is built again from its source
/// arguments, so comparisons, IN, BETWEEN, CASE and arithmetic follow the
/// masked value's type.
#[test]
fn masking_policy_type_changing_result_expressions() {
    let (_stack, mut tk) = open();
    run(
        &mut tk,
        "create table type_source(id int primary key, ti tinyint not null, c int, d datetime, y year, \
         dec2 decimal(5,2), s varchar(10), u int)",
    );
    run(&mut tk, "insert into type_source values (1, 1, 1, '2024-01-02 03:04:05', 2012, 1.5, 'x2', 1)");
    let cases: &[(&str, &str, &str)] = &[
        ("ti < 1.3", "1", "0"), ("ti = 1.5", "0", "1"), ("ti <=> 1.5", "0", "1"), ("ti = 1", "1", "0"),
        ("ti between 1.4 and 1.6", "0", "1"), ("ti not between 1.4 and 1.6", "1", "0"),
        ("ti in (1.5)", "0", "1"), ("ti in (1.5, 7)", "0", "1"), ("ti not in (1.5, 7)", "1", "0"),
        ("not (ti < 1.3)", "0", "1"), ("if(ti = 1.5, 'y', 'n')", "n", "y"),
        ("case when ti = 1.5 then 'y' else 'n' end", "n", "y"), ("case ti when 1.5 then 'y' else 'n' end", "n", "y"),
        ("(ti, 1) = (1.5, 1)", "0", "1"), ("nullif(ti, 1.5)", "1", "NULL"), ("ti + 1", "2", "2.5"),
        ("cast(ti as signed)", "1", "2"), ("cast(ti as signed) = 2", "0", "1"),
        ("ti = dec2", "0", "1"), ("dec2 = ti", "0", "1"), ("c < s", "0", "1"), ("s > c", "0", "1"), ("c = u", "1", "0"),
        ("c = 'x1'", "0", "1"), ("c <=> 'x1'", "0", "1"), ("c = 1", "1", "0"), ("c = 0", "0", "1"), ("c + 1", "2", "1"),
        ("c in ('x1')", "0", "1"), ("c in ('x1', 'y')", "0", "1"), ("c between 'x0' and 'x2'", "0", "1"),
        ("case c when 'x1' then 'y' else 'n' end", "n", "y"), ("if(c = 'x1', c, 'no')", "no", "x1"),
        ("concat(c, '!')", "1!", "x1!"), ("coalesce(c, 'z')", "1", "x1"),
        ("d = '2024'", "NULL", "1"), ("d = 2024", "0", "1"), ("d > '2024-01-01'", "1", "0"),
        ("d between '2023' and '2025'", "NULL", "1"), ("d in ('2024', '2')", "NULL", "1"),
        ("y = 12", "1", "0"), ("y = '2012'", "1", "1"), ("y < 13", "1", "0"), ("y between 11 and 13", "1", "0"),
    ];
    let check = |tk: &mut Session, masked: bool| {
        let mut wrong = Vec::new();
        for (expr, raw, mask) in cases {
            let want = if masked { mask } else { raw };
            for sql in [
                format!("select {expr} from type_source"),
                format!("select x from (select {expr} as x from type_source) z"),
            ] {
                let got = text(tk, &sql);
                if got != [*want] {
                    wrong.push(format!("{sql}: got {got:?} want {want}"));
                }
            }
            let counted = text(tk, &format!("select count(*) from type_source where ({expr}) <=> '{raw}'"));
            let want_count = if *raw == "NULL" { "0" } else { "1" };
            if counted != [want_count] {
                wrong.push(format!("count {expr}: got {counted:?} want {want_count}"));
            }
        }
        assert!(wrong.is_empty(), "masked={masked}:\n{}", wrong.join("\n"));
    };
    check(&mut tk, false);
    run(&mut tk, "create table type_other(c int)");
    run(&mut tk, "create masking policy p on type_other(c) as mask_null(c)");
    check(&mut tk, false);
    run(&mut tk, "create masking policy p_ti on type_source(ti) as ti + 0.5");
    run(&mut tk, "create masking policy p_c on type_source(c) as concat('x', c)");
    run(&mut tk, "create masking policy p_d on type_source(d) as date_format(d, '%Y')");
    run(&mut tk, "create masking policy p_y on type_source(y) as concat(y, '')");
    check(&mut tk, true);
    // WITH ROLLUP replaces the grouping columns of a built expression in place.
    assert_eq!(
        sorted(&mut tk, "select ti < 1.3, ti = 1.5, c = 'x1', count(*) from type_source group by ti, c with rollup"),
        ["0 1 1 1", "0 1 NULL 1", "NULL NULL NULL 1"]
    );
    assert_eq!(
        text(
            &mut tk,
            "select max(ti) < 1.3, min(ti) between 1.4 and 1.6, distinct_x from \
             (select distinct ti = 1.5 as distinct_x, ti from type_source) z group by distinct_x"
        ),
        ["0 1 1"]
    );
    assert_eq!(
        text(&mut tk, "select a.ti < 1.3, b.c = 'x1', a.ti = b.dec2 from type_source a join type_source b on a.ti = b.c"),
        ["0 1 1"]
    );
    // A view and a CTE are query blocks of their own.
    run(
        &mut tk,
        "create view type_view as select ti < 1.3 as lt, c = 'x1' as eq, d between '2023' and '2025' as bt from type_source",
    );
    assert_eq!(text(&mut tk, "select lt, eq, bt, not lt from type_view"), ["0 1 1 1"]);
    assert_eq!(
        text(&mut tk, "with w as (select ti in (1.5, 7) as x, c in ('x1') as y from type_source) select x, y, x + y from w"),
        ["1 1 2"]
    );
}

/// What a statement answers: its rows, field types and error.
#[derive(Debug, PartialEq)]
struct Outcome {
    rows: Vec<Vec<String>>,
    fields: Vec<String>,
    err: String,
}

fn outcome(session: &mut Session, sql: &str) -> Outcome {
    use crate::domain::resultset_source::ResultSetSource;
    let mut result = match session.node_conn().execute(sql) {
        Ok(result) => result,
        Err(error) => {
            return Outcome { rows: Vec::new(), fields: Vec::new(), err: format!("{}|{}", error.code, error.message) }
        }
    };
    let source = result.source();
    let mut rows = Vec::new();
    loop {
        match source.next_batch(64) {
            Ok(batch) if batch.is_empty() => break,
            Ok(batch) => rows.extend(batch),
            Err(error) => {
                return Outcome { rows: Vec::new(), fields: Vec::new(), err: format!("{}|{}", error.code, error.message) }
            }
        }
    }
    let fields = source
        .fields()
        .map(|fields| {
            fields
                .iter()
                .map(|field| {
                    let tp = &field.field_type;
                    format!("{:?} {:?} {:?}", tp.code, tp.flen, tp.collation)
                })
                .collect()
        })
        .unwrap_or_default();
    Outcome { rows: displayed(rows), fields, err: String::new() }
}

/// Go `TestMaskingPolicyExplicitCollationAndLength`: every expression over a
/// masked column answers what it answers over the policy's value itself --
/// rows, result types and errors -- whatever the column's own collation and
/// length.
#[test]
fn masking_policy_explicit_collation_and_length() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table collate_masked(id int primary key, c varchar(1) collate utf8mb4_bin, k char(1))");
    run(&mut tk, "insert into collate_masked values (1, null, null), (2, null, null), (3, 'z', 'z')");
    run(&mut tk, "create table collate_plain(id int primary key)");
    run(&mut tk, "insert into collate_plain values (1), (2), (3)");
    let policies = [("c", "_utf8mb4'Alphabet' collate utf8mb4_general_ci"), ("k", "'Alphabet'")];
    for (col, policy) in policies {
        run(&mut tk, &format!("create masking policy p_{col} on collate_masked({col}) as {policy}"));
    }
    let exprs = [
        "X", "collation(X)", "coercibility(X)", "length(X)", "charset(X)",
        "X collate utf8mb4_bin", "collation(X collate utf8mb4_bin)", "coercibility(X collate utf8mb4_bin)",
        "length(X collate utf8mb4_bin)", "charset(X collate utf8mb4_bin)",
        "X collate utf8mb4_bin = 'Alphabet'", "X collate utf8mb4_bin = 'ALPHABET'", "X collate utf8mb4_general_ci = 'ALPHABET'",
        "X = 'ALPHABET'", "X = 'Alphabet  '", "X like 'alpha%'",
        "concat(X, '') collate utf8mb4_bin = 'ALPHABET'", "concat(X, '') collate utf8mb4_general_ci = 'ALPHABET'",
        "upper(concat(X, '') collate utf8mb4_bin) = 'ALPHABET'", "lower(concat(X, '') collate utf8mb4_bin) = 'ALPHABET'",
        "collation(concat(X, '') collate utf8mb4_bin)", "coercibility(concat(X, '') collate utf8mb4_bin)",
        "length(concat(X, '') collate utf8mb4_bin)", "collation(upper(X collate utf8mb4_bin))",
        "ifnull(X, 'n') collate utf8mb4_bin = 'ALPHABET'", "lower(X collate utf8mb4_bin) = 'ALPHABET'",
        "concat(X collate utf8mb4_bin, '!') = 'ALPHABET!'", "strcmp(X collate utf8mb4_bin, 'ALPHABET')",
        "X collate utf8mb4_bin in ('ALPHABET', 'x')", "X collate utf8mb4_general_ci in ('ALPHABET', 'x')",
        "X collate utf8mb4_bin between 'ALPHABET' and 'ALPHABET'", "X collate utf8mb4_bin like 'ALPHA%'",
        "X collate utf8mb4_bin <=> 'ALPHABET'", "(X collate utf8mb4_bin, 1) = ('ALPHABET', 1)",
        "if(X collate utf8mb4_bin = 'ALPHABET', 'y', 'n')", "case X collate utf8mb4_bin when 'ALPHABET' then 'y' else 'n' end",
        "X = 'ALPHABET' collate utf8mb4_bin", "X = _utf8mb4'ALPHABET' collate utf8mb4_general_ci",
        "X in ('x', 'ALPHABET' collate utf8mb4_bin)", "X collate utf8mb4_bin = 'a' collate utf8mb4_general_ci",
        "X collate utf8mb4_unicode_ci = concat(X, '') collate utf8mb4_bin",
        "binary X = 'ALPHABET'", "cast(X as binary) = 'ALPHABET'", "cast(X as char)", "length(cast(X as char))",
        "cast(X as char(3))", "cast(X as char) collate utf8mb4_general_ci = 'ALPHABET'",
        "convert(X using utf8mb4) = 'ALPHABET'", "collation(convert(X using utf8mb4))",
        "concat(X, '')", "substr(X, 2, 3)", "left(X, 3)", "right(X, 3)", "lpad(X, 10, '*')", "rpad(X, 10, '*')",
        "length(concat(X, '!'))", "repeat(X, 2)", "reverse(X)", "insert(X, 2, 1, '--')",
    ];
    let shapes = [
        "select {E} from {T} order by id",
        "select x from (select {E} as x, id from {T}) s order by id",
        "with w as (select {E} as x, id from {T}) select x from w order by id",
    ];
    let mut wrong = Vec::new();
    for (col, policy) in policies {
        for expr in exprs {
            let masked = expr.replace('X', col);
            let plain = expr.replace('X', &format!("({policy})"));
            for shape in shapes {
                let masked_sql = shape.replace("{T}", "collate_masked").replace("{E}", &masked);
                let plain_sql = shape.replace("{T}", "collate_plain").replace("{E}", &plain);
                let (got, want) = (outcome(&mut tk, &masked_sql), outcome(&mut tk, &plain_sql));
                if got != want {
                    wrong.push(format!("{masked_sql}\n  masked {got:?}\n  plain  {want:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} differ:\n{}", wrong.len(), wrong.join("\n"));
}

/// Go `TestMaskingPolicyUnsupportedResults`: a result that cannot carry its
/// policy is refused rather than returned unmasked.
#[test]
fn masking_policy_unsupported_results() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_unsupported(id int primary key, c varchar(10))");
    run(&mut tk, "insert into t_unsupported values (1, 'secret')");
    run(&mut tk, "create masking policy p_unsupported on t_unsupported(c) as mask_full(c) enable");
    for (sql, shape) in [
        ("select group_concat(c) from t_unsupported", "aggregate"),
        ("select (select c from t_unsupported where id = 1)", "scalar subquery"),
        ("select (select t.c) from t_unsupported t", "scalar subquery"),
        ("select concat(c, rand()) from t_unsupported order by 1", "mutable expression"),
    ] {
        let error = refused(&mut tk, sql);
        assert!(
            error.contains(&format!("masking policy cannot be preserved through {shape}")),
            "{sql}: {error}"
        );
    }
    // Predicate subqueries compare with their masked results.
    assert!(text(&mut tk, "select id from t_unsupported where c = (select c from t_unsupported where id = 1)").is_empty());
    assert_eq!(
        text(&mut tk, "select id from t_unsupported where 'XXXXXX' = (select c from t_unsupported where id = 1)"),
        ["1"]
    );
}

/// Go `TestMaskingPolicySubqueryPreservesOuterClause`.
#[test]
fn masking_policy_subquery_preserves_outer_clause() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table clause_source(id int primary key, c varchar(20) not null)");
    run(&mut tk, "insert into clause_source values (1,'secret')");
    run(&mut tk, "create masking policy p on clause_source(c) as mask_null(c)");
    for predicate in [
        "1 in (select id from clause_source order by id limit 1)",
        "1 = any (select id from clause_source order by id limit 1)",
        "1 = all (select id from clause_source order by id limit 1)",
    ] {
        assert_eq!(text(&mut tk, &format!("select {predicate}, c is null from clause_source")), ["1 1"], "{predicate}");
    }
}


/// Go `handleScalarSubquery`'s stored values, pinned by `./gorun-master`: a
/// scalar subquery whose value SET stores masks its own result.
#[test]
fn masking_policy_stored_scalar_subquery_values() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_stored(id int primary key, c varchar(10))");
    run(&mut tk, "insert into t_stored values (1, 'secret')");
    run(&mut tk, "create masking policy p_stored on t_stored(c) as mask_full(c) enable");
    run(&mut tk, "set @v = (select c from t_stored where id = 1)");
    assert_eq!(text(&mut tk, "select @v"), ["XXXXXX"]);
    run(&mut tk, "create table t_copy(id int primary key, c varchar(10))");
    run(&mut tk, "insert into t_copy values (1, (select c from t_stored where id = 1))");
    assert_eq!(text(&mut tk, "select c from t_copy"), ["XXXXXX"]);
}

fn login(stack: &UnistoreClusterStack, users: &ConfiguredUserStore, user: &str, connection_id: u64) -> Session {
    let identity = users
        .authenticate_native(
            user,
            "127.0.0.1",
            &super::super::node_fixture::SALT,
            &super::super::node_fixture::scramble(b"pw", &super::super::node_fixture::SALT),
        )
        .unwrap_or_else(|_| panic!("{user} logs in"));
    let mut session = stack
        .factory
        .open_session(super::super::node_fixture::session_context_with_identity(connection_id, identity))
        .unwrap();
    rows(&mut session, "USE test");
    session
}

const MASKED_COLUMN_DENIED: &str = "8278|";

/// Go `TestMaskingPolicyRestrictOnSubquerySources`.
#[test]
fn masking_policy_restrict_on_subquery_sources() {
    let (stack, users) = cop_backed_stack();
    let mut root = stack.factory.open_session(session_context(2131)).unwrap();
    rows(&mut root, "CREATE DATABASE IF NOT EXISTS test");
    rows(&mut root, "USE test");
    run(&mut root, "create table src_restrict(c varchar(20))");
    run(&mut root, "create table src_none(c varchar(20))");
    run(&mut root, "create table dst(c varchar(20))");
    run(&mut root, "insert into src_restrict values ('secret')");
    run(&mut root, "insert into src_none values ('secret')");
    run(
        &mut root,
        "create masking policy p_restrict on src_restrict(c) as \
         case when current_user() = 'root@%' then c else mask_full(c) end \
         restrict on (insert_into_select, update_select, delete_select) enable",
    );
    run(
        &mut root,
        "create masking policy p_none on src_none(c) as \
         case when current_user() = 'root@%' then c else mask_full(c) end enable",
    );
    run(&mut root, "create user if not exists 'u1'@'%' identified by 'pw'");
    run(&mut root, "grant select, insert, update, delete on test.* to 'u1'@'%'");
    let mut user = login(&stack, &users, "u1", 2132);
    for sql in [
        "insert into dst select c from src_restrict",
        "update dst set c = (select c from src_restrict limit 1)",
    ] {
        let error = refused(&mut user, sql);
        assert!(error.starts_with(MASKED_COLUMN_DENIED), "{sql}: {error}");
    }
    run(&mut user, "insert into dst values ('secret')");
    let error = refused(&mut user, "delete from dst where c = (select c from src_restrict limit 1)");
    assert!(error.starts_with(MASKED_COLUMN_DENIED), "{error}");
    run(&mut user, "insert into dst select c from src_none");
    assert_eq!(text(&mut user, "select c from dst order by c"), ["XXXXXX", "secret"]);
    run(&mut root, "insert into dst select c from src_restrict");
    run(&mut root, "update dst set c = (select c from src_restrict limit 1)");
    run(&mut root, "delete from dst where c = (select c from src_restrict limit 1)");
}

/// Go `TestMaskingPolicyRestrictOnConstantDerivedOutput`.
#[test]
fn masking_policy_restrict_on_constant_derived_output() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table src_constant(c varchar(20))");
    run(&mut tk, "create table dst_constant(c varchar(20))");
    run(&mut tk, "insert into src_constant values ('secret')");
    run(&mut tk, "create masking policy p on src_constant(c) as 'X' restrict on (insert_into_select)");
    for source in [
        "select c from src_constant",
        "select concat(c, '!') as v from src_constant",
        "select v from (select concat(c, '!') as v from src_constant) d",
        "with x as (select concat(c, '!') as v from src_constant) select v from x",
    ] {
        let error = refused(&mut tk, &format!("insert into dst_constant {source}"));
        assert!(error.starts_with(MASKED_COLUMN_DENIED), "{source}: {error}");
    }
    run(&mut tk, "insert into dst_constant select 'public' from src_constant");
    run(&mut tk, "alter table src_constant modify masking policy p set restrict on none");
    run(&mut tk, "insert into dst_constant select concat(c, '!') from src_constant");
    assert_eq!(text(&mut tk, "select c from dst_constant order by c"), ["X!", "public"]);
}

/// Go `TestMaskingPolicyRestrictOnNoneToggle`.
#[test]
fn masking_policy_restrict_on_none_toggle() {
    let (stack, users) = cop_backed_stack();
    let mut root = stack.factory.open_session(session_context(2131)).unwrap();
    rows(&mut root, "CREATE DATABASE IF NOT EXISTS test");
    rows(&mut root, "USE test");
    run(&mut root, "create table src_toggle(c varchar(20))");
    run(&mut root, "create table dst_toggle(c varchar(20))");
    run(&mut root, "insert into src_toggle values ('secret')");
    run(
        &mut root,
        "create masking policy p_toggle on src_toggle(c) as \
         case when current_user() = 'root@%' then c else mask_full(c) end \
         restrict on (insert_into_select) enable",
    );
    run(&mut root, "create user if not exists 'u_toggle'@'%' identified by 'pw'");
    run(&mut root, "grant select, insert on test.* to 'u_toggle'@'%'");
    let mut user = login(&stack, &users, "u_toggle", 2133);
    let error = refused(&mut user, "insert into dst_toggle select c from src_toggle");
    assert!(error.starts_with(MASKED_COLUMN_DENIED), "{error}");
    run(&mut root, "alter table src_toggle modify masking policy p_toggle set restrict on none");
    run(&mut user, "insert into dst_toggle select c from src_toggle");
    assert_eq!(text(&mut user, "select c from dst_toggle"), ["XXXXXX"]);
}

/// The rows of `sql` as one text block, a row per line.
fn plan_text(session: &mut Session, sql: &str) -> String {
    displayed(rows(session, sql))
        .into_iter()
        .map(|row| row.join(" ") + "\n")
        .collect()
}

/// Go `TestMaskingPolicyExplainRedactsValues`.
#[test]
fn masking_policy_explain_redacts_values() {
    let (stack, users) = cop_backed_stack();
    let mut root = stack.factory.open_session(session_context(2131)).unwrap();
    rows(&mut root, "CREATE DATABASE IF NOT EXISTS test");
    rows(&mut root, "USE test");
    run(&mut root, "create table t_ex(id int primary key, c varchar(20), b varchar(20), key(c))");
    run(&mut root, "insert into t_ex values (1, 'secret', 'plainvalue')");
    run(
        &mut root,
        "create masking policy p on t_ex(c) as case when current_user()='root@%' then c else mask_full(c) end enable",
    );
    run(&mut root, "create user if not exists 'u_ex'@'%' identified by 'pw'");
    run(&mut root, "grant select on test.* to 'u_ex'@'%'");
    let mut tk = login(&stack, &users, "u_ex", 2132);
    for session in [&mut tk, &mut root] {
        // Go sets `tidb_redact_log` to its default, OFF.
        run(session, "set session tidb_opt_enable_non_eval_scalar_subquery = OFF");
    }
    for format in ["explain ", "explain format='brief' ", "explain analyze ", "explain format='verbose' "] {
        for sql in [
            "select count(*) from t_ex where c = (select min(c) from t_ex)",
            "select count(*) from t_ex where c >= (select max(c) from t_ex)",
            "select count(*) from t_ex where b = (select max(c) from t_ex)",
        ] {
            let statement = format!("{format}{sql}");
            assert!(!plan_text(&mut tk, &statement).contains("secret"), "{statement}");
            // An identity that reads the original value keeps its plans.
            assert!(plan_text(&mut root, &statement).contains("secret"), "{statement}");
        }
        // A statement that reads no masked column keeps its values.
        let statement = format!("{format}select count(*) from t_ex where b = (select max(b) from t_ex)");
        assert!(plan_text(&mut tk, &statement).contains("plainvalue"), "{statement}");
    }

    // The plan recorded for the statement itself does not keep them either.
    // Each identity runs a statement of its own, as a summary is shared.
    let summary = |marker: &str| {
        format!(
            "select plan from information_schema.statements_summary where digest_text like '%{marker}%' \
             and digest_text not like '%statements_summary%'"
        )
    };
    assert_eq!(text(&mut tk, "select count(*) as masked_reader from t_ex where c = (select min(c) from t_ex)"), ["1"]);
    assert_eq!(text(&mut root, "select count(*) as exempt_reader from t_ex where c = (select min(c) from t_ex)"), ["1"]);
    let masked_plan = plan_text(&mut tk, &summary("masked_reader"));
    assert!(masked_plan.contains("IndexRangeScan"), "{masked_plan}");
    assert!(!masked_plan.contains("secret"), "{masked_plan}");
    assert!(plan_text(&mut root, &summary("exempt_reader")).contains("secret"));
}

/// Go `TestMaskingPolicyExplainForConnection`, without its concurrent part
/// (the session's plan read while it keeps running).
#[test]
fn masking_policy_explain_for_connection() {
    let (stack, users) = cop_backed_stack();
    let mut root = stack.factory.open_session(session_context(2131)).unwrap();
    rows(&mut root, "CREATE DATABASE IF NOT EXISTS test");
    rows(&mut root, "USE test");
    run(&mut root, "create table t_ef(id int primary key, c varchar(20), b varchar(20), key(c), key(b))");
    run(&mut root, "insert into t_ef values (1, 'secret', 'plainvalue')");
    run(
        &mut root,
        "create masking policy p on t_ef(c) as case when current_user()='root@%' then c else mask_full(c) end enable",
    );
    run(&mut root, "create user if not exists 'u_ef'@'%' identified by 'pw'");
    run(&mut root, "grant select on test.* to 'u_ef'@'%'");
    let mut target = login(&stack, &users, "u_ef", 2132);
    let mut viewer = login(&stack, &users, "u_ef", 2133);
    for session in [&mut target, &mut viewer, &mut root] {
        // Go sets `tidb_redact_log` to its default, OFF.
        run(session, "set session tidb_opt_enable_non_eval_scalar_subquery = OFF");
    }
    // One execution each: explaining a connection's plan is a statement of
    // that connection's own when it explains itself.
    let explain_for = |who: &mut Session, id: u64, format: &str| -> Result<String, String> {
        use crate::domain::resultset_source::ResultSetSource;
        let sql = format!("explain {format} for connection {id}");
        let mut result = who.node_conn().execute(&sql).map_err(|error| format!("{}|{}", error.code, error.message))?;
        let source = result.source();
        let mut out = String::new();
        loop {
            let batch = source.next_batch(64).map_err(|error| format!("{}|{}", error.code, error.message))?;
            if batch.is_empty() {
                break;
            }
            for row in displayed(batch) {
                out.push_str(&row.join(" "));
                out.push('\n');
            }
        }
        source.finish().map_err(|error| format!("{}|{}", error.code, error.message))?;
        source.close().map_err(|error| format!("{}|{}", error.code, error.message))?;
        Ok(out)
    };
    let masked = "select count(*) from t_ef where c = (select min(c) from t_ef)";
    let plain = "select count(*) from t_ef where b = (select max(b) from t_ef)";

    assert_eq!(text(&mut target, masked), ["1"]);
    for after in ["", "set @x = 1", "begin", "rollback"] {
        if !after.is_empty() {
            // The session may keep the last plan, or show the one of this
            // statement.
            run(&mut target, after);
        }
        let out = explain_for(&mut viewer, 2132, "").unwrap_or_else(|error| panic!("{after}: {error}"));
        assert!(!out.contains("secret"), "{after}: {out}");
        if after.is_empty() {
            assert!(out.contains("IndexRangeScan"), "{out}");
        }
        for format in ["format='brief'", "format='verbose'", "format='dot'", "format='tidb_json'"] {
            let result = explain_for(&mut viewer, 2132, format);
            if after.is_empty() || result.is_err() {
                let error = result.clone().expect_err(&format!("{format}{after}"));
                if !after.is_empty()
                    && (format == "format='dot'" || format == "format='tidb_json'")
                    && !error.contains("statement that reads a masked column")
                {
                    // Master rejects these formats for unmasked connections too.
                    assert!(error.contains("for connection is not supported now"), "{format}{after}: {error}");
                } else {
                    assert!(error.contains("statement that reads a masked column"), "{format}{after}: {error}");
                }
            }
            assert!(!result.unwrap_or_default().contains("secret"), "{format}{after}");
        }
    }
    // The next statement of the session reads no masked column.
    assert_eq!(text(&mut target, plain), ["1"]);
    for format in ["", "format='brief'"] {
        let out = explain_for(&mut viewer, 2132, format).unwrap();
        assert!(out.contains("plainvalue"), "{format}: {out}");
    }
    // An identity that reads the original value keeps its plan.
    for format in ["", "format='brief'"] {
        assert_eq!(text(&mut root, masked), ["1"]);
        let out = explain_for(&mut root, 2131, format).unwrap();
        assert!(out.contains("secret"), "{format}: {out}");
    }
}
