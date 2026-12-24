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

/// Go `TestMaskingPolicyCaseFoldingWithoutPolicies`.
#[test]
fn masking_policy_case_folding_without_policies() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_case(id int primary key)");
    run(&mut tk, "insert into t_case values (1), (2)");
    let sql = "select id from t_case where id = case when 1 then 1 else sleep(0) end";
    assert_eq!(text(&mut tk, sql), ["1"]);
    let plan = text(&mut tk, &format!("explain format='brief' {sql}"));
    assert!(plan[0].contains("Point_Get"), "{plan:?}");
}

/// Go `TestMaskingBuiltinNullableParameters`.
#[test]
fn masking_builtin_nullable_parameters() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_nullable(c varchar(20) not null, d date not null)");
    run(&mut tk, "insert into t_nullable values ('secret', '2001-02-03')");
    for expr in [
        "mask_partial(c, 0, 0, NULL)",
        "mask_partial(c, NULL, 0, '*')",
        "mask_partial(c, 0, NULL, '*')",
        "mask_date(d, NULL)",
    ] {
        assert_eq!(text(&mut tk, &format!("select {expr} is null from t_nullable")), ["1"], "{expr}");
        assert_eq!(text(&mut tk, &format!("select c from t_nullable where {expr} is null")), ["secret"], "{expr}");
    }
}

/// Go `TestMaskingPolicyIfnullFallback`.
#[test]
fn masking_policy_ifnull_fallback() {
    let (_stack, mut tk) = open();
    for declaration in ["not null", "null"] {
        run(&mut tk, &format!("create table ifnull_source(c varchar(20) {declaration})"));
        run(&mut tk, "insert into ifnull_source values('secret')");
        assert_eq!(text(&mut tk, "select ifnull(c,'fallback') from ifnull_source"), ["secret"]);
        run(&mut tk, "create masking policy p on ifnull_source(c) as mask_null(c)");
        assert_eq!(text(&mut tk, "select ifnull(c,'fallback') from ifnull_source"), ["fallback"], "{declaration}");
        run(&mut tk, "drop table ifnull_source");
    }
}

/// Go `TestMaskingPolicyMaterializedCTEPredicateUnion`.
#[test]
fn masking_policy_materialized_cte_predicate_union() {
    let (_stack, mut tk) = open();
    run(&mut tk, "set tidb_opt_force_inline_cte=0");
    run(&mut tk, "create table cte_predicate(c varchar(20))");
    run(&mut tk, "insert into cte_predicate values ('secret')");
    run(&mut tk, "create masking policy p on cte_predicate(c) as mask_full(c)");
    let query = "with x as (select c from cte_predicate) select 'XXXXXX' in (select c from x union all select 'public') from x";
    let plan = text(&mut tk, &format!("explain format='brief' {query}"));
    assert!(plan.iter().any(|row| row.contains("CTE")), "{plan:?}");
    assert_eq!(text(&mut tk, query), ["1"]);
    assert_eq!(
        text(&mut tk, "with x as (select c from cte_predicate) select 'secret' in (select c from x union all select 'public') from x"),
        ["0"]
    );
    run(&mut tk, "set tidb_opt_force_inline_cte=1");
    assert_eq!(text(&mut tk, query), ["1"]);
}

/// Go `TestMaskingPolicyDerivedRollup`.
#[test]
fn masking_policy_derived_rollup() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table rollup_source(c varchar(20))");
    run(&mut tk, "insert into rollup_source values('secret'),(null)");
    run(&mut tk, "create masking policy p on rollup_source(c) as mask_full(c)");
    for (grouping, expected) in [
        ("d", vec!["NULL 1", "NULL 2", "XXXXXX! 1"]),
        ("d,d", vec!["NULL 1", "NULL 1", "NULL 2", "XXXXXX! 1", "XXXXXX! 1"]),
    ] {
        let query = format!(
            "select d,count(*) from (select concat(c,'!') as d from rollup_source) s group by {grouping} with rollup"
        );
        assert_eq!(sorted(&mut tk, &query), expected, "{grouping}");
    }
}

/// Go `TestMaskingPolicyNullableCastSubstitution`.
#[test]
fn masking_policy_nullable_cast_substitution() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table nullable_cast(c varchar(20) not null)");
    run(&mut tk, "insert into nullable_cast values ('42')");
    run(&mut tk, "create masking policy p on nullable_cast(c) as mask_null(c)");
    for expr in ["c + 1", "cast(c as signed)", "cast(c as decimal(10,2)) + 1", "cast(c as double) + 1"] {
        let sql = format!(
            "select {expr}, ({expr}) is null, ({expr}) is not null, if(({expr}) is null, 'yes', 'no'), case when ({expr}) is null then 'yes' else 'no' end from nullable_cast"
        );
        assert_eq!(text(&mut tk, &sql), ["NULL 1 0 yes yes"], "{expr}");
    }
    assert_eq!(text(&mut tk, "select (c + 1) is null from nullable_cast where c + 1 = 43"), ["1"]);
    assert_eq!(text(&mut tk, "select (v + 1) is null from (select c as v from nullable_cast) d"), ["1"]);
    run(&mut tk, "prepare st from 'select c + 1, (c + 1) is null from nullable_cast'");
    for _ in 0..2 {
        assert_eq!(text(&mut tk, "execute st"), ["NULL 1"]);
    }
}

/// Go `TestMaskingPolicyExprCacheSQLMode`.
#[test]
fn masking_policy_expr_cache_sql_mode() {
    let (_stack, mut tk) = open();
    run(&mut tk, "set sql_mode=''");
    run(&mut tk, "create table mode_mask(id int primary key,c bigint unsigned)");
    run(&mut tk, "insert into mode_mask values (1,1)");
    run(&mut tk, "create masking policy p on mode_mask(c) as c-2");
    run(&mut tk, "prepare st from 'select c from mode_mask where id=?'");
    run(&mut tk, "set @a=1");
    let error = refused(&mut tk, "execute st using @a");
    assert!(error.contains("out of range"), "{error}");
    run(&mut tk, "set sql_mode='NO_UNSIGNED_SUBTRACTION'");
    for _ in 0..2 {
        assert_eq!(text(&mut tk, "execute st using @a"), ["-1"]);
    }
    assert_eq!(text(&mut tk, "select @@last_plan_from_cache"), ["1"]);
}

/// Go `TestMaskingPolicyUsingNaturalJoin`.
#[test]
fn masking_policy_using_natural_join() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_common(c varchar(20))");
    run(&mut tk, "insert into t_common values ('secret')");
    run(&mut tk, "create masking policy p on t_common(c) as mask_full(c)");
    for sql in [
        "select l.c,r.c from t_common l join t_common r using(c)",
        "select l.c,r.c from t_common l natural join t_common r",
        "select l.c,r.c from t_common l left join t_common r using(c)",
        "select l.c,r.c from t_common l right join t_common r using(c)",
        "select l.c,r.c from t_common l join t_common r using(c) where r.c='secret'",
    ] {
        assert_eq!(text(&mut tk, sql), ["XXXXXX XXXXXX"], "{sql}");
    }
    assert_eq!(text(&mut tk, "select r.* from t_common l join t_common r using(c)"), ["XXXXXX"]);
    assert_eq!(text(&mut tk, "select concat(r.c,'!') from t_common l join t_common r using(c)"), ["XXXXXX!"]);
}

/// Go `TestMaskingPolicyOuterJoinNullExtension`.
#[test]
fn masking_policy_outer_join_null_extension() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table join_l(id int primary key)");
    run(&mut tk, "create table join_r(id int primary key,c varchar(20))");
    run(&mut tk, "insert into join_l values(1),(2),(3)");
    run(&mut tk, "insert into join_r values(1,'secret'),(3,null)");
    run(&mut tk, "create masking policy p on join_r(c) as mask_full(c)");
    for from in [
        "join_l l left join (select id,concat_ws('',c,'!') as d from join_r) s on l.id=s.id",
        "(select id,concat_ws('',c,'!') as d from join_r) s right join join_l l on l.id=s.id",
    ] {
        assert_eq!(text(&mut tk, &format!("select l.id,s.d from {from} order by l.id")), ["1 XXXXXX!", "2 NULL", "3 !"], "{from}");
        assert_eq!(
            text(&mut tk, &format!("select l.id,ifnull(s.d,'missing') from {from} order by l.id")),
            ["1 XXXXXX!", "2 missing", "3 !"],
            "{from}"
        );
    }
    // Go: "Expressions written above the join still evaluate for unmatched
    // rows."
    assert_eq!(
        text(&mut tk, "select l.id,concat_ws('',r.c,'!') from join_l l left join join_r r on l.id=r.id order by l.id"),
        ["1 XXXXXX!", "2 !", "3 !"]
    );
}

/// Go `TestMaskingPolicyUserVariableNotCached`.
#[test]
fn masking_policy_user_variable_not_cached() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table var_mask(id int primary key,c varchar(64))");
    run(&mut tk, "insert into var_mask values (1,'secret')");
    run(&mut tk, "set @unmask=1");
    run(&mut tk, "create masking policy p on var_mask(c) as case when @unmask=1 then c else mask_full(c) end");
    // Go: "The outer query marks @unmask as readonly for this statement. The
    // policy must keep its dependency rather than cache that statement's
    // value."
    assert_eq!(text(&mut tk, "select c from var_mask where id=@unmask"), ["secret"]);
    run(&mut tk, "set @unmask=0");
    assert_eq!(text(&mut tk, "select c from var_mask where id=1"), ["XXXXXX"]);
    run(&mut tk, "prepare st from 'select c from var_mask where id=?'");
    run(&mut tk, "set @a=1");
    for _ in 0..2 {
        assert_eq!(text(&mut tk, "execute st using @a"), ["XXXXXX"]);
        assert_eq!(text(&mut tk, "select @@last_plan_from_cache"), ["0"]);
    }
}

/// Go `TestMaskingPolicyAfterCTEWithoutFrom`.
#[test]
fn masking_policy_after_cte_without_from() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_cte_flag(id int primary key, c varchar(20))");
    run(&mut tk, "insert into t_cte_flag values (1,'secret')");
    run(&mut tk, "create masking policy p on t_cte_flag(c) as mask_full(c)");
    // Go: "A WITH clause whose body has no FROM clause must not leave the
    // builder in 'building a CTE' state: the enclosing query still masks
    // its result."
    for sql in [
        "select c, (with x as (select 1) select 1) from t_cte_flag",
        "select c, (with x as (select 1) select * from x) from t_cte_flag",
        "select c, (with x as (select 1), y as (select 2) select 1) from t_cte_flag",
        "select c, (with recursive x as (select 1 union all select 1 from x where false) select 1) from t_cte_flag",
    ] {
        assert_eq!(text(&mut tk, sql), ["XXXXXX 1"], "{sql}");
    }
    assert_eq!(text(&mut tk, "select c from t_cte_flag where id in (with x as (select 1) select 1)"), ["XXXXXX"]);
    assert_eq!(text(&mut tk, "select c from t_cte_flag where exists (with x as (select 1) select 1)"), ["XXXXXX"]);
    assert_eq!(text(&mut tk, "with x as (select 1) select c from t_cte_flag"), ["XXXXXX"]);
}

/// Go `TestMaskingPolicyMultiSchemaRename`, with the default schema cache
/// size (Go also runs it with the cache off, `SchemaCacheSize` 0).
#[test]
fn masking_policy_multi_schema_rename() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_multi(c varchar(64))");
    run(&mut tk, "insert into t_multi values ('secret')");
    run(&mut tk, "create masking policy p on t_multi(c) as mask_full(c) enable");
    assert_eq!(text(&mut tk, "select c from t_multi"), ["XXXXXX"]);
    run(&mut tk, "alter table t_multi change column c d varchar(64), add column x int");
    assert_eq!(text(&mut tk, "select d from t_multi"), ["XXXXXX"]);
    run(&mut tk, "alter table t_multi modify masking policy p set expression = mask_partial(d, 1, 1, '*')");
    assert_eq!(text(&mut tk, "select d from t_multi"), ["s****t"]);
}

/// Go `TestMaskingPolicyLoadFailureBlocksQueries`.
#[test]
fn masking_policy_load_failure_blocks_queries() {
    // Go: "Exercise the lazy fallback with a cold cache instead of the cache
    // warmed by Reload."
    let _skip = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/infoschema/issyncer/skipLoadMaskingPolicies",
        "return(true)",
    );
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_load(id int primary key, c varchar(64))");
    run(&mut tk, "insert into t_load values (1, 'secret')");
    run(&mut tk, "create masking policy p on t_load(c) as mask_full(c) enable");
    {
        let _error = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/infoschema/mockLoadMaskingPoliciesError",
            "return(true)",
        );
        for sql in [
            "select c from t_load where id=1",
            "select c from t_load order by id",
            "show masking policies for t_load",
            "show create table t_load",
            "alter table t_load modify column c varchar(100)",
            "select id from t_load where c = (select c from t_load where id = 1)",
            "select id from t_load where 'secret' in (select c from t_load)",
        ] {
            let error = refused(&mut tk, sql);
            assert!(error.contains("mock masking policy load error"), "{sql}: {error}");
        }
    }
    assert_eq!(text(&mut tk, "select c from t_load where id=1"), ["XXXXXX"]);
}

/// Go `TestMaskingPolicyViewCastBeforePolicy`.
#[test]
fn masking_policy_view_cast_before_policy() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_vc(id int primary key, c varchar(1))");
    run(&mut tk, "insert into t_vc values (1, null)");
    run(&mut tk, "create view v_before as select cast(c as char) a, cast(c as char(3)) b, convert(c, char) d from t_vc");
    let definition = displayed(rows(&mut tk, "show create view v_before")).remove(0).remove(1);
    assert!(definition.contains("CAST(`c` AS CHAR) AS `a`"), "{definition}");
    assert!(definition.contains("CAST(`c` AS CHAR(3)) AS `b`"), "{definition}");
    assert!(!definition.contains("CHAR(1)"), "{definition}");
    run(&mut tk, "create masking policy p on t_vc(c) as 'Alphabet' enable");
    run(&mut tk, "create view v_after as select cast(c as char) a, cast(c as char(3)) b, convert(c, char) d from t_vc");
    for view in ["v_before", "v_after"] {
        assert_eq!(text(&mut tk, &format!("select a, b, d from {view}")), ["Alphabet Alp Alphabet"], "{view}");
    }
    // Go: "Without a policy, the view follows a column that becomes longer."
    run(&mut tk, "alter table t_vc drop masking policy p");
    run(&mut tk, "alter table t_vc modify c varchar(12)");
    run(&mut tk, "update t_vc set c = 'Alphabet'");
    assert_eq!(text(&mut tk, "select a, b, d from v_before"), ["Alphabet Alp Alphabet"]);
}

/// Go `TestMaskingPolicyCollationSubstitution`.
#[test]
fn masking_policy_collation_substitution() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_collation(c varchar(20) collate utf8mb4_bin)");
    run(&mut tk, "insert into t_collation values ('secret')");
    run(&mut tk, "create masking policy p on t_collation(c) as _utf8mb4'X' collate utf8mb4_general_ci");
    assert_eq!(text(&mut tk, "select c from t_collation"), ["X"]);
    // Go: "An expression over the column is built for the value its policy
    // returns: the result has the policy's collation, and a comparison in the
    // select list is case-insensitive as that collation is."
    assert_eq!(
        text(&mut tk, "select collation(c), concat(c, '!'), collation(concat(c, '!')) from t_collation"),
        ["utf8mb4_general_ci X! utf8mb4_general_ci"]
    );
    assert_eq!(
        text(&mut tk, "select c = 'x', c = 'X', concat(c, '!') = 'x!', c in ('x', 'y'), c between 'w' and 'x' from t_collation"),
        ["1 1 1 1 1"]
    );
    assert_eq!(text(&mut tk, "select x from (select c = 'x' as x from t_collation) s"), ["1"]);
    // Go: "A predicate compares the stored value with the column's binary
    // collation."
    assert_eq!(text(&mut tk, "select count(*) from t_collation where c = 'secret'"), ["1"]);
    assert_eq!(text(&mut tk, "select count(*) from t_collation where c = 'SECRET'"), ["0"]);
    assert_eq!(text(&mut tk, "select count(*) from t_collation where c = 'x'"), ["0"]);
    // Go: "Without the policy the same select-list comparison is binary."
    run(&mut tk, "alter table t_collation disable masking policy p");
    assert_eq!(text(&mut tk, "select collation(c), c = 'SECRET', c = 'secret' from t_collation"), ["utf8mb4_bin 0 1"]);
}

/// Go `TestMaskingPolicyPredicateUsingJoinRedundantColumn`.
#[test]
fn masking_policy_predicate_using_join_redundant_column() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_using_a(id int primary key, c varchar(20))");
    run(&mut tk, "create table t_using_b(id int primary key, c varchar(20))");
    run(&mut tk, "insert into t_using_a values (1,'secret')");
    run(&mut tk, "insert into t_using_b values (1,'secret')");
    run(&mut tk, "create table t_using_probe(id int primary key, c varchar(20))");
    run(&mut tk, "insert into t_using_probe values (1,'secret'),(2,'XXXXXX')");
    run(&mut tk, "create masking policy p on t_using_b(c) as mask_full(c)");
    // Go: "The UNION branch projects the side of the common column that the
    // join keeps only in its full schema. The predicate still compares the
    // masked value, as it does without the UNION."
    for sql in [
        "select id from t_using_probe where c in (select b.c from t_using_a a join t_using_b b using (c)) order by id",
        "select id from t_using_probe where c in (select b.c from t_using_a a join t_using_b b using (c) union all select 'public') order by id",
        "select id from t_using_probe where c in (select b.c from t_using_a a natural join t_using_b b union all select 'public') order by id",
        "select id from t_using_probe where c in (select 'public' union all select b.c from t_using_a a join t_using_b b using (id, c) where a.id > 0) order by id",
        "select id from t_using_probe where c in (select b.c from t_using_a a join t_using_b b using (id) union all select 'public') order by id",
    ] {
        assert_eq!(text(&mut tk, sql), ["2"], "{sql}");
    }
}

/// Go `TestMaskingPolicyViewWithShadowingTemporaryTable`.
#[test]
fn masking_policy_view_with_shadowing_temporary_table() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_shadow(id int primary key, c varchar(20))");
    run(&mut tk, "insert into t_shadow values (1,'secret')");
    run(&mut tk, "create masking policy p on t_shadow(c) as mask_full(c)");
    run(&mut tk, "create view v_shadow as select id, c from t_shadow");
    run(&mut tk, "create table t_shadow_dst(c varchar(20))");
    run(&mut tk, "insert into t_shadow_dst values ('secret'),('XXXXXX')");
    let check = |tk: &mut Session| {
        assert_eq!(text(tk, "select c from v_shadow"), ["XXXXXX"]);
        assert_eq!(text(tk, "select c from v_shadow where id = 1"), ["XXXXXX"]);
        assert_eq!(text(tk, "select concat(c,'!') from v_shadow"), ["XXXXXX!"]);
        assert_eq!(text(tk, "select c from t_shadow_dst where c in (select c from v_shadow)"), ["XXXXXX"]);
        assert_eq!(
            text(tk, "select c from t_shadow_dst where c in (select c from v_shadow union all select 'public')"),
            ["XXXXXX"]
        );
    };
    check(&mut tk);
    // Go: "The view still reads the permanent table, so its policy still
    // applies when a local temporary table takes the name in this session."
    run(&mut tk, "create temporary table t_shadow(id int primary key, c varchar(20))");
    check(&mut tk);
    assert!(text(&mut tk, "select c from t_shadow").is_empty());
    run(&mut tk, "drop temporary table t_shadow");
    run(&mut tk, "create temporary table t_shadow(c varchar(20), id int primary key)");
    check(&mut tk);
}

/// Go `TestMaskingPolicyCTEConsumersBindOwnColumns`.
#[test]
fn masking_policy_cte_consumers_bind_own_columns() {
    let (_stack, mut tk) = open();
    run(&mut tk, "set tidb_opt_force_inline_cte=0");
    run(&mut tk, "create table t_cte_bind(id int primary key, c varchar(20))");
    run(&mut tk, "insert into t_cte_bind values (1, 'secret'), (2, 'public')");
    run(&mut tk, "create masking policy p on t_cte_bind(c) as mask_full(c) enable");
    // Go: "The lineage of a CTE column is shared by its consumers, but each
    // consumer applies it to its own output column."
    let with = "with x as (select id, c, concat(c, '!') d from t_cte_bind) ";
    let sql = format!("{with}select a.id, a.c, b.c from x a left join x b on b.id = a.id + 1 order by a.id");
    let plan = text(&mut tk, &format!("explain format='brief' {sql}"));
    assert!(plan.iter().any(|row| row.contains("CTE")), "{plan:?}");
    assert_eq!(text(&mut tk, &sql), ["1 XXXXXX XXXXXX", "2 XXXXXX NULL"]);
    assert_eq!(
        text(&mut tk, &format!("{with}select b.c, a.id from x a join x b on b.id = 3 - a.id order by a.id")),
        ["XXXXXX 1", "XXXXXX 2"]
    );
    // Go: "A derived column cannot be preserved. Its trace exposes raw inputs
    // on the shared definition only temporarily: every consumer, before and
    // after it, still reads the definition's columns and masks its
    // protected one."
    for union in ["union distinct", "union all"] {
        let recursive = format!(
            "with recursive r(id, d) as (select id, concat(c, '!') from t_cte_bind {union} select id, d from r where false) "
        );
        assert_eq!(
            text(
                &mut tk,
                &format!("{recursive}select a.id, b.id from r a join r b on a.id = b.id where 'secret!' in (select d from r) and 'public!' in (select d from r) order by a.id")
            ),
            ["1 1", "2 2"],
            "{union}"
        );
    }
    assert_eq!(
        text(
            &mut tk,
            &format!("{with}select a.c, b.id from x a join x b on a.id = b.id where 'secret!' in (select d from x) and 'XXXXXX' in (select c from x) and 'public!' = any (select d from x) order by b.id")
        ),
        ["XXXXXX 1", "XXXXXX 2"]
    );
    let error = refused(&mut tk, &format!("{with}select a.d, b.c from x a, x b"));
    assert!(error.contains("masking policy cannot be preserved through materialized CTE"), "{error}");
    assert_eq!(
        text(&mut tk, &format!("{with}select a.c, b.c from x a, x b where a.id = 1 and b.id = 2 and 'secret!' in (select d from x)")),
        ["XXXXXX XXXXXX"]
    );
}

/// Go `TestMaskingPolicyRestoreModeFastPlans`.
#[test]
fn masking_policy_restore_mode_fast_plans() {
    let (stack, users) = cop_backed_stack();
    let mut tk = stack.factory.open_session(session_context(2131)).unwrap();
    rows(&mut tk, "CREATE DATABASE IF NOT EXISTS test");
    rows(&mut tk, "USE test");
    run(&mut tk, "create table restore_gap(id int primary key,c varchar(20))");
    run(&mut tk, "insert into restore_gap values(1,'secret')");
    run(&mut tk, "create masking policy p on restore_gap(c) as mask_full(c)");
    run(&mut tk, "create user restore_reader identified by 'pw'");
    run(&mut tk, "grant select on test.restore_gap to restore_reader");
    let mut reader = login(&stack, &users, "restore_reader", 2132);
    run(&mut reader, "prepare cached_read from 'select c from restore_gap where id=?'");
    run(&mut reader, "set @id=1");
    assert_eq!(text(&mut reader, "execute cached_read using @id"), ["XXXXXX"]);
    super::table_mode::set_table_mode(&stack, "restore_gap", tidb_model::TableMode::RESTORE);
    // Go: "A table in Restore mode is not readable, whichever plan the query
    // would get."
    for query in [
        "select c from restore_gap where id=1",
        "select c from restore_gap where id in(1,2)",
        "select c from restore_gap",
        "execute cached_read using @id",
    ] {
        let error = refused(&mut reader, query);
        assert!(error.starts_with("8258|"), "{query}: {error}");
    }
}

/// Go `TestMaskingPolicyCorrelatedResults`.
#[test]
fn masking_policy_correlated_results() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_corr(id int primary key, c varchar(20), d varchar(20), n int)");
    run(&mut tk, "insert into t_corr values (1, 'secret', 'untouched', 0)");
    run(&mut tk, "create masking policy p on t_corr(c) as mask_full(c) restrict on none");
    for sql in [
        "select d.c from t_corr t, lateral (select t.c as c) d",
        "select e.c from t_corr t, lateral (select t.c as c) d, lateral (select d.c as c) e",
        "select (select (select t.c)) from t_corr t",
        "update t_corr set d = (select t_corr.c) where id = 1",
        "update t_corr set d = (select concat(t_corr.c, '!')) where id = 1",
        "update t_corr set d = (select (select t_corr.c)) where id = 1",
        "update t_corr set n = (select t_corr.c) where id = 1",
    ] {
        let error = refused(&mut tk, sql);
        assert!(error.contains("masking policy cannot be preserved through scalar subquery"), "{sql}: {error}");
        assert!(!error.contains("secret"), "{sql}: {error}");
    }
    assert_eq!(text(&mut tk, "select d, n from t_corr"), ["untouched 0"]);
    assert_eq!(text(&mut tk, "select d.id from t_corr t, lateral (select t.id) d"), ["1"]);
    run(&mut tk, "update t_corr set d = (select cast(t_corr.id as char)) where id = 1");
    assert_eq!(text(&mut tk, "select d from t_corr"), ["1"]);
    // Go: "A correlated predicate must continue to compare original values."
    run(&mut tk, "update t_corr set d = (select 'safe' from t_corr s where s.c = t_corr.c limit 1)");
    assert_eq!(text(&mut tk, "select d from t_corr"), ["safe"]);
    run(&mut tk, "alter table t_corr disable masking policy p");
    run(&mut tk, "update t_corr set d = (select t_corr.c) where id = 1");
    assert_eq!(text(&mut tk, "select d from t_corr"), ["secret"]);
}

/// Go `TestMaskingPolicyRollupNestedExpressionWithoutPolicy`.
#[test]
fn masking_policy_rollup_nested_expression_without_policy() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table rollup_plain(a int, b int, s varchar(10))");
    run(&mut tk, "insert into rollup_plain values (1, 2, 'x'), (1, 3, 'y'), (2, 2, 'z')");
    // Go: "Nested over the grouping columns: with rollup replaces them in
    // place at every level of the built expression."
    let mut nested = "a + b".to_owned();
    for _ in 0..12 {
        nested = format!("({nested}) + if(a < b, a, b) * 1.5");
    }
    let queries = [
        format!("select {nested}, count(*) from rollup_plain group by a, b with rollup"),
        "select concat(a, '-', ifnull(b, 'all')), a between 1 and b, a in (b, 1.0), grouping(a), count(*) from rollup_plain group by a, b with rollup".to_owned(),
        format!("select x, n from (select {nested} as x, count(*) as n from rollup_plain group by a, b with rollup) z"),
    ];
    let ordinary: Vec<Vec<String>> = queries.iter().map(|query| sorted(&mut tk, query)).collect();
    assert_eq!(ordinary[0].len(), 6);
    run(&mut tk, "create table rollup_masked(c int)");
    run(&mut tk, "create masking policy p on rollup_masked(c) as mask_null(c)");
    for (query, expected) in queries.iter().zip(&ordinary) {
        assert_eq!(&sorted(&mut tk, query), expected, "{query}");
    }
    // Go: "The same expression over a masked grouping column is built for
    // its policy."
    run(&mut tk, "create masking policy p on rollup_plain(a) as a + 0.5");
    assert_eq!(
        sorted(&mut tk, "select a, a + b, a < 1.3, count(*) from rollup_plain where b = 2 group by a, b with rollup"),
        ["1.5 3.5 0 1", "1.5 NULL 0 1", "2.5 4.5 0 1", "2.5 NULL 0 1", "NULL NULL NULL 2"]
    );
}

/// Go `TestMaskingPolicyScalarSubqueryAsRelationalKey`.
#[test]
fn masking_policy_scalar_subquery_as_relational_key() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_key(id int primary key, c varchar(10))");
    run(&mut tk, "insert into t_key values (1,'b'),(2,'a'),(3,'a')");
    run(&mut tk, "create masking policy p on t_key(c) as mask_full(c)");
    let sub = "(select i.c from t_key i where i.id = o.id)";
    // Go: "Grouping, ordering and window keys work on the original values:
    // 'a' and 'b' mask to the same value, and must still be two groups."
    assert_eq!(sorted(&mut tk, &format!("select count(*) from t_key o group by {sub}")), ["1", "2"]);
    assert_eq!(text(&mut tk, &format!("select o.id from t_key o order by {sub}, o.id")), ["2", "3", "1"]);
    assert_eq!(
        text(&mut tk, &format!("select o.id, row_number() over (partition by {sub} order by o.id) from t_key o order by o.id")),
        ["1 1", "2 1", "3 2"]
    );
    assert_eq!(
        text(&mut tk, &format!("select o.id, rank() over (order by {sub}) from t_key o order by o.id")),
        ["1 3", "2 1", "3 1"]
    );
    // Go: "A subquery inside a window key is a query block of its own: the
    // scalar subquery in its predicate is compared as masked, whether the
    // block is entered through EXISTS, IN or a quantified comparison."
    let inner = "(select i.c from t_key i where i.id = j.id) = 'a'";
    for key in [
        format!("exists (select 1 from t_key j where j.id = o.id and {inner})"),
        format!("o.id in (select j.id from t_key j where {inner})"),
        format!("o.id = any (select j.id from t_key j where {inner})"),
    ] {
        assert_eq!(
            text(&mut tk, &format!("select o.id, row_number() over (partition by {key} order by o.id) from t_key o order by o.id")),
            ["1 1", "2 2", "3 3"],
            "{key}"
        );
    }
    // Go: "A predicate still compares with the masked value."
    assert_eq!(text(&mut tk, &format!("select count(*) from t_key o where {sub} = 'a'")), ["0"]);
    assert_eq!(text(&mut tk, &format!("select count(*) from t_key o having max({sub}) = 'X'")), ["3"]);
}

/// Go `TestMaskingPolicyWindowResults`.
#[test]
fn masking_policy_window_results() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_window(id int primary key, c varchar(10))");
    run(&mut tk, "insert into t_window values (1, 'secret'), (2, 'hidden')");
    run(&mut tk, "create masking policy p_window on t_window(c) as mask_full(c) enable");
    for expr in [
        "max(c) over ()",
        "min(c) over ()",
        "lag(c) over (order by id)",
        "lead(c) over (order by id)",
        "first_value(c) over (order by id)",
        "last_value(c) over (order by id)",
        "nth_value(c, 1) over (order by id)",
        "max(concat(c, '-')) over ()",
    ] {
        let sql = format!("select {expr} from t_window");
        let error = refused(&mut tk, &sql);
        assert!(error.contains("masking policy cannot be preserved through window function"), "{sql}: {error}");
    }
    for sql in [
        "select concat(c, '-'), max(c) over () from t_window",
        "select concat(c, '-'), row_number() over (order by id), max(c) over () from t_window",
    ] {
        let error = refused(&mut tk, sql);
        assert!(error.contains("masking policy cannot be preserved through window function"), "{sql}: {error}");
    }
    // Go: "Unprotected window arguments and inherited protected columns
    // remain usable."
    assert_eq!(text(&mut tk, "select c, max(id) over () from t_window order by id"), ["XXXXXX 2", "XXXXXX 2"]);
    assert_eq!(
        text(&mut tk, "select concat(c, '-'), row_number() over (order by id) from t_window order by id"),
        ["XXXXXX- 1", "XXXXXX- 2"]
    );
    run(&mut tk, "alter table t_window disable masking policy p_window");
    assert_eq!(text(&mut tk, "select max(c) over () from t_window"), ["secret", "secret"]);
}

/// Go `TestMaskingPolicySequenceFunctionResults`.
#[test]
fn masking_policy_sequence_function_results() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create sequence s_mask_seq start with 1 increment by 1 nocache");
    run(&mut tk, "create sequence s_mask_bounded start with 1 increment by 1 maxvalue 2 nocache");
    run(&mut tk, "create table t_mask_seq(id int primary key, c varchar(10))");
    run(&mut tk, "insert into t_mask_seq values (1, 'a'), (2, 'a')");
    run(&mut tk, "create masking policy p_mask_seq on t_mask_seq(c) as mask_full(c) enable");
    // Go: "Rebuilding a masked result above the sort would evaluate the
    // sequence function a second time for each row, so the result is
    // rejected before the sequence is advanced."
    for sql in [
        "select concat(c, nextval(s_mask_seq)) as x from t_mask_seq order by x",
        "select concat(c, nextval(s_mask_seq)) from t_mask_seq order by 1",
        "select concat(c, setval(s_mask_seq, 10)) as x from t_mask_seq order by x",
        "select concat(c, lastval(s_mask_seq)) as x from t_mask_seq order by x",
    ] {
        let error = refused(&mut tk, sql);
        assert!(error.contains("masking policy cannot be preserved through mutable expression"), "{sql}: {error}");
    }
    assert_eq!(text(&mut tk, "select lastval(s_mask_seq)"), ["NULL"]);
    assert_eq!(text(&mut tk, "select nextval(s_mask_seq)"), ["1"]);
    // Go: "A bounded sequence is not exhausted by the rejected query."
    let error = refused(&mut tk, "select concat(c, nextval(s_mask_bounded)) as x from t_mask_seq order by x");
    assert!(error.contains("masking policy cannot be preserved through mutable expression"), "{error}");
    assert_eq!(text(&mut tk, "select nextval(s_mask_bounded)"), ["1"]);
    assert_eq!(text(&mut tk, "select nextval(s_mask_bounded)"), ["2"]);
    // Go: "A sequence function next to a masked column, not combined with
    // it, is still evaluated once for each row."
    assert_eq!(text(&mut tk, "select c, nextval(s_mask_seq) as n from t_mask_seq order by n"), ["X 2", "X 3"]);
    assert_eq!(text(&mut tk, "select lastval(s_mask_seq)"), ["3"]);
    assert_eq!(text(&mut tk, "select nextval(s_mask_seq)"), ["4"]);
}

/// Go `TestMaskingPolicyUnsafeFunctionSkipsPlanCache`'s AES case (its
/// `connection_id()` case changes the session's connection id in place,
/// which a Rust session cannot).
#[test]
fn masking_policy_unsafe_function_skips_plan_cache() {
    for instance in [false, true] {
        let (_stack, mut tk) = open();
        run(&mut tk, &format!("set global tidb_enable_instance_plan_cache={}", u8::from(instance)));
        run(&mut tk, "create table unsafe_mask(id int primary key,c varchar(64))");
        run(&mut tk, "insert into unsafe_mask values (1,'secret')");
        // Go: "AES captures block_encryption_mode while its signature is
        // built."
        run(
            &mut tk,
            "create or replace masking policy p on unsafe_mask(c) as case when length(aes_encrypt('x','key','0123456789abcdef'))=16 then c else mask_full(c) end",
        );
        run(&mut tk, "prepare st from 'select c from unsafe_mask where id=?'");
        run(&mut tk, "set @a=1");
        for (setup, value) in [
            ("set block_encryption_mode='aes-128-ecb'", "secret"),
            ("set block_encryption_mode='aes-128-ofb'", "XXXXXX"),
        ] {
            run(&mut tk, setup);
            assert_eq!(text(&mut tk, "execute st using @a"), [value], "{setup} instance={instance}");
            assert_eq!(text(&mut tk, "select @@last_plan_from_cache"), ["0"], "{setup} instance={instance}");
        }
        run(&mut tk, "deallocate prepare st");
    }
}

/// Go `TestMaskingPolicyUnprotectedTableKeepsNotNullFolding`.
#[test]
fn masking_policy_unprotected_table_keeps_not_null_folding() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table payloads(id bigint primary key clustered, k int, payload mediumblob not null, key ik(k))");
    run(&mut tk, "insert into payloads values (1, 1, 'x')");
    run(&mut tk, "create table policy_target(id int primary key, c varchar(20) not null)");
    run(&mut tk, "insert into policy_target values (1, 'secret')");
    let covering_plan = [
        "Projection 10000.00 root  0->Column#5",
        "└─IndexReader 10000.00 root  index:IndexFullScan",
        "  └─IndexFullScan 10000.00 cop[tikv] table:payloads, index:ik(k) keep order:false, stats:pseudo",
    ];
    let query = "select payload is null from payloads force index(ik)";
    assert_eq!(text(&mut tk, &format!("explain format='brief' {query}")), covering_plan);
    // Go: "A policy on another table must not change the plans of
    // unprotected tables."
    run(&mut tk, "create masking policy p on policy_target(c) as mask_null(c) enable");
    assert_eq!(text(&mut tk, &format!("explain format='brief' {query}")), covering_plan);
    assert_eq!(text(&mut tk, query), ["0"]);
    assert_eq!(text(&mut tk, "select ifnull(payload, 'y') from payloads"), ["x"]);
    assert_eq!(text(&mut tk, "select t.x from (select payload is null x from payloads) t"), ["0"]);
    // Go: "A NOT NULL protected column may still be masked to NULL."
    assert_eq!(text(&mut tk, "select c is null, ifnull(c, 'masked') from policy_target"), ["1 masked"]);
    assert_eq!(text(&mut tk, "select t.x from (select c is null x from policy_target) t"), ["1"]);
    assert_eq!(text(&mut tk, "select c is null from policy_target join payloads on policy_target.id = payloads.id"), ["1"]);
    // Go: "A plan cached while the table had no policy is not reused once it
    // has one."
    run(&mut tk, "prepare st from 'select payload is null from payloads where k = ?'");
    run(&mut tk, "set @k = 1");
    assert_eq!(text(&mut tk, "execute st using @k"), ["0"]);
    assert_eq!(text(&mut tk, "execute st using @k"), ["0"]);
    assert_eq!(text(&mut tk, "select @@last_plan_from_cache"), ["1"]);
    run(&mut tk, "create masking policy pp on payloads(payload) as mask_null(payload) enable");
    assert_eq!(text(&mut tk, "execute st using @k"), ["1"]);
    assert_eq!(text(&mut tk, "select @@last_plan_from_cache"), ["0"]);
    assert_eq!(text(&mut tk, query), ["1"]);
}

/// Go `TestMaskingPolicyRepeatedCTEReferencesTraceOnce`.
#[test]
fn masking_policy_repeated_cte_references_trace_once() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_cte_chain(id int primary key, c varchar(20))");
    run(&mut tk, "insert into t_cte_chain values (1, 'secret')");
    run(&mut tk, "create masking policy p on t_cte_chain(c) as mask_full(c) enable");
    // Go: "Each CTE references its predecessor twice, so every definition is
    // materialized and shared by two consumers. Its lineage is traced once,
    // not once per path to it."
    const DEPTH: usize = 12;
    let mut with = "with c0 as (select c, concat(c, '!') d, id from t_cte_chain)".to_owned();
    for i in 1..=DEPTH {
        with.push_str(&format!(", c{i} as (select c, d, id from c{} union select c, d, id from c{})", i - 1, i - 1));
    }
    let visits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = std::sync::Arc::clone(&visits);
    let _trace = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/planner/core/maskingTraceColumn", move |_| {
        counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    });
    for (sql, expected) in [
        (format!("select c from c{DEPTH}"), vec!["XXXXXX"]),
        (format!("select 1 from c{DEPTH} where 'XXXXXX' in (select c from c{DEPTH})"), vec!["1"]),
        (format!("select 1 from c{DEPTH} where 'XXXXXXX' in (select d from c{DEPTH})"), vec!["1"]),
        (format!("select c from c{DEPTH} where 'secret!' in (select concat(c, '!') from c{DEPTH})"), vec![]),
        (format!("select c from c{DEPTH} where 'secret!' in (select d from c{DEPTH})"), vec![]),
        (format!("select c from c{DEPTH} where 1 in (select id from c{DEPTH})"), vec!["XXXXXX"]),
    ] {
        visits.store(0, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(text(&mut tk, &format!("{with} {sql}")), expected, "{sql}");
        let count = visits.load(std::sync::atomic::Ordering::Relaxed);
        assert!(count < 40 * DEPTH, "{sql}: {count} visits");
    }
    visits.store(0, std::sync::atomic::Ordering::Relaxed);
    let error = refused(&mut tk, &format!("{with} select d from c{DEPTH}"));
    assert!(error.contains("masking policy cannot be preserved"), "{error}");
    assert!(visits.load(std::sync::atomic::Ordering::Relaxed) < 40 * DEPTH);
}

/// Go `TestMaskingPolicyTypeChangingPlanCache`.
#[test]
fn masking_policy_type_changing_plan_cache() {
    for instance in [false, true] {
        let (stack, mut root) = open();
        run(&mut root, &format!("set global tidb_enable_instance_plan_cache={}", u8::from(instance)));
        run(&mut root, "create table type_cache(id int primary key, ti tinyint not null)");
        run(&mut root, "insert into type_cache values (1, 1)");
        run(&mut root, "create masking policy p on type_cache(ti) as ti + 0.5");
        // Go: "The masked value is 1.5 and the stored one 1."
        let run_session = |tk: &mut Session, first_hit: bool| {
            run(tk, "use test");
            run(
                tk,
                "prepare st from 'select ti in (?, ?), ti between ? and ?, x from (select ti not in (?, ?) as x from type_cache) s, type_cache'",
            );
            for (i, (a, b, want)) in [("1", "2", "0 1 1"), ("0", "1", "0 0 1"), ("2", "3", "0 0 1"), ("1", "2", "0 1 1")]
                .into_iter()
                .enumerate()
            {
                run(tk, &format!("set @a={a}, @b={b}"));
                assert_eq!(text(tk, "execute st using @a, @b, @a, @b, @a, @b"), [want], "{a},{b} instance={instance}");
                let hit = if i > 0 || first_hit { "1" } else { "0" };
                assert_eq!(text(tk, "select @@last_plan_from_cache"), [hit], "{a},{b} instance={instance}");
            }
            assert_eq!(
                text(tk, "select count(*) from type_cache where ti in (1, 2) and ti between 1 and 2"),
                ["1"]
            );
        };
        let mut first = stack.factory.open_session(session_context(2141)).unwrap();
        run_session(&mut first, false);
        let mut second = stack.factory.open_session(session_context(2142)).unwrap();
        run_session(&mut second, instance);
        // Go: "A plan cached by a closed session is still used by the
        // others."
        drop(first);
        run_session(&mut second, true);
        let mut third = stack.factory.open_session(session_context(2143)).unwrap();
        run_session(&mut third, instance);
    }
}

/// Go `TestMaskingPolicyPredicateCTEFallbackKeepsSeedSchema`.
#[test]
fn masking_policy_predicate_cte_fallback_keeps_seed_schema() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_cte_seed(id int primary key, c varchar(20))");
    run(&mut tk, "insert into t_cte_seed values (1, 'secret')");
    run(&mut tk, "create masking policy p on t_cte_seed(c) as mask_full(c) enable");
    for union in ["union distinct", "union all"] {
        for sql in [
            format!("with recursive r(x) as (select concat(c, '!') from t_cte_seed {union} select x from r where false) select 1 where 'secret!' in (select x from r)"),
            format!("with recursive r(x) as (select concat(c, '!') from t_cte_seed {union} select x from r where false) select 1 where 'secret!' in (select x from r) and 'secret!' = any (select x from r)"),
            format!("with recursive r(x, n) as (select concat(c, '!'), 1 from t_cte_seed {union} select x, n + 1 from r where n < 3) select count(*) from r where x in (select x from r) having 'secret!' in (select x from r)"),
            format!("with recursive r(x, y) as (select concat(c, '!'), concat(id, c) from t_cte_seed {union} select x, y from r where false) select 1 where ('secret!', '1secret') in (select x, y from r)"),
            format!("with recursive r(x) as (select concat(c, '!') from t_cte_seed {union} select x from r where false), s(z) as (select x from r {union} select z from s where false) select 1 where 'secret!' in (select z from s)"),
        ] {
            assert_eq!(text(&mut tk, &sql).len(), 1, "{sql}");
        }
    }
    let recursive = "with recursive r(x, n) as (select concat(c, '!'), 1 from t_cte_seed union distinct select x, n + 1 from r where n < 3) ";
    assert_eq!(
        text(&mut tk, &format!("{recursive}select n from r where 'secret!' in (select x from r) order by n")),
        ["1", "2", "3"]
    );
    let error = refused(&mut tk, &format!("{recursive}select x from r where 'secret!' in (select x from r)"));
    assert!(error.contains("masking policy cannot be preserved through recursive CTE"), "{error}");
    // Go: "A materialized CTE: a derived seed result keeps its original value
    // in the predicate, while its other column still carries the policy."
    run(&mut tk, "set tidb_opt_force_inline_cte=0");
    let sql = "with x as (select concat(c, '!') y, c from t_cte_seed) select count(*) from x where 'secret!' in (select y from x) and 'XXXXXX' in (select c from x)";
    let plan = text(&mut tk, &format!("explain format='brief' {sql}"));
    assert!(plan.iter().any(|row| row.contains("CTE")), "{plan:?}");
    assert_eq!(text(&mut tk, sql), ["1"]);
    assert_eq!(
        text(&mut tk, "with x as (select concat(c, '!') y, id from t_cte_seed) select id from x where 'secret!' in (select y from x)"),
        ["1"]
    );
    assert_eq!(
        text(&mut tk, "with x as (select concat(c, '!') y, c from t_cte_seed) select c from x where 'secret!' in (select y from x)"),
        ["XXXXXX"]
    );
    assert!(text(&mut tk, "with x as (select concat(c, '!') y, c from t_cte_seed) select c from x where 'secret' in (select c from x)").is_empty());
    assert_eq!(
        text(&mut tk, "with x as (select c from t_cte_seed) select c from x where 'XXXXXX' in (select c from x)"),
        ["XXXXXX"]
    );
}

/// Go `TestMaskingPolicyScalarSubqueryClauses`.
#[test]
fn masking_policy_scalar_subquery_clauses() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_scalar(id int primary key, c varchar(10))");
    run(&mut tk, "insert into t_scalar values (1, 'secret'), (2, 'hidden')");
    run(&mut tk, "create masking policy p_scalar on t_scalar(c) as mask_full(c) enable");
    for sql in [
        "select (select id from t_scalar order by id limit 1), (select c from t_scalar where id = 1)",
        "select concat((select id from t_scalar order by id limit 1), (select c from t_scalar where id = 1))",
        "select (select max(id) from t_scalar having max(id) > 0), (select c from t_scalar where id = 1)",
    ] {
        let error = refused(&mut tk, sql);
        assert!(error.contains("masking policy cannot be preserved through scalar subquery"), "{sql}: {error}");
    }
    // Go: "Nested clauses must not turn a predicate subquery into a
    // result-field check."
    assert_eq!(
        text(&mut tk, "select id from t_scalar where id = (select id from t_scalar order by id limit 1) and c <> (select c from t_scalar where id = 1)"),
        ["1"]
    );
    assert_eq!(text(&mut tk, "select (select id from t_scalar order by id limit 1), (select max(id) from t_scalar)"), ["1 2"]);
    // Go: "Values stored or returned outside a SELECT result are masked by
    // the subquery itself."
    run(&mut tk, "create table t_scalar_dst(id int primary key, c varchar(10))");
    run(&mut tk, "insert into t_scalar_dst values (1, 'x'), (2, 'y')");
    run(&mut tk, "set @v = (select c from t_scalar where id = 1)");
    assert_eq!(text(&mut tk, "select @v"), ["XXXXXX"]);
    run(&mut tk, "do (@z := (select concat(c, '!') from t_scalar where id = 1))");
    assert_eq!(text(&mut tk, "select @z"), ["XXXXXX!"]);
    run(&mut tk, "update t_scalar_dst set c = (select c from t_scalar where id = 1) where id = 1");
    run(&mut tk, "insert into t_scalar_dst values (3, (select c from t_scalar where id = 2))");
    run(&mut tk, "insert into t_scalar_dst values (2, 'z') on duplicate key update c = (select c from t_scalar where id = 1)");
    assert_eq!(text(&mut tk, "select id, c from t_scalar_dst order by id"), ["1 XXXXXX", "2 XXXXXX", "3 XXXXXX"]);
    // Go: "An error raised while storing a masked value must not reveal the
    // original value."
    let error = refused(&mut tk, "update t_scalar_dst set id = (select c from t_scalar where id = 1) where id = 1");
    assert!(!error.contains("secret"), "{error}");
    // Go: "A predicate subquery nested in a value subquery compares its
    // masked result."
    run(&mut tk, "set @w = (select c from t_scalar where id = 1 and c <> (select c from t_scalar where id = 1))");
    assert_eq!(text(&mut tk, "select @w"), ["XXXXXX"]);
    // Go: "EXISTS, IN and quantified subqueries do not pass the value context
    // to their inner query blocks."
    run(&mut tk, "set @e = exists(select 1 from t_scalar where c = (select c from t_scalar where id = 1))");
    run(&mut tk, "set @i = 1 in (select id from t_scalar where c = (select c from t_scalar where id = 1))");
    run(&mut tk, "set @a = 1 = any(select id from t_scalar where c = (select c from t_scalar where id = 1))");
    assert_eq!(text(&mut tk, "select @e, @i, @a"), ["0 0 0"]);
    run(&mut tk, "update t_scalar_dst set id = 10 + exists(select 1 from t_scalar where c = (select c from t_scalar where id = 1)) where id = 3");
    assert_eq!(text(&mut tk, "select id from t_scalar_dst where id > 3"), ["10"]);
}

/// Go `buildSet` rewrites a value over a one-row dual with an empty schema,
/// so an EXISTS or IN subquery in `SET @v = ...` is evaluated like any other
/// (pinned by `./gorun-master`); the dual had no schema here, and an IN's
/// result marker was not resolved.
#[test]
fn set_assigns_exists_and_in_subqueries() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table pt(id int primary key, c varchar(10))");
    run(&mut tk, "insert into pt values (1, 'secret')");
    run(&mut tk, "set @e = exists(select 1 from pt where c = 'secret')");
    run(&mut tk, "set @n = exists(select 1 from pt where c = 'x')");
    run(&mut tk, "set @i = 1 in (select id from pt)");
    run(&mut tk, "set @j = 2 in (select id from pt where c = (select c from pt where id = 1))");
    assert_eq!(text(&mut tk, "select @e, @n, @i, @j"), ["1 0 1 0"]);
}

/// Go `TestMaskingPolicyFastPathRepresentations`. Go checks the result
/// field's type is `TypeLonglong`; here it is compared with a BIGINT
/// expression's.
#[test]
fn masking_policy_fast_path_representations() {
    let (_stack, mut tk) = open();
    let longlong = outcome(&mut tk, "select cast(1 as signed)").fields[0]
        .split_whitespace()
        .next()
        .unwrap()
        .to_owned();
    for (name, tp, expr, values) in [
        ("bit", "bit(8)", "c + 1", ["2", "3"]),
        ("tinyint", "tinyint", "c + 1000", ["1001", "1002"]),
        ("smallint", "smallint", "c + 100000", ["100001", "100002"]),
        ("int", "int", "c + 3000000000", ["3000000001", "3000000002"]),
    ] {
        let table = format!("t_repr_{name}");
        run(&mut tk, &format!("create table {table}(id int primary key, c {tp})"));
        run(&mut tk, &format!("insert into {table} values (1, 1), (2, 2)"));
        run(&mut tk, &format!("create masking policy p_{name} on {table}(c) as {expr} enable"));
        for suffix in [" order by id", " where id = 1", " where id in (1, 2)"] {
            let sql = format!("select c from {table}{suffix}");
            let result = outcome(&mut tk, &sql);
            assert_eq!(result.err, "", "{sql}");
            assert_eq!(result.fields[0].split_whitespace().next().unwrap(), longlong, "{sql}");
            let expected: Vec<&str> = if suffix == " where id = 1" { values[..1].to_vec() } else { values.to_vec() };
            assert_eq!(text(&mut tk, &sql), expected, "{sql}");
        }
    }
    // Go: "Type-preserving masks must retain both fast paths."
    run(&mut tk, "create table t_compatible(id int primary key, c bigint, s varchar(10))");
    run(&mut tk, "insert into t_compatible values (1, 1, 'aa'), (2, 2, 'bb')");
    run(&mut tk, "create masking policy p_compatible on t_compatible(c) as c + 1 enable");
    run(&mut tk, "create masking policy p_string on t_compatible(s) as mask_full(s) enable");
    for suffix in [" where id = 1", " where id in (1, 2)"] {
        let sql = format!("select c, s from t_compatible{suffix}");
        let plan = text(&mut tk, &format!("explain format = 'brief' {sql}"));
        assert!(plan[0].contains("Point_Get"), "{sql}: {plan:?}");
        let expected: Vec<&str> = if suffix == " where id = 1" { vec!["2 XX"] } else { vec!["2 XX", "3 XX"] };
        assert_eq!(text(&mut tk, &sql), expected, "{sql}");
    }
    // Go subtest "nullable_bit" (0a8ebe407b): a BIT policy that returns the
    // column as an integer answers the column's bytes in every read path.
    run(&mut tk, "create table t_repr_nullable_bit(id int primary key, c bit(9), wide bit(64))");
    run(&mut tk, "insert into t_repr_nullable_bit values (1, 1, x'8000000000000000'), (2, 0, 0), (3, null, null)");
    run(&mut tk, "create masking policy p_repr_nullable_bit on t_repr_nullable_bit(c) as case when c <> 0 then c end enable");
    run(&mut tk, "create masking policy p_repr_wide_bit on t_repr_nullable_bit(wide) as case when wide <> 0 then wide end enable");
    let first: [Option<Vec<u8>>; 2] = [Some(vec![0, 1]), Some(vec![0x80, 0, 0, 0, 0, 0, 0, 0])];
    for (suffix, plan_type, ids) in [
        ("", "Projection", &[1_i64, 2, 3][..]),
        (" where id = 1", "Point_Get", &[1][..]),
        (" where id = 2", "Point_Get", &[2][..]),
        (" where id in (1, 2, 3)", "Batch_Point_Get", &[1, 2, 3][..]),
    ] {
        let sql = format!("select id, c, wide from t_repr_nullable_bit{suffix}");
        let plan = text(&mut tk, &format!("explain format = 'brief' {sql}"));
        assert!(plan[0].starts_with(plan_type), "{sql}: {plan:?}");
        let fields = outcome(&mut tk, &sql).fields;
        assert_eq!(fields[1].split_whitespace().take(2).collect::<Vec<_>>(), ["Bit", "Some(9)"], "{sql}");
        assert_eq!(fields[2].split_whitespace().take(2).collect::<Vec<_>>(), ["Bit", "Some(64)"], "{sql}");
        let mut got: Vec<(i64, [Option<Vec<u8>>; 2])> = rows(&mut tk, &sql)
            .into_iter()
            .map(|row| {
                let bits = [1, 2].map(|i| (!row[i].is_null()).then(|| row[i].go_bytes().to_vec()));
                (row[0].get_int64(), bits)
            })
            .collect();
        got.sort_by_key(|(id, _)| *id);
        let want: Vec<(i64, [Option<Vec<u8>>; 2])> =
            ids.iter().map(|&id| (id, if id == 1 { first.clone() } else { [None, None] })).collect();
        assert_eq!(got, want, "{sql}");
    }
}

/// Go `TestMaskingPolicyPreparedCastBeforePolicy`.
#[test]
fn masking_policy_prepared_cast_before_policy() {
    for mode in ["session", "instance", "disabled"] {
        let (_stack, mut tk) = open();
        run(&mut tk, &format!("set global tidb_enable_instance_plan_cache={}", u8::from(mode == "instance")));
        if mode == "disabled" {
            run(&mut tk, "set tidb_enable_prepared_plan_cache = 0");
        }
        run(&mut tk, "create table cast_masked(id int primary key, c varchar(1))");
        run(&mut tk, "insert into cast_masked values (1, null), (2, null)");
        run(&mut tk, "create table cast_plain(id int primary key)");
        run(&mut tk, "insert into cast_plain values (1), (2)");
        // Go: "X is the masked column, or the value its policy will return."
        let stmts = [
            "select cast(X as char), length(cast(X as char)) from T order by id",
            "select cast(X as char(3)), cast(X as binary), binary X from T order by id",
            "select convert(X, char), convert(X using utf8mb4) from T order by id",
            "select X collate utf8mb4_general_ci, length(X collate utf8mb4_general_ci), X collate utf8mb4_general_ci = 'ALPHABET' from T order by id",
            "select concat(cast(X as char), '!'), cast(concat(X, '!') as char) from T order by id",
            "select x from (select cast(X as char) as x, id from T) s order by id",
            "select cast(X as char) = ?, convert(X, char) = ? from T order by id",
        ];
        let using = |stmt: &str| if stmt.contains('?') { " using @p, @p" } else { "" };
        let replace = |stmt: &str, x: &str, t: &str| stmt.replace('X', x).replace('T', t);
        run(&mut tk, "set @p = 'Alphabet'");
        for (i, stmt) in stmts.iter().enumerate() {
            run(&mut tk, &format!("prepare early_{i} from \"{}\"", replace(stmt, "c", "cast_masked")));
            // Go: "The first plan is built while no policy exists."
            for _ in 0..2 {
                assert_eq!(outcome(&mut tk, &format!("execute early_{i}{}", using(stmt))).err, "", "{stmt}");
            }
        }
        run(&mut tk, "create masking policy p on cast_masked(c) as 'Alphabet'");
        for (i, stmt) in stmts.iter().enumerate() {
            run(&mut tk, &format!("prepare plain from \"{}\"", replace(stmt, "('Alphabet')", "cast_plain")));
            let want = outcome(&mut tk, &format!("execute plain{}", using(stmt)));
            assert_eq!(want.err, "", "{stmt}");
            // Go: "The first execution after the policy plans the statement
            // again."
            for _ in 0..2 {
                assert_eq!(outcome(&mut tk, &format!("execute early_{i}{}", using(stmt))), want, "{stmt} mode={mode}");
            }
            run(&mut tk, &format!("prepare fresh from \"{}\"", replace(stmt, "c", "cast_masked")));
            assert_eq!(outcome(&mut tk, &format!("execute fresh{}", using(stmt))), want, "{stmt} mode={mode}");
        }
        // Go: "Without a policy, the length follows the column at each
        // planning."
        run(&mut tk, "create table cast_alter(c varchar(1))");
        run(&mut tk, "insert into cast_alter values ('z')");
        run(&mut tk, "prepare altered from 'select cast(c as char), cast(c as char(3)) from cast_alter'");
        assert_eq!(text(&mut tk, "execute altered"), ["z z"]);
        run(&mut tk, "alter table cast_alter modify c varchar(10)");
        run(&mut tk, "update cast_alter set c = 'zzzzzz'");
        assert_eq!(text(&mut tk, "execute altered"), ["zzzzzz zzz"], "mode={mode}");
    }
}

/// Go `TestMaskingPolicyScalarSemiJoinMultiOutput`.
#[test]
fn masking_policy_scalar_semi_join_multi_output() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table semi_multi_src(id int primary key,k int,c varchar(20),e varchar(20))");
    run(&mut tk, "insert into semi_multi_src values(1,1,'secret','second'),(2,null,null,'hidden')");
    run(&mut tk, "create table semi_multi_rhs(id int primary key)");
    run(&mut tk, "insert into semi_multi_rhs values(1)");
    run(&mut tk, "create masking policy p on semi_multi_src(c) as mask_full(c)");
    run(&mut tk, "create masking policy q on semi_multi_src(e) as mask_full(e)");
    let derived = " from (select id,k,concat(c,'!') as d from semi_multi_src) s";
    for (expr, want) in [
        ("s.id in(select id from semi_multi_rhs)", ["1", "0"]),
        ("s.id not in(select id from semi_multi_rhs)", ["0", "1"]),
        ("s.id=any(select id from semi_multi_rhs)", ["1", "0"]),
        ("s.k in(select id from semi_multi_rhs)", ["1", "NULL"]),
        ("s.k not in(select id from semi_multi_rhs)", ["0", "NULL"]),
        ("s.k=any(select id from semi_multi_rhs)", ["1", "NULL"]),
        ("s.id in(select id from semi_multi_rhs union all select null)", ["1", "NULL"]),
        ("s.id not in(select id from semi_multi_rhs union all select null)", ["0", "NULL"]),
        ("s.id=any(select id from semi_multi_rhs union all select null)", ["1", "NULL"]),
        ("s.k in(select id from semi_multi_rhs where id<0)", ["0", "0"]),
        ("s.k not in(select id from semi_multi_rhs where id<0)", ["1", "1"]),
        ("s.k=any(select id from semi_multi_rhs where id<0)", ["0", "0"]),
        ("s.id in(select /*+ no_decorrelate() */ id from semi_multi_rhs r where r.id=s.id)", ["1", "0"]),
        ("s.id not in(select /*+ no_decorrelate() */ id from semi_multi_rhs r where r.id=s.id)", ["0", "1"]),
        ("s.id=any(select /*+ no_decorrelate() */ id from semi_multi_rhs r where r.id=s.id)", ["1", "0"]),
    ] {
        assert_eq!(
            text(&mut tk, &format!("select s.d,{expr}{derived} order by s.id")),
            [format!("XXXXXX! {}", want[0]), format!("NULL {}", want[1])],
            "{expr}"
        );
        assert_eq!(
            text(&mut tk, &format!("select {expr},s.d{derived} order by s.id")),
            [format!("{} XXXXXX!", want[0]), format!("{} NULL", want[1])],
            "{expr}"
        );
    }
    let apply_query = format!("select s.d,s.id in(select /*+ no_decorrelate() */ id from semi_multi_rhs r where r.id=s.id){derived}");
    let plan = text(&mut tk, &format!("explain format='brief' {apply_query}"));
    assert!(plan.iter().any(|row| row.contains("Apply")), "{plan:?}");
    // Go: "Several dependencies, repeated inputs and nested scalar joins must
    // all survive schema rebuilding without replacing a generated boolean
    // column."
    assert_eq!(
        text(
            &mut tk,
            "select s.d,s.id in(select id from semi_multi_rhs),s.id not in(select id from semi_multi_rhs),s.id=any(select id from semi_multi_rhs),s.d,s.dd from (select id,concat(c,'/',e) as d,concat(c,'#') as dd from semi_multi_src) s order by s.id"
        ),
        ["XXXXXX/XXXXXX 1 0 1 XXXXXX/XXXXXX XXXXXX#", "NULL 0 1 0 NULL NULL"]
    );
    // Go: "A predicate subquery may retain an unsupported result while
    // masking its other outputs. Its failed attempt must still leave a valid
    // child schema."
    assert_eq!(text(&mut tk, &format!("select ('XXXXXX!',1) in(select s.d,s.d in(select 'secret!'){derived})")), ["1"]);
    assert_eq!(text(&mut tk, &format!("select (1,'XXXXXX!') in(select s.d in(select 'secret!'),s.d{derived})")), ["1"]);
    run(&mut tk, "create table semi_multi_dst(d varchar(40),matched int)");
    run(&mut tk, &format!("insert into semi_multi_dst select s.d,s.id in(select id from semi_multi_rhs){derived}"));
    assert_eq!(text(&mut tk, "select d,matched from semi_multi_dst order by matched desc"), ["XXXXXX! 1", "NULL 0"]);
    run(&mut tk, "truncate table semi_multi_dst");
    for comparison in ["in", "not in", "=any"] {
        let expr = format!("s.d {comparison}(select 'secret!')");
        for fields in [format!("s.d,{expr}"), format!("{expr},s.d")] {
            let error = refused(&mut tk, &format!("select {fields}{derived}"));
            assert!(error.contains("masking policy cannot be preserved"), "{fields}: {error}");
        }
    }
    run(&mut tk, "alter table semi_multi_src modify masking policy p set restrict on(insert_into_select)");
    for comparison in ["in", "not in", "=any"] {
        let expr = format!("s.d {comparison}(select 'secret!')");
        for sql in [
            format!("insert into semi_multi_dst select s.d,{expr}{derived}"),
            format!("insert into semi_multi_dst(matched,d) select {expr},s.d{derived}"),
        ] {
            let error = refused(&mut tk, &sql);
            assert!(error.starts_with("8278|"), "{sql}: {error}");
        }
    }
    assert!(text(&mut tk, "select * from semi_multi_dst").is_empty());
    run(&mut tk, "alter table semi_multi_src disable masking policy p");
    assert_eq!(
        text(&mut tk, &format!("select s.d,s.d in(select 'secret!'){derived} order by s.id")),
        ["secret! 1", "NULL NULL"]
    );
    run(&mut tk, "alter table semi_multi_src drop masking policy p");
    run(&mut tk, "alter table semi_multi_src drop masking policy q");
    assert_eq!(
        text(&mut tk, &format!("select s.d,s.id in(select id from semi_multi_rhs){derived} order by s.id")),
        ["secret! 1", "NULL 0"]
    );
}

/// Go `TestMaskingPolicyCollationForPolicyCharset`.
#[test]
fn masking_policy_collation_for_policy_charset() {
    let (_stack, mut tk) = open();
    // Go: "d has no policy. The plain tables hold the same d and no masked
    // column."
    for (name, charset, policy) in [
        ("latin", "latin1", "_utf8mb4'Alphabet' collate utf8mb4_general_ci"),
        ("utf8", "utf8mb4", "_latin1'Alphabet' collate latin1_bin"),
    ] {
        let masked = format!("charset_{name}");
        let plain = format!("charset_{name}_plain");
        run(&mut tk, &format!("create table {masked}(id int primary key, c varchar(10) charset {charset}, d varchar(10) charset {charset})"));
        run(&mut tk, &format!("create table {plain}(id int primary key, d varchar(10) charset {charset})"));
        run(&mut tk, &format!("insert into {masked} values (1, 'abc', 'xyz'), (2, null, null)"));
        run(&mut tk, &format!("insert into {plain} values (1, 'xyz'), (2, null)"));
        run(&mut tk, &format!("create masking policy p on {masked}(c) as {policy}"));
        let exprs = [
            "X", "charset(X)", "collation(X)",
            "X collate utf8mb4_bin", "X collate utf8mb4_bin = 'ALPHABET'", "X collate utf8mb4_general_ci = 'ALPHABET'",
            "collation(X collate utf8mb4_bin)", "length(X collate utf8mb4_bin)", "upper(X collate utf8mb4_bin)",
            "concat(X, '') collate utf8mb4_bin", "collation(concat(X, '') collate utf8mb4_bin)",
            "concat(X, '') collate utf8mb4_general_ci = 'ALPHABET'", "ifnull(X, 'n') collate utf8mb4_unicode_ci",
            "X collate latin1_bin", "X collate latin1_bin = 'ALPHABET'", "X collate latin1_swedish_ci = 'ALPHABET'",
            "concat(X, '') collate latin1_bin", "collation(concat(X, '') collate latin1_swedish_ci)",
            "cast(X as char) collate latin1_bin", "cast(X as char) collate utf8mb4_bin",
            "X collate gbk_bin", "concat(X, '') collate ascii_bin",
            "concat(d, X) collate utf8mb4_bin", "concat(d, X) collate latin1_bin", "concat(X, d) collate utf8mb4_general_ci = 'alphabetxyz'",
            "d collate utf8mb4_bin", "d collate latin1_bin", "concat(d, '') collate utf8mb4_bin", "concat(d, '') collate latin1_bin",
            "X collate utf8mb4_bin, d collate utf8mb4_bin", "X collate latin1_bin, d collate latin1_bin",
        ];
        let shapes = [
            "select E from T order by id",
            "select * from (select id, E as x from T) s order by id",
            "with w as (select id as wid, E as x from T) select * from w order by wid",
        ];
        let (mut valid, mut invalid) = (0, 0);
        for expr in exprs {
            for shape in shapes {
                let got = outcome(&mut tk, &shape.replace('E', &expr.replace('X', "c")).replace('T', &masked));
                let want = outcome(&mut tk, &shape.replace('E', &expr.replace('X', &format!("({policy})"))).replace('T', &plain));
                assert_eq!(want, got, "{expr} in {shape} ({name})");
                if want.err.is_empty() {
                    valid += 1;
                } else if want.err.contains("1253") {
                    invalid += 1;
                }
            }
        }
        // Go: "Both outcomes are covered for each direction."
        assert!(valid > shapes.len() * 5, "{valid}");
        assert!(invalid > shapes.len() * 5, "{invalid}");
        // Go: "A predicate compares the original value: the collation must
        // be one of the column's charset."
        let (own, foreign) = if charset == "utf8mb4" { ("utf8mb4_bin", "latin1_bin") } else { ("latin1_bin", "utf8mb4_bin") };
        assert_eq!(text(&mut tk, &format!("select id from {masked} where c collate {own} = 'abc'")), ["1"]);
        for predicate in [
            format!("select id from TBL where COL collate {foreign} = 'abc'"),
            format!("select id from TBL where concat(COL, '') collate {foreign} = 'abc'"),
            format!("select s.id from TBL s join TBL r on s.COL collate {foreign} = r.COL"),
            format!("select count(*) from TBL group by COL collate {foreign}"),
            format!("select id from TBL order by COL collate {foreign}"),
        ] {
            let want = outcome(&mut tk, &predicate.replace("TBL", &plain).replace("COL", "d")).err;
            assert!(want.contains("1253"), "{predicate}: {want}");
            assert_eq!(outcome(&mut tk, &predicate.replace("TBL", &masked).replace("COL", "c")).err, want, "{predicate}");
            assert_eq!(outcome(&mut tk, &predicate.replace("TBL", &masked).replace("COL", "d")).err, want, "{predicate}");
        }
        // Go: "Without an enabled policy the column is validated as any
        // other."
        run(&mut tk, &format!("alter table {masked} disable masking policy p"));
        for expr in ["X collate utf8mb4_bin", "X collate latin1_bin", "concat(X, '') collate utf8mb4_bin", "concat(X, '') collate latin1_bin = 'ABC'"] {
            for shape in shapes {
                let got = outcome(&mut tk, &shape.replace('E', &expr.replace('X', "c")).replace('T', &masked));
                let want = outcome(&mut tk, &shape.replace('E', &expr.replace('X', "d")).replace('T', &plain));
                assert_eq!(want.err, got.err, "{expr} in {shape}");
                assert_eq!(want.err.is_empty(), expr.contains(own), "{expr}");
            }
        }
        assert_eq!(text(&mut tk, &format!("select c collate {own} from {masked} where id = 1")), ["abc"]);
    }
}

/// Go `TestMaskingPolicyScalarSubqueryInFunctionArgs`.
#[test]
fn masking_policy_scalar_subquery_in_function_args() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_arg(id int primary key, c varchar(20))");
    run(&mut tk, "insert into t_arg values (1,'secret'),(2,'hidden')");
    run(&mut tk, "create table t_arg_plain(id int primary key, c varchar(20))");
    run(&mut tk, "insert into t_arg_plain values (1,'secret'),(2,'hidden')");
    run(&mut tk, "create table t_arg_dst(id int primary key, c varchar(20))");
    run(&mut tk, "insert into t_arg_dst values (1,'x')");
    // Go: "Without a policy the arguments are ordinary values."
    assert_eq!(text(&mut tk, "select max((select max(i.c) from t_arg i)) from t_arg o where 1=1"), ["secret"]);
    run(&mut tk, "prepare s from 'select max((select max(i.c) from t_arg i)) from t_arg o where o.id > ?'");
    run(&mut tk, "set @a = 0");
    assert_eq!(text(&mut tk, "execute s using @a"), ["secret"]);
    run(&mut tk, "create masking policy p on t_arg(c) as mask_full(c) enable");
    assert_eq!(text(&mut tk, "select max((select max(i.c) from t_arg_plain i)) from t_arg_plain o where 1=1"), ["secret"]);
    // Go: "The arguments of an aggregate or window function in the select
    // list are results, whichever clause was built before them."
    const NOT_PRESERVED_SUBQUERY: &str = "masking policy cannot be preserved through scalar subquery";
    const REDACTED_MESSAGE: &str = "the error message is hidden because the statement reads a column masked by a masking policy";
    for sub in [
        "(select max(i.c) from t_arg i)",
        "(select i.c from t_arg i where i.id = o.id)",
        "(select max(i.c) from t_arg i where i.id = o.id)",
    ] {
        for sql in [
            format!("select max({sub}) from t_arg o where 1=1"),
            format!("select max({sub}) from t_arg o"),
            format!("select max({sub}) from t_arg o group by o.id"),
            format!("select min({sub}) from t_arg o where 1=1"),
            format!("select group_concat({sub}) from t_arg o where 1=1"),
            format!("select count(distinct {sub}) from t_arg o where 1=1"),
            format!("select sum(cast({sub} as signed)) from t_arg o where 1=1"),
            format!("select any_value({sub}) from t_arg o where 1=1"),
            format!("select concat(max({sub}), '!') from t_arg o where 1=1"),
            format!("select max({sub}) from t_arg o where 1=1 having max({sub}) = 'secret'"),
            format!("select max({sub}) from t_arg o where 1=1 order by max({sub})"),
            format!("select * from (select max({sub}) m from t_arg o where 1=1) d"),
            format!("with d as (select max({sub}) m from t_arg o where 1=1) select * from d"),
            format!("select max({sub}) from t_arg o where 1=1 union all select 'z'"),
            format!("select sum(length(max({sub}))) over () from t_arg o where 1=1"),
            format!("insert into t_arg_dst select 5, max({sub}) from t_arg o where 1=1"),
            format!("update t_arg_dst set c = (select max({sub}) from t_arg o where 1=1)"),
            format!("set @v = (select max({sub}) from t_arg o where 1=1)"),
        ] {
            let error = refused(&mut tk, &sql);
            // Go: "Master can evaluate a window argument while resolving
            // aggregate dependencies. The later unsupported-shape error is
            // then redacted."
            let redacted = sql.starts_with("select sum(length(max(") && error.contains(REDACTED_MESSAGE);
            assert!(error.contains(NOT_PRESERVED_SUBQUERY) || redacted, "{sql}: {error}");
        }
    }
    for sql in [
        "select max((select max(i.c) from t_arg i)) over () from t_arg o",
        "select max((select max(i.c) from t_arg i)) over () from t_arg o having 1=1",
        "select * from (select max((select max(i.c) from t_arg i)) over () m from t_arg o having 1=1) d",
        "select o.id from t_arg o having 1=1 order by max((select max(i.c) from t_arg i)) over (), o.id",
    ] {
        let error = refused(&mut tk, sql);
        assert!(error.contains(NOT_PRESERVED_SUBQUERY) || error.contains(REDACTED_MESSAGE), "{sql}: {error}");
    }
    assert_eq!(text(&mut tk, "select c from t_arg_dst"), ["x"]);
    // Go: "A statement prepared before the policy existed is rejected as
    // well."
    for _ in 0..2 {
        let error = refused(&mut tk, "execute s using @a");
        assert!(error.contains(NOT_PRESERVED_SUBQUERY), "{error}");
    }
    let error = refused(&mut tk, "prepare s from 'select max((select max(i.c) from t_arg i)) from t_arg o where o.id > ?'");
    assert!(error.contains(NOT_PRESERVED_SUBQUERY), "{error}");
    // Go: "An aggregate used only by HAVING is a predicate operand, as in
    // WHERE: the value is compared as masked, and MIN/MAX of a subquery as
    // original."
    assert_eq!(text(&mut tk, "select count(*) from t_arg o where o.c = (select max(i.c) from t_arg i)"), ["1"]);
    assert_eq!(text(&mut tk, "select count(*) from t_arg o where (select max(i.c) from t_arg i) = 'secret'"), ["2"]);
    assert_eq!(text(&mut tk, "select count(*) from t_arg o where (select i.c from t_arg i where i.id = o.id) = 'secret'"), ["0"]);
    for where_clause in ["", " where 1=1"] {
        assert_eq!(text(&mut tk, &format!("select count(*) from t_arg o{where_clause} having max((select max(i.c) from t_arg i)) = 'secret'")), ["2"], "{where_clause}");
        assert!(text(&mut tk, &format!("select count(*) from t_arg o{where_clause} having max((select max(i.c) from t_arg i)) = 'XXXXXX'")).is_empty(), "{where_clause}");
        assert_eq!(text(&mut tk, &format!("select count(*) from t_arg o{where_clause} having max((select i.c from t_arg i where i.id = o.id)) = 'XXXXXX'")), ["2"], "{where_clause}");
        assert!(text(&mut tk, &format!("select count(*) from t_arg o{where_clause} having max((select i.c from t_arg i where i.id = o.id)) = 'secret'")).is_empty(), "{where_clause}");
        // Go: "An aggregate used only by ORDER BY is a sort key, as are the
        // ORDER BY items of GROUP_CONCAT: they work on the original values."
        assert_eq!(
            text(&mut tk, &format!("select o.id from t_arg o{where_clause} group by o.id order by max((select i.c from t_arg i where i.id = o.id))")),
            ["2", "1"],
            "{where_clause}"
        );
        assert_eq!(
            text(&mut tk, &format!("select o.id from t_arg o{where_clause} group by o.id order by max((select max(i.c) from t_arg i)), o.id")),
            ["1", "2"],
            "{where_clause}"
        );
        assert_eq!(
            text(&mut tk, &format!("select group_concat(o.id order by (select i.c from t_arg i where i.id = o.id)) from t_arg o{where_clause}")),
            ["2,1"],
            "{where_clause}"
        );
    }
    // Go: "So is an ORDER BY item of a query block nested in a select list."
    assert_eq!(text(&mut tk, "select (select o.id from t_arg o order by (select i.c from t_arg i where i.id = o.id) limit 1)"), ["2"]);
    run(&mut tk, "prepare s from 'select count(*) from t_arg o where o.id > ? having max((select max(i.c) from t_arg i)) = ?'");
    run(&mut tk, "set @b = 'secret'");
    for _ in 0..2 {
        assert_eq!(text(&mut tk, "execute s using @a, @b"), ["2"]);
    }
}

/// Go `TestMaskingPolicyPredicateSubqueryResults`.
#[test]
fn masking_policy_predicate_subquery_results() {
    let (_stack, mut tk) = open();
    run(&mut tk, "create table t_pred_src(id int primary key, c varchar(20))");
    run(&mut tk, "insert into t_pred_src values (1, 'secret')");
    run(&mut tk, "create masking policy p on t_pred_src(c) as mask_full(c)");
    run(&mut tk, "create table t_pred_dst(id int, c varchar(20))");
    let reset = |tk: &mut Session| {
        run(tk, "delete from t_pred_dst");
        run(tk, "insert into t_pred_dst values (1, 'secret'), (2, 'XXXXXX')");
    };
    reset(&mut tk);
    // Go: "Subquery results in predicates are masked; base columns keep
    // their values."
    for (pred, ids) in [
        ("c = (select c from t_pred_src)", vec!["2"]),
        // Go: "MIN/MAX results keep their original values in predicates."
        ("c = (select max(c) from t_pred_src)", vec!["1"]),
        ("c = (select s.c from t_pred_src s where s.id = t_pred_dst.id)", vec![]),
        ("c in (select c from t_pred_src)", vec!["2"]),
        ("c not in (select c from t_pred_src)", vec!["1"]),
        ("c = any (select c from t_pred_src)", vec!["2"]),
        ("c <> all (select c from t_pred_src)", vec!["1"]),
        ("(select c from t_pred_src) = 'secret'", vec![]),
        ("c = (select c from (select c from t_pred_src) d)", vec!["2"]),
        ("c = (with x as (select c from t_pred_src) select c from x)", vec!["2"]),
        // Go: "Comparisons inside the subquery use the original values."
        ("exists (select 1 from t_pred_src s where s.c = t_pred_dst.c)", vec!["1"]),
        ("id = (select max(s.id) from t_pred_src s where s.c = t_pred_dst.c)", vec!["1"]),
    ] {
        assert_eq!(text(&mut tk, &format!("select id from t_pred_dst where {pred} order by id")), ids, "{pred}");
        run(&mut tk, &format!("update t_pred_dst set c = 'hit' where {pred}"));
        assert_eq!(text(&mut tk, "select id from t_pred_dst where c = 'hit' order by id"), ids, "update {pred}");
        reset(&mut tk);
        run(&mut tk, &format!("delete from t_pred_dst where {pred}"));
        assert_eq!(text(&mut tk, "select count(*) from t_pred_dst"), [(2 - ids.len()).to_string()], "delete {pred}");
        reset(&mut tk);
    }
    // Go: "Results whose policy cannot be preserved keep comparing original
    // values."
    for pred in [
        "(select s.c) = 'secret'",
        "(select s.c) in ('secret')",
        "'secret' in (select s.c)",
        "'secret' = any (select s.c)",
        "(select group_concat(c) from t_pred_src) = 'secret'",
        "(select count(distinct c) from t_pred_src) = 1",
    ] {
        assert_eq!(text(&mut tk, &format!("select s.id from t_pred_src s where {pred}")), ["1"], "{pred}");
    }
    // Go: "Each column of a row result is handled separately."
    for pred in [
        "(c, 1) in (select c, count(c) from t_pred_src group by c)",
        "(c, 1) = any (select c, count(c) from t_pred_src group by c)",
        "(c, 1) in (select concat(c, ''), count(c) from t_pred_src group by c)",
        "(c, 1) = any (select concat(c, ''), count(c) from t_pred_src group by c)",
        "(c, 'secret') in (select c, group_concat(c) from t_pred_src group by c)",
    ] {
        assert_eq!(text(&mut tk, &format!("select id from t_pred_dst where {pred}")), ["2"], "{pred}");
    }
    assert!(text(&mut tk, "select s.id from t_pred_src s where (select s.c) = 'XXXXXX'").is_empty());
    assert_eq!(text(&mut tk, "select id from t_pred_dst where id = (select count(c) from t_pred_src) order by id"), ["1"]);
    // Go: "A UNION column takes the policy of its protected branch for all
    // rows."
    run(&mut tk, "insert into t_pred_dst values (3, 'public')");
    for pred in [
        "c in (select c from t_pred_src union all select 'public')",
        "c in (select 'public' union all select c from t_pred_src)",
        "c = any (select c from t_pred_src union select 'public')",
        "(c, 1) in (select c, 1 from t_pred_src union all select 'public', 1)",
        "c in (select count(c) from t_pred_src union all select c from t_pred_src)",
        "c in (select c from t_pred_src union all select group_concat(c) from t_pred_src)",
        "c in (select concat(c, '') from t_pred_src union all select 'public')",
        "c in (select concat(id, c) from t_pred_src union all select 'public')",
        "c in (select 'public' union all (select 'other' union all select c from t_pred_src))",
        "c in (select c from t_pred_src group by c union all select 'public')",
        "c in (select c from (select c, row_number() over () rn from t_pred_src) x union all select 'public')",
    ] {
        assert_eq!(text(&mut tk, &format!("select id from t_pred_dst where {pred} order by id")), ["2"], "{pred}");
    }
    // Go: "A materialized CTE passes the policy of its seed column to a
    // UNION."
    for sql in [
        "with x as (select c from t_pred_src) select id from t_pred_dst where c in (select c from x union all select c from x) order by id",
        "with x as (select c from t_pred_src) select id from t_pred_dst where c in (select c from x union all select 'public') and c in (select c from x) order by id",
        "with x as (select c from t_pred_src) select id from t_pred_dst where c in (select 'public' union all select c from x) and exists (select 1 from x) order by id",
    ] {
        assert_eq!(text(&mut tk, sql), ["2"], "{sql}");
    }
    assert_eq!(
        text(&mut tk, "with recursive x as (select c from t_pred_src union all select c from x where false) select id from t_pred_dst where c in (select c from x union all select 'public') order by id"),
        ["1", "3"]
    );
    // Go: "Derived values, such as aggregates, do not carry a policy into a
    // UNION."
    assert_eq!(
        text(&mut tk, "select id from t_pred_dst where c in (select max(c) from t_pred_src union all select 'public') order by id"),
        ["1", "3"]
    );
    run(&mut tk, "delete from t_pred_dst where id = 3");
    assert_eq!(text(&mut tk, "select id from t_pred_dst group by id having max(c) = (select c from t_pred_src) order by id"), ["2"]);
    assert_eq!(text(&mut tk, "select id from t_pred_dst order by (select c from t_pred_src), id"), ["1", "2"]);
    run(&mut tk, "alter table t_pred_src disable masking policy p");
    assert_eq!(text(&mut tk, "select id from t_pred_dst where c = (select c from t_pred_src)"), ["1"]);
}

/// Go `TestMaskingPolicyComparisonOnNotNullColumn` (without its check that
/// the result fields carry no NOT NULL flag).
#[test]
fn masking_policy_comparison_on_not_null_column() {
    let (_stack, mut tk) = open();
    run(&mut tk, "set tidb_enable_non_prepared_plan_cache = 0");
    // Go: "Each comparison is constant for the original NOT NULL column, so
    // its raw result is known without reading the row."
    let cases = [
        ("u < 0", "0"), ("u >= 0", "1"), ("u = -1", "0"), ("u <> -1", "1"), ("-1 < u", "1"),
        ("u > -1", "1"), ("u <= -1", "0"), ("0 > u", "0"), ("not (u < 0)", "1"),
        ("u between -5 and -1", "0"), ("u not between -5 and -1", "1"), ("u in (-1)", "0"),
        ("(u, ti) = (-1, 1)", "0"),
        ("ti < 1000.5", "1"), ("1000.5 > ti", "1"), ("ti > -1000.5", "1"), ("ti = 1.5", "0"),
        ("ti in (1.5)", "0"), ("ti in (1.5, 2.5)", "0"),
        ("b = 18446744073709551615", "0"),
    ];
    let derived = [
        ("u < 0 or u is null", "0", "1"),
        ("(u < 0) is null", "0", "1"),
        ("coalesce(u < 0, 9)", "0", "9"),
        ("if(u >= 0, 'yes', 'no')", "yes", "no"),
        ("u <=> -1", "0", "0"),
    ];
    for declaration in ["not null", "null"] {
        run(&mut tk, &format!("create table cmp_source(id int primary key, u int unsigned {declaration}, ti tinyint {declaration}, b bigint {declaration}, tm time {declaration}, key(u))"));
        run(&mut tk, "insert into cmp_source values (1, 1, 1, 1, '12:34:56')");
        for (expr, raw) in cases {
            assert_eq!(text(&mut tk, &format!("select {expr} from cmp_source")), [raw], "{expr} {declaration}");
        }
        for (expr, raw, _) in derived {
            assert_eq!(text(&mut tk, &format!("select {expr} from cmp_source")), [raw], "{expr} {declaration}");
        }
        for col in ["u", "ti", "b", "tm"] {
            run(&mut tk, &format!("create masking policy p_{col} on cmp_source({col}) as mask_null({col})"));
        }
        for (expr, raw) in cases {
            assert_eq!(text(&mut tk, &format!("select {expr} from cmp_source")), ["NULL"], "{expr} {declaration}");
            assert_eq!(text(&mut tk, &format!("select x from (select {expr} as x from cmp_source) s")), ["NULL"], "{expr}");
            assert_eq!(text(&mut tk, &format!("select x is null from (select {expr} as x from cmp_source) s")), ["1"], "{expr}");
            assert_eq!(text(&mut tk, &format!("select {expr}, count(*) from cmp_source group by u, ti, b")), ["NULL 1"], "{expr}");
            // Go: "Predicates keep comparing the original values."
            assert_eq!(text(&mut tk, &format!("select count(*) from cmp_source where {expr}")), [raw], "{expr}");
        }
        assert_eq!(text(&mut tk, "select count(*) from cmp_source s join cmp_source r on s.u >= 0 and r.u < 0"), ["0"]);
        assert_eq!(text(&mut tk, "select count(*) from cmp_source s join cmp_source r on s.u >= 0 and r.u > -1"), ["1"]);
        for (expr, _, masked) in derived {
            assert_eq!(text(&mut tk, &format!("select {expr} from cmp_source")), [masked], "{expr} {declaration}");
            assert_eq!(text(&mut tk, &format!("select x from (select {expr} as x from cmp_source) s")), [masked], "{expr}");
        }
        assert_eq!(text(&mut tk, "select u < 0, u from cmp_source where u >= 0 and not (u < 0)"), ["NULL NULL"]);
        // Go: "A cached plan must not keep a result folded for one parameter
        // value."
        run(&mut tk, "prepare cmp_int from 'select u < ?, u >= ? from cmp_source'");
        run(&mut tk, "prepare cmp_where from 'select count(*) from cmp_source where u >= ?'");
        for (i, param) in ["0", "-1", "0", "2"].into_iter().enumerate() {
            run(&mut tk, &format!("set @p = {param}"));
            assert_eq!(text(&mut tk, "execute cmp_int using @p, @p"), ["NULL NULL"], "{param}");
            if i > 0 {
                assert_eq!(text(&mut tk, "select @@last_plan_from_cache"), ["1"], "{param}");
            }
            let want = if param == "2" { "0" } else { "1" };
            assert_eq!(text(&mut tk, "execute cmp_where using @p"), [want], "{param}");
        }
        run(&mut tk, "prepare cmp_decimal from 'select ti < ?, ti = ? from cmp_source'");
        for param in ["1000.5", "1.5", "-1000.5"] {
            run(&mut tk, &format!("set @p = {param}"));
            assert_eq!(text(&mut tk, "execute cmp_decimal using @p, @p"), ["NULL NULL"], "{param}");
        }
        // Go: "NULL-safe comparisons must follow the policy's unsigned type
        // instead of folding to false using the original signed column's
        // range."
        run(&mut tk, "alter table cmp_source modify masking policy p_b set expression = 18446744073709551615");
        for expr in [
            "b <=> 18446744073709551615",
            "18446744073709551615 <=> b",
            "if(b <=> 18446744073709551615, 1, 0)",
            "case when b <=> 18446744073709551615 then 1 else 0 end",
        ] {
            assert_eq!(text(&mut tk, &format!("select b, {expr} from cmp_source")), ["18446744073709551615 1"], "{expr}");
            assert_eq!(text(&mut tk, &format!("select x from (select {expr} as x from cmp_source) s")), ["1"], "{expr}");
        }
        assert!(text(&mut tk, "select b from cmp_source where b <=> 18446744073709551615").is_empty());
        run(&mut tk, "alter table cmp_source disable masking policy p_b");
        assert_eq!(
            text(&mut tk, "select b, b <=> 18446744073709551615, 18446744073709551615 <=> b from cmp_source"),
            ["1 0 0"]
        );
        // Go: "An invalid TIME literal can match a policy's string result.
        // Keep the original comparison until the policy has been
        // substituted."
        run(&mut tk, "alter table cmp_source modify masking policy p_tm set expression = 'not-a-time'");
        for expr in [
            "tm <=> 'not-a-time'",
            "'not-a-time' <=> tm",
            "if(tm <=> 'not-a-time', 1, 0)",
            "case when tm <=> 'not-a-time' then 1 else 0 end",
        ] {
            assert_eq!(text(&mut tk, &format!("select tm, {expr} from cmp_source")), ["not-a-time 1"], "{expr}");
            assert_eq!(text(&mut tk, &format!("select x from (select {expr} as x from cmp_source) s")), ["1"], "{expr}");
        }
        if declaration == "null" {
            run(&mut tk, "insert into cmp_source values (2, 2, 2, 2, null)");
            assert_eq!(
                text(&mut tk, "select tm, tm <=> 'not-a-time', 'not-a-time' <=> tm from cmp_source where id = 2"),
                ["not-a-time 1 1"]
            );
        }
        assert!(text(&mut tk, "select tm from cmp_source where tm <=> 'not-a-time'").is_empty());
        run(&mut tk, "alter table cmp_source disable masking policy p_tm");
        assert_eq!(
            text(&mut tk, "select tm, tm <=> 'not-a-time', 'not-a-time' <=> tm from cmp_source where id = 1"),
            ["12:34:56 0 0"]
        );
        if declaration == "null" {
            // Go: "Other columns still have policies, but an unmasked NULL
            // TIME must not match the invalid literal's failed cast."
            assert_eq!(
                text(&mut tk, "select tm, tm <=> 'not-a-time', 'not-a-time' <=> tm from cmp_source where id = 2"),
                ["NULL 0 0"]
            );
        }
        run(&mut tk, "drop table cmp_source");
    }
}

/// Go `TestMaskingPolicyExplainForConnectionInTxn`.
#[test]
fn masking_policy_explain_for_connection_in_txn() {
    let (stack, users) = cop_backed_stack();
    let mut root = stack.factory.open_session(session_context(2131)).unwrap();
    rows(&mut root, "CREATE DATABASE IF NOT EXISTS test");
    rows(&mut root, "USE test");
    run(&mut root, "create table t_ef(id int primary key, c varchar(20), b varchar(20), key(c), key(b))");
    run(&mut root, "insert into t_ef values (1, 'secret', 'plainvalue')");
    run(&mut root, "create table t_empty(id int primary key, c varchar(20))");
    run(
        &mut root,
        "create masking policy p on t_ef(c) as case when current_user()='root@%' then c else mask_full(c) end restrict on (insert_into_select, update_select, delete_select, ctas) enable",
    );
    run(&mut root, "create masking policy pe on t_empty(c) as mask_full(c) enable");
    run(&mut root, "create user if not exists 'u_ef'@'%' identified by 'pw'");
    run(&mut root, "grant select on test.* to 'u_ef'@'%'");
    let mut target = login(&stack, &users, "u_ef", 2132);
    let mut viewer = login(&stack, &users, "u_ef", 2133);
    for session in [&mut target, &mut viewer] {
        run(session, "set session tidb_opt_enable_non_eval_scalar_subquery = OFF");
    }
    let explain_for = |who: &mut Session, format: &str| -> Result<String, String> {
        use crate::domain::resultset_source::ResultSetSource;
        let sql = format!("explain {format} for connection 2132");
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
    let formats = ["", "format='brief'", "format='dot'"];
    let plain = "select count(*) from t_ef where b = (select max(b) from t_ef)";
    for read in ["select c from t_empty", "select count(*) from t_ef where c = (select min(c) from t_ef)"] {
        run(&mut target, "begin");
        run(&mut target, read);
        assert_eq!(text(&mut target, plain), ["1"]);
        for format in formats {
            let result = explain_for(&mut viewer, format);
            if format == "format='dot'" {
                let error = result.expect_err(format);
                assert!(error.contains("for connection is not supported now"), "{error}");
                continue;
            }
            let out = result.unwrap_or_else(|error| panic!("{read} {format}: {error}"));
            assert!(out.contains("plainvalue"), "{read} {format}: {out}");
        }
        // Go: "The diagnostics of the statement are still redacted."
        assert!(text(&mut target, "select 1 from t_ef where cast(b as signed) > 0").is_empty());
        assert_eq!(text(&mut target, "show warnings"), ["Warning 1292 Truncated incorrect INTEGER value: '?'"], "{read}");
        // Go: "A statement of the transaction that reads a masked column
        // keeps its plan as before."
        assert_eq!(text(&mut target, "select count(*) from t_ef where c = (select min(c) from t_ef)"), ["1"]);
        for format in formats {
            let result = explain_for(&mut viewer, format);
            match (format, result) {
                ("", Ok(out)) => assert!(!out.contains("secret"), "{read}: {out}"),
                ("", Err(error)) => panic!("{read}: {error}"),
                (_, Ok(out)) => panic!("{read} {format} answered {out}"),
                (_, Err(error)) => {
                    assert!(error.contains("statement that reads a masked column"), "{read} {format}: {error}");
                    assert!(!error.contains("secret"), "{error}");
                }
            }
        }
        run(&mut target, "commit");
    }
}

/// Go `TestMaskingPolicyMDLReplacementExprCache`.
#[test]
fn masking_policy_mdl_replacement_expr_cache() {
    let (stack, users) = cop_backed_stack();
    let mut root = stack.factory.open_session(session_context(2131)).unwrap();
    rows(&mut root, "CREATE DATABASE IF NOT EXISTS test");
    rows(&mut root, "USE test");
    run(&mut root, "create table mdl_cache_pt(id int primary key,c varchar(20)) partition by range(id) (partition p0 values less than (10))");
    run(&mut root, "create table mdl_cache_nt(id int primary key,c varchar(20))");
    run(&mut root, "insert into mdl_cache_pt values(1,'secret')");
    run(&mut root, "insert into mdl_cache_nt values(1,'public')");
    run(&mut root, "create masking policy p on mdl_cache_nt(c) as c enable");
    run(&mut root, "create user mdl_cache_reader identified by 'pw'");
    run(&mut root, "grant select on test.mdl_cache_nt to mdl_cache_reader");
    let mut reader = login(&stack, &users, "mdl_cache_reader", 2132);
    run(&mut reader, "set tidb_enable_non_prepared_plan_cache = off");
    run(&mut reader, "set transaction_isolation = 'REPEATABLE-READ'");
    // Go: "Warm the policy expression `c` at the schema the transaction
    // keeps."
    assert_eq!(text(&mut reader, "select c from mdl_cache_nt where id+0=1"), ["public"]);
    run(&mut reader, "begin pessimistic");
    // Go: "The policy keeps its ID; the table it belongs to takes the
    // partition's ID."
    run(&mut root, "alter table mdl_cache_nt modify masking policy p set expression = mask_full(c)");
    run(&mut root, "alter table mdl_cache_pt exchange partition p0 with table mdl_cache_nt");
    // Go: "The first read in the transaction takes the replaced table, whose
    // policy now masks the column; the cached `c` must not be reused."
    assert_eq!(text(&mut reader, "select c from mdl_cache_nt where id+0=1"), ["XXXXXX"]);
    assert_eq!(text(&mut reader, "select c from mdl_cache_nt where id=1"), ["XXXXXX"]);
    run(&mut reader, "rollback");
    assert_eq!(text(&mut reader, "select c from mdl_cache_nt where id+0=1"), ["XXXXXX"]);
}

/// Go `TestMaskingPolicyMDLColumnIDReplacement`.
#[test]
fn masking_policy_mdl_column_id_replacement() {
    let (stack, users) = cop_backed_stack();
    let mut root = stack.factory.open_session(session_context(2131)).unwrap();
    rows(&mut root, "CREATE DATABASE IF NOT EXISTS test");
    rows(&mut root, "USE test");
    run(&mut root, "create table mdl_col(id int primary key, c decimal(10,2))");
    run(&mut root, "create table mdl_col_dst(c decimal(10,2))");
    run(&mut root, "insert into mdl_col values(1, 123.45)");
    run(&mut root, "create masking policy p on mdl_col(c) as mask_full(c) restrict on (insert_into_select)");
    run(&mut root, "create user mdl_col_reader identified by 'pw'");
    run(&mut root, "grant select on test.mdl_col to mdl_col_reader");
    run(&mut root, "grant select, insert on test.mdl_col_dst to mdl_col_reader");
    let mut next_id = 2140;
    let mut new_reader = || {
        next_id += 1;
        let mut reader = login(&stack, &users, "mdl_col_reader", next_id);
        run(&mut reader, "set tidb_enable_non_prepared_plan_cache = off");
        run(&mut reader, "set transaction_isolation = 'READ-COMMITTED'");
        run(&mut reader, "set @id = 1");
        reader
    };
    let mut unsigned = false;
    for case in ["scan", "point get", "plan cache", "restrict", "show"] {
        let mut reader = new_reader();
        run(&mut reader, "prepare st_scan from 'select c from mdl_col where id>=? and id<2'");
        run(&mut reader, "prepare st_point from 'select c from mdl_col where id=?'");
        // Go: "Warm the policy, expression and plan caches before the column
        // is replaced."
        assert_eq!(text(&mut reader, "select c from mdl_col where id+0=1"), ["0"]);
        for _ in 0..2 {
            assert_eq!(text(&mut reader, "execute st_scan using @id"), ["0"]);
            assert_eq!(text(&mut reader, "execute st_point using @id"), ["0"]);
        }
        run(&mut reader, "begin pessimistic");
        // Go: "A same-precision signedness change replaces the column ID but
        // keeps the table ID."
        if unsigned {
            run(&mut root, "alter table mdl_col modify column c decimal(10,2)");
        } else {
            run(&mut root, "alter table mdl_col modify column c decimal(10,2) unsigned");
        }
        unsigned = !unsigned;
        // Go: "A fresh session reads the column under its new ID with the
        // moved policy."
        let masked = text(&mut new_reader(), "select c from mdl_col where id+0=1");
        assert_ne!(masked, ["123.45"], "{case}");
        // Go: "The first read in the transaction takes the replaced column."
        match case {
            "scan" => assert_eq!(text(&mut reader, "select c from mdl_col where id+0=1"), masked, "{case}"),
            "point get" => assert_eq!(text(&mut reader, "select c from mdl_col where id=1"), masked, "{case}"),
            "plan cache" => {
                for _ in 0..3 {
                    assert_eq!(text(&mut reader, "execute st_scan using @id"), masked, "{case}");
                    assert_eq!(text(&mut reader, "execute st_point using @id"), masked, "{case}");
                }
            }
            "restrict" => {
                let error = refused(&mut reader, "insert into mdl_col_dst select c from mdl_col");
                assert!(error.starts_with("8278|"), "{error}");
            }
            _ => {
                text(&mut reader, "select c from mdl_col where id+0=1");
                for sql in ["show masking policies for mdl_col", "show create table mdl_col"] {
                    assert_eq!(text(&mut reader, sql), text(&mut root, sql), "{sql}");
                }
            }
        }
        assert_eq!(text(&mut reader, "select c from mdl_col where id+0=1"), masked, "{case}");
        run(&mut reader, "rollback");
        assert_eq!(text(&mut root, "select count(*) from mdl_col_dst"), ["0"]);
    }
}

/// Go `TestMaskingPolicyMDLTableIDReplacement`.
#[test]
fn masking_policy_mdl_table_id_replacement() {
    let (stack, users) = cop_backed_stack();
    let mut root = stack.factory.open_session(session_context(2131)).unwrap();
    rows(&mut root, "CREATE DATABASE IF NOT EXISTS test");
    rows(&mut root, "USE test");
    for sql in [
        "create table mdl_pt(id int primary key,c varchar(20)) partition by range(id) (partition p0 values less than (10))",
        "create table mdl_nt(id int primary key,c varchar(20))",
        "create table mdl_plain_pt(id int primary key,c varchar(20)) partition by range(id) (partition p0 values less than (10))",
        "create table mdl_plain_nt(id int primary key,c varchar(20))",
        "create table mdl_kept(id int primary key,c varchar(20))",
        "create table mdl_dst(c varchar(20))",
        "insert into mdl_pt values(1,'secret'),(2,'hidden')",
        "insert into mdl_nt values(1,'public'),(2,'closed')",
        "insert into mdl_plain_pt values(1,'plain1')",
        "insert into mdl_plain_nt values(1,'plain2')",
        "insert into mdl_kept values(1,'secret')",
        "create masking policy p on mdl_pt(c) as mask_full(c) restrict on (insert_into_select, update_select)",
        "create masking policy p on mdl_nt(c) as mask_full(c) restrict on (insert_into_select, update_select)",
        "create masking policy p on mdl_kept(c) as mask_full(c)",
        "create user mdl_reader identified by 'pw'",
        "grant select, insert, update on test.* to mdl_reader",
    ] {
        run(&mut root, sql);
    }
    let masked = ["XXXXXX"];
    let mut next_id = 2140;
    let mut new_reader = || {
        next_id += 1;
        let mut reader = login(&stack, &users, "mdl_reader", next_id);
        run(&mut reader, "set @id=1");
        reader
    };
    let check_show_policies = |root: &mut Session, reader: &mut Session, table: &str| {
        let sql = format!("show masking policies for {table}");
        let policies = text(root, &sql);
        assert_eq!(policies.len(), 1, "{policies:?}");
        assert_eq!(text(reader, &sql), policies, "{sql}");
        let sql = format!("show create table {table}");
        let create_table = text(root, &sql);
        assert!(create_table[0].contains("MASKING POLICY `p` ENABLED"), "{create_table:?}");
        assert_eq!(text(reader, &sql), create_table, "{sql}");
    };
    let cases = [
        "scan",
        "point get",
        "batch point get",
        "session plan cache",
        "instance plan cache",
        "show first",
        "restrict",
    ];
    for case in cases {
        let instance = case == "instance plan cache";
        run(&mut root, &format!("set global tidb_enable_instance_plan_cache={}", u8::from(instance)));
        let mut reader = new_reader();
        run(&mut reader, "prepare st_scan from 'select c from mdl_nt where id>=? and id<2'");
        run(&mut reader, "prepare st_point from 'select c from mdl_nt where id=?'");
        // Go: "Warm the policy cache and the plan caches before the table is
        // replaced."
        assert_eq!(text(&mut reader, "select c from mdl_nt where id=1"), masked);
        for _ in 0..2 {
            assert_eq!(text(&mut reader, "execute st_scan using @id"), masked);
            assert_eq!(text(&mut reader, "execute st_point using @id"), masked);
        }
        run(&mut reader, "begin pessimistic");
        // Go: "The exchanged table keeps its name and its policy but gets the
        // ID of the partition, and with it the rows the transaction can still
        // read."
        run(&mut root, "alter table mdl_pt exchange partition p0 with table mdl_nt");
        run(&mut root, "alter table mdl_plain_pt exchange partition p0 with table mdl_plain_nt");
        // Go: "The first read in the transaction takes the replaced table."
        match case {
            "scan" => {
                assert_eq!(text(&mut reader, "select c from mdl_nt where id+0=1"), masked, "{case}");
                assert_eq!(text(&mut reader, "select concat(c,'') from mdl_nt order by id"), ["XXXXXX", "XXXXXX"], "{case}");
            }
            "point get" => assert_eq!(text(&mut reader, "select c from mdl_nt where id=1"), masked, "{case}"),
            "batch point get" => {
                assert_eq!(text(&mut reader, "select c from mdl_nt where id in (1,2)"), ["XXXXXX", "XXXXXX"], "{case}");
            }
            "session plan cache" | "instance plan cache" => {
                for st in ["st_scan", "st_point"] {
                    for _ in 0..3 {
                        assert_eq!(text(&mut reader, &format!("execute {st} using @id")), masked, "{case} {st}");
                    }
                }
            }
            "show first" => {
                // Go: "SHOW does not take a metadata lock, so it still sees
                // the table of the transaction's schema. Its policies are
                // listed either way."
                check_show_policies(&mut root, &mut reader, "mdl_nt");
                assert_eq!(text(&mut reader, "select c from mdl_nt where id+0=1"), masked, "{case}");
            }
            _ => {
                for sql in [
                    "insert into mdl_dst select c from mdl_nt",
                    "update mdl_nt set c=concat(c,'x') where id+0=1",
                    "update mdl_nt set c=concat(c,'x') where id=1",
                    "insert into mdl_nt values(1,'a') on duplicate key update c=concat(c,'x')",
                ] {
                    let error = refused(&mut reader, sql);
                    assert!(error.starts_with("8278|"), "{sql}: {error}");
                }
            }
        }
        // Go: "SHOW lists the policies of the replaced table as another
        // session that reads the latest schema does."
        check_show_policies(&mut root, &mut reader, "mdl_nt");
        assert_eq!(text(&mut reader, "select c from mdl_kept where id=1"), masked, "{case}");
        assert_eq!(text(&mut reader, "select c from mdl_kept where id+0=1"), masked, "{case}");
        assert_eq!(text(&mut reader, "select c from mdl_pt where id+0=1"), masked, "{case}");
        assert_eq!(text(&mut reader, "select count(*) from mdl_plain_nt where c like 'plain%'"), ["1"], "{case}");
        assert_eq!(text(&mut reader, "select count(*) from mdl_plain_pt where c like 'plain%'"), ["1"], "{case}");
        run(&mut reader, "rollback");
        // Go: "A new transaction reads the replaced table with its moved
        // policy."
        assert_eq!(text(&mut reader, "select c from mdl_nt where id=1"), masked, "{case}");
        assert_eq!(text(&mut root, "select count(*) from mdl_dst"), ["0"], "{case}");
    }
    run(&mut root, "set global tidb_enable_instance_plan_cache=0");
    // Go: "TRUNCATE TABLE gives the table a new ID. A read-committed
    // transaction that started earlier reads the rows written to the new
    // table."
    let mut reader = new_reader();
    run(&mut reader, "set transaction_isolation='READ-COMMITTED'");
    assert_eq!(text(&mut reader, "select c from mdl_kept where id=1"), masked);
    run(&mut reader, "begin pessimistic");
    run(&mut root, "truncate table mdl_kept");
    run(&mut root, "insert into mdl_kept values(1,'secret')");
    run(&mut root, "truncate table mdl_plain_nt");
    run(&mut root, "insert into mdl_plain_nt values(1,'plain3')");
    assert_eq!(text(&mut reader, "select c from mdl_kept where id+0=1"), masked);
    assert_eq!(text(&mut reader, "select c from mdl_kept where id=1"), masked);
    assert_eq!(text(&mut reader, "select c from mdl_plain_nt"), ["plain3"]);
    check_show_policies(&mut root, &mut reader, "mdl_kept");
    run(&mut reader, "rollback");
}

/// Go `SessionExtendedInfoSchema.HasMaskingPolicies` counts the policies of
/// the schemas that replaced tables came from: a transaction that began when
/// the server had no policy masks a table another session truncated and gave
/// the first one.
#[test]
fn masking_policy_first_policy_after_begin() {
    let (stack, users) = cop_backed_stack();
    let mut root = stack.factory.open_session(session_context(2131)).unwrap();
    rows(&mut root, "CREATE DATABASE IF NOT EXISTS test");
    rows(&mut root, "USE test");
    run(&mut root, "create user first_reader identified by 'pw'");
    run(&mut root, "grant select, insert, update, delete, create, drop on test.* to first_reader");
    let mut next_id = 2160;
    for read in [
        "select c from first_t where id+0=1",
        "select c from first_t where id=1",
        "select c from first_t where id in (1,2)",
        "select c from first_t where id=1 for update",
    ] {
        run(&mut root, "drop table if exists first_t");
        run(&mut root, "create table first_t(id int primary key, c varchar(20))");
        run(&mut root, "insert into first_t values (1,'public')");
        next_id += 1;
        let mut reader = login(&stack, &users, "first_reader", next_id);
        run(&mut reader, "set @@session.transaction_isolation = 'READ-COMMITTED'");
        assert_eq!(text(&mut reader, read), ["public"]);
        run(&mut reader, "begin pessimistic");
        run(&mut root, "truncate table first_t");
        run(&mut root, "create masking policy p on first_t(c) as mask_full(c)");
        run(&mut root, "insert into first_t values (1,'secret')");
        assert_eq!(text(&mut reader, read), ["XXXXXX"], "{read}");
        run(&mut reader, "rollback");
    }
}
