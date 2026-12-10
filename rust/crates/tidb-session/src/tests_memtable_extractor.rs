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

//! Memory-table predicate extractors as `executor/explainfor.test` records
//! them: the claimed predicates leave the Selection, EXPLAIN prints them as
//! the scan's operator info, and the reader applies them.

use crate::tests_support::row_text;
use crate::Session;

fn explain(session: &mut Session, sql: &str) -> Vec<Vec<String>> {
    row_text(session.run(&format!("explain format='plan_tree' {sql}")))
        .into_iter()
        .map(|row| row.into_iter().skip(1).collect())
        .collect()
}

/// Go `ClusterTableExtractor` and `ClusterLogTableExtractor`: type and
/// instance become request filters, the log's time range a millisecond
/// window, and nothing is left for a Selection.
#[test]
fn cluster_table_predicates_become_the_scan_request() {
    let mut session = Session::new();
    assert_eq!(
        explain(
            &mut session,
            "select * from information_schema.cluster_config where type in ('tikv', 'tidb')"
        ),
        vec![vec![
            "root",
            "table:CLUSTER_CONFIG",
            "node_types:[\"tidb\",\"tikv\"]"
        ]]
    );
    assert_eq!(
        explain(
            &mut session,
            "select * from information_schema.cluster_config where type='tidb' and instance='192.168.1.7:2379'"
        ),
        vec![vec![
            "root",
            "table:CLUSTER_CONFIG",
            "node_types:[\"tidb\"], instances:[\"192.168.1.7:2379\"]"
        ]]
    );
    assert_eq!(
        explain(
            &mut session,
            "select * from information_schema.cluster_log where level in ('warn','error') and time >= '2019-12-23 16:10:13' and time <= '2019-12-23 16:30:13'"
        ),
        vec![vec![
            "root",
            "table:CLUSTER_LOG",
            "start_time:2019-12-23 16:10:13, end_time:2019-12-23 16:30:13, log_levels:[\"error\",\"warn\"]"
        ]]
    );
}

/// Go `clusterLogRetriever.initialize`: the search needs both bounds and at
/// least one narrowing filter; a contradiction reads nothing at all.
#[test]
fn a_cluster_log_search_needs_bounds_and_a_filter() {
    let mut session = Session::new();
    let error_of = |session: &mut Session, sql: &str| {
        session
            .run(sql)
            .err()
            .unwrap_or_else(|| panic!("{sql} was accepted"))
            .to_string()
    };
    assert_eq!(
        error_of(&mut session, "select * from information_schema.cluster_log"),
        "denied to scan logs, please specified the start time, such as `time > '2020-01-01 00:00:00'`"
    );
    assert_eq!(
        error_of(
            &mut session,
            "select * from information_schema.cluster_log where time >= '2019-12-23 16:10:13'"
        ),
        "denied to scan logs, please specified the end time, such as `time < '2020-01-01 00:00:00'`"
    );
    assert_eq!(
        error_of(
            &mut session,
            "select * from information_schema.cluster_log where time >= '2019-12-23 16:10:13' and time < '2019-12-23 16:30:13'"
        ),
        "denied to scan full logs (use `SELECT * FROM cluster_log WHERE message LIKE '%'` explicitly if intentionally)"
    );
    assert_eq!(
        row_text(session.run(
            "select * from information_schema.cluster_log where time >= '2019-12-23 16:30:13' and time < '2019-12-23 16:10:13'"
        )),
        Vec::<Vec<String>>::new()
    );
}

/// Go `InfoSchemaBaseExtractor`: names are lower-cased and matched
/// case-insensitively, `LIKE` becomes a case-insensitive prefilter that keeps
/// the predicate for a recheck, and EXPLAIN prints both.
#[test]
fn information_schema_names_are_claimed_case_insensitively() {
    let mut session = Session::new();
    session.run("create table t(a int, key idx1(a))").unwrap();
    assert_eq!(
        explain(
            &mut session,
            "select table_name from information_schema.tables where table_schema='TEST' and table_name='T'"
        ),
        // Go master c4994b2578d: the case-insensitive lookup only selects
        // candidates; the name predicates stay for a recheck under the
        // column's collation.
        vec![
            vec!["root", "", "Column"],
            vec!["root", "", "eq(Column, \"T\"), eq(Column, \"TEST\")"],
            vec!["root", "table:TABLES", "table_name:[\"t\"], table_schema:[\"test\"]"],
        ]
    );
    assert_eq!(
        row_text(session.run(
            "select table_name from information_schema.tables where table_schema='TEST' and table_name='T'"
        )),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        row_text(session.run(
            "select table_name from information_schema.tables where table_schema='test' and upper(table_name)=upper('t')"
        )),
        vec![vec!["t"]]
    );
    assert_eq!(
        explain(
            &mut session,
            "select * from information_schema.tables where table_name like 'T%'"
        ),
        // Go master ece360bd7f5: the case-folded pattern only narrows the
        // scan, so the LIKE stays for a case-sensitive recheck; ILIKE is exact.
        vec![
            vec!["root", "", "like(Column, \"T%\", 92)"],
            vec!["root", "table:TABLES", "table_name_pattern:[t%]"]
        ]
    );
    assert_eq!(
        explain(
            &mut session,
            "select * from information_schema.tables where table_name ilike 'T%'"
        ),
        vec![vec!["root", "table:TABLES", "table_name_pattern:[t%]"]]
    );
    assert_eq!(
        row_text(session.run(
            "select index_name from information_schema.statistics where table_schema='test' and table_name like 'T' and index_name='IDX1'"
        )),
        // The recheck runs under the column's utf8mb4_bin collation, where
        // `'t' LIKE 'T'` is false (Go master ece360bd7f5, issue #70825).
        Vec::<Vec<String>>::new()
    );
    // Numeric ID predicates are enforced exactly by the extractor, so no
    // Selection rechecks them (gorun-master).
    assert_eq!(
        explain(&mut session, "select table_name from information_schema.tables where tidb_table_id = 100"),
        vec![vec!["root", "table:TABLES", "tidb_table_id:[\"100\"]"]]
    );
    assert_eq!(
        explain(&mut session, "select partition_name from information_schema.partitions where tidb_partition_id = 100"),
        vec![vec!["root", "table:PARTITIONS", "tidb_partition_id:[\"100\"]"]]
    );
    // Go master c4994b2578d: `index_name='IDX1'` is rechecked under the
    // column's collation too (gorun-master: empty; `'idx1'` finds it).
    assert_eq!(
        row_text(session.run(
            "select index_name from information_schema.statistics where table_schema='test' and table_name like 't' and index_name='IDX1'"
        )),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        row_text(session.run(
            "select index_name from information_schema.statistics where table_schema='test' and table_name like 't' and index_name='idx1'"
        )),
        vec![vec!["idx1"]]
    );
}

/// Go `TestInfoSchemaTableNameLikeEscape` (8b62b76214a): with `ESCAPE '#'`,
/// `#_` is a literal underscore, and the pushed-down pattern is compiled with
/// that escape, so the scan matches exactly the predicate.
#[test]
fn an_information_schema_like_honours_its_escape() {
    let mut session = Session::new();
    session.run("create database like_escape").unwrap();
    session.run("use like_escape").unwrap();
    session.run("create table `abc_def` (a int)").unwrap();
    session.run("create table `abc#x` (a int)").unwrap();
    assert_eq!(
        row_text(session.run(
            "select table_name, table_name like '%#_%' escape '#' as self_true from information_schema.tables where table_schema = 'like_escape' and table_name like '%#_%' escape '#'"
        )),
        vec![vec!["abc_def", "1"]]
    );
    assert_eq!(
        row_text(session.run(
            "select table_name from information_schema.tables where table_schema = 'like_escape' and table_name like 'abc%' order by table_name"
        )),
        vec![vec!["abc#x"], vec!["abc_def"]]
    );
}

/// Go `MetricTableExtractor.GetMetricTablePromQL`: the quantile predicate
/// replaces the table's default quantile in the PromQL, and the step prints
/// as a Go duration.
#[test]
fn a_metric_table_scan_explains_its_prom_ql() {
    let mut session = Session::new();
    let rows = explain(
        &mut session,
        "select * from metrics_schema.tidb_query_duration where quantile = 0.99",
    );
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0][1], "table:tidb_query_duration");
    let info = &rows[0][2];
    assert!(
        info.starts_with(
            "PromQL:histogram_quantile(0.99, sum(rate(tidb_server_handle_query_duration_seconds_bucket{}[60s])) by (le,sql_type,instance)), start_time:"
        ),
        "{info}"
    );
    assert!(info.ends_with(", step:1m0s"), "{info}");
}

/// Go master `TestInfoSchemaDDLJobIDExtractor` (5f929142dfb): a
/// `job_id >= <integer>` bound is pushed to the DDL history read and shown
/// as `min_job_id`; every other shape leaves it unbounded, and the
/// predicate itself stays above the scan (gorun-master).
#[test]
fn ddl_jobs_job_id_lower_bound_is_extracted() {
    let mut session = Session::new();
    for (condition, min_job_id) in [
        ("job_id >= 42", 42_i64),
        ("job_id >= 42 and job_id >= 100", 100),
        ("job_id >= 9223372036854775807", 9_223_372_036_854_775_807),
        ("job_id >= -1", 0),
        ("job_id > 42", 0),
        ("job_id <= 42", 0),
        ("abs(job_id) >= 42", 0),
        ("job_id >= 42 or table_name = 't'", 0),
        ("table_name = 't'", 0),
    ] {
        let plan = explain(&mut session, &format!("select * from information_schema.ddl_jobs where {condition}"));
        let scan = plan.last().expect("a plan");
        assert_eq!(scan[1], "table:DDL_JOBS", "{condition}");
        assert_eq!(
            scan[2].contains(&format!("min_job_id:{min_job_id}")),
            min_job_id > 0,
            "{condition}: {plan:?}"
        );
        assert!(min_job_id > 0 || !scan[2].contains("min_job_id"), "{condition}: {plan:?}");
        assert!(plan.len() > 1, "the predicate stays above the scan: {condition}");
    }
    assert_eq!(
        explain(&mut session, "select * from information_schema.ddl_jobs where job_id >= 42 and table_name = 't'")
            .last()
            .unwrap()[2],
        "table_name:[\"t\"], min_job_id:42"
    );
}
