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
//! What each statement adds to the session's own metrics.

use super::sql_kit::*;
use super::*;

/// The user statements' compiles, ended transactions and statements counted in
/// them, as `name/labels` without the `general` scope.
fn counted() -> std::collections::BTreeMap<String, f64> {
    let mut counts = std::collections::BTreeMap::new();
    for family in prometheus::gather() {
        let name = match family.name() {
            "tidb_session_compile_duration_seconds" => "compile",
            "tidb_session_transaction_duration_seconds" => "dur",
            "tidb_session_transaction_statement_num" => "num",
            _ => continue,
        };
        for metric in family.get_metric() {
            let labels: Vec<&str> = metric.get_label().iter().map(|label| label.value()).collect();
            if !labels.contains(&"general") {
                continue;
            }
            let histogram = metric.get_histogram();
            let value = if name == "num" { histogram.get_sample_sum() } else { histogram.get_sample_count() as f64 };
            let labels = labels.into_iter().filter(|label| !label.is_empty() && *label != "general");
            let key = std::iter::once(name).chain(labels).collect::<Vec<_>>().join("/");
            counts.insert(key, value);
        }
    }
    counts
}

/// `testdata/statement_metrics_go.txt` holds what Go master's `/metrics` shows
/// each line's statements add, run in this order on one connection.
#[test]
fn a_statement_is_counted_as_in_go() {
    let _mode = OptimisticAutoCommit::new();
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1071);
    let mut differences = Vec::new();
    for line in include_str!("../../../../../testdata/statement_metrics_go.txt").lines() {
        let (statements, expected) = line.split_once('\t').expect("statements, then counts");
        let before = counted();
        for statement in statements.split(';') {
            let _ = tk.run(statement);
        }
        let added: Vec<String> = counted()
            .into_iter()
            .map(|(key, value)| (value - before.get(&key).copied().unwrap_or(0.0), key))
            .filter(|(added, _)| *added != 0.0)
            .map(|(added, key)| format!("{key}={added}"))
            .collect();
        let added = added.join(" ");
        if added != expected {
            differences.push(format!("{statements}\n  here {added}\n  Go   {expected}"));
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}

/// Go `LogSlowQuery`: which statements carry a plan, its digest, a result
/// size, a start timestamp and the plan's origin. Recorded from a Go master
/// server; the first line of each section is the statement.
#[test]
fn the_slow_log_describes_each_statement_as_go_does() {
    use crate::tests_slow_log::{field, install_loggers, log_dir, read};
    let dir = log_dir("statement-facts");
    let (slow, _) = install_loggers(&dir);
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(2161)).unwrap();
    for sql in ["use test", "set tidb_slow_log_threshold = 0"] {
        rows(&mut session, sql);
    }
    let mut read_to = read(&slow).len();
    let mut differences = Vec::new();
    for case in include_str!("../../../../../testdata/slow_log_facts_go.txt").split("## ").skip(1) {
        let (sql, expected) = case.split_once('\n').expect("the statement, then its facts");
        // Two of the statements fail, as they do in Go.
        answer(&mut session, sql);
        let log = read(&slow);
        let facts: Vec<String> = log[read_to..]
            .split("# Time: ")
            .skip(1)
            .filter(|entry| field(entry, "Is_internal") == Some("false"))
            .map(|entry| {
                let is_set = |key| i32::from(field(entry, key).is_some_and(|value| !value.is_empty()));
                let mut facts = vec![
                    format!("plan={}", is_set("Plan")),
                    format!("plan_digest={}", is_set("Plan_digest")),
                    format!("rows={}", field(entry, "Result_rows").unwrap_or("-")),
                    format!("start_ts={}", i32::from(field(entry, "Txn_start_ts") != Some("0"))),
                ];
                for key in ["Succ", "Prepared", "Plan_from_cache", "Plan_from_binding", "IsExplicitTxn"] {
                    facts.push(format!("{key}={}", field(entry, key).unwrap_or("-")));
                }
                facts.join(" ")
            })
            .collect();
        read_to = log.len();
        let expected: Vec<&str> = expected.lines().collect();
        if facts != expected {
            differences.push(format!("{sql}\n  here {facts:?}\n  Go   {expected:?}"));
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}

/// Go `shouldSkipSlowLogForInternalMVMaintenance`, and the end of Go's
/// `TestSlowQueryMisc`: `tidb_mlog_log_slow_purge` decides whether a PURGE
/// MATERIALIZED VIEW LOG reaches the slow log, and is off by default.
#[test]
fn a_materialized_view_log_purge_is_logged_when_asked_to() {
    use crate::tests_slow_log::{install_loggers, log_dir, read};
    const PURGE: &str = "purge materialized view log on t_slow_purge";
    let dir = log_dir("mlog-purge");
    let (slow, _) = install_loggers(&dir);
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(2162)).unwrap();
    for sql in [
        "use test",
        "set tidb_mview_enable = on",
        "create table t_slow_purge (id int primary key, v int)",
        "create materialized view log on t_slow_purge (id, v) purge next date_add(now(), interval 1 hour)",
        "set tidb_slow_log_threshold = 0",
    ] {
        rows(&mut session, sql);
    }
    let logged = |session: &mut _, id: i32| {
        rows(session, &format!("insert into t_slow_purge values ({id}, 10)"));
        let read_to = read(&slow).len();
        rows(session, PURGE);
        rows(session, "select 1");
        let log = read(&slow);
        let count = |text: &str| log[read_to..].matches(text).count();
        assert_eq!(count("\nselect 1;"), 1, "the statement after the purge is logged");
        count(&format!("\n{PURGE};"))
    };
    assert_eq!(logged(&mut session, 1), 0);
    rows(&mut session, "set global tidb_mlog_log_slow_purge = on");
    assert_eq!(logged(&mut session, 2), 1);
    rows(&mut session, "set global tidb_mlog_log_slow_purge = off");
    assert_eq!(logged(&mut session, 3), 0);
    let _ = std::fs::remove_dir_all(&dir);
}
