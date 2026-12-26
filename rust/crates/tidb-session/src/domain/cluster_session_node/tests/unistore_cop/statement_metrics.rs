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
