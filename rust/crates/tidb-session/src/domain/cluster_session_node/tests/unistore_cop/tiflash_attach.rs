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

//! How operators attach to TiFlash tasks (Go `pkg/planner/core/task.go`):
//! the plans, warnings and pre-aggregation modes Go gives the statements of
//! `testdata/tiflash_attach_go.txt`.

use super::mpp_execution::{replica_available, tiflash_session};
use super::*;
use tidb_planner_core_operator_physicalop::PhysicalPlan;

/// One statement of the fixture with Go's answers.
#[derive(Default)]
struct Case<'a> {
    /// The statements before it since the last case.
    setup: Vec<String>,
    sql: &'a str,
    plan: Vec<&'a str>,
    warnings: Vec<&'a str>,
    /// `ID mode` of each HashAgg, from the top.
    aggregations: Vec<&'a str>,
    go_panics: bool,
}

fn cases(fixture: &str) -> Vec<Case<'_>> {
    let mut cases: Vec<Case<'_>> = Vec::new();
    let mut setup = Vec::new();
    for line in fixture.lines().filter(|line| !line.starts_with('#')) {
        let (kind, text) = line.split_at(1);
        let text = text.strip_prefix(' ').unwrap_or(text);
        match kind {
            "T" => setup.push(text.to_owned()),
            "S" => setup.push(format!("set @@{text}")),
            "Q" => cases.push(Case { setup: std::mem::take(&mut setup), sql: text, ..Case::default() }),
            _ => {
                let case = cases.last_mut().expect("a statement comes first");
                match kind {
                    "P" => case.plan.push(text),
                    "W" => case.warnings.push(text),
                    "A" => case.aggregations.push(text),
                    "E" => case.go_panics = true,
                    _ => panic!("unknown line {line}"),
                }
            }
        }
    }
    cases
}

fn hash_aggregations(plan: &PhysicalPlan, found: &mut Vec<String>) {
    if let PhysicalPlan::HashAgg(agg) = plan {
        found.push(format!("{} {}", agg.base.base.id(), agg.tiflash_pre_agg_mode).trim_end().to_owned());
    }
    if let PhysicalPlan::TableReader(reader) = plan {
        reader.table_plan.iter().for_each(|plan| hash_aggregations(plan, found));
    }
    plan.children().iter().for_each(|child| hash_aggregations(child, found));
}

#[test]
fn operators_attach_to_tiflash_tasks_as_in_go() {
    let fixture = include_str!("../../../../../testdata/tiflash_attach_go.txt");
    let (stack, mut session) = tiflash_session(1, 2190);
    let mut differences = Vec::new();
    for case in cases(fixture) {
        for sql in &case.setup {
            if sql.starts_with("create") {
                rows(&mut session, "drop table if exists t");
                rows(&mut session, sql);
                rows(&mut session, "alter table t set tiflash replica 1");
                replica_available(&stack, &mut session, "t");
            } else {
                rows(&mut session, sql);
            }
        }
        let explain = format!("explain {}", case.sql);
        let plan: Vec<String> = displayed(rows(&mut session, &explain))
            .into_iter()
            .map(|mut row| {
                row.remove(3);
                row.join(" | ")
            })
            .collect();
        let mut aggregations = Vec::new();
        if let Some(plan) = session.last_statement_plan() {
            hash_aggregations(&plan, &mut aggregations);
        }
        let warnings: Vec<String> =
            displayed(rows(&mut session, "show warnings")).into_iter().map(|row| row.join(" ")).collect();
        if case.go_panics {
            // Go attaches an aggregate to the invalid task of an exchange
            // that a string key refuses; such a task is not a candidate here.
            assert!(!plan.iter().any(|row| row.contains("HashPartition")), "{}\n{}", case.sql, plan.join("\n"));
            continue;
        }
        let mut compare = |what: &str, got: Vec<String>, want: &[&str]| {
            if got != want {
                differences.push(format!("{}: {what}\n got:\n{}\n want:\n{}", case.sql, got.join("\n"), want.join("\n")));
            }
        };
        compare("plan", plan, &case.plan);
        compare("warnings", warnings, &case.warnings);
        if !case.aggregations.is_empty() {
            compare("pre-aggregation modes", aggregations, &case.aggregations);
        }
    }
    assert!(differences.is_empty(), "{} differences\n{}", differences.len(), differences.join("\n\n"));
}
