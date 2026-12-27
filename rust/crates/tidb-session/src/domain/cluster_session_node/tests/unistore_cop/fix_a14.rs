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

//! Statements about the parser, hints and bindings whose answers differed from Go's
//! (`testdata/fix_a14_go.txt`, each section run on Go master).

use super::sql_kit::*;
use super::*;

go_answers! { "fix_a14_go.txt":
    an_empty_column_list_takes_no_columns,
    empty_aliases,
    quoted_system_variable_scope,
    convert_names_the_collation_as_it_is,
    binding_text_keeps_function_names,
    create_binding_drops_the_planner_warnings,
    prepare_of_a_begin_reports_the_plan_cache_first,
    quoted_values_is_a_function_call,
    a_binding_whose_hints_give_no_plan_is_ignored,
}

/// Go `optimizeNoCache` for a binary EXECUTE, with and without the plan
/// cache: a binding whose index is gone leaves two warnings and the statement
/// is planned as it was written (the text protocol's answers are
/// `a_binding_whose_hints_give_no_plan_is_ignored`).
#[test]
fn a_binary_execute_ignores_a_binding_whose_hints_give_no_plan() {
    use crate::domain::resultset_source::ResultSetSource;
    use crate::domain::session_api::GeneralExecuteOutcome;

    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    exec_all(
        &mut tk,
        &[
            "create table bf (a int primary key, b int, key ib(b))",
            "insert into bf values (1,1),(2,2)",
            "create session binding for select * from bf where b=1 using select * from bf use index(ib) where b=1",
            "create session binding for update bf set b=b+1 where b=1 using update bf use index(ib) set b=b+1 where b=1",
            "alter table bf drop index ib",
        ],
    );
    // The displayed rows of a binary EXECUTE with the parameter 1.
    fn execute(tk: &mut crate::Session, sql: &str) -> String {
        let statement = tk.node_conn().prepare_general(sql).expect("prepares");
        let GeneralExecuteOutcome::Rows(mut result) =
            tk.node_conn().execute_general(&statement, &[tidb_param::PreparedValue::SignedLongLong(1)]).expect("executes")
        else {
            return String::new();
        };
        let source = result.source();
        let mut rows = Vec::new();
        loop {
            let batch = source.next_batch(8).expect("batch");
            if batch.is_empty() {
                break;
            }
            rows.extend(batch);
        }
        source.finish().expect("finish");
        source.close().expect("close");
        displayed(rows).into_iter().map(|row| row.join("|")).collect::<Vec<_>>().join(";")
    }
    for cache in ["on", "off"] {
        exec_all(&mut tk, &[&format!("set tidb_enable_prepared_plan_cache={cache}"), "update bf set b=a"]);
        assert_eq!(execute(&mut tk, "select * from bf where b=?"), "1|1", "cache {cache}");
        let warned = answer(&mut tk, "show warnings");
        assert!(
            warned.contains(
                "binding SELECT * FROM `test`.`bf` USE INDEX (`ib`) WHERE `b` = 1 failed: \
                 [planner:1176]Key 'ib' doesn't exist in table 'bf';Warning|1105|no plan generated from bindings"
            ),
            "cache {cache}: {warned}"
        );
        execute(&mut tk, "update bf set b=b+1 where b=?");
        let warned = answer(&mut tk, "show warnings");
        assert!(warned.contains("binding UPDATE `test`.`bf` USE INDEX (`ib`)"), "cache {cache}: {warned}");
        assert_eq!(answer(&mut tk, "select b from bf order by a"), "2;2", "cache {cache}");
    }
}

/// The statement summary has a TRACE under its own text and label, not its
/// child's; an ADMIN SHOW is "other" (Go `ast.GetStmtLabel`); and a statement
/// whose `Compile` fails has no record (Go `session.ExecuteStmt` returns
/// before `FinishExecuteStmt`). The rows are a Go master server's.
#[test]
fn the_statement_summary_records_what_go_records() {
    let (stack, _store) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    exec_all(&mut tk, &["create table t14 (a int)", "trace select a from t14 where a = 77", "admin show ddl jobs 1"]);
    assert_eq!(error(&mut tk, "select * from nosuch14").code, 1146);
    let recorded = q(
        &mut tk,
        "select stmt_type, digest_text, exec_count from information_schema.statements_summary \
         where digest_text like '%t14%' and digest_text not like 'create%' or digest_text like '%nosuch14%' \
         or digest_text like 'admin show%' order by digest_text",
    );
    let recorded: Vec<_> = recorded.iter().map(|row| row.join("|")).collect();
    assert_eq!(recorded, ["other|admin show ddl jobs ?|1", "Trace|trace select `a` from `t14` where `a` = ?|1"]);
}
