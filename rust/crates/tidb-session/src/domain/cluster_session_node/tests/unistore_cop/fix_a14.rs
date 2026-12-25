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
