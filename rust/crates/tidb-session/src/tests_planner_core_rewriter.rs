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

#![cfg(test)]

use tidb_executor::compiler::PreparedAstCompile;
use crate::Session;

/// Go `GeneratePlanCacheStmtWithAST` builds the plan at PREPARE, so a
/// variable's scope is refused there (`./gorun-master`: each `PREPARE ...
/// FROM` below answers an error, `SELECT @@autocommit` prepares).
#[test]
fn prepared_metadata_validates_variable_scope_without_execution() {
    let mut session = Session::new();
    for (sql, code) in [
        ("SELECT @@session.ddl_slow_threshold", 1238),
        ("SELECT COALESCE(@@global.warning_count, 0)", 1238),
        ("SELECT @@session.tidb_redact_log", 1193),
    ] {
        let error = session.prepare_ast(sql).unwrap_err();
        assert_eq!(error.to_mysql_error().code, code, "{sql}");
    }
    let prepared = session.prepare_ast("SELECT @@autocommit").unwrap();
    assert_eq!(
        session
            .plan_bound_prepared_columns(prepared.bind(&[]).unwrap())
            .unwrap()
            .len(),
        1
    );
}

/// Source: `pkg/planner/core/tests/rewriter.TestVariableRewritter`.
#[test]
fn variable_rewriter_validates_scope_and_hides_internal_session_variables() {
    let mut session = Session::new();
    for (sql, code, message) in [
        (
            "SELECT @@session.ddl_slow_threshold",
            1238,
            "Variable 'ddl_slow_threshold' is a GLOBAL variable",
        ),
        (
            "SELECT @@global.warning_count",
            1238,
            "Variable 'warning_count' is a SESSION variable",
        ),
        (
            "SELECT @@instance.tidb_redact_log",
            1238,
            "Variable 'tidb_redact_log' is a SESSION or GLOBAL variable",
        ),
        (
            "SELECT @@session.tidb_redact_log",
            1193,
            "Unknown system variable 'tidb_redact_log'",
        ),
        (
            "SELECT COALESCE(@@session.ddl_slow_threshold, 0)",
            1238,
            "Variable 'ddl_slow_threshold' is a GLOBAL variable",
        ),
        (
            "SELECT 1 UNION SELECT @@session.ddl_slow_threshold",
            1238,
            "Variable 'ddl_slow_threshold' is a GLOBAL variable",
        ),
        (
            "SELECT @@instance.last_insert_id",
            1238,
            "Variable 'last_insert_id' is a SESSION or GLOBAL variable",
        ),
        (
            "SELECT @@instance.identity",
            1238,
            "Variable 'identity' is a SESSION or GLOBAL variable",
        ),
        (
            "SELECT @@instance.last_plan_from_cache",
            1238,
            "Variable 'last_plan_from_cache' is a SESSION or GLOBAL variable",
        ),
        (
            "SELECT @@instance.last_plan_from_binding",
            1238,
            "Variable 'last_plan_from_binding' is a SESSION or GLOBAL variable",
        ),
    ] {
        let error = session.run(sql).unwrap_err();
        let mysql = error.to_mysql_error();
        assert_eq!(mysql.code, code, "{sql}: {mysql:?}");
        assert_eq!(mysql.message, message, "{sql}");
    }

    session
        .run("SELECT @@tidb_redact_log")
        .expect("the internal variable remains available without explicit scope");
    session
        .run("SELECT @@global.version")
        .expect("a no-scope property ignores an explicit read scope");
}
