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

use crate::tests_support::*;

// Go `pkg/util/sem/compat/sem_integration_test.go::TestRestrictedSQL`, plus
// the integrations exercised by `restricted_hint.go` and the GRANT/REVOKE
// visit-info collectors.
#[test]
fn configured_sem_v2_policy_reaches_statement_hint_and_privilege_gates() {
    let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
        .args([
            "--ignored",
            "--exact",
            "tests_sem_v2::configured_sem_v2_policy_child",
        ])
        .output()
        .expect("run isolated SEM v2 policy test");
    assert!(
        output.status.success()
            && String::from_utf8_lossy(&output.stdout).contains("1 passed; 0 failed"),
        "isolated SEM v2 policy test failed or was not selected:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

#[test]
#[ignore = "subprocess helper"]
fn configured_sem_v2_policy_child() {
    tidb_sem::disable();
    tidb_sem_v2::disable();
    tidb_sem_v2::install_variable_registry();

    let config = tidb_sem_v2::Config {
        version: "1.0".to_owned(),
        tidb_version: tidb_sem_v2::tidb_release_version(),
        restricted_privileges: vec!["FILE".to_owned()],
        restricted_variables: vec![tidb_sem_v2::VariableRestriction {
            name: "autocommit".to_owned(),
            hidden: false,
            readonly: true,
            value: String::new(),
        }],
        restricted_sql: tidb_sem_v2::SQLRestriction {
            sql: vec!["ALTER RESOURCE GROUP".to_owned()],
            rule: Vec::new(),
        },
        restricted_hints: vec!["hash_agg".to_owned()],
        ..tidb_sem_v2::Config::default()
    };
    tidb_sem_v2::enable_by(&config).unwrap();

    let privileges = tidb_privilege::PrivilegeRegistry::default();
    let mut bootstrap = bootstrap_session(&privileges);
    bootstrap.run("CREATE USER 'nobody'@'%'").unwrap();
    bootstrap.run("CREATE USER 'recipient'@'%'").unwrap();
    bootstrap
        .run("GRANT FILE ON *.* TO 'nobody'@'%' WITH GRANT OPTION")
        .unwrap();

    let mut nobody = authenticated_session(&privileges, "nobody", "%");
    let restricted = nobody
        .run("ALTER RESOURCE GROUP rg RU_PER_SEC=500")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(restricted.code, 8132);
    assert!(restricted
        .message
        .contains("is not supported when security enhanced mode is enabled"));

    crate::tests_support::assert_go_error(
        nobody.run("GRANT FILE ON *.* TO 'recipient'@'%'"),
        &tidb_plannererrors::ERR_SPECIFIC_ACCESS_DENIED,
        &["RESTRICTED_PRIV_ADMIN".into()],
    );
    crate::tests_support::assert_go_error(
        nobody.run("SET autocommit=0"),
        &tidb_plannererrors::ERR_SPECIFIC_ACCESS_DENIED,
        &["RESTRICTED_VARIABLES_ADMIN".into()],
    );

    // Granted through SQL, as Go's test does: a session on a store reads its
    // privileges from the store, not from a registry edited in place.
    bootstrap
        .run(
            "GRANT RESTRICTED_SQL_ADMIN, RESTRICTED_PRIV_ADMIN, RESTRICTED_VARIABLES_ADMIN \
             ON *.* TO 'nobody'@'%'",
        )
        .unwrap();
    nobody.run("GRANT FILE ON *.* TO 'recipient'@'%'").unwrap();
    assert!(privileges.has_global_priv("recipient", "%", tidb_mysql::FilePriv));
    nobody.run("SET autocommit=0").unwrap();

    nobody.run("SELECT /*+ HASH_AGG() */ SUM(1)").unwrap();
    assert!(nobody.warnings().iter().any(|warning| {
        warning.message()
            == "the HASH_AGG() optimizer hint is restricted under the current security policy and is ignored"
    }));
}

/// Go `TestSubqueryPreEvaluationSEMSysVar` (7ebd126223): a hidden variable
/// is refused before a subquery that reads it runs.
#[test]
fn subquery_pre_evaluation_reads_no_hidden_variable() {
    let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
        .args(["--ignored", "--exact", "tests_sem_v2::subquery_pre_evaluation_reads_no_hidden_variable_child"])
        .output()
        .expect("run the isolated SEM v2 test");
    assert!(
        output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed; 0 failed"),
        "stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

#[test]
#[ignore = "subprocess helper"]
fn subquery_pre_evaluation_reads_no_hidden_variable_child() {
    tidb_sem::disable();
    tidb_sem_v2::disable();
    tidb_sem_v2::install_variable_registry();
    let privileges = tidb_privilege::PrivilegeRegistry::default();
    let mut root = bootstrap_session(&privileges);
    for sql in [
        "create user sem_low, sem_admin",
        "grant super, restricted_variables_admin on *.* to sem_admin",
        "create database sem_view_db",
        "create sql security invoker view sem_view_db.v_inv_cluster as select (select count(*) from information_schema.cluster_info) as x",
        "grant select on sem_view_db.v_inv_cluster to sem_low",
    ] {
        root.run(sql).unwrap();
    }
    tidb_sem_v2::enable_by(&tidb_sem_v2::Config {
        version: "1.0".to_owned(),
        tidb_version: tidb_sem_v2::tidb_release_version(),
        restricted_variables: vec![tidb_sem_v2::VariableRestriction {
            name: "tidb_columnar_storage_enabled".to_owned(),
            hidden: true,
            readonly: true,
            value: String::new(),
        }],
        ..tidb_sem_v2::Config::default()
    })
    .unwrap();
    let mut admin = session_as(&privileges, root.shared_catalog(), "sem_admin", "%");
    admin.run("SET GLOBAL tidb_columnar_storage_enabled = 'ON'").unwrap();
    let mut low = session_as(&privileges, root.shared_catalog(), "sem_low", "%");
    for sql in [
        "SELECT @@GLOBAL.tidb_columnar_storage_enabled",
        "SELECT (SELECT IF(@@GLOBAL.tidb_columnar_storage_enabled = 1, UUID_TO_BIN('x'), 0))",
    ] {
        crate::tests_support::assert_go_error(
            low.run(sql),
            &tidb_plannererrors::ERR_SPECIFIC_ACCESS_DENIED,
            &["RESTRICTED_VARIABLES_ADMIN".into()],
        );
    }
    // A denial while an INVOKER view's body is built keeps its own error.
    let error = low.run("SELECT * FROM sem_view_db.v_inv_cluster").unwrap_err().to_mysql_error();
    assert_eq!(error.code, 1227, "{}", error.message);
}

/// Go `TestRestrictedBindingPlanHint` and the statement's own hints: each
/// parse of the hints drops the restricted ones and warns once.
#[test]
fn restricted_hints_are_ignored_with_one_warning() {
    let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
        .args(["--ignored", "--exact", "tests_sem_v2::restricted_hints_are_ignored_with_one_warning_child"])
        .output()
        .expect("run the isolated SEM v2 test");
    assert!(
        output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed; 0 failed"),
        "stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

#[test]
#[ignore = "subprocess helper"]
fn restricted_hints_are_ignored_with_one_warning_child() {
    tidb_sem::disable();
    tidb_sem_v2::disable();
    tidb_sem_v2::install_variable_registry();
    let mut session = bootstrap_session(&tidb_privilege::PrivilegeRegistry::default());
    for sql in [
        "create database d",
        "use d",
        "create table t(a int, b int, key idx_a(a))",
        "insert into t values (1, 1), (2, 2)",
        "create session binding using select /*+ ignore_index(t, idx_a) */ a from t where a = 1",
    ] {
        session.run(sql).unwrap();
    }
    tidb_sem_v2::enable_by(&tidb_sem_v2::Config {
        version: "1.0".to_owned(),
        tidb_version: tidb_sem_v2::tidb_release_version(),
        restricted_hints: ["ignore_index", "set_var", "nth_plan"].map(str::to_owned).to_vec(),
        ..tidb_sem_v2::Config::default()
    })
    .unwrap();
    let mut run = |sql: &str| {
        let (_, rows) = crate::tests_support::query_text(&mut session, sql);
        let rows = format!("{rows:?}");
        let warnings: Vec<_> = session.warnings().iter().map(|warning| warning.message().to_owned()).collect();
        (rows, warnings)
    };
    let ignored = |name: &str| {
        format!("the {name}() optimizer hint is restricted under the current security policy and is ignored")
    };
    let (rows, warnings) = run("select /*+ set_var(max_execution_time=1234) */ @@max_execution_time + 1");
    assert!(!rows.contains("1235"), "{rows}");
    assert_eq!(warnings, [ignored("SET_VAR")]);
    let (rows, warnings) = run("explain format = 'plan_tree' select a from t where a = 1");
    assert!(rows.contains("idx_a"), "{rows}");
    assert_eq!(warnings, [ignored("IGNORE_INDEX")]);
    let (rows, warnings) = run("explain format = 'plan_tree' select /*+ ignore_index(t, idx_a) */ a + 1 from t where a = 1");
    assert!(rows.contains("idx_a"), "{rows}");
    assert_eq!(warnings, [ignored("IGNORE_INDEX")]);
}
