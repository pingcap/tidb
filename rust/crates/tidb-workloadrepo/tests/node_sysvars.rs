// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The repository's sysvars on a node: `SET GLOBAL` runs the `SetGlobal`
//! hooks `worker.go`'s `init` registers.

#![recursion_limit = "256"]

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;

use std::sync::Arc;

use tidb_session::domain::cluster_session_node::DomainTestSessions as _;
use tidb_session::domain::configured_user_store::ConfiguredUserStore;
use tidb_domain_core::node_config::{NodeConfig, NodeOptions};
use tidb_session::domain::mock_store::unistore_cluster_session_stack_for_test;
use tidb_session::domain::unistore_node::UnistoreClusterStack;
use tidb_session::{Session, StmtResult};


fn unistore_stack() -> UnistoreClusterStack {
    let config = NodeConfig::with_defaults(
        |config| {
            config.store = tidb_config::store::StoreType("unistore".to_owned());
            config.port = 0;
        },
        NodeOptions::default(),
    )
    .expect("node config");
    let users = Arc::new(
        ConfiguredUserStore::parse("root\t%\tmysql_native_password\t\n")
            .expect("configured user store"),
    );
    unistore_cluster_session_stack_for_test(&config, &users, 0).expect("unistore stack")
}

fn scalar_text(session: &mut Session, sql: &str) -> Option<String> {
    match session.run(sql).unwrap() {
        StmtResult::Rows(rows) => match &rows[0][0] {
            tidb_datatype::Datum::Null => None,
            tidb_datatype::Datum::Int(value) => Some(value.to_string()),
            tidb_datatype::Datum::UInt(value) => Some(value.to_string()),
            tidb_datatype::Datum::Bytes(bytes) => Some(String::from_utf8_lossy(bytes).into_owned()),
            tidb_datatype::Datum::String(value) => value.as_utf8().ok().map(str::to_owned),
            other => panic!("unexpected value {other:?}"),
        },
        other => panic!("expected rows, got {other:?}"),
    }
}

// Transcreated from pinned Go `pkg/util/workloadrepo.TestSettingSQLVariables`.
#[test]
fn test_setting_sql_variables() {
    let stack = unistore_stack();
    let worker = tidb_workloadrepo::Worker::new(None, None, None, "worker");
    tidb_workloadrepo::node::register_sysvar_hooks(&stack.factory.global_vars(), &worker);
    // Go `testkit.NewTestKit(t, store)`: a client session, whose `SET GLOBAL`
    // is persisted to `mysql.global_variables` as a user's is.
    let mut session = stack.factory.create_session_4_test(1).expect("session");

    for (statement, expected) in [
        (
            "SET GLOBAL tidb_workload_repository_active_sampling_interval = -1",
            "0",
        ),
        (
            "SET GLOBAL tidb_workload_repository_snapshot_interval = 899",
            "900",
        ),
        (
            "SET GLOBAL tidb_workload_repository_retention_days = -1",
            "0",
        ),
        (
            "SET GLOBAL tidb_workload_repository_active_sampling_interval = 601",
            "600",
        ),
        (
            "SET GLOBAL tidb_workload_repository_snapshot_interval = 7201",
            "7200",
        ),
        (
            "SET GLOBAL tidb_workload_repository_retention_days = 366",
            "365",
        ),
    ] {
        session.run(statement).unwrap();
        let name = statement
            .split_ascii_whitespace()
            .nth(2)
            .expect("SET GLOBAL variable name");
        assert_eq!(
            scalar_text(&mut session, &format!("SELECT @@global.{name}")),
            Some(expected.to_owned())
        );
    }

    for name in [
        "tidb_workload_repository_active_sampling_interval",
        "tidb_workload_repository_snapshot_interval",
        "tidb_workload_repository_retention_days",
    ] {
        assert!(session
            .run(&format!("SET GLOBAL {name} = 'invalid'"))
            .is_err());
    }

    session
        .run("SET GLOBAL tidb_workload_repository_dest = 'table'")
        .unwrap();
    assert!(worker.enabled());
    session
        .run("SET GLOBAL tidb_workload_repository_dest = ''")
        .unwrap();
    assert!(!worker.enabled());
    let error = session
        .run("SET GLOBAL tidb_workload_repository_dest = 'invalid'")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(
        (error.code, error.message.as_str()),
        (
            1231,
            "Variable 'tidb_workload_repository_dest' can't be set to the value of 'invalid': valid values are '' and 'table'",
        )
    );
}

/// The statements Go's `buildCreateQuery` and `buildInsertQuery` write for the
/// ten source tables, dumped from Go master: one line each, in table order.
#[test]
fn repository_statements_are_gos() {
    let stack = unistore_stack();
    let pool = tidb_workloadrepo::node::WorkloadRepositorySessionPool::new(&stack.factory);
    let mut session = tidb_workloadrepo::SessionPool::get(&pool).expect("system session");
    let mut written = String::new();
    for table in tidb_workloadrepo::workload_tables() {
        if table.table.is_empty() {
            continue;
        }
        let source = session.table_info(&table.schema, &table.table).expect(&table.table);
        written += &tidb_workloadrepo::build_create_query(&table, &source).unwrap();
        written.push('\n');
        written += &tidb_workloadrepo::build_insert_query(&table, &source).unwrap();
        written.push('\n');
    }
    for (rust, go) in written.lines().zip(include_str!("../testdata/repository_statements_go.txt").lines()) {
        assert_eq!(rust, go);
    }
    assert_eq!(written, include_str!("../testdata/repository_statements_go.txt"));
}

/// A server without etcd (the embedded store): Go's repository refuses to
/// start, and `ADMIN CREATE WORKLOAD SNAPSHOT` says it is off.
#[test]
fn a_repository_without_etcd_answers_as_gos() {
    let stack = unistore_stack();
    let _worker = tidb_workloadrepo::node::setup_repository(&stack.factory);
    let mut session = stack.factory.create_session_4_test(1).expect("session");
    for (sql, message) in [
        ("ADMIN CREATE WORKLOAD SNAPSHOT", "Workload repository is not enabled"),
        (
            "SET GLOBAL tidb_workload_repository_dest = 'table'",
            "etcd client required for workload repository",
        ),
    ] {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!((error.code, error.message.as_str()), (1235, message), "{sql}");
    }
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.tidb_workload_repository_dest"),
        Some(String::new())
    );
}

// Go's test binary links `planner/core`, whose `init` sets `expression.BuildSimpleExpr`.
tidb_planner_init::link!();
