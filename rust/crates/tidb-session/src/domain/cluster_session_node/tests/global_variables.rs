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

//! `SET GLOBAL` errors that must retain their commit disposition through the
//! cluster sysvar seam and the MySQL packet writer.

use super::super::*;
use super::node_fixture::*;
use tidb_datatype::Datum;

/// Go `loadCommonGlobalVariablesIfNeeded`: a session copies the global tier
/// at its first statement, not when it is created, and a variable it set
/// before then (`vars.GetSystemVar` already answers it) keeps its value.
#[test]
fn a_session_copies_the_global_tier_at_its_first_statement_as_go() {
    let node = MockNode::start();
    let mut session = node.open(session_context(53));
    // The values only mark which tier answers; they are long enough never to
    // expire, since max_execution_time also limits this SELECT (an 11 ms
    // marker timed the statement out under load).
    session
        .set_session_sys_var("max_execution_time", "1100000".to_owned())
        .unwrap();
    node.root("SET GLOBAL div_precision_increment = 7");
    node.root("SET GLOBAL max_execution_time = 2200000");
    assert_eq!(
        session
            .node_conn()
            .execute_internal("SELECT @@div_precision_increment, @@max_execution_time")
            .unwrap(),
        [[tidb_datatype::Datum::UInt(7), tidb_datatype::Datum::UInt(1100000)]]
    );
}

/// Go `loadCommonGlobalVariablesIfNeeded` copies the global tier at the
/// session's first statement, so an invalid persisted fix-control row fails
/// that statement, not the session's creation.
#[test]
fn an_invalid_persisted_fix_control_fails_the_first_statement_as_go() {
    let node = MockNode::start();
    node.root("REPLACE INTO mysql.global_variables VALUES ('tidb_opt_fix_control', 'invalid')");
    node.factory().global_vars.rebuild_sys_var_cache().expect("the cache reloads");
    let mut session = node.open(session_context(51));
    let Err(error) = session.node_conn().execute_internal("SELECT 1") else {
        panic!("the first statement copies the invalid fix-control row");
    };
    assert_eq!((error.code, error.state), (1105, *b"HY000"));
    assert_eq!(error.message, "invalid fix control: expected colon not found");
}

/// A `SET GLOBAL` whose commit lost its answer closes the connection.
#[test]
fn global_sysvar_commit_keeps_an_undetermined_verdict_connection_fatal() {
    let (mut session, _node) = open_session();
    let _guard = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/store/mockstore/unistore/rpcCommitResult",
        r#"return("undeterminedResult")"#,
    );
    let query_error = session
        .node_conn()
        .execute_write("SET GLOBAL autocommit = OFF")
        .expect_err("SET GLOBAL cannot answer success after losing its commit response");
    assert_undetermined_closes_without_packet(&query_error);
}

#[test]
fn prepared_system_variable_scope_errors_survive_cluster_metadata_probe() {
    let (mut session, _node) = open_session();
    for (sql, code, message) in [
        (
            "SELECT @@session.ddl_slow_threshold",
            1238,
            "Variable 'ddl_slow_threshold' is a GLOBAL variable",
        ),
        (
            "SELECT @@session.tidb_redact_log",
            1193,
            "Unknown system variable 'tidb_redact_log'",
        ),
    ] {
        let Err(query_error) = session.node_conn().prepare_general(sql) else {
            panic!("{sql} must fail during PREPARE");
        };
        assert_eq!(query_error.code, code, "{sql}");
        assert_eq!(query_error.state, *b"HY000", "{sql}");
        assert_eq!(query_error.message, message, "{sql}");
        assert_query_error_packet(&query_error, code, message);
    }
}

#[test]
fn session_plan_cache_instance_flush_uses_factory_lifetime() {
    use tidb_datatype::Datum;

    let (node, other_node) = (MockNode::start(), MockNode::start());
    let mut first = node.open(session_context(61));
    let mut peer = node.open(session_context(62));
    let mut other = other_node.open(session_context(63));
    other_node.root("INSERT INTO app.t VALUES (1,10)");
    for session in [&mut first, &mut peer, &mut other] {
        session.node_conn().execute_internal("USE app").unwrap();
    }
    first
        .node_conn()
        .execute_write("INSERT INTO t VALUES (1,10)")
        .unwrap();
    for session in [&mut first, &mut peer, &mut other] {
        session.node_conn().execute_write("SET @id=1").unwrap();
        session
            .node_conn()
            .execute_write("PREPARE p FROM 'SELECT v FROM t WHERE id=?'")
            .unwrap();
        assert_eq!(
            rows(session, "EXECUTE p USING @id"),
            vec![vec![Datum::Int(10)]]
        );
        assert_eq!(
            rows(session, "SELECT @@last_plan_from_cache"),
            vec![vec![Datum::Int(0)]]
        );
        assert_eq!(
            rows(session, "EXECUTE p USING @id"),
            vec![vec![Datum::Int(10)]]
        );
        assert_eq!(
            rows(session, "SELECT @@last_plan_from_cache"),
            vec![vec![Datum::Int(1)]]
        );
    }
    first
        .node_conn()
        .execute_write("ADMIN FLUSH INSTANCE PLAN_CACHE")
        .unwrap()
        .expect("flush answers with an OK packet");
    for (session, hit) in [(&mut first, 0), (&mut peer, 0), (&mut other, 1)] {
        assert_eq!(
            rows(session, "EXECUTE p USING @id"),
            vec![vec![Datum::Int(10)]]
        );
        assert_eq!(
            rows(session, "SELECT @@last_plan_from_cache"),
            vec![vec![Datum::Int(hit)]]
        );
    }
}

#[test]
fn instance_plan_cache_shares_factory_schema_versions_across_rebuilt_catalogs() {
    let node = MockNode::start();
    let mut first = node.open(session_context(71));
    let mut peer = node.open(session_context(72));
    first
        .node_conn()
        .execute_write("SET GLOBAL tidb_enable_instance_plan_cache = ON")
        .unwrap();
    for session in [&mut first, &mut peer] {
        session.node_conn().execute_internal("USE app").unwrap();
    }
    first
        .node_conn()
        .execute_write("INSERT INTO t VALUES (1,10),(2,20)")
        .unwrap();
    for session in [&mut first, &mut peer] {
        session
            .node_conn()
            .execute_write("PREPARE p FROM 'SELECT v FROM t WHERE id=?'")
            .unwrap();
        session.node_conn().execute_write("SET @id=1").unwrap();
    }
    assert_eq!(
        rows(&mut first, "EXECUTE p USING @id"),
        vec![vec![Datum::Int(10)]]
    );
    assert_eq!(
        rows(&mut first, "SELECT @@last_plan_from_cache"),
        vec![vec![Datum::Int(0)]]
    );
    peer.node_conn().execute_write("SET @id=2").unwrap();
    assert_eq!(
        rows(&mut peer, "EXECUTE p USING @id"),
        vec![vec![Datum::Int(20)]]
    );
    assert_eq!(
        rows(&mut peer, "SELECT @@last_plan_from_cache"),
        vec![vec![Datum::Int(1)]]
    );
    first
        .node_conn()
        .execute_write("ADMIN FLUSH INSTANCE PLAN_CACHE")
        .unwrap();
    assert_eq!(
        rows(&mut peer, "EXECUTE p USING @id"),
        vec![vec![Datum::Int(20)]]
    );
    assert_eq!(
        rows(&mut peer, "SELECT @@last_plan_from_cache"),
        vec![vec![Datum::Int(1)]]
    );
}

/// Go `buildSet` plans every value of one SET -- user variable, system
/// variable, `NAMES` -- and evaluates subqueries against the statement's
/// snapshot, whatever kinds the statement mixes (captured from Go:
/// `2|2|latin1`).
#[test]
fn mixed_set_reads_its_subqueries_through_the_node() {
    let mut session = crate::Session::new_on_mock_store();
    for sql in [
        "create database set_mixed",
        "use set_mixed",
        "create table t (a int)",
        "insert into t values (1), (2)",
        "set @a = (select count(*) from t), \
         @@session.div_precision_increment = (select max(a) from t), names latin1",
    ] {
        session
            .run(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    let crate::StmtResult::Rows(rows) = session
        .run("select @a, @@div_precision_increment, @@character_set_client")
        .expect("read the assignments")
    else {
        panic!("SELECT answers rows");
    };
    let rendered: Vec<String> = rows[0]
        .iter()
        .map(|datum| match datum {
            Datum::Int(value) => value.to_string(),
            Datum::UInt(value) => value.to_string(),
            Datum::String(value) => String::from_utf8_lossy(&value.bytes()).into_owned(),
            Datum::Bytes(bytes) => String::from_utf8_lossy(bytes).into_owned(),
            other => format!("{other:?}"),
        })
        .collect();
    assert_eq!(rendered, ["2", "2", "latin1"]);
}

/// Go `loadCommonGlobalVariablesIfNeeded`: a client that negotiated
/// `CLIENT_INTERACTIVE` takes `wait_timeout = interactive_timeout` with the
/// copy its first statement makes (before it, Go's
/// `getSessionVarsWaitTimeout` reads the session's own default); any other
/// client keeps `wait_timeout`.
#[test]
fn an_interactive_client_waits_for_interactive_timeout() {
    let node = MockNode::start();
    node.root("SET GLOBAL interactive_timeout = 7");
    let mut interactive = session_context(61);
    interactive.client_capability = tidb_mysql::consts::ClientInteractive;
    let mut session = node.open(interactive);
    assert_eq!(session.wait_timeout(), std::time::Duration::from_secs(28800));
    session.node_conn().execute_internal("SELECT 1").unwrap();
    assert_eq!(session.vars().system_value("wait_timeout").unwrap(), "7");
    assert_eq!(session.wait_timeout(), std::time::Duration::from_secs(7));
    let mut session = node.open(session_context(62));
    session.node_conn().execute_internal("SELECT 1").unwrap();
    assert_eq!(session.vars().system_value("wait_timeout").unwrap(), "28800");
}

/// Go runs SetGlobal hooks from the domain's one sysvar cache: opening a
/// session (here with a login store of its own, `session_context`) leaves a
/// `SET GLOBAL`'s process state alone.
#[test]
fn opening_a_session_keeps_a_set_global_hooks_process_state() {
    let node = MockNode::start();
    let mut first = node.open(session_context(81));
    first
        .node_conn()
        .execute_write("SET GLOBAL tidb_enable_instance_plan_cache = ON")
        .unwrap();
    let read = |session: &mut Session| format!("{:?}", rows(session, "SELECT @@global.tidb_enable_instance_plan_cache"));
    let before = read(&mut first);
    let mut second = node.open(session_context(82));
    assert_eq!(before, read(&mut first));
    assert_eq!(before, read(&mut second));
    assert!(tidb_vardef::ENABLE_INSTANCE_PLAN_CACHE.load(std::sync::atomic::Ordering::SeqCst));
}
