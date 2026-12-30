//! The session's side of DDL on a mock node: how it carries the DDL
//! executor's reports, warnings and refusals to the client. DDL that runs
//! is tested on the in-process cluster (`unistore_cop/session_schema_changes.rs`).

use tidb_ddl::real_tikv_ddl::ClusterDdlReport;
use super::super::*;
use super::mock_seams::{Expected, MockDdl};
use super::node_fixture::*;
use crate::domain::configured_user_store::ConfiguredUserStore;
use tidb_ddl::real_tikv_ddl::cluster_ddl_error;
use tidb_datatype::Datum;
use tidb_ddl::real_tikv_ddl::classify_session_ddl_commit_error;



#[test]
fn ddl_reports_preserve_warning_order_levels_and_statement_lifetime() {
    use tidb_context::WarningLevel::{Note, Warning};

    let node = MockNode::start();
    let notes = vec![
        tidb_context::SqlWarn::with_code(Note, 1051, "Unknown table 'app.absent_a'"),
        tidb_context::SqlWarn::with_code(Note, 1051, "Unknown table 'app.absent_b'"),
    ];
    // An applied multi-drop and an entirely suppressed multi-drop carry the
    // same ordered notes. Neither report variant determines the level.
    for applied in [true, false] {
        let report = if applied {
            ClusterDdlReport::Applied {
                schema_version: 12,
                created_id: None,
                warnings: notes.clone(),
                seq_num: 0,
            }
        } else {
            ClusterDdlReport::AlreadySatisfied {
                detail: "missing tables".to_owned(),
                warnings: notes.clone(),
            }
        };
        let mut names = vec![
            ("app".to_owned(), "absent_a".to_owned()),
            ("app".to_owned(), "absent_b".to_owned()),
        ];
        let sql = if applied {
            names.insert(0, ("app".to_owned(), "t".to_owned()));
            "DROP TABLE IF EXISTS t, absent_a, absent_b"
        } else {
            "DROP TABLE IF EXISTS absent_a, absent_b"
        };
        let mut session = open_session_on_with_ddl(
            &node,
            Arc::new(MockDdl::reporting(Expected::DropTables(names), report)),
        );
        session
            .node_conn()
            .execute_write(sql)
            .expect("route multi-table DROP");
        let expected: Vec<_> = notes
            .iter()
            .map(|note| {
                vec![
                    Datum::new_string_datum("Note"),
                    Datum::UInt(u64::from(note.code())),
                    Datum::new_string_datum(note.message()),
                ]
            })
            .collect();
        assert_eq!(rows(&mut session, "SHOW WARNINGS"), expected);
        assert_eq!(rows(&mut session, "SHOW WARNINGS"), expected);
        rows(&mut session, "SELECT 1");
        assert!(rows(&mut session, "SHOW WARNINGS").is_empty());
    }

    let message = "ALTER TABLE WITH VALIDATION is currently unsupported".to_owned();
    let mut session = open_session_on_with_ddl(
        &node,
        Arc::new(MockDdl::reporting(
            Expected::AlterTable(vec!["t".to_owned()]),
            ClusterDdlReport::AlreadySatisfied {
                detail: "no change".to_owned(),
                warnings: vec![tidb_context::SqlWarn::with_code(Warning, 8200, message.clone())],
            },
        )),
    );
    session
        .node_conn()
        .execute_write("ALTER TABLE t WITH VALIDATION")
        .expect("route option-only ALTER");
    assert_eq!(
        rows(&mut session, "SHOW WARNINGS"),
        vec![vec![
            Datum::new_string_datum("Warning"),
            Datum::UInt(8200),
            Datum::new_string_datum(message),
        ]]
    );
    assert_eq!(node.catalog.get_latest().schema_meta_version(), 11);
}

#[test]
fn full_cluster_ddl_keeps_an_undetermined_verdict_connection_fatal() {
    // Go `ToTiDBErr`'s `ErrResultUndetermined` of a lost commit response.
    let lock_error = commit_error_of(tikv_client::Error::UndeterminedError(Box::new(
        tikv_client::Error::StringError("commit response lost".to_owned()),
    )));
    let ddl_error = classify_session_ddl_commit_error(61, lock_error);
    let query_error = cluster_ddl_error(ddl_error);
    let node = MockNode::start();
    let mut session = open_session_on_with_ddl(&node, Arc::new(MockDdl::failing(query_error)));
    let query_error = session
        .node_conn()
        .execute_write("CREATE DATABASE uncertain")
        .expect_err("the DDL cannot answer success when its commit response was lost");
    assert_undetermined_closes_without_packet(&query_error);
}

#[test]
fn full_cluster_ddl_keeps_a_region_backoff_error_coded_on_the_wire() {
    // client-go's `BoRegionScheduling` sentinel once its budget runs out.
    let lock_error = commit_error_of(tikv_client::Error::Static(
        tikv_client::error::StaticError::RegionUnavailable,
    ));
    let query_error = cluster_ddl_error(classify_session_ddl_commit_error(61, lock_error));
    assert_eq!(
        query_error.code,
        tidb_errno::errcode::ErrRegionUnavailable
    );
    assert_query_error_packet(
        &query_error,
        tidb_errno::errcode::ErrRegionUnavailable,
        "Region is unavailable",
    );
}

#[test]
fn auto_random_rebase_errors_keep_their_tidb_codes_on_the_cluster_wire() {
    let invalid = cluster_ddl_error(tidb_ddl::real_tikv_ddl::ClusterDdlError::Plan(
        tidb_ddl_build::plan_error::DdlPlanError::from(
            tidb_dbterror::ERR_INVALID_AUTO_RANDOM.gen_with_stack_by_args(&[
                ("alter auto_random_base of a non auto_random table".to_owned()).into(),
            ]),
        ),
    ));
    assert_query_error_packet(
        &invalid,
        8216,
        "Invalid auto random: alter auto_random_base of a non auto_random table",
    );

    let zero = cluster_ddl_error(tidb_ddl::real_tikv_ddl::ClusterDdlError::Plan(
        tidb_ddl_build::plan_error::DdlPlanError::from(
            tidb_autoid::autoid_errors::ERR_AUTOINC_READ_FAILED.gen_with_stack_by_args(&[]),
        ),
    ));
    assert_query_error_packet(
        &zero,
        1467,
        "Failed to read auto-increment value from storage engine",
    );
}

/// Every catalog refusal already rendered Go's own message, but only two
/// variants carried a CODE, so the rest reached a client as 1105 -- the code
/// a MySQL client reads as "unknown error" rather than the specific one it
/// switches on. `pkg/errno` names each; these pin the pairing.
#[test]
fn a_catalog_refusal_carries_the_code_mysql_clients_switch_on() {
    use tidb_ddl_build::plan_error::DdlPlanError;

    let coded = |error: DdlPlanError| {
        let query_error = cluster_ddl_error(tidb_ddl::real_tikv_ddl::ClusterDdlError::Plan(error));
        (query_error.code, query_error.message)
    };

    let (code, message) = coded(DdlPlanError::from(
        tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS
            .gen_with_stack_by_args(&[("nope".to_owned()).into()]),
    ));
    assert_eq!(code, 1049);
    assert_eq!(message, "Unknown database 'nope'");

    let (code, message) = coded(DdlPlanError::from(
        tidb_infoschema::infoschema_errors::ERR_DATABASE_EXISTS
            .gen_with_stack_by_args(&[("dup".to_owned()).into()]),
    ));
    assert_eq!(code, 1007);
    assert_eq!(message, "Can't create database 'dup'; database exists");

    let (code, message) = coded(DdlPlanError::from(
        tidb_infoschema::infoschema_errors::ERR_TABLE_DROP_EXISTS.gen_with_stack_by_args(&[
            format!("{}.{}", ("s".to_owned()), ("t".to_owned())).into(),
        ]),
    ));
    assert_eq!(code, 1051);
    assert_eq!(message, "Unknown table 's.t'");

    let (code, message) =
        coded(DdlPlanError::from(
            tidb_infoschema::infoschema_errors::ERR_TABLE_EXISTS.gen_with_stack_by_args(&[
                format!("{}.{}", ("s".to_owned()), ("t".to_owned())).into(),
            ]),
        ));
    assert_eq!(code, 1050);
    assert_eq!(message, "Table 's.t' already exists");

    let (code, message) = coded(DdlPlanError::from(
        tidb_infoschema::infoschema_errors::ERR_COLUMN_EXISTS
            .gen_with_stack_by_args(&[("a".to_owned()).into()]),
    ));
    assert_eq!(code, 1060);
    assert_eq!(message, "Duplicate column name 'a'");

    let (code, message) = coded(DdlPlanError::from(
        tidb_dbterror::ERR_DUP_KEY_NAME
            .gen_with_stack_by_args(&[("ix".to_owned()).into()]),
    ));
    assert_eq!(code, 1061);
    assert_eq!(message, "Duplicate key name 'ix'");

    let (code, message) = coded(DdlPlanError::from(
        tidb_dbterror::ERR_KEY_COLUMN_DOES_NOT_EXITS
            .gen_with_stack(format!("column does not exist: {}", ("c".to_owned()))),
    ));
    assert_eq!((code, message.as_str()), (1072, "column does not exist: c"));
}

/// REPRODUCTION PROBE (rung 8's 9007-at-COMMIT): a schema move landing under
/// an open transaction must not fail its COMMIT with the narrow guard's
/// "Write conflict, please retry the transaction" -- with MDL on (the
/// default), Go's `validator.Check` skips the delta comparison entirely
/// (`pkg/infoschema/isvalidator/validator.go:236-241`), because the DDL
/// waits for the transaction instead.
#[test]
fn commit_survives_a_schema_move_under_the_transaction() {
    let (mut session, node) = open_session();
    session
        .node_conn()
        .control_transaction("BEGIN")
        .expect("begin");
    let statement = session
        .node_conn().prepare_general("UPDATE t SET v = 90 WHERE id = 9")
        .expect("prepare");
    session
        .node_conn().execute_general(&statement, &[])
        .expect("update inside the transaction");

    // The reloader's shape: a Go peer's DDL bumps the cluster catalog while
    // this transaction is open. The catalog CONTENT is unchanged -- rung 8's
    // failing workload never touches the DDL'd table.
    let mut moved = (*node.catalog.get_latest()).clone();
    moved.set_schema_meta_version(moved.schema_meta_version() + 1);
    node.catalog.upsert(moved);

    let outcome = session.node_conn().control_transaction("COMMIT");
    assert!(
        outcome.is_ok(),
        "an unrelated schema move must not fail COMMIT: {:?}",
        outcome.err()
    );
}

/// Go resolves the table before the planner's privilege check: an
/// unsupported ALTER specification on a missing table answers 1146 even to
/// a user without ALTER, and 1142 on a table that exists (captured from Go
/// on this branch).
#[test]
fn an_unsupported_alter_spec_checks_the_table_before_privileges() {
    let node = MockNode::start();
    node.accounts.create_user("low");
    node.accounts.grant_db("low", "app", &["SELECT"]);
    // The mock node's `app` schema already holds a table `t`.
    let store = ConfiguredUserStore::from_accounts(node.accounts.live.clone());
    let identity = store
        .authenticate_native("low", "127.0.0.1", &SALT, &[])
        .expect("the SELECT-only account authenticates");
    let mut low = open_session_on_with_context(&node, session_context_with_identity(22, identity));
    low.node_conn().execute_write("USE app").unwrap();
    let missing = low
        .node_conn()
        .execute_write("ALTER TABLE nosuch REBUILD PARTITION p0")
        .unwrap_err();
    assert_eq!(
        (missing.code, missing.message.as_str()),
        (1146, "Table 'app.nosuch' doesn't exist")
    );
    let denied = low
        .node_conn()
        .execute_write("ALTER TABLE t REBUILD PARTITION p0")
        .unwrap_err();
    assert_eq!(
        (denied.code, denied.message.as_str()),
        (1142, "ALTER command denied to user 'low'@'%' for table 't'")
    );
}

/// Go's preprocessor resolves the table before the planner's privilege
/// check: a missing table is 1146 to an account holding any privilege on it,
/// and a 1142 naming the statement type (and the table as written) to one
/// holding none (captured from Go on this branch).
#[test]
fn a_missing_ddl_table_is_masked_only_for_an_account_holding_nothing() {
    let node = MockNode::start();
    node.accounts.create_user("low");
    node.accounts.grant_db("low", "app", &["SELECT"]);
    node.accounts.create_user("none");
    let store = ConfiguredUserStore::from_accounts(node.accounts.live.clone());
    let mut low = open_session_on_with_context(
        &node,
        session_context_with_identity(
            23,
            store
                .authenticate_native("low", "127.0.0.1", &SALT, &[])
                .unwrap(),
        ),
    );
    low.node_conn().execute_write("USE app").unwrap();
    for sql in [
        "ALTER TABLE missing ADD COLUMN c INT",
        "CREATE INDEX i ON missing (a)",
        "DROP INDEX i ON missing",
        "TRUNCATE TABLE missing",
        "CREATE TABLE t3 LIKE missing",
    ] {
        let error = low.node_conn().execute_write(sql).unwrap_err();
        assert_eq!(
            (error.code, error.message.as_str()),
            (1146, "Table 'app.missing' doesn't exist"),
            "{sql}"
        );
    }
    let mut none = open_session_on_with_context(
        &node,
        session_context_with_identity(
            24,
            store
                .authenticate_native("none", "127.0.0.1", &SALT, &[])
                .unwrap(),
        ),
    );
    for (sql, verb) in [
        ("ALTER TABLE app.Missing ADD COLUMN c INT", "ALTER"),
        ("CREATE INDEX i ON app.Missing (a)", "CREATE"),
        ("DROP INDEX i ON app.Missing", "SELECT"),
        ("TRUNCATE TABLE app.Missing", "SELECT"),
    ] {
        let error = none.node_conn().execute_write(sql).unwrap_err();
        assert_eq!(
            (error.code, error.message),
            (
                1142,
                format!("{verb} command denied to user 'none'@'%' for table 'Missing'")
            ),
            "{sql}"
        );
    }
    let error = none
        .node_conn()
        .execute_write("CREATE TABLE app.t9 LIKE app.Missing")
        .unwrap_err();
    assert_eq!(
        (error.code, error.message.as_str()),
        (1146, "Table 'app.Missing' doesn't exist")
    );
}
