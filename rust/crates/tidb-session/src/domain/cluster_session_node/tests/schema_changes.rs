//! How a session carries a DDL's warnings and refusals to the client.

use super::node_fixture::*;
use tidb_ddl::real_tikv_ddl::cluster_ddl_error;
use tidb_datatype::Datum;
use tidb_ddl::real_tikv_ddl::classify_session_ddl_commit_error;

/// A multi-table DROP files one note for each missing table, in order,
/// whether or not it dropped any; the next statement clears them.
#[test]
fn ddl_warnings_keep_their_order_level_and_statement_lifetime() {
    let (mut session, _node) = open_session();
    let warning = |level: &str, code: u64, message: &str| {
        vec![Datum::new_string_datum(level), Datum::UInt(code), Datum::new_string_datum(message)]
    };
    for sql in ["DROP TABLE IF EXISTS t, absent_a, absent_b", "DROP TABLE IF EXISTS absent_a, absent_b"] {
        session.node_conn().execute_write(sql).expect("the DROP runs");
        let expected = [
            warning("Note", 1051, "Unknown table 'app.absent_a'"),
            warning("Note", 1051, "Unknown table 'app.absent_b'"),
        ];
        assert_eq!(rows(&mut session, "SHOW WARNINGS"), expected, "{sql}");
        assert_eq!(rows(&mut session, "SHOW WARNINGS"), expected, "{sql}");
        rows(&mut session, "SELECT 1");
        assert!(rows(&mut session, "SHOW WARNINGS").is_empty());
    }
    session.node_conn().execute_write("ALTER TABLE g WITH VALIDATION").expect("the option-only ALTER runs");
    assert_eq!(
        rows(&mut session, "SHOW WARNINGS"),
        [warning("Warning", 8200, "ALTER TABLE WITH VALIDATION is currently unsupported")]
    );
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

    // Another session's DDL moves the schema version while this transaction
    // is open, on a table it never touches.
    node.root("CREATE TABLE app.moved (id BIGINT PRIMARY KEY)");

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
    node.root("CREATE USER low");
    node.root("GRANT SELECT ON app.* TO low");
    let mut low = node.open_as(22, "low");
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
    node.root("CREATE USER low, none");
    node.root("GRANT SELECT ON app.* TO low");
    let mut low = node.open_as(23, "low");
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
    let mut none = node.open_as(24, "none");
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
