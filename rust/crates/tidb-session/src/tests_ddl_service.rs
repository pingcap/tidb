#![cfg(test)]

//! The session's shared DDL orchestration, with a fake executor call so the
//! behavior around it (not the publish itself) is pinned.

use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use tidb_executor::ddl_exec::DdlExecSession as _;
use crate::tests_support::*;
use crate::*;
use tidb_ddl::real_tikv_ddl::ClusterDdlReport;
use tidb_context::WarningLevel;

fn drop_database(session: &mut Session, name: &str) -> tidb_ast::Stmt {
    session.parse_statement(&format!("DROP DATABASE {name}")).unwrap()
}
#[test]
fn a_dropped_current_database_is_deselected_and_job_warnings_reach_the_session() {
    let mut session = Session::new();
    session.run("CREATE DATABASE d_svc").unwrap();
    session.run("USE d_svc").unwrap();
    let parsed = drop_database(&mut session, "d_svc");
    let report = ClusterDdlReport::Applied {
        schema_version: 7,
        created_id: None,
        warnings: vec![
            tidb_context::SqlWarn::with_code(WarningLevel::Note, 1007, "a note"),
            tidb_context::SqlWarn::with_code(WarningLevel::Warning, 1105, "a warning"),
        ],
        seq_num: 0,
    };
    session.begin_ddl_statement(&parsed).unwrap();
    session
        .run_executor_call("DROP DATABASE d_svc", &parsed, |_| Ok(report))
        .unwrap();
    // Go `dropSchema`: the next unqualified statement answers ErrNoDB.
    assert_eq!(session.current_database(), "");
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(
        warnings,
        [
            ["Note", "1007", "a note"],
            ["Warning", "1105", "a warning"],
        ]
    );
}

#[test]
fn a_failed_job_leaves_the_session_untouched_and_surfaces_its_error() {
    let mut session = Session::new();
    session.run("CREATE DATABASE d_svc2").unwrap();
    session.run("USE d_svc2").unwrap();
    let parsed = drop_database(&mut session, "d_svc2");
    let error = session
        .run_executor_call("DROP DATABASE d_svc2", &parsed, |_| Err(tidb_terror::MysqlError::sql_error(1105, "the owner is gone")))
        .unwrap_err();
    let mysql = error.to_mysql_error();
    assert_eq!((mysql.code, mysql.message.as_str()), (1105, "the owner is gone"));
    assert_eq!(session.current_database(), "d_svc2");
}

#[path = "tests_ddl_service_multi_keyspace.rs"]
mod multi_keyspace;
