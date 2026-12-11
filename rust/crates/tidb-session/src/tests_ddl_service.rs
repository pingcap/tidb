#![cfg(test)]

//! The session's shared DDL orchestration, driven by a fake service so the
//! behavior around the call (not the publish itself) is pinned.

use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use tidb_executor::ddl_exec::{DdlExecSession as _, DdlService};
use crate::tests_support::*;
use crate::*;
use tidb_ddl::real_tikv_ddl::ClusterDdlReport;
use tidb_context::WarningLevel;

struct Fake(Result<ClusterDdlReport, (u16, &'static str)>);

impl DdlService for Fake {
    fn set_tiflash_replica(&self, schema: &str, table: &str, count: u64, labels: &[String], context: &tidb_sessionctx::StmtContext) -> Result<tidb_ddl::real_tikv_ddl::ClusterDdlReport, DriverError> { let _ = (schema, table, count, labels, context); self.0.clone().map_err(|(code, message)| DriverError::Mysql(tidb_terror::MysqlError::sql_error(code, message))) }

    fn create_view(&self, schema: &str, name: &str, or_replace: bool, info: &tidb_model::TableInfo, context: &tidb_sessionctx::StmtContext)
        -> Result<tidb_ddl::real_tikv_ddl::ClusterDdlReport, DriverError> {
        let _ = (schema, name, or_replace, info, context);
        self.0.clone().map_err(|(code, message)| DriverError::Mysql(tidb_terror::MysqlError::sql_error(code, message)))
    }

    fn do_ddl_job_wrapper(&self, _: &tidb_sessionctx::StmtContext, _: tidb_ddl::JobWrapper)
        -> Result<tidb_ddl::real_tikv_ddl::ClusterDdlReport, DriverError> { self.0.clone().map_err(|(code, message)| DriverError::Mysql(tidb_terror::MysqlError::sql_error(code, message))) }

    fn execute_ddl(
        &self, _: &tidb_ast::Stmt, _: &str, _: &tidb_sessionctx::StmtContext,
    ) -> Result<tidb_ddl::real_tikv_ddl::ClusterDdlReport, DriverError> {
        self.0.clone().map_err(|(code, message)| DriverError::Mysql(tidb_terror::MysqlError::sql_error(code, message)))
    }

    /// No table this test drops is cached.
    fn check_cached_table_ddl(
        &self,
        _stmt: &tidb_ast::Stmt,
        _current_db: &str,
    ) -> Result<(), DriverError> {
        Ok(())
    }

    /// A cluster without TiFlash stores.
    fn tiflash_store_count(&self) -> Result<u64, String> {
        Ok(0)
    }
}

fn drop_database(session: &mut Session, name: &str) -> tidb_ast::Stmt {
    session.parse_statement(&format!("DROP DATABASE {name}")).unwrap()
}
#[test]
fn a_dropped_current_database_is_deselected_and_job_warnings_reach_the_session() {
    let mut session = Session::new();
    session.run("CREATE DATABASE d_svc").unwrap();
    session.run("USE d_svc").unwrap();
    let parsed = drop_database(&mut session, "d_svc");
    let service = Fake(Ok(ClusterDdlReport::Applied {
        schema_version: 7,
        created_id: None,
        warnings: vec![
            tidb_context::SqlWarn::with_code(WarningLevel::Note, 1007, "a note"),
            tidb_context::SqlWarn::with_code(WarningLevel::Warning, 1105, "a warning"),
        ],
        seq_num: 0,
    }));
    session.begin_ddl_statement(&parsed).unwrap();
    session
        .run_executor_statement("DROP DATABASE d_svc", &parsed, &service)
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
fn a_failed_job_leaves_the_session_untouched_and_surfaces_the_service_error() {
    let mut session = Session::new();
    session.run("CREATE DATABASE d_svc2").unwrap();
    session.run("USE d_svc2").unwrap();
    let parsed = drop_database(&mut session, "d_svc2");
    let service = Fake(Err((1105, "the owner is gone")));
    let error = session
        .run_executor_statement("DROP DATABASE d_svc2", &parsed, &service)
        .unwrap_err();
    let mysql = error.to_mysql_error();
    assert_eq!((mysql.code, mysql.message.as_str()), (1105, "the owner is gone"));
    assert_eq!(session.current_database(), "d_svc2");
}

/// Go `recordLastDDLInfo`: `@@tidb_last_ddl_info.seq_num` is the finished
/// job's `job.SeqNum`, which the owner's job scheduler of the session's
/// keyspace assigned -- on this node or another. The session keeps no count
/// of its own: it reports each number the finished job carries, in whatever
/// order they come.
#[test]
fn the_last_ddl_info_reports_the_finished_jobs_sequence_number() {
    let mut session = Session::new();
    session.run("CREATE DATABASE d_seq").unwrap();
    for seq_num in [41, 7, 7] {
        let parsed = drop_database(&mut session, "d_seq");
        let service = Fake(Ok(ClusterDdlReport::Applied {
            schema_version: 9,
            created_id: None,
            warnings: Vec::new(),
            seq_num,
        }));
        session.begin_ddl_statement(&parsed).unwrap();
        session
            .run_executor_statement("DROP DATABASE d_seq", &parsed, &service)
            .unwrap();
        assert_eq!(
            row_text(session.run("SELECT @@tidb_last_ddl_info")),
            [[format!(
                r#"{{"query":"DROP DATABASE d_seq","seq_num":{seq_num}}}"#
            )]]
        );
    }
    // An error before the job reached history leaves the last info, as Go's
    // nil `historyJob` does.
    let parsed = drop_database(&mut session, "d_seq");
    let service = Fake(Err((1105, "the owner is gone")));
    session
        .run_executor_statement("DROP DATABASE d_seq", &parsed, &service)
        .unwrap_err();
    assert_eq!(
        row_text(session.run("SELECT @@tidb_last_ddl_info")),
        [[r#"{"query":"DROP DATABASE d_seq","seq_num":7}"#]]
    );
}
