#![cfg(test)]

//! The session's account and `SET GLOBAL` orchestration, driven by fake
//! services so what happens around the persistence call is pinned: the
//! statement runs against the scratch copy, a failure commits nothing, and
//! the live copy is put back either way.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use tidb_executor::analyze::exec::AnalyzeService;
use tidb_executor::ddl_exec::DdlService;
use crate::domain_services::DomainServices;
use tidb_executor::stats_exec::StatsStatementService;
use crate::stored_state_service::{AccountService, PendingSysvarChange, SysvarService};
use crate::tests_support::*;
use crate::*;

struct FakeSysvars {
    scratch: GlobalSysvars,
    committed: Arc<AtomicUsize>,
}

struct FakePendingSysvars {
    scratch: GlobalSysvars,
    committed: Arc<AtomicUsize>,
}

impl SysvarService for FakeSysvars {
    fn begin(&self) -> Result<Box<dyn PendingSysvarChange>, DriverError> {
        Ok(Box::new(FakePendingSysvars {
            scratch: self.scratch.clone(),
            committed: Arc::clone(&self.committed),
        }))
    }
}

impl PendingSysvarChange for FakePendingSysvars {
    fn table(&self) -> GlobalSysvars {
        self.scratch.clone()
    }

    fn commit(self: Box<Self>, _name: &str, _stored: &str) -> Result<(), DriverError> {
        self.committed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// The services a `SET` never reaches.
struct Unreached;

impl DdlService for Unreached {
    fn set_tiflash_replica(&self, schema: &str, table: &str, count: u64, labels: &[String], context: &tidb_sessionctx::StmtContext) -> Result<tidb_ddl::real_tikv_ddl::ClusterDdlReport, DriverError> { let _ = (schema, table, count, labels, context); unreachable!("a SET runs no DDL job") }

    fn create_view(&self, schema: &str, name: &str, or_replace: bool, info: &tidb_model::TableInfo, context: &tidb_sessionctx::StmtContext)
        -> Result<tidb_ddl::real_tikv_ddl::ClusterDdlReport, DriverError> {
        let _ = (schema, name, or_replace, info, context);
        unreachable!("a SET runs no DDL job")
    }

    fn do_ddl_job_wrapper(&self, _: &tidb_sessionctx::StmtContext, _: tidb_ddl::JobWrapper)
        -> Result<tidb_ddl::real_tikv_ddl::ClusterDdlReport, DriverError> { unreachable!("a SET runs no DDL job") }

    fn execute_ddl(
        &self, _: &tidb_ast::Stmt, _: &str, _: &tidb_sessionctx::StmtContext,
    ) -> Result<tidb_ddl::real_tikv_ddl::ClusterDdlReport, DriverError> {
        unreachable!("a SET runs no DDL job")
    }

    fn tiflash_store_count(&self) -> Result<u64, String> {
        unreachable!("a SET runs no DDL job")
    }
}

impl crate::domain_services::AnalyzePlanService for Unreached {
    fn get_predicate_columns(&self, _table: &tidb_model::TableInfo) -> Result<Vec<i64>, DriverError> {
        unreachable!("a SET plans no ANALYZE")
    }

    fn exec_rows(
        &self,
        _ctx: &tidb_gocontext::Context,
        _sql: &str,
        _args: &[tidb_sqlescape::SqlArg],
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, DriverError> {
        unreachable!("a SET plans no ANALYZE")
    }

    fn analyze_version_matches(
        &self,
        _physical_ids: &[i64],
        _table: &tidb_model::TableInfo,
        _version: i64,
    ) -> Result<bool, DriverError> {
        unreachable!("a SET plans no ANALYZE")
    }
}

impl AccountService for Unreached {
    fn load_accounts(&self) -> Result<tidb_privilege::PrivilegeRegistry, DriverError> {
        unreachable!("a SET reads no account")
    }

    fn system_session(
        &self,
    ) -> Result<Box<dyn crate::user_table::AccountSqlSession>, DriverError> {
        unreachable!("a SET opens no system session")
    }

    fn notify_update_privilege(&self, _users: &[String]) -> Result<(), DriverError> {
        unreachable!("a SET reloads no privilege")
    }
}

fn domain_with_sysvars(sysvars: FakeSysvars) -> DomainServices {
    DomainServices {
        ddl: Arc::new(Unreached),
        accounts: Arc::new(Unreached),
        sysvars: Arc::new(sysvars),
        analyze: crate::domain_services::AnalyzeStatsHandle {
            exec: Arc::new(|_: &Session| -> Box<dyn AnalyzeService> {
                unreachable!("a SET analyzes nothing")
            }),
            plan: Arc::new(Unreached),
        },
        stats: Arc::new(|_: &Session| -> Box<dyn StatsStatementService> {
            unreachable!("a SET changes no statistics")
        }),
        domain: std::sync::Weak::new(),
    }
}

/// Go `SetExecutor` writes each GLOBAL assignment through
/// `GlobalVarsAccessor.SetGlobalSysVar` (`executor/set.go:166`): against a
/// scratch copy inside its own change, persisted at once, the live copy
/// untouched until the domain publishes it. A refused assignment persists
/// nothing of its own, counts as the statement's error, and leaves the
/// assignments before it stored.
#[test]
fn set_global_persists_each_assignment_through_the_domain() {
    let mut session = Session::new();
    let committed = Arc::new(AtomicUsize::new(0));
    let scratch = GlobalSysvars::new();
    session.install_domain_services(domain_with_sysvars(FakeSysvars {
        scratch: scratch.clone(),
        committed: Arc::clone(&committed),
    }));
    session
        .run("SET GLOBAL tidb_mem_quota_query = 123456789")
        .unwrap();
    assert_eq!(committed.load(Ordering::SeqCst), 1);
    assert_eq!(scratch.get("tidb_mem_quota_query").unwrap(), "123456789");
    assert_ne!(
        row_text(session.run("SELECT @@global.tidb_mem_quota_query")),
        [["123456789"]]
    );

    session
        .run("SET GLOBAL svc_no_such_variable = 1")
        .expect_err("an unknown variable is refused");
    assert_eq!(committed.load(Ordering::SeqCst), 1);
    // Go's SetExecutor appends the failure to the statement context.
    assert_eq!(row_text(session.run("SELECT @@error_count")), [["1"]]);

    session
        .run("SET GLOBAL tidb_mem_quota_query = 987654321, GLOBAL autocommit = 'bogus'")
        .expect_err("a bad value is refused");
    assert_eq!(
        committed.load(Ordering::SeqCst),
        2,
        "the assignment before the refused one is stored"
    );
    assert_eq!(scratch.get("tidb_mem_quota_query").unwrap(), "987654321");
    assert_ne!(scratch.get("autocommit").unwrap(), "bogus");
}

mod analyze {
    use tidb_executor::analyze::exec::AnalyzeExec as _;
    use std::cell::RefCell;

    use tidb_executor::cluster_analyze::AnalyzeStatement;
    use tidb_executor::real_tikv_analyze::AnalyzeExecReport;

    use tidb_executor::analyze::exec::AnalyzeService;
    use crate::*;

    #[derive(Default)]
    struct Recording(RefCell<Vec<String>>);

    impl AnalyzeService for Recording {
        fn flush_stats_delta(&self, target_ids: &[i64]) -> Result<(), DriverError> {
            self.0
                .borrow_mut()
                .push(format!("flush {}", target_ids.len()));
            Ok(())
        }

        fn execute(
            &self,
            plan: &tidb_planner::plan_builder::analyze::Analyze,
            _vars: &AnalyzeStatement,
        ) -> Result<AnalyzeExecReport, DriverError> {
            let mut tables = plan
                .col_tasks
                .iter()
                .map(|task| task.analyze_info.table_name.as_str())
                .collect::<Vec<_>>();
            tables.dedup();
            self.0
                .borrow_mut()
                .push(format!("execute {}", tables.join(",")));
            Err(DriverError::Mysql(tidb_terror::MysqlError::unknown(
                "sampling failed",
            )))
        }

        fn update_stats_cache(
            &self,
            physical_ids: &[i64],
            _local_temporary_tables: &[tidb_model::GoShared<tidb_model::TableInfo>],
        ) -> Result<(), DriverError> {
            self.0
                .borrow_mut()
                .push(format!("update {}", physical_ids.len()));
            Ok(())
        }
    }

    /// The planner's `Analyze` for `sql`.
    fn plan(session: &mut Session, sql: &str) -> tidb_planner::plan_builder::analyze::Analyze {
        let stmt = tidb_parser::parse(sql).unwrap();
        match session.compile_statement(&stmt).unwrap().as_ref().and_then(|compiled| compiled.plan()) {
            Some(tidb_planner::common_plans::Plan::Analyze(plan)) => (**plan).clone(),
            _ => panic!("{sql} plans an Analyze"),
        }
    }

    /// Deltas are flushed before sampling, and one `AnalyzeExec` runs every
    /// table the statement names; its failure is the statement's.
    #[test]
    fn analyze_flushes_first_and_runs_every_table_in_one_executor() {
        let mut session = Session::new();
        session.run("CREATE TABLE test.an1 (a INT)").unwrap();
        session.run("CREATE TABLE test.an2 (a INT)").unwrap();
        let service = Recording::default();
        let planned = plan(&mut session, "ANALYZE TABLE an1, an2");
        let error = session
            .run_analyze_statements(&planned, None, &service)
            .expect_err("the service's failure reaches the client");
        assert_eq!(error.to_mysql_error().message, "sampling failed");
        assert_eq!(*service.0.borrow(), ["flush 2", "execute an1,an2"]);
    }

    /// A temporary table is analyzed by the service as any other table (Go's
    /// requests reach TiKV), its LOCAL `TableInfo` resolved by the session.
    #[test]
    fn a_temporary_table_is_analyzed_by_the_service() {
        let mut session = Session::new();
        session
            .run("CREATE TEMPORARY TABLE test.an_tmp (a INT)")
            .unwrap();
        session
            .run("INSERT INTO test.an_tmp VALUES (1), (2)")
            .unwrap();
        let service = Recording::default();
        let planned = plan(&mut session, "ANALYZE TABLE an_tmp");
        let error = session
            .run_analyze_statements(&planned, None, &service)
            .expect_err("the service's failure reaches the client");
        assert_eq!(error.to_mysql_error().message, "sampling failed");
        // Go's `GetTxnInfoSchema` holds the session's temporary tables, so the
        // flush finds this one too.
        assert_eq!(*service.0.borrow(), ["flush 1", "execute an_tmp"]);
    }

    /// Go `collectStatsDeltaFlushObjectsForAnalyze` flushes the whole table
    /// -- itself and every partition -- even when one partition is analyzed.
    #[test]
    fn analyzing_a_partition_flushes_the_whole_table() {
        let mut session = Session::new();
        session
            .run(
                "CREATE TABLE test.an_pt (a INT) PARTITION BY RANGE (a) \
                 (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20))",
            )
            .unwrap();
        let service = Recording::default();
        let planned = plan(&mut session, "ANALYZE TABLE an_pt PARTITION p0");
        let _ = session
            .run_analyze_statements(&planned, None, &service);
        assert_eq!(*service.0.borrow(), ["flush 3", "execute an_pt"]);
    }
}
