#![cfg(test)]

//! `AnalyzeExec` over a recording [`AnalyzeService`]: what it flushes, runs and
//! reloads, and in which order.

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
