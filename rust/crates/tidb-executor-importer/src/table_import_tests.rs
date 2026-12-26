//! Go `pkg/executor/importer/table_import_test.go` and the
//! `TestVerifyChecksum` / `TestAdjustDiskQuota` cases.

use std::sync::Arc;
use super::table_import::*;
use super::*;

fn controller(total_real_size: i64, max_engine_size: i64, cloud: &str, nodes: usize) -> LoadDataController {
    let plan = Plan {
        max_engine_size,
        cloud_storage_uri: cloud.to_owned(),
        in_import_into: true,
        format: "csv".to_owned(),
        path: "/x.csv".to_owned(),
        data_source_type: "file".to_owned(),
        fields_terminated_by: ",".to_owned(),
        ..Plan::default()
    };
    let table = tidb_table::tables::TableCommon::new(1, Vec::new());
    let mut c = LoadDataController::new(plan, table, ASTArgs::default()).unwrap();
    c.total_real_size = total_real_size;
    c.set_execute_node_cnt(nodes);
    c
}

/// Go `TestCalculateSubtaskCnt` and `TestLoadDataControllerGetAdjustedMaxEngineSize`.
#[test]
fn test_calculate_subtask_cnt() {
    for (total, max, nodes, url, cnt, adjusted) in [
        (1, 500, 0, "", 1, 1),
        (499, 500, 1, "", 1, 499),
        (500, 500, 2, "", 1, 500),
        (749, 500, 3, "", 1, 749),
        (750, 500, 4, "", 2, 375),
        (1249, 500, 5, "", 2, 625),
        (1250, 500, 6, "", 3, 417),
        (100, 30, 7, "", 3, 34),
        (1, 500, 0, "url", 1, 1),
        (499, 500, 1, "url", 1, 499),
        (500, 500, 2, "url", 2, 250),
        (749, 500, 3, "url", 3, 250),
        (750, 500, 4, "url", 4, 188),
        (1249, 500, 5, "url", 5, 250),
        (1250, 500, 6, "url", 6, 209),
        (100, 30, 2, "url", 4, 25),
        (400, 99, 3, "url", 6, 67),
        (500, 100, 5, "url", 5, 100),
        (500, 200, 5, "url", 5, 100),
    ] {
        let c = controller(total, max, url, nodes);
        assert_eq!(c.calculate_subtask_cnt(), cnt, "{total}/{max}/{nodes}/{url}");
        assert_eq!(c.get_adjusted_max_engine_size(), adjusted, "{total}/{max}/{nodes}/{url}");
    }
    assert_eq!(controller(500, 100, "url", 1).get_adjusted_max_engine_size(), 100);
}

/// Go `TestCalculateSubtaskCntUsesRealSizeNotFileSize`.
#[test]
fn test_calculate_subtask_cnt_uses_real_size() {
    let mut c = controller(1500, 500, "", 1);
    c.plan.total_file_size = 100;
    assert_eq!((c.calculate_subtask_cnt(), c.get_adjusted_max_engine_size()), (3, 500));
    c.plan.total_file_size = 1500;
    c.total_real_size = 100;
    assert_eq!((c.calculate_subtask_cnt(), c.get_adjusted_max_engine_size()), (1, 100));
}

/// Go `TestPrepareSortDir`.
#[test]
fn test_prepare_sort_dir() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = tidb_config::config_tree::config::Config::default();
    cfg.port = 4000;
    cfg.temp_dir = dir.path().to_str().unwrap().to_owned();
    let e = controller(1500, 500, "", 1);
    let import_dir = dir.path().join("import-4000");
    let sort_dir = prepare_sort_dir(&e, "1", &cfg).unwrap();
    assert_eq!(sort_dir, import_dir.join("1"));
    assert!(import_dir.is_dir() && !sort_dir.exists());
    std::fs::remove_dir(&import_dir).unwrap();
    std::fs::File::create(&import_dir).unwrap();
    assert_eq!(prepare_sort_dir(&e, "2", &cfg).unwrap(), import_dir.join("2"));
    assert!(import_dir.is_dir());
    let sort_dir = prepare_sort_dir(&e, "3", &cfg).unwrap();
    assert_eq!(sort_dir, import_dir.join("3"));
    std::fs::create_dir(&sort_dir).unwrap();
    assert_eq!(prepare_sort_dir(&e, "3", &cfg).unwrap(), sort_dir);
    assert!(import_dir.is_dir() && !sort_dir.exists());
}

/// Go `TestVerifyChecksum`'s level handling.
#[test]
fn test_verify_checksum() {
    use tidb_ingestor_ingestctrl::checksum::RemoteChecksum;
    let (ctx, logger) = (tidb_gocontext::Context::background(), tidb_log::l());
    let local = tidb_lightning_verification::KvChecksum::make(1, 1, 1);
    let mut plan = Plan { checksum: PostOpLevel::Off, ..Plan::default() };
    verify_checksum(&ctx, &plan, &local, &logger, || unreachable!("checksum off")).unwrap();
    plan.checksum = PostOpLevel::Required;
    let equal = || Ok(RemoteChecksum { checksum: 1, total_kvs: 1, total_bytes: 1, ..Default::default() });
    let unequal = || Ok(RemoteChecksum { checksum: 2, total_kvs: 2, total_bytes: 2, ..Default::default() });
    verify_checksum(&ctx, &plan, &local, &logger, equal).unwrap();
    let error = crate::DriverError::from(verify_checksum(&ctx, &plan, &local, &logger, unequal).unwrap_err()).to_mysql_error();
    assert_eq!(
        error.error_string(),
        "[Lighting:Restore:ErrChecksumMismatch]checksum mismatched remote vs local => (checksum: 2 vs 1) (total_kvs: 2 vs 1) (total_bytes:2 vs 1)"
    );
    let failed = || Err(plain("mock remote checksum error"));
    assert!(verify_checksum(&ctx, &plan, &local, &logger, failed).is_err());
    plan.checksum = PostOpLevel::Optional;
    verify_checksum(&ctx, &plan, &local, &logger, unequal).unwrap();
    verify_checksum(&ctx, &plan, &local, &logger, failed).unwrap();
}

/// Go `TestChecksumTable`'s `errWhenChecksum` cases: `ADMIN CHECKSUM TABLE`
/// is tried three times, so three injected errors fail the checksum and one
/// is retried away; an optional checksum skips the error.
#[test]
fn test_checksum_table_retries_err_when_checksum() {
    struct Session;
    impl ChecksumSession for Session {
        fn exec_sql(&self, _sql: &str) -> Result<Vec<Vec<tidb_datatype::Datum>>, crate::DriverError> {
            use tidb_datatype::Datum;
            Ok(vec![vec![Datum::Bytes(b"db".to_vec()), Datum::Bytes(b"tb".to_vec()), Datum::UInt(1), Datum::UInt(1), Datum::UInt(1)]])
        }
        fn set_system_var(&self, _name: &str, _value: &str) -> Result<(), crate::DriverError> {
            Ok(())
        }
        fn distsql_scan_concurrency(&self) -> usize {
            15
        }
        fn set_distsql_scan_concurrency(&self, _n: usize) {}
        fn sql_killer(&self) -> Arc<tidb_sqlkiller::SqlKiller> {
            Arc::default()
        }
    }
    const ERR_WHEN_CHECKSUM: &str = "github.com/pingcap/tidb/pkg/executor/importer/errWhenChecksum";
    let (ctx, logger) = (tidb_gocontext::Context::background(), tidb_log::l());
    let local = tidb_lightning_verification::KvChecksum::make(1, 1, 1);
    let mut plan = Plan { checksum: PostOpLevel::Required, distsql_scan_concurrency: 15, ..Plan::default() };
    {
        let _guard = tidb_failpoint::enable_for_test(ERR_WHEN_CHECKSUM, "3*return(true)");
        let error = crate::DriverError::from(
            verify_checksum(&ctx, &plan, &local, &logger, || remote_checksum_table_by_sql(&ctx, &Session, &plan, &logger)).unwrap_err(),
        );
        let message = error.to_mysql_error().error_string();
        assert!(message.contains("occur an error when checksum"), "{message}");
    }
    {
        let _guard = tidb_failpoint::enable_for_test(ERR_WHEN_CHECKSUM, "1*return(true)");
        verify_checksum(&ctx, &plan, &local, &logger, || remote_checksum_table_by_sql(&ctx, &Session, &plan, &logger)).unwrap();
    }
    plan.checksum = PostOpLevel::Optional;
    let _guard = tidb_failpoint::enable_for_test(ERR_WHEN_CHECKSUM, "3*return(true)");
    verify_checksum(&ctx, &plan, &local, &logger, || remote_checksum_table_by_sql(&ctx, &Session, &plan, &logger)).unwrap();
}

/// Go `RemoteChecksumTableBySQL` interrupts the running statement when its
/// context ends.
#[test]
fn a_canceled_checksum_is_interrupted() {
    struct Session(Arc<tidb_sqlkiller::SqlKiller>, tidb_gocontext::CancelFunc);
    impl ChecksumSession for Session {
        fn exec_sql(&self, _sql: &str) -> Result<Vec<Vec<tidb_datatype::Datum>>, crate::DriverError> {
            self.1.cancel();
            for _ in 0..5000 {
                if let Some(error) = self.0.handle_signal() {
                    return Err(error.into());
                }
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(1));
            }
            panic!("the statement is not interrupted");
        }
        fn set_system_var(&self, _name: &str, _value: &str) -> Result<(), crate::DriverError> {
            Ok(())
        }
        fn distsql_scan_concurrency(&self) -> usize {
            15
        }
        fn set_distsql_scan_concurrency(&self, _n: usize) {}
        fn sql_killer(&self) -> Arc<tidb_sqlkiller::SqlKiller> {
            Arc::clone(&self.0)
        }
    }
    let (ctx, cancel) = tidb_gocontext::Context::with_cancel(&tidb_gocontext::Context::background());
    let error = remote_checksum_table_by_sql(&ctx, &Session(Arc::default(), cancel), &Plan::default(), &tidb_log::l())
        .err()
        .expect("an interrupted checksum fails");
    assert_eq!(error.to_mysql_error().code, 1317);
}

/// Go `TestGetBackoffWeight`'s floor at `DefaultBackoffWeight`.
#[test]
fn test_get_backoff_weight() {
    let mut plan = Plan::default();
    assert_eq!(get_backoff_weight(&plan), 30);
    plan.important_sys_vars.insert("tidb_backoff_weight".to_owned(), "2".to_owned());
    assert_eq!(get_backoff_weight(&plan), 30);
    plan.important_sys_vars.insert("tidb_backoff_weight".to_owned(), "100".to_owned());
    assert_eq!(get_backoff_weight(&plan), 100);
}

/// Go `TestGetLocalBackendCfg`: IMPORT INTO pauses PD's schedulers on the
/// table's range, and switches TiKV mode in the backend only under
/// Raft-KV2.
#[test]
fn test_get_local_backend_cfg() {
    let mut c = controller(0, 0, "", 1);
    let cfg = c.get_local_backend_cfg("/tmp".into());
    assert_eq!(cfg.local_store_dir, std::path::Path::new("/tmp"));
    assert_eq!(cfg.pause_pd_scheduler_scope, "table");
    assert!(cfg.raft_kv2_switch_mode_duration.is_zero());
    c.plan.is_raft_kv2 = true;
    let cfg = c.get_local_backend_cfg("/tmp".into());
    assert_eq!(cfg.raft_kv2_switch_mode_duration, std::time::Duration::from_secs(5 * 60));
}
