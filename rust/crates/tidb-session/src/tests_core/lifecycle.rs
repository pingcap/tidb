//! A session from SQL strings alone, and the statement routing that gets
//! each kind to its executor -- Go `pkg/session`'s `ExecuteStmt`.

use tidb_planner::stmt_ctx::PlannerStmtCtx as _;
use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use crate::tests_support::*;
use crate::*;
use std::sync::Arc;

#[derive(Default)]
struct NoopMemStateRecorder;

impl tidb_memory::RecordMemState for NoopMemStateRecorder {
    fn load(&self) -> Result<Option<tidb_memory::RuntimeMemStateV1>, String> {
        Ok(None)
    }

    fn store(&self, _: &tidb_memory::RuntimeMemStateV1) -> Result<(), String> {
        Ok(())
    }
}

fn test_mem_arbitrator() -> Arc<tidb_memory::MemArbitrator> {
    let arbitrator =
        tidb_memory::MemArbitrator::new(1024, 4, 3, 0, Box::new(NoopMemStateRecorder));
    assert!(arbitrator.auto_run(
        tidb_memory::MemArbitratorActions::default(),
        tidb_memory::DEF_AWAIT_FREE_POOL_ALLOC_ALIGN_SIZE,
        4,
        tidb_memory::DEF_TASK_TICK_DUR,
    ));
    arbitrator.set_work_mode(tidb_memory::ArbitratorWorkMode::Standard);
    arbitrator
}

#[test]
fn server_spill_authority_reaches_every_statement_context() {
    let path = std::env::temp_dir().join(format!(
        "tidb-session-spill-authority-{}",
        std::process::id()
    ));
    let storage = Arc::new(
        tidb_spill_storage::SpillStorage::open(tidb_spill_storage::SpillStorageSpec {
            path: path.clone(),
            quota_bytes: -1,
            encryption: tidb_spill_storage::SpillEncryptionMethod::Aes128Ctr,
        })
        .unwrap(),
    );
    let mut session = Session::new();
    session.set_spill_storage(Arc::clone(&storage));

    for context in [
        session.statement_context(false),
        session.statement_context(true),
    ] {
        let inherited = context.statement_memory().spill_storage();
        assert_eq!(inherited.path(), path);
        assert_eq!(
            inherited.encryption(),
            tidb_spill_storage::SpillEncryptionMethod::Aes128Ctr
        );
    }

    drop(session);
    drop(storage);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn long_data_uses_live_query_quota_and_releases_session_bytes() {
    let mut session = Session::new();
    session.set_connection_id(42);
    session.run("SET @@tidb_mem_quota_query = 1024").unwrap();

    assert!(session.try_consume_long_data(600));
    assert_eq!(session.session_memory_bytes_consumed(), 600);
    assert!(
        !session.try_consume_long_data(424),
        "reaching the quota is refused"
    );
    assert_eq!(session.session_memory_bytes_consumed(), 600);

    session.release_long_data(600);
    assert_eq!(session.session_memory_bytes_consumed(), 0);
    assert!(session.try_consume_long_data(1023));
    session.release_long_data(1023);
    assert_eq!(session.session_memory_bytes_consumed(), 0);
}

#[test]
fn statement_contexts_keep_one_session_memory_root() {
    let mut session = Session::new();
    let first = session.statement_context(false).statement_memory();
    let second = session.statement_context(true).statement_memory();

    assert!(Arc::ptr_eq(
        first.session_tracker(),
        second.session_tracker()
    ));
    assert!(Arc::ptr_eq(first.stmt_tracker(), second.stmt_tracker()));

    let retained = first.operator_tracker(917);
    let _ = retained.consume(128);
    assert_eq!(
        second.bytes_consumed(),
        128,
        "planning and execution account through the same active statement"
    );
    let _ = retained.consume(-128);
    session.begin_statement_execution("SELECT 1");
    let next = session.statement_context(false).statement_memory();
    assert!(first.is_finished());
    assert!(!Arc::ptr_eq(first.stmt_tracker(), next.stmt_tracker()));
    assert!(Arc::ptr_eq(first.session_tracker(), next.session_tracker()));
}

#[test]
fn statement_context_maps_session_arbitrator_variables_to_its_root_pool() {
    let arbitrator = test_mem_arbitrator();
    let mut session = Session::new();
    session.set_connection_id(211);
    session.set_mem_arbitrator(Arc::clone(&arbitrator));
    session
        .vars
        .set_system(
            tidb_vardef::tidb_vars::TIDB_MEM_ARBITRATOR_QUERY_RESERVED,
            "64".to_owned(),
        )
        .unwrap();

    let reserved = session.statement_context(false).statement_memory();
    let pool = arbitrator
        .find_root_pool(211)
        .entry
        .expect("a session statement must reserve an arbitrated root pool");
    assert!(pool.pool().capacity() >= 64);
    reserved.finish_statement();

    session
        .vars
        .set_system(
            tidb_vardef::tidb_vars::TIDB_MEM_ARBITRATOR_WAIT_AVERSE,
            "nolimit".to_owned(),
        )
        .unwrap();
    let bypass = session.statement_context(true).statement_memory();
    let _ = bypass.operator_tracker(11).consume(8);
    assert_eq!(
        pool.pool().capacity(),
        0,
        "nolimit must not register or reserve a new global-arbitrator budget"
    );
    bypass.finish_statement();
    assert!(arbitrator.stop());
}

#[test]
fn apply_cache_quota_reaches_query_and_dml_statement_contexts() {
    let mut session = Session::new();
    assert_eq!(
        session.statement_context(false).apply_cache_capacity(),
        tidb_vardef::defaults::DEF_TIDB_MEM_QUOTA_APPLY_CACHE
    );

    session
        .run("SET @@tidb_mem_quota_apply_cache = 12345")
        .unwrap();
    assert_eq!(
        session.statement_context(false).apply_cache_capacity(),
        12345
    );
    assert_eq!(
        session.statement_context(true).apply_cache_capacity(),
        12345
    );
}

/// Go's `SetFromSessionVars` and optimizer read these for every statement,
/// a write's read among them.
#[test]
fn request_variables_reach_query_and_dml_statement_contexts() {
    let mut session = Session::new();
    for (name, value) in [
        ("tidb_store_batch_size", "7"),
        ("tidb_enable_rate_limit_action", "ON"),
        ("tiflash_replica_read", "closest_replicas"),
        ("tidb_opt_derive_topn", "ON"),
    ] {
        session.run(&format!("SET @@{name} = '{value}'")).unwrap();
    }
    for dml in [false, true] {
        let ctx = session.statement_context(dml);
        assert_eq!(ctx.store_batch_size(), 7, "dml={dml}");
        assert!(ctx.enabled_rate_limit_action(), "dml={dml}");
        // Go `ClosestReplicas`, the third `ReplicaRead`.
        assert_eq!(format!("{:?}", ctx.tiflash_replica_read()), "ReplicaRead(2)", "dml={dml}");
        assert!(ctx.allow_derive_topn(), "dml={dml}");
    }
}

#[test]
fn optimizer_cost_variables_reach_the_statement_snapshot() {
    let mut session = Session::new();
    for (name, value) in [
        ("tidb_executor_concurrency", "13"),
        ("tidb_hashagg_partial_concurrency", "-1"),
        ("tidb_hashagg_final_concurrency", "7"),
        ("tidb_hash_join_concurrency", "-1"),
        ("tidb_projection_concurrency", "-1"),
        ("tidb_index_lookup_join_concurrency", "7"),
        ("tidb_distsql_scan_concurrency", "19"),
        ("tidb_index_join_batch_size", "123"),
        ("tidb_opt_hash_join_cost_factor", "2.5"),
        ("tidb_opt_merge_join_cost_factor", "0.5"),
        ("tidb_opt_sort_cost_factor", "3.25"),
    ] {
        session.vars.set_system(name, value.to_owned()).unwrap();
    }

    let ctx = session.statement_context(false);
    let env = ctx.optimizer_cost_env();
    assert_eq!(env.session.hash_join_concurrency, 13.0);
    assert_eq!(env.session.projection_concurrency, 13.0);
    assert_eq!(env.session.index_lookup_join_concurrency, 7.0);
    assert_eq!(env.session.distsql_scan_concurrency, 19.0);
    assert_eq!(env.session.index_join_batch_size, 123.0);
    assert_eq!(ctx.hashagg_concurrency(), (13, 7));
    assert_eq!(env.cost_factors.hash_join, 2.5);
    assert_eq!(env.cost_factors.merge_join, 0.5);
    assert_eq!(env.cost_factors.sort, 3.25);
}

#[test]
fn advanced_join_reorder_switch_reaches_every_statement_context() {
    let mut session = Session::new();
    assert!(session.statement_context(false).tidb_opt_enable_advanced_join_reorder());
    assert!(session.statement_context(true).tidb_opt_enable_advanced_join_reorder());

    session
        .run("SET @@tidb_opt_enable_advanced_join_reorder = OFF")
        .unwrap();
    assert!(!session.statement_context(false).tidb_opt_enable_advanced_join_reorder());
    assert!(!session.statement_context(true).tidb_opt_enable_advanced_join_reorder());

    session
        .run("SET @@tidb_opt_enable_advanced_join_reorder = ON")
        .unwrap();
    assert!(session.statement_context(false).tidb_opt_enable_advanced_join_reorder());
}

#[test]
fn either_plan_replayer_capture_switch_enables_statement_statistics_capture() {
    let mut session = Session::new();
    assert!(session
        .statement_context(false)
        .plan_replayer_capture_enabled());

    session
        .run("SET @@tidb_enable_plan_replayer_capture = OFF")
        .unwrap();
    assert!(!session
        .statement_context(false)
        .plan_replayer_capture_enabled());

    session
        .run("SET GLOBAL tidb_enable_historical_stats = ON")
        .unwrap();
    session
        .run("SET @@tidb_enable_plan_replayer_continuous_capture = ON")
        .unwrap();
    assert!(session
        .statement_context(false)
        .plan_replayer_capture_enabled());
}

/// A whole session lifecycle from SQL strings alone: DDL, writes, reads.
#[test]
fn session_runs_a_sql_lifecycle() {
    let mut session = Session::new();
    assert_eq!(
        session.run("CREATE TABLE t (a BIGINT, b BIGINT)").unwrap(),
        StmtResult::Done(true)
    );
    assert_eq!(
        session
            .run("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
            .unwrap(),
        StmtResult::Affected(3)
    );
    assert_eq!(
        session
            .run("SELECT a + b FROM t WHERE a >= 2 ORDER BY a DESC LIMIT 1")
            .unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(33)]])
    );
    // A second table coexists in the same catalog.
    session.run("CREATE TABLE u (x BIGINT)").unwrap();
    session.run("INSERT INTO u VALUES (42)").unwrap();
    assert_eq!(
        session.run("SELECT x FROM u").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(42)]])
    );
}

/// One connection sends everything through one door: the transaction
/// controls, `SET`, and `SHOW VARIABLES` all answer from `run` now.
///
/// Checked against captured TiDB output: the columns are
/// `Variable_name` and `Value`, the LIKE pattern filters, and a SET is
/// visible to the next SHOW.
#[test]
fn run_routes_session_statements() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a BIGINT)").unwrap();

    // The transaction controls answer through `run`.
    session.run("BEGIN").unwrap();
    session.run("INSERT INTO t VALUES (1)").unwrap();
    session.run("COMMIT").unwrap();
    assert_eq!(row_text(session.run("SELECT a FROM t")), [["1"]]);
    session.run("BEGIN").unwrap();
    session.run("INSERT INTO t VALUES (2)").unwrap();
    session.run("ROLLBACK").unwrap();
    assert_eq!(row_text(session.run("SELECT a FROM t")), [["1"]]);

    // So does SET.
    session.run("SET autocommit = 0").unwrap();

    // Captured: SHOW VARIABLES reports Variable_name/Value, filtered.
    match session
        .run_with_columns("SHOW VARIABLES LIKE 'autocommit'")
        .unwrap()
    {
        StmtOutput::Rows { columns, rows } => {
            assert_eq!(
                columns
                    .iter()
                    .map(|(name, _)| name.as_str())
                    .collect::<Vec<_>>(),
                ["Variable_name", "Value"]
            );
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][0].text().unwrap(), "autocommit");
        }
        other => panic!("expected rows, got {other:?}"),
    }
    // Captured: sql_mode reports the session's own value.
    assert_eq!(
        row_text(session.run("SHOW VARIABLES LIKE 'sql_mode'")),
        [[
            "sql_mode".to_owned(),
            session.vars().get_system("sql_mode").unwrap()
        ]]
    );
    // Captured: a wildcard pattern matches a prefix family.
    let matched = row_text(session.run("SHOW VARIABLES LIKE 'max_allowed%'"));
    assert!(
        matched.iter().any(|row| row[0] == "max_allowed_packet"),
        "{matched:?}"
    );
    // A SET is visible to the next SHOW.
    session.run("SET autocommit = 1").unwrap();
    assert_eq!(
        row_text(session.run("SHOW VARIABLES LIKE 'autocommit'"))[0][1],
        session.vars().get_system("autocommit").unwrap()
    );

    // Captured: the scoped spellings a JDBC client sends read the same
    // session value here.
    assert_eq!(
        row_text(session.run("SELECT @@session.autocommit, @@global.autocommit")).len(),
        1
    );

    // Captured: the WHERE form filters the same virtual rows, including
    // over the Value column and with a case-insensitive column name.
    assert_eq!(
        row_text(session.run("SHOW VARIABLES WHERE variable_name = 'autocommit'"))[0][0],
        "autocommit"
    );
    let pair =
        row_text(session.run("SHOW VARIABLES WHERE Variable_name IN ('autocommit','sql_mode')"));
    assert_eq!(pair.len(), 2, "{pair:?}");
    assert_eq!(pair[0][0], "autocommit");
    assert_eq!(pair[1][0], "sql_mode");
    let both =
        row_text(session.run("SHOW VARIABLES WHERE value = 'ON' AND variable_name LIKE 'auto%'"));
    assert!(both.iter().any(|row| row[0] == "autocommit"), "{both:?}");
}

#[test]
fn parser_only_dml_modifiers_do_not_change_the_write() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT)").unwrap();
    // Go parses QUICK but neither its planner nor executor reads it.
    assert_eq!(
        session.run("DELETE QUICK FROM t").unwrap(),
        StmtResult::Affected(0)
    );
    // RETURNING is likewise parsed and silently ignored, so the insert lands
    // with a plain OK rather than a result set.
    assert_eq!(
        session
            .run("INSERT INTO t (a) VALUES (1) RETURNING a")
            .unwrap(),
        StmtResult::Affected(1)
    );
}

#[test]
fn compatibility_only_alter_specs_leave_the_table_unchanged() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a BIGINT)").unwrap();

    for sql in [
        "ALTER TABLE t LOCK = EXCLUSIVE",
        "ALTER TABLE t DISABLE KEYS",
        "ALTER TABLE t ENABLE KEYS",
    ] {
        assert_eq!(session.run(sql).unwrap(), StmtResult::Affected(0), "{sql}");
    }
    session
        .run("ALTER TABLE t LOCK = NONE, ADD COLUMN b BIGINT DEFAULT 9")
        .unwrap();

    session.run("INSERT INTO t (a) VALUES (7)").unwrap();
    assert_eq!(
        row_text(session.run("SELECT a, b FROM t")),
        vec![vec!["7", "9"]]
    );
}

#[test]
fn alter_validation_specs_warn_and_do_not_change_the_table() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a BIGINT)").unwrap();

    for (sql, message) in [
        (
            "ALTER TABLE t WITH VALIDATION",
            "ALTER TABLE WITH VALIDATION is currently unsupported",
        ),
        (
            "ALTER TABLE t WITHOUT VALIDATION",
            "ALTER TABLE WITHOUT VALIDATION is currently unsupported",
        ),
    ] {
        assert_eq!(session.run(sql).unwrap(), StmtResult::Affected(0), "{sql}");
        assert_eq!(warnings_of(&session), vec![(8200, message.to_owned())]);
    }
    session
        .run(
            "ALTER TABLE t WITHOUT VALIDATION, WITH VALIDATION, \
             ADD COLUMN b BIGINT DEFAULT 12",
        )
        .unwrap();
    assert_eq!(
        warnings_of(&session),
        vec![
            (
                8200,
                "ALTER TABLE WITHOUT VALIDATION is currently unsupported".to_owned(),
            ),
            (
                8200,
                "ALTER TABLE WITH VALIDATION is currently unsupported".to_owned(),
            ),
        ]
    );

    session.run("INSERT INTO t (a) VALUES (11)").unwrap();
    assert_eq!(
        row_text(session.run("SELECT a, b FROM t")),
        vec![vec!["11", "12"]]
    );
}

/// UPDATE and DELETE run through the session like any other write, and
/// report their affected-row counts.
#[test]
fn update_and_delete_through_the_session() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a BIGINT)").unwrap();
    session.run("INSERT INTO t VALUES (1), (2), (3)").unwrap();
    assert_eq!(
        session.run("UPDATE t SET a = a * 10 WHERE a > 1").unwrap(),
        StmtResult::Affected(2)
    );
    assert_eq!(
        session.run("DELETE FROM t WHERE a >= 20").unwrap(),
        StmtResult::Affected(2)
    );
    assert_eq!(
        session.run("SELECT a FROM t").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(1)]])
    );
    // Both are classified as writes, so the wire answers with an OK packet.
    assert_eq!(
        session.statement_kind(&session.parse("UPDATE t SET a = 1").unwrap()),
        StmtKind::Write
    );
    assert_eq!(
        session.statement_kind(&session.parse("DELETE FROM t").unwrap()),
        StmtKind::Write
    );
    // Go `NonTransactionalDMLExec` answers a BATCH with a result set (the
    // job summary, or the statements under DRY RUN): a front end that
    // routed it as a write refused it ("a write statement unexpectedly
    // produced rows").
    assert_eq!(
        session.statement_kind(&session.parse("BATCH ON a LIMIT 10 DELETE FROM t").unwrap()),
        StmtKind::Query
    );
    assert_eq!(
        session.statement_kind(&session.parse("BATCH ON a LIMIT 10 DRY RUN UPDATE t SET a = 1").unwrap()),
        StmtKind::Query
    );
    // Go `buildImportInto`: an import from files answers the job row, FROM
    // SELECT answers an OK packet.
    for sql in ["IMPORT INTO t FROM '/a.csv'", "IMPORT INTO t FROM 's3://b/a.csv' WITH DETACHED"] {
        assert_eq!(session.statement_kind(&session.parse(sql).unwrap()), StmtKind::Query, "{sql}");
    }
    assert_eq!(session.statement_kind(&session.parse("IMPORT INTO t FROM SELECT * FROM s").unwrap()), StmtKind::Write);
}

/// The wire answers an `Admin`-bucket statement with an OK packet exactly when
/// Go's plan for it has an empty schema. The production node answered
/// `ADMIN SET BDR ROLE`, `DO`, `CREATE BINDING` and `ANALYZE` with a
/// one-column `affected_rows` result set, which a client reads as rows.
#[test]
fn an_admin_statement_answers_rows_only_when_go_plans_a_schema() {
    let session = Session::new();
    for (sql, kind) in [
        ("ADMIN SET BDR ROLE PRIMARY", StmtKind::Write),
        ("ADMIN UNSET BDR ROLE", StmtKind::Write),
        ("ADMIN SHOW BDR ROLE", StmtKind::Query),
        ("DO 1", StmtKind::Write),
        (
            "CREATE SESSION BINDING FOR SELECT * FROM t USING SELECT * FROM t",
            StmtKind::Write,
        ),
        ("SHOW SESSION BINDINGS", StmtKind::Query),
        ("ANALYZE TABLE t", StmtKind::Write),
        ("ADMIN CHECK TABLE t", StmtKind::Write),
        ("ADMIN CHECK INDEX t idx (1, 2)", StmtKind::Query),
        ("ADMIN SHOW DDL JOBS", StmtKind::Query),
        ("ADMIN CANCEL DDL JOBS 1", StmtKind::Query),
        ("HELP 'select'", StmtKind::Query),
    ] {
        assert_eq!(session.statement_kind(&session.parse(sql).unwrap()), kind, "{sql}");
    }
}

#[test]
fn mpp_statement_contexts_share_counters_until_completion() {

    let mut session = Session::new();
    session.begin_statement_execution("select 1");
    let context = session.statement_context(false);
    let request = tidb_executor::remote_scan::pushdown_statement_context(&context);
    let id = request.mpp_query_info.query_id(request.mpp_server_id);
    assert_eq!(request.mpp_query_info.alloc_task_id(), 1);
    assert_eq!(request.mpp_query_info.alloc_gather_id(), 1);
    // Rebuilding an executor context (including retry construction) must not
    // become a new MPP query or restart either counter.
    let rebuilt = session.statement_context(true);
    let retry = tidb_executor::remote_scan::pushdown_statement_context(&rebuilt);
    assert!(Arc::ptr_eq(&request.mpp_query_info, &retry.mpp_query_info));
    assert_eq!(retry.mpp_query_info.query_id(retry.mpp_server_id), id);
    assert_eq!(retry.mpp_query_info.alloc_task_id(), 2);
    assert_eq!(retry.mpp_query_info.alloc_gather_id(), 2);
    session.finish_statement_state(&Ok(StatementCompletion::Affected(0)), false);
    let next = session.statement_context(false);
    assert_ne!(
        next.mpp_query_info().query_id(0).local_query_id,
        id.local_query_id
    );
    assert_eq!(next.mpp_query_info().alloc_task_id(), 1);
    assert_eq!(next.mpp_query_info().alloc_gather_id(), 1);
    // A retained, closed reader cannot allocate IDs in the new statement.
    assert_eq!(request.mpp_query_info.alloc_task_id(), 3);
    assert_eq!(next.mpp_query_info().alloc_task_id(), 2);
}

#[test]
fn mpp_identity_is_retired_when_record_sets_close_or_execution_fails() {
    let mut session = Session::new();
    for sql in ["select 1", "select * from missing_mpp_test_table"] {
        let old = session.mpp_query_info.clone();
        let id = old.query_id(0);
        let result = session.run(sql);
        assert_eq!(result.is_err(), sql.contains("missing_mpp_test_table"));
        assert!(!Arc::ptr_eq(&old, &session.mpp_query_info));
        let current = session.statement_context(false);
        assert_ne!(
            id.local_query_id,
            current.mpp_query_info().query_id(0).local_query_id
        );
        assert_eq!(current.mpp_query_info().alloc_task_id(), 1);
    }
}

#[test]
fn mpp_context_uses_the_live_server_info_identity() {
    use std::sync::atomic::{AtomicU64, Ordering};

    let mut session = Session::new();
    // Go's Domain reports `serverIDForStandalone` until etcd assigns one, and
    // the MPP task server ID reads that same `do.ServerID()`.
    assert_eq!(
        session.statement_context(false).mpp_server_id(),
        tidb_globalconn::SERVER_ID_FOR_STANDALONE
    );
    let id = Arc::new(AtomicU64::new(42));
    let getter_id = id.clone();
    let mut info = tidb_domain_serverinfo::serverinfo::ServerInfo::default();
    info.static_info.json_server_id = 7; // Getter wins over the serialized copy.
    info.static_info.server_id_getter = Some(Arc::new(move || getter_id.load(Ordering::SeqCst)));
    session.set_server_info_syncer(Arc::new(tidb_domain_serverinfo::serverinfo_syncer::Syncer::new(
        info, None,
    )));
    let context = session.statement_context(false);
    let request = tidb_executor::remote_scan::pushdown_statement_context(&context);
    assert_eq!(request.mpp_server_id, 42);
    id.store(99, Ordering::SeqCst);
    assert_eq!(session.statement_context(false).mpp_server_id(), 99);
    assert_eq!(request.mpp_server_id, 42); // Already-built request retains its identity.
}

#[test]
fn mpp_retry_scope_keeps_closed_attempts_and_defers_stream_completion() {
    let mut session = Session::new();
    session.begin_external_mpp_query_scope();
    let owner = session.mpp_query_info.clone();
    let id = owner.query_id(0);
    assert_eq!(owner.alloc_gather_id(), 1);
    assert!(session
        .run("select * from missing_mpp_retry_table")
        .is_err());
    assert!(Arc::ptr_eq(&owner, &session.mpp_query_info));

    // A successful retry returns an open stream to the outer server runner.
    let sql = "select 1";
    let stmt = session.parse(sql).unwrap();
    session.bind_committed_snapshot().unwrap();
    let OpenedStatement::Rows(mut result) = session.open_record_set_parsed(stmt, sql, None).unwrap()
    else {
        panic!("SELECT returns a record set");
    };
    assert_eq!(
        session
            .statement_context(false)
            .mpp_query_info()
            .query_id(0),
        id
    );
    assert_eq!(session.mpp_query_info.alloc_gather_id(), 2);
    session.end_external_mpp_query_scope(false);
    assert!(Arc::ptr_eq(&owner, &session.mpp_query_info));
    let mut chunk = result.new_chunk();
    result.next(&mut session, &mut chunk).unwrap();
    result.finish(&mut session).unwrap();
    assert!(Arc::ptr_eq(&owner, &session.mpp_query_info));
    result.close(&mut session).unwrap();
    assert!(!Arc::ptr_eq(&owner, &session.mpp_query_info));

    // A collected result closes inside the scope, so ending the scope retires it.
    session.begin_external_mpp_query_scope();
    let owner = session.mpp_query_info.clone();
    session.run("select 1").unwrap();
    assert!(Arc::ptr_eq(&owner, &session.mpp_query_info));
    session.end_external_mpp_query_scope(false);
    assert!(!Arc::ptr_eq(&owner, &session.mpp_query_info));

    // A storage failure may happen before a session attempt can open at all.
    session.begin_external_mpp_query_scope();
    let owner = session.mpp_query_info.clone();
    session.end_external_mpp_query_scope(true);
    assert!(!Arc::ptr_eq(&owner, &session.mpp_query_info));
}

#[test]
fn compute_topology_batch_policy_reaches_statement_and_pushdown() {
    let mut session = Session::new();
    session.run("SET tiflash_compute_dispatch_policy = 'round_robin'").unwrap();
    let context = session.statement_context(false);
    let request = tidb_executor::remote_scan::pushdown_statement_context(&context);
    assert_eq!(request.tiflash_compute_dispatch_policy, "round_robin");
    session.run("SET tiflash_compute_dispatch_policy = 'consistent_hash'").unwrap();
    assert_eq!(request.tiflash_compute_dispatch_policy, "round_robin");
    assert_eq!(session.statement_context(false).tiflash_compute_dispatch_policy(), "consistent_hash");

    // Go `GetDistSQLCtx`: the session's TiFlash limits.
    assert_eq!(*session.statement_context(false).tiflash_conf_vars(), tidb_distsql::TiFlashConfVars::default());
    for set in [
        "SET tidb_max_tiflash_threads = 8",
        "SET tidb_max_bytes_before_tiflash_external_join = 11",
        "SET tidb_max_bytes_before_tiflash_external_group_by = 12",
        "SET tidb_max_bytes_before_tiflash_external_sort = 13",
        "SET tiflash_mem_quota_query_per_node = 14",
        "SET tiflash_query_spill_ratio = 0.5",
        "SET tiflash_hash_join_version = 'optimized'",
    ] {
        session.run(set).unwrap();
    }
    assert_eq!(
        *session.statement_context(false).tiflash_conf_vars(),
        tidb_distsql::TiFlashConfVars {
            max_threads: 8,
            max_bytes_before_external_join: 11,
            max_bytes_before_external_group_by: 12,
            max_bytes_before_external_sort: 13,
            max_query_memory_per_node: 14,
            query_spill_ratio: 0.5,
            use_hash_join_v2: true,
        }
    );
}

#[test]
fn mpp_failure_batch_fallback_policy_is_statement_owned() {
    let mut session = Session::new();
    session.run("SET tidb_allow_fallback_to_tikv = 'tiflash'").unwrap();
    let request = tidb_executor::remote_scan::pushdown_statement_context(&session.statement_context(false));
    assert!(request.allow_tiflash_fallback);
    session.run("SET tidb_allow_fallback_to_tikv = ''").unwrap();
    assert!(request.allow_tiflash_fallback);
    assert!(!session.statement_context(false).allow_tiflash_fallback());
}

/// The session tracker's `LabelForMemDB` child holds the transaction
/// MemDB's `Mem()`, the capacity of client-go's ART arenas (4 KiB blocks,
/// doubling), set by the footprint hook only when an arena grows or the
/// value log is dropped. Captured from a Go testkit session
/// (`SearchTrackerWithoutLock(memory.LabelForMemDB).BytesConsumed()`): 8192
/// after the first INSERT and the second, 40960 after 200 rows, unchanged by
/// ROLLBACK, and 4096 after an autocommit INSERT, whose commit discards the
/// value log before the commit RPCs.
#[test]
fn the_mem_db_tracker_holds_the_art_arena_capacity_like_go() {
    let mut session = Session::new();
    session.run("use test").unwrap();
    session
        .run("create table t (a int primary key, b varchar(100))")
        .unwrap();
    let mem_db = |session: &Session| {
        session
            .session_memory
            .session_tracker()
            .search_tracker_without_lock(tidb_memory::LABEL_FOR_MEM_DB)
            .map(|tracker| tracker.bytes_consumed())
    };
    session.run("begin").unwrap();
    assert_eq!(mem_db(&session), None);
    session.run("insert into t values (1, 'one')").unwrap();
    assert_eq!(mem_db(&session), Some(8192));
    session
        .run("insert into t select 2, repeat('x', 100)")
        .unwrap();
    assert_eq!(mem_db(&session), Some(8192));
    for i in 3..200 {
        session
            .run(&format!("insert into t values ({i}, repeat('y', {}))", i % 100))
            .unwrap();
    }
    assert_eq!(mem_db(&session), Some(40960));
    session.run("rollback").unwrap();
    assert_eq!(mem_db(&session), Some(40960));
    session.run("insert into t values (1000, 'auto')").unwrap();
    assert_eq!(mem_db(&session), Some(4096));
}

/// The process row's plan and runtime stats from two statements back leave
/// it as a statement starts but are freed only once the connection has
/// flushed the response ([`Session::release_deferred_drops`]), as Go's
/// collector frees them off the request path; a session nothing releases
/// frees them as its next statement starts.
#[test]
fn evicted_process_plan_info_is_freed_after_the_response() {
    let mut session = Session::new();
    let old = std::sync::Arc::new(7u64);
    let watch = std::sync::Arc::downgrade(&old);
    {
        let mut cell = session.process_plan_info.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        cell.published.plan = Some(tidb_stmtctx::process_plan::StoredPlan::new(std::sync::Arc::new(1u8)));
        cell.previous.runtime_stats_coll = Some(tidb_stmtctx::process_plan::StoredPlan::new(old));
    }
    session.begin_process_plan_info();
    assert!(watch.upgrade().is_some(), "freed on the request path");
    session.release_deferred_drops();
    assert!(watch.upgrade().is_none(), "not freed after the response");

    let old = std::sync::Arc::new(8u64);
    let watch = std::sync::Arc::downgrade(&old);
    {
        let mut cell = session.process_plan_info.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        cell.published.plan = Some(tidb_stmtctx::process_plan::StoredPlan::new(std::sync::Arc::new(1u8)));
        cell.previous.runtime_stats_coll = Some(tidb_stmtctx::process_plan::StoredPlan::new(old));
    }
    session.begin_process_plan_info();
    session.begin_process_plan_info();
    assert!(watch.upgrade().is_none(), "an unreleased session keeps evictions past its next statement");
}

/// Go `LazyInfo` renders a statement's plan encodings only while it
/// finishes: once its summary and slow log are published, its process row
/// keeps no plan source, which would keep the statement's context alive.
#[test]
fn a_finished_statement_leaves_no_plan_source_on_its_process_row() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT PRIMARY KEY, b INT)").unwrap();
    session.run("INSERT INTO t VALUES (1, 10)").unwrap();
    session.run("SELECT b FROM t WHERE a = 1").unwrap();
    let cell = session.process_plan_info.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    assert!(cell.published.plan.is_some(), "the process row keeps the published plan (Go `SetProcessInfo`)");
    assert!(cell.plan_source.is_none(), "but no longer holds a source rendering it");
    // Go's `ExecStmt` (the summary's and the slow log's `LazyInfo`) goes
    // with the statement: a cached plan the next execution rebuilds in
    // place must not stay shared with it, or the rebuild copies the plan.
    assert!(cell.stmt_plan.is_none(), "nor the statement's own plan");
    assert!(cell.stmt_runtime_stats_coll.is_none(), "nor the statement's runtime statistics");
}
