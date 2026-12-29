// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/ddl/index_cop_test.go`: the coprocessor scan of an ADD INDEX.

use super::*;
use tidb_chunk::chunk::Chunk;
use tidb_ddl::real_tikv_ddl::backfilling_operators::{IndexRecordChunk, ScanContext, TableScanOperator, TableScanTask};
use tidb_ddl::testutil::{OperatorTestSink, OperatorTestSource};
use tidb_goruntime::sync::Mutex;

/// Go `ingesttestutil.InjectMockBackendCtx`, until the guard drops.
pub(super) fn mock_ingest_backend() -> impl Drop {
    struct Guard {
        _failpoint: tidb_failpoint::Guard,
        previous: bool,
    }
    impl Drop for Guard {
        fn drop(&mut self) {
            tidb_ddl_ingest::env::LIT_INITIALIZED.store(self.previous, Ordering::SeqCst);
        }
    }
    let failpoint = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/ingest/mockNewBackendContext",
        |arg| {
            let arg = arg.downcast_mut::<tidb_ddl_ingest::backend_mgr::MockNewBackendContext>().unwrap();
            let store = arg
                .store
                .downcast_ref::<tidb_kv::driver::tikv_store::TikvStore<tidb_unistore::mock::StorePdClient>>()
                .unwrap()
                .clone();
            let opener = tidb_store_driver_txn::transaction::TikvStorage::from_capabilities(
                store,
                std::time::Duration::from_secs(30),
            )
            .unwrap();
            arg.backend =
                Some(Arc::new(tidb_ddl_ingest::mock::MockBackendCtx::new(Arc::new(opener), arg.checkpoint.clone())));
        },
    );
    Guard { _failpoint: failpoint, previous: tidb_ddl_ingest::env::LIT_INITIALIZED.swap(true, Ordering::SeqCst) }
}

/// Go `ddl.NewReorgCopContext(ddl.NewDDLReorgMeta(sctx), tblInfo, idxInfos,
/// "")` for `test.table`, with what the scan reads through.
fn scan_context(stack: &UnistoreClusterStack, table: &str, indexes: &[&str]) -> Arc<ScanContext> {
    let catalog = tidb_infoschema_issyncer::real_tikv_catalog::load_catalog_from_cluster(
        &stack.opener,
        std::time::Duration::from_secs(20),
    )
    .unwrap();
    let info = catalog.table_info_by_name("test", table).unwrap().1.read().clone_like_go();
    let ids = indexes.iter().map(|name| info.find_index_by_name(name).unwrap().read().id).collect();
    let pool = crate::ddl_session_pool::NodeDdlSessionPool::mock_storage();
    pool.bind(&stack.factory);
    let pool: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool> = Arc::new(pool);
    let row_ids: Arc<dyn tidb_table::table_from_meta::TableAutoIds> =
        Arc::new(tidb_table::table_from_meta::LocalTableAutoIds::default());
    let schema_ver = Arc::new(tidb_ddl::SchemaVersionManager::new(Arc::new(
        tidb_store_driver_txn::meta_txn::MetaStore::new(
            Arc::new(stack.opener.clone()),
            std::time::Duration::from_secs(20),
        ),
    )));
    let backfiller = tidb_ddl::worker::new_index_backfiller(&row_ids, &pool, None, &schema_ver);
    let physical_id = info.id;
    ScanContext::new(backfiller, &tidb_model::Job::default(), info, ids, physical_id).unwrap()
}

/// Go `FetchChunk4Test` over the whole table.
fn fetch_chunk(scan: &Arc<ScanContext>) -> Chunk {
    use operator::{compose, AsyncPipeline, Context, Operator};
    let start = tidb_tablecodec::table_key::gen_table_record_prefix(scan.physical_id);
    let end = tidb_kv::Key::from_bytes(start.clone()).prefix_next().as_bytes().to_vec();
    let wctx = Arc::new(Context::new());
    let src = Arc::new(OperatorTestSource::new(vec![TableScanTask { id: 1, start, end }]));
    let scan_op = Arc::new(TableScanOperator::new(
        Arc::clone(&wctx),
        Arc::clone(scan),
        1,
        0,
        Some(tidb_model::GoShared::new(tidb_model::DDLReorgMeta::default())),
        None,
        Arc::new(tidb_dxf_execute::TestCollector::default()),
    ));
    let sink = Arc::new(OperatorTestSink::<IndexRecordChunk>::new());
    compose(src.as_ref(), scan_op.as_ref());
    compose(scan_op.as_ref(), sink.as_ref());
    let pipeline = AsyncPipeline::new(vec![src, scan_op, Arc::clone(&sink) as Arc<dyn Operator>]);
    pipeline.execute().unwrap();
    pipeline.close().unwrap();
    wctx.cancel();
    assert!(wctx.operator_err().is_none());
    sink.collect().swap_remove(0).chunk.unwrap()
}

/// Go `TestAddIndexFetchRowsFromCoprocessor`.
#[test]
fn test_add_index_fetch_rows_from_coprocessor() {
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(2101)).unwrap();
    rows(&mut session, "use test");
    // The handle of each row and the value of `idx (b)`.
    let mut fetch = |create: &str, values: &dyn Fn(i64) -> String| {
        rows(&mut session, "drop table if exists t");
        rows(&mut session, create);
        for i in 0..8 {
            rows(&mut session, &format!("insert into t values ({})", values(i)));
        }
        let scan = scan_context(&stack, "t", &["idx"]);
        let chunk = fetch_chunk(&scan);
        let (cop_ctx, base) = (&scan.cop_ctx, scan.cop_ctx.base());
        let index_offsets = cop_ctx.index_column_output_offsets(scan.reorg.index_ids[0]).unwrap().to_vec();
        assert_eq!(index_offsets.len(), 1);
        (0..chunk.num_rows())
            .map(|row| {
                let datum = |offset: &usize| chunk.get_row(row).get_datum(*offset, &base.field_types[*offset]);
                let handle: Vec<Datum> = base.handle_output_offsets.iter().map(datum).collect();
                (handle, datum(&index_offsets[0]))
            })
            .collect::<Vec<_>>()
    };

    // Test nonclustered primary key table.
    let fetched = fetch("create table t (a bigint, b int, index idx (b))", &|i| format!("{i}, {i}"));
    let expected: Vec<_> = (0..8).map(|i| (vec![Datum::Int(i + 1)], Datum::Int(i))).collect();
    assert_eq!(fetched, expected);

    // Test clustered primary key table(pk_is_handle).
    let fetched = fetch("create table t (a bigint primary key, b int, index idx (b))", &|i| format!("{i}, {i}"));
    let expected: Vec<_> = (0..8).map(|i| (vec![Datum::Int(i)], Datum::Int(i))).collect();
    assert_eq!(fetched, expected);

    // Test clustered primary key table(common_handle).
    let fetched = fetch(
        "create table t (a varchar(10), b int, c char(10), primary key (a, c) clustered, index idx (b))",
        &|i| format!("'{i}', {i}, '{i}'"),
    );
    assert_eq!(fetched.len(), 8);
    for (i, (handle, value)) in (0i64..).zip(fetched) {
        let text = i.to_string();
        assert_eq!(handle.iter().map(|part| part.as_raw_bytes().unwrap()).collect::<Vec<_>>(), [text.as_bytes(); 2]);
        assert_eq!(value, Datum::Int(i));
    }

    // Not in Go's test: a virtual column that reads another's DEFAULT.
    let fetched = fetch(
        "create table t (a bigint primary key, b int default 3, g int as (default(b) + b) virtual, index idx (g))",
        &|i| format!("{i}, {i}, default"),
    );
    let expected: Vec<_> = (0..8).map(|i| (vec![Datum::Int(i)], Datum::Int(i + 3))).collect();
    assert_eq!(fetched, expected);
}

/// Go `TestAddIndexJSONExtractProjectionPushdown`.
#[test]
fn test_add_index_json_extract_projection_pushdown() {
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(2102)).unwrap();
    rows(&mut session, "use test");
    rows(&mut session, "create table t (id bigint primary key, j json)");
    rows(
        &mut session,
        r#"insert into t values
        (1, '{"tags": [10, 20, 20], "name": "alice", "payload": "very-large-unused-payload-1"}'),
        (2, '{"tags": [], "name": "bob", "payload": "very-large-unused-payload-2"}'),
        (3, '{"name": "carol", "payload": "very-large-unused-payload-3"}'),
        (4, null)"#,
    );
    let projected = |table: &str, indexes: &[&str]| scan_context(&stack, table, indexes).cop_ctx.base().projection_pb_exprs.len();

    // Add an MV index and a JSON expression index, then verify ADMIN CHECK TABLE.
    rows(&mut session, "alter table t add index idx_mv ((cast(j->'$.tags' as signed array)))");
    rows(&mut session, "alter table t add index idx_name ((cast(j->>'$.name' as char(32))))");
    rows(&mut session, "admin check table t");

    // Verify the coprocessor scan pushed JSON_EXTRACT in Projection and pruned
    // raw column `j` so the returned chunk contains
    // [id, _V$_0, json_extract(j, '$.tags')].
    let scan = scan_context(&stack, "t", &["idx_mv"]);
    assert_eq!(scan.cop_ctx.base().scan_column_infos.len(), 3);
    assert_eq!(scan.cop_ctx.base().projection_pb_exprs.len(), 3);
    let chunk = fetch_chunk(&scan);
    assert_eq!(chunk.num_rows(), 4);
    // Column 1 is the virtual generated column filled by FillVirtualColumnValue;
    // column 2 is the projected JSON_EXTRACT(j, '$.tags'), NOT the full doc.
    for column in [1, 2] {
        assert_eq!(chunk.get_row(0).get_json(column).to_string(), "[10, 20, 20]");
        assert_eq!(chunk.get_row(1).get_json(column).to_string(), "[]");
        assert!(chunk.get_row(2).is_null(column));
        assert!(chunk.get_row(3).is_null(column));
    }

    // Distinct extractions use the same table scan as a backfill without projection.
    let scan = scan_context(&stack, "t", &["idx_mv", "idx_name"]);
    assert_eq!(scan.cop_ctx.base().scan_column_infos.len(), 4); // id, j, _v_mv, _v_name
    assert!(scan.cop_ctx.base().projection_pb_exprs.is_empty());

    // Verify JSON_LENGTH(j) also pushes down via ProjectionBenefitsFromPushedDown.
    rows(&mut session, "alter table t add index idx_len ((json_length(j)))");
    rows(&mut session, "admin check table t");
    assert_ne!(projected("t", &["idx_len"]), 0);

    // Verify partial index condition referencing raw JSON cannot prune `j` and skips pushdown.
    rows(
        &mut session,
        "create table t_partial (id bigint primary key, j json, index idx_partial ((cast(j->'$.tags' as signed array))) where j is not null)",
    );
    assert_eq!(projected("t_partial", &["idx_partial"]), 0);

    // Verify invalid JSON path inside an unselected CASE branch skips pushdown
    // instead of raising a path-parse error during backfill.
    rows(
        &mut session,
        "alter table t add index idx_case_invalid ((cast(case when id < 0 then json_extract(j, '$[') else null end as char(32))))",
    );
    rows(&mut session, "admin check table t");
    assert_eq!(projected("t", &["idx_case_invalid"]), 0);

    rows(&mut session, "alter table t drop index idx_mv, drop index idx_name, drop index idx_len, drop index idx_case_invalid");
    rows(
        &mut session,
        "alter table t add index idx_mv ((cast(j->'$.tags' as signed array))), add index idx_name ((cast(j->>'$.name' as char(32))))",
    );
    rows(&mut session, "admin check table t");

    rows(
        &mut session,
        r#"create table t_proj (id int primary key, j json, patch json, fallback_path varchar(32),
        g_patched mediumtext as (json_extract(json_merge_patch(j, patch), '$.payload')),
        g_parent mediumtext as (json_extract(j, '$.payload')),
        g_child mediumtext as (json_unquote(json_extract(j, '$."payload".payload'))),
        g_same mediumtext as (json_extract(j, '$.payload')),
        g_recursive mediumtext as (json_extract(j, '$**.payload')),
        g_nested mediumtext as (json_extract(json_extract(j, '$**.payload'), '$')),
        g_if int as (json_length(if(id < 0, json_extract(j, '$['), j))),
        g_case int as (json_length(case when id < 0 then json_extract(j, '$[') else j end)),
        g_ifnull int as (json_length(ifnull(j, json_extract(j, fallback_path)))),
        g_coalesce int as (json_length(coalesce(j, json_extract(j, fallback_path)))),
        g_quoted mediumtext as (json_extract(j, '$."a**b"')),
        g_multi mediumtext as (json_extract(j, '$', '$.payload')),
        g_unquote mediumtext as (json_unquote(json_extract(j, '$', '$.payload'))),
        g_len int as (json_length(json_extract(j, '$', '$.payload'))))"#,
    );
    rows(
        &mut session,
        "insert into t_proj (id, fallback_path, patch, j) values (1, '$[', json_object('updated', 1), json_object('payload', json_object('payload', repeat('x', 65536)), 'a**b', 'small'))",
    );
    rows(
        &mut session,
        "alter table t_proj add index idx_recursive(g_recursive(20)), add index idx_quoted(g_quoted(20)),
        add index idx_patched(g_patched(20)), add index idx_parent(g_parent(20)), add index idx_child(g_child(20)), add index idx_same(g_same(10)),
        add index idx_nested(g_nested(20)), add index idx_if(g_if), add index idx_case(g_case),
        add index idx_ifnull(g_ifnull), add index idx_coalesce(g_coalesce),
        add index idx_multi(g_multi(20)), add index idx_unquote(g_unquote(20)), add index idx_len(g_len)",
    );
    for name in [
        "idx_recursive", "idx_nested", "idx_if", "idx_case", "idx_ifnull", "idx_coalesce", "idx_quoted", "idx_multi",
        "idx_unquote", "idx_len",
    ] {
        assert_eq!(projected("t_proj", &[name]) > 0, name == "idx_len" || name == "idx_quoted", "{name}");
    }
    assert_eq!(projected("t_proj", &["idx_parent", "idx_child"]), 0);
    // id, g_parent, g_same, shared extraction
    assert_eq!(projected("t_proj", &["idx_parent", "idx_same"]), 4);
    assert_ne!(projected("t_proj", &["idx_patched"]), 0);
    // idx_case needs j on TiDB, so projecting g_patched would transfer its payload twice.
    assert_eq!(projected("t_proj", &["idx_patched", "idx_case"]), 0);
    rows(&mut session, "admin check table t_proj");
}

/// Go `TryPushDownSelection`: the scan of a partial index asks TiKV for the
/// rows its condition holds for, and the index holds those rows.
#[test]
fn a_partial_index_scan_evaluates_its_condition_in_tikv() {
    use prost::Message as _;
    // Go's NextGen kernel builds indexes on DXF, without the mock backend.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(2103)).unwrap();
    for sql in [
        "use test",
        "set global tidb_enable_dist_task = 0",
        "create table pushed (a varchar(10), b int, c int, primary key (a, c) clustered)",
        "insert into pushed values ('x', 1, 1), ('y', 2, 2), ('z', 3, 3), ('w', null, 4)",
    ] {
        rows(&mut session, sql);
    }
    let _backend = mock_ingest_backend();
    let table_id = scan_context(&stack, "pushed", &[]).physical_id;
    let plans: Arc<Mutex<Vec<Vec<i32>>>> = Arc::default();
    let recorded = Arc::clone(&plans);
    stack.rpc.set_send_hook(Some(Arc::new(move |request| {
        let Some(request) = request.as_any().downcast_ref::<tikv_client::proto::coprocessor::Request>() else { return };
        let Ok(dag) = tidb_proto::tipb::DagRequest::decode(request.data.as_ref()) else { return };
        if dag.executors.iter().any(|executor| executor.tbl_scan.as_ref().is_some_and(|scan| scan.table_id == Some(table_id))) {
            recorded.lock().unwrap().push(dag.executors.iter().map(|executor| executor.tp.unwrap()).collect());
        }
    })));
    rows(&mut session, "alter table pushed add index idx(b) where b > 1");
    stack.rpc.set_send_hook(None);
    let (scan, selection) =
        (tidb_proto::tipb::ExecType::TypeTableScan as i32, tidb_proto::tipb::ExecType::TypeSelection as i32);
    assert_eq!(*plans.lock().unwrap(), [vec![scan, selection]]);
    assert_eq!(
        displayed(rows(&mut session, "select b from pushed use index (idx) where b > 1 order by b")),
        [["2"], ["3"]]
    );
    rows(&mut session, "admin check table pushed");
}

/// Go `logSlowOperations`: a reorganization logs the reads that take
/// `ddl_slow_threshold` milliseconds or more; at 0 every one does.
#[test]
fn a_slow_backfill_is_logged() {
    // Go's NextGen kernel builds indexes on DXF, which reads them through the coprocessor.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let dir = crate::tests_slow_log::log_dir("slow-operations");
    crate::tests_slow_log::install_loggers(&dir);
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(2104)).unwrap();
    for sql in [
        "use test",
        "set global tidb_ddl_enable_fast_reorg = 0",
        "set global tidb_enable_dist_task = 0",
        "create table t (a int primary key, b int)",
        "insert into t values (1, 1), (2, 2), (3, 3)",
        "alter table t add index quick(b)",
    ] {
        rows(&mut session, sql);
    }
    let slow = |step: &str| {
        crate::tests_slow_log::read(&dir.join("tidb.log").to_string_lossy())
            .lines()
            .filter(|line| line.contains("[\"slow operations\"]") && line.contains(step))
            .count()
    };
    assert_eq!(slow("iterateSnapshotKeys"), 0);
    tidb_vardef::DDL_SLOW_OPR_THRESHOLD.store(0, Ordering::SeqCst);
    for (sql, step) in [
        ("alter table t add index idx(b)", "iterateSnapshotKeys in baseIndexWorker fetchRowColVals"),
        ("alter table t modify column b varchar(20)", "iterateSnapshotKeys in updateColumnWorker fetchRowColVals"),
        (
            "alter table t partition by hash(a) partitions 2",
            "iterateSnapshotKeys in reorgPartitionWorker fetchRowColVals",
        ),
    ] {
        rows(&mut session, sql);
        assert!(slow(step) >= 3, "{sql} logged {} slow reads", slow(step));
    }
}
