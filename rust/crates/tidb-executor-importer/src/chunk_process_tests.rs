//! Go master's `NewFileChunkProcessor(...).Process` against this port.
//!
//! `testdata/import_into_chunk_go.jsonl` was printed by an uncommitted probe
//! in a Go master worktree (`GOTOOLCHAIN=go1.27.3 go test --tags=intest
//! ./zzprobe/e05imp -run TestImporterChunkCapture`, with
//! `TiDBStrictIntegerDisplayWidth` set as tidb-server sets it). For each
//! case it created the table on a mock store, built a `LoadDataController`
//! from the IMPORT INTO statement's column list and SET clause, opened a
//! `TableKVEncoder` at timestamp 1234567890, parsed the CSV data with the
//! controller's CSV config, and recorded the KV pairs each writer received,
//! the group checksum and the chunk error. Covered: every column, a column
//! list with user variables and SET, short rows and NULL, AUTO_INCREMENT
//! with a unique index, explicit AUTO_INCREMENT values, an encoding error
//! and the non-strict truncation.

use super::chunk_process::{Chunk, ChunkProcessor, DeliverTo, QueryChunk};
use super::kv_encode::TableKVEncoder;
use super::{ASTArgs, LoadDataController};
use serde_json::Value;
use std::sync::Arc;
use tidb_gocontext::Context;
use tidb_lightning_backend::{ChunkFlushStatus, EngineWriter};
use tidb_lightning_backend_encode::{EncodingConfig, SessionOptions};
use tidb_lightning_backend_kv::PanickingAllocators;
use tidb_lightning_verification::{KvGroupChecksum, KvPair};

#[derive(Default)]
struct Recorder(Vec<[String; 3]>);

impl EngineWriter for Recorder {
    fn append_rows(&mut self, _: &Context, _: &[String], rows: tidb_lightning_backend::Rows) -> tidb_lightning_backend::Result<()> {
        self.0.extend(rows.into_kv_pairs().iter().map(|kv| [hex::encode(&kv.key), hex::encode(&kv.val), hex::encode(&kv.row_id)]));
        Ok(())
    }
    fn is_synced(&self) -> bool {
        true
    }
    fn close(&mut self, _: &Context) -> tidb_lightning_backend::Result<ChunkFlushStatus> {
        Ok(ChunkFlushStatus::default())
    }
}

fn import(sql: &str) -> tidb_ast::ImportIntoStmt {
    let tidb_ast::Stmt::Dml(dml) = tidb_parser::parse(sql).unwrap() else { panic!() };
    let tidb_ast::DmlStmt::ImportInto(stmt) = dml.as_ref() else { panic!() };
    *stmt.clone()
}

#[test]
fn file_chunk_process_matches_go_capture() {
    for line in include_str!("../testdata/import_into_chunk_go.jsonl").lines() {
        let rec: Value = serde_json::from_str(line).unwrap();
        let name = rec["case"].as_str().unwrap();
        let (ctrl, mut encoder) = go_capture_encoder(&rec);
        let data = rec["data"].as_str().unwrap();
        let mut parser = tidb_lightning_mydump::CsvParser::from_bytes(&ctrl.generate_csv_config(), data.as_bytes().to_vec(), None).unwrap();
        let chunk = Chunk { path: "x.csv".to_owned(), end_offset: data.len() as i64, ..Chunk::default() };
        let (mut dw, mut iw) = (Recorder::default(), Recorder::default());
        let mut checksum = KvGroupChecksum::with_keyspace(&[]);
        let to = DeliverTo {
            logger: &tidb_log::l(),
            disk_quota_lock: &tidb_goruntime::sync::RwLock::new(()),
            data_writer: &mut dw,
            index_writer: &mut iw,
        };
        let result = ChunkProcessor::new_file(&mut parser, &mut encoder, &[], &chunk, to, None)
            .process(&Context::background(), &mut checksum);
        match rec["err"].as_str() {
            None => assert!(result.is_ok(), "{name}: {result:?}"),
            Some(want) => {
                let err = result.unwrap_err();
                assert_eq!(err.to_string(), want, "{name}");
                // DXF `serializeErr` keeps the first `*errors.Error`'s RFC
                // code and `errors.GetErrStackMsg`, and Go does not retry it.
                let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&*err.0);
                let mut rfc = String::new();
                while let Some(e) = cause {
                    if let Some(t) = e.downcast_ref::<tidb_terror::TerrorError>() {
                        rfc = t.id().into_owned();
                        break;
                    }
                    cause = e.source();
                }
                assert_eq!(rfc, rec["err_rfc"].as_str().unwrap_or_default(), "{name}: rfc");
                assert_eq!(
                    tidb_terror::get_err_stack_msg(Some(&*err.0)),
                    rec["err_stack_msg"].as_str().unwrap_or_default(),
                    "{name}: stack msg"
                );
                assert!(!tidb_lightning_common::is_retryable_error(&*err.0), "{name}: retryable");
            }
        }
        let want = |key: &str| -> Vec<[String; 3]> { serde_json::from_value(rec[key].clone()).unwrap_or_default() };
        assert_eq!(dw.0, want("data_kvs"), "{name}: data KVs");
        assert_eq!(iw.0, want("index_kvs"), "{name}: index KVs");
        let (ds, is) = checksum.data_and_index_sum_size();
        let (dk, ik) = checksum.data_and_index_sum_kvs();
        let sums: Vec<u64> = serde_json::from_value(rec["sums"].clone()).unwrap();
        assert_eq!([ds, is, dk, ik, checksum.merged_checksum().sum()], sums[..5], "{name}: checksums");
    }
}

fn go_capture_encoder(rec: &Value) -> (LoadDataController, TableKVEncoder) {
    let meta = tidb_meta::value::parse_table_info(rec["table_info"].to_string().as_bytes(), 0).unwrap();
    let table = tidb_table::table_from_meta::table_from_meta(&meta, &tidb_table::table_from_meta::AutoIdSource::Unavailable).unwrap();
    let stmt = import(rec["import"].as_str().unwrap());
    let mut plan = crate::import::tests::import_plan(&stmt, 6, "").unwrap();
    let sql_mode = tidb_mysql::get_sql_mode(rec["sql_mode"].as_str().unwrap()).unwrap().0;
    plan.sql_mode = sql_mode;
    let args = ASTArgs {
        columns_and_user_vars: stmt.columns_and_user_vars.clone(),
        column_assignments: stmt.column_assignments.clone(),
    };
    let ctrl = LoadDataController::new(plan, table, args)
        .unwrap_or_else(|error| panic!("{}: {error:?}", rec["case"]));
    let cfg = EncodingConfig {
        session_options: SessionOptions { sql_mode, timestamp: 1_234_567_890, ..SessionOptions::default() },
        path: String::new(),
        table: meta.clone(),
        use_identity_auto_row_id: false,
    };
    let encoder = TableKVEncoder::new(&cfg, &ctrl, PanickingAllocators::new(meta.sep_auto_inc())).unwrap();
    (ctrl, encoder)
}

#[test]
fn delivery_panic_cancels_open_query_source() {
    use std::time::Duration;
    use tidb_datatype::Datum;

    struct PanickingWriter;

    impl EngineWriter for PanickingWriter {
        fn append_rows(&mut self, _: &Context, _: &[String], _: tidb_lightning_backend::Rows) -> tidb_lightning_backend::Result<()> {
            panic!("injected writer panic");
        }
        fn is_synced(&self) -> bool {
            true
        }
        fn close(&mut self, _: &Context) -> tidb_lightning_backend::Result<ChunkFlushStatus> {
            Ok(ChunkFlushStatus::default())
        }
    }

    let (ctx, cancel) = Context::with_cancel(&Context::background());
    let (input, rows) = tidb_goruntime::chan::bounded(1);
    input.send(QueryChunk {
        rows: vec![vec![Datum::Int(1), Datum::Int(2), Datum::Int(3)]],
        row_id_offset: 0,
    }).unwrap();
    let (finished, result) = tidb_goruntime::chan::bounded(1);
    let processor = std::thread::spawn(move || {
        let capture = include_str!("../testdata/import_into_chunk_go.jsonl");
        let rec: Value = serde_json::from_str(capture.lines().next().unwrap()).unwrap();
        let (_, mut encoder) = go_capture_encoder(&rec);
        let mut data_writer = PanickingWriter;
        let mut index_writer = Recorder::default();
        let to = DeliverTo {
            logger: &tidb_log::l(),
            disk_quota_lock: &tidb_goruntime::sync::RwLock::new(()),
            data_writer: &mut data_writer,
            index_writer: &mut index_writer,
        };
        let mut processor = ChunkProcessor::new_query(rows, &mut encoder, &[], to, None);
        processor.enc.min_deliver_row_cnt = 1;
        let mut checksum = KvGroupChecksum::with_keyspace(&[]);
        let error = processor.process(&ctx, &mut checksum).unwrap_err();
        finished.send(error.to_string()).unwrap();
    });

    let outcome = result.recv_timeout(Duration::from_secs(2));
    // Let the original pipeline finish if it still needs the caller to close or cancel.
    cancel.cancel();
    drop(input);
    processor.join().unwrap();
    assert_eq!(outcome.as_deref(), Ok("injected writer panic"));
}

/// An import client that takes every write, records the written pairs and
/// the PD label rules, and accepts every ingest.
#[derive(Default)]
struct RecordingImportClient {
    pairs: tidb_goruntime::sync::Mutex<Vec<[String; 2]>>,
    label_calls: Arc<tidb_goruntime::sync::Mutex<Vec<&'static str>>>,
    /// What every ingest answers with.
    ingest_error: Option<tidb_proto::errorpb::Error>,
}

impl tidb_br::restore::split::ScanRegions for RecordingImportClient {
    fn scan_regions(
        &self,
        _: &Context,
        _: &[u8],
        _: &[u8],
        _: usize,
    ) -> tidb_br::errors::Result<Vec<tidb_br::restore::split::RegionInfo>> {
        let peer = tidb_proto::metapb::Peer { id: 1, store_id: 1, ..Default::default() };
        Ok(vec![tidb_br::restore::split::RegionInfo {
            leader: Some(peer),
            region: tidb_proto::metapb::Region { id: 1, peers: vec![peer], ..Default::default() },
            ..Default::default()
        }])
    }
}

impl tidb_ingestor_ingestctrl::region_job::ImportClient for RecordingImportClient {
    fn write(
        &self,
        _: u64,
        requests: Vec<tidb_proto::import_sstpb::WriteRequest>,
    ) -> tidb_ingestor_ingestctrl::Result<tidb_proto::import_sstpb::WriteResponse> {
        use tidb_proto::import_sstpb::write_request::Chunk;
        let mut metas = Vec::new();
        for request in requests {
            match request.chunk {
                Some(Chunk::Meta(meta)) => metas.push(meta),
                Some(Chunk::Batch(batch)) => self
                    .pairs
                    .lock()
                    .unwrap()
                    .extend(batch.pairs.iter().map(|p| [hex::encode(&p.key), hex::encode(&p.value)])),
                None => {}
            }
        }
        Ok(tidb_proto::import_sstpb::WriteResponse { metas, ..Default::default() })
    }
    fn multi_ingest(
        &self,
        _: &Context,
        _: u64,
        _: tidb_proto::import_sstpb::MultiIngestRequest,
    ) -> tidb_ingestor_ingestctrl::Result<tidb_proto::import_sstpb::IngestResponse> {
        Ok(tidb_proto::import_sstpb::IngestResponse { error: self.ingest_error.clone() })
    }
    fn ingest(
        &self,
        _: &Context,
        _: u64,
        _: tidb_proto::import_sstpb::IngestRequest,
    ) -> tidb_ingestor_ingestctrl::Result<tidb_proto::import_sstpb::IngestResponse> {
        Ok(tidb_proto::import_sstpb::IngestResponse { error: self.ingest_error.clone() })
    }
    fn duplicate_detect(
        &self,
        _: u64,
        _: tidb_proto::import_sstpb::DuplicateDetectRequest,
        _: &mut (dyn FnMut(tidb_proto::import_sstpb::DuplicateDetectResponse) -> tidb_ingestor_ingestctrl::Result<()> + Send),
    ) -> tidb_ingestor_ingestctrl::Result<()> {
        Ok(())
    }
    fn api_version(&self) -> i32 {
        0
    }
    fn encode_key(&self, key: &[u8]) -> Vec<u8> {
        key.to_vec()
    }
    fn get_ts(&self) -> tidb_ingestor_ingestctrl::Result<u64> {
        Ok(42)
    }
    fn pd_http_client(&self) -> Option<Arc<dyn tidb_br::pdutil::LabelRuleClient>> {
        Some(Arc::new(LabelRules(Arc::clone(&self.label_calls))))
    }
}

impl tidb_br::restore::split::SplitAndScatter for RecordingImportClient {
    fn split_keys_and_scatter(
        &self,
        _: &Context,
        _: &[Vec<u8>],
    ) -> tidb_br::errors::Result<Vec<tidb_br::restore::split::RegionInfo>> {
        Ok(Vec::new())
    }
    fn wait_regions_scattered(
        &self,
        _: &Context,
        _: &[tidb_br::restore::split::RegionInfo],
    ) -> (usize, tidb_br::errors::Result<()>) {
        (0, Ok(()))
    }
}

/// PD's label-rule API, recording each call.
struct LabelRules(Arc<tidb_goruntime::sync::Mutex<Vec<&'static str>>>);

impl tidb_br::pdutil::LabelRuleClient for LabelRules {
    fn set_region_label_rule(&self, _: &tikv_client::pd_http::LabelRule) -> Result<(), String> {
        self.0.lock().unwrap().push("set");
        Ok(())
    }
    fn patch_region_label_rules(
        &self,
        _: &tikv_client::pd_http::LabelRulePatch,
        _: Option<std::time::Duration>,
    ) -> Result<(), String> {
        self.0.lock().unwrap().push("delete");
        Ok(())
    }
}

/// Go `TableImporter.ImportSelectedRows` (IMPORT INTO ... FROM SELECT): rows
/// from the query channel, spread over two workers, reach TiKV as the same
/// KV pairs Go's file chunk processor writes for those rows (the Go
/// capture's `all_columns` case), with PD's schedulers paused on the
/// table's range around each engine's ingest.
#[test]
fn import_selected_rows_writes_the_rows_kvs() {
    use tidb_datatype::Datum;
    let line = include_str!("../testdata/import_into_chunk_go.jsonl").lines().next().unwrap();
    let rec: Value = serde_json::from_str(line).unwrap();
    assert_eq!(rec["case"], "all_columns");
    let meta = tidb_meta::value::parse_table_info(rec["table_info"].to_string().as_bytes(), 0).unwrap();
    let table = tidb_table::table_from_meta::table_from_meta(&meta, &tidb_table::table_from_meta::AutoIdSource::Unavailable).unwrap();
    let stmt = import("import into t from select * from s");
    let mut plan = crate::import::tests::import_plan(&stmt, 2, "").unwrap();
    plan.sql_mode = tidb_mysql::get_sql_mode(rec["sql_mode"].as_str().unwrap()).unwrap().0;
    plan.table_info = Some(meta.clone());
    let args = ASTArgs { columns_and_user_vars: Vec::new(), column_assignments: Vec::new() };
    let ctrl = LoadDataController::new(plan, table, args).unwrap();
    let client = std::sync::Arc::new(RecordingImportClient::default());
    let ti = super::table_import::TableImporter::new(&Context::background(), ctrl, "select-test", client.clone(), Vec::new()).map(Arc::new).unwrap();
    let (tx, rx) = tidb_goruntime::chan::unbounded();
    let rows = |r: &[[i64; 3]]| r.iter().map(|row| row.iter().map(|v| Datum::Int(*v)).collect()).collect();
    tx.send(super::chunk_process::QueryChunk { rows: rows(&[[1, 2, 3], [4, 5, 6]]), row_id_offset: 0 }).unwrap();
    tx.send(super::chunk_process::QueryChunk { rows: rows(&[[7, 8, 9]]), row_id_offset: 2 }).unwrap();
    drop(tx);
    ti.set_selected_chunk_ch(rx);
    let imported = ti.import_selected_rows(&Context::background()).unwrap();
    ti.close();
    assert_eq!(imported.data_kv_count, 3);
    let want = |key: &str| -> Vec<[String; 2]> {
        let kvs: Vec<[String; 3]> = serde_json::from_value(rec[key].clone()).unwrap_or_default();
        kvs.into_iter().map(|[k, v, _]| [k, v]).collect()
    };
    let mut expected = want("data_kvs");
    expected.extend(want("index_kvs"));
    expected.sort();
    let mut got = client.pairs.lock().unwrap().clone();
    got.sort();
    assert_eq!(got, expected);
    let sums: Vec<u64> = serde_json::from_value(rec["sums"].clone()).unwrap();
    assert_eq!(imported.checksum.merged_checksum().sum(), sums[4]);
    assert_eq!(*client.label_calls.lock().unwrap(), ["set", "delete", "set", "delete"]);
}

/// Go `ImportSelectedRows`' `mockImportFromSelectErr` (Go
/// `TestImportFromSelectCleanup`): the closed data engine is not imported,
/// and nothing reaches TiKV.
#[test]
fn mock_import_from_select_err_fails_before_the_data_engine_import() {
    use tidb_datatype::Datum;
    let line = include_str!("../testdata/import_into_chunk_go.jsonl").lines().next().unwrap();
    let rec: Value = serde_json::from_str(line).unwrap();
    let meta = tidb_meta::value::parse_table_info(rec["table_info"].to_string().as_bytes(), 0).unwrap();
    let table = tidb_table::table_from_meta::table_from_meta(&meta, &tidb_table::table_from_meta::AutoIdSource::Unavailable).unwrap();
    let stmt = import("import into t from select * from s");
    let mut plan = crate::import::tests::import_plan(&stmt, 2, "").unwrap();
    plan.sql_mode = tidb_mysql::get_sql_mode(rec["sql_mode"].as_str().unwrap()).unwrap().0;
    plan.table_info = Some(meta.clone());
    let args = ASTArgs { columns_and_user_vars: Vec::new(), column_assignments: Vec::new() };
    let ctrl = LoadDataController::new(plan, table, args).unwrap();
    let client = std::sync::Arc::new(RecordingImportClient::default());
    let ti = super::table_import::TableImporter::new(&Context::background(), ctrl, "select-err-test", client.clone(), Vec::new()).map(Arc::new).unwrap();
    let (tx, rx) = tidb_goruntime::chan::unbounded();
    tx.send(super::chunk_process::QueryChunk { rows: vec![vec![Datum::Int(1), Datum::Int(2), Datum::Int(3)]], row_id_offset: 0 })
        .unwrap();
    drop(tx);
    let _guard = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/importer/mockImportFromSelectErr", "return(true)");
    ti.set_selected_chunk_ch(rx);
    let error = ti.import_selected_rows(&Context::background()).err().expect("the mock import error");
    ti.close();
    assert!(format!("{error:?}").contains("mock import from select error"), "{error:?}");
    assert!(client.pairs.lock().unwrap().is_empty());
}

/// Go `IndexRouteWriter.AppendRows`: only `kv.GroupedPairs` is accepted;
/// a writer is made per index on its first pair.
#[test]
fn index_route_writer_takes_grouped_pairs() {
    let made = Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
    let sink = Arc::clone(&made);
    let mut w = super::chunk_process::IndexRouteWriter::new(tidb_log::l(), Box::new(move |index_id| {
        sink.lock().unwrap().push(index_id);
        Err(format!("no writer for index {index_id}"))
    }));
    let ctx = Context::background();
    let pair = KvPair { key: b"k".to_vec(), val: b"v".to_vec(), row_id: Vec::new() };
    let err = w.append_rows(&ctx, &[], tidb_lightning_backend::Rows::Pairs(vec![pair.clone()])).unwrap_err();
    assert_eq!(err.to_string(), "invalid kv pairs type for IndexRouteWriter: *kv.Pairs");
    assert!(made.lock().unwrap().is_empty());
    let grouped = std::collections::BTreeMap::from([(7, vec![pair])]);
    let err = w.append_rows(&ctx, &[], tidb_lightning_backend::Rows::Grouped(grouped)).unwrap_err();
    assert_eq!(err.to_string(), "no writer for index 7");
    assert_eq!(*made.lock().unwrap(), [7]);
}

/// Go `NewTableImporter`: the write limiter starts at `max_write_speed`, and
/// a global sort needs no local sort directory.
#[test]
fn a_global_sort_importer_limits_writes_and_has_no_sort_dir() {
    let meta = {
        let line = include_str!("../testdata/import_into_chunk_go.jsonl").lines().next().unwrap();
        let rec: Value = serde_json::from_str(line).unwrap();
        tidb_meta::value::parse_table_info(rec["table_info"].to_string().as_bytes(), 0).unwrap()
    };
    let new_importer = |cloud_storage_uri: &str| {
        let table = tidb_table::table_from_meta::table_from_meta(&meta, &tidb_table::table_from_meta::AutoIdSource::Unavailable).unwrap();
        let mut plan = crate::import::tests::import_plan(&import("import into t from '/x.csv'"), 2, "").unwrap();
        plan.cloud_storage_uri = cloud_storage_uri.to_owned();
        plan.max_write_speed = 10 << 20;
        plan.table_info = Some(meta.clone());
        let args = ASTArgs { columns_and_user_vars: Vec::new(), column_assignments: Vec::new() };
        let ctrl = LoadDataController::new(plan, table, args).unwrap();
        super::table_import::TableImporter::new(&Context::background(), ctrl, "limit-test", Arc::new(RecordingImportClient::default()), Vec::new())
    };
    // A temp-dir below a file can not be created.
    let file = tempfile::NamedTempFile::new().unwrap();
    let temp_dir = file.path().join("tidb").to_str().unwrap().to_owned();
    struct RestoreTempDir(String);
    impl Drop for RestoreTempDir {
        fn drop(&mut self) {
            tidb_config::config_tree::config::update_global(|cfg| cfg.temp_dir = std::mem::take(&mut self.0));
        }
    }
    let mut restore = RestoreTempDir(temp_dir);
    tidb_config::config_tree::config::update_global(|cfg| std::mem::swap(&mut cfg.temp_dir, &mut restore.0));
    assert!(new_importer("").is_err());
    let ti = new_importer("s3://b/sort").unwrap();
    assert_eq!(ti.ingestor().get_write_speed_limit(), 10 << 20);
    ti.close();
}

/// Go `TestStartDiskQuotaCheck`: ending the check of a local import stops its
/// goroutine and returns. The importer has the store's codec.
#[test]
fn test_start_disk_quota_check() {
    let line = include_str!("../testdata/import_into_chunk_go.jsonl").lines().next().unwrap();
    let rec: Value = serde_json::from_str(line).unwrap();
    let meta = tidb_meta::value::parse_table_info(rec["table_info"].to_string().as_bytes(), 0).unwrap();
    let table = tidb_table::table_from_meta::table_from_meta(&meta, &tidb_table::table_from_meta::AutoIdSource::Unavailable).unwrap();
    let mut plan = crate::import::tests::import_plan(&import("import into t from select * from s"), 2, "").unwrap();
    plan.table_info = Some(meta);
    let ctrl = LoadDataController::new(plan, table, ASTArgs::default()).unwrap();
    let ctx = Context::background();
    let keyspace = vec![b'x', 0, 0, 1];
    let ti = super::table_import::TableImporter::new_for_test(&ctx, ctrl, "test-disk-quota", keyspace).map(Arc::new).unwrap();
    assert!(ti.backend().is_some());
    assert_eq!(ti.ingestor().get_tikv_codec()(b"k"), [b'x', 0, 0, 1, b'k']);
    let (done, stopped) = tidb_goruntime::chan::bounded(1);
    let check = ti.start_disk_quota_check(&ctx);
    tidb_goruntime::goroutine::spawn(move || {
        drop(check);
        done.send(()).unwrap();
    });
    stopped.recv_timeout(std::time::Duration::from_secs(5)).expect("the check ends at once, not at its next round");
    ti.close();
}

/// Go `ImportAndCleanup` returns the backend's own error, which DXF pauses
/// the task on when a store's disk is full.
#[test]
fn a_full_disk_keeps_its_class_through_the_import() {
    use tidb_datatype::Datum;
    let line = include_str!("../testdata/import_into_chunk_go.jsonl").lines().next().unwrap();
    let rec: Value = serde_json::from_str(line).unwrap();
    let meta = tidb_meta::value::parse_table_info(rec["table_info"].to_string().as_bytes(), 0).unwrap();
    let table = tidb_table::table_from_meta::table_from_meta(&meta, &tidb_table::table_from_meta::AutoIdSource::Unavailable).unwrap();
    let mut plan = crate::import::tests::import_plan(&import("import into t from select * from s"), 2, "").unwrap();
    plan.table_info = Some(meta.clone());
    let args = ASTArgs { columns_and_user_vars: Vec::new(), column_assignments: Vec::new() };
    let ctrl = LoadDataController::new(plan, table, args).unwrap();
    let client = Arc::new(RecordingImportClient {
        ingest_error: Some(tidb_proto::errorpb::Error {
            message: "tikv disk full".to_owned(),
            disk_full: Some(tidb_proto::errorpb::DiskFull { store_id: vec![1], ..Default::default() }),
            ..Default::default()
        }),
        ..Default::default()
    });
    let ti = super::table_import::TableImporter::new(&Context::background(), ctrl, "disk-full-test", client, Vec::new()).map(Arc::new).unwrap();
    let (tx, rx) = tidb_goruntime::chan::unbounded();
    tx.send(super::chunk_process::QueryChunk { rows: vec![vec![Datum::Int(1), Datum::Int(2), Datum::Int(3)]], row_id_offset: 0 })
        .unwrap();
    drop(tx);
    ti.set_selected_chunk_ch(rx);
    let error = ti.import_selected_rows(&Context::background()).err().expect("the ingest error");
    ti.close();
    let raised = error.0.downcast_ref::<tidb_terror::TerrorError>().unwrap_or_else(|| panic!("{error:?}"));
    assert_eq!(raised.id(), "Ingest:StoreDiskFull");
}
