// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The lines Go's executors log beside their answers.

use super::sql_kit::{error, exec_all, q, session, Logged};
use super::*;

/// The id of `test.name`.
fn table_id(stack: &UnistoreClusterStack, name: &str) -> i64 {
    stack.factory.catalog.get_latest().table_info_by_name("test", name).expect(name).1.read().id
}

/// Loads `data` through LOAD DATA LOCAL.
fn load_local(tk: &mut Session, sql: &str, data: String) -> Result<(), String> {
    let stmt = tk.parse_at_statement_boundary(sql).unwrap();
    assert!(tk.node_conn().execute_stmt(sql, &stmt).unwrap().is_none());
    tk.node_conn().finish_local_infile(Arc::new(data.into_bytes())).map(|_| ()).map_err(|error| error.message)
}

/// Go `encodeWorker.readOneBatchRows`, `commitWorker.commitWork` and
/// `LoadDataExec.Next`: each batch and the failure of a load.
#[test]
fn a_load_logs_its_batches() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1701);
    exec_all(&mut tk, &["create table test.t (a int primary key)"]);
    let logged = Logged::new();
    let sql = "load data local infile '/x' into table test.t";
    load_local(&mut tk, sql, (0..1500).map(|i| format!("{i}\n")).collect()).unwrap();
    let full = logged.lines("batch limit hit when inserting rows");
    assert_eq!(full.len(), 1, "{full:?}");
    assert!(full[0].ends_with("[conn=1701] [session_alias=] [maxBatchRows=1024] [totalRows=1000]"), "{full:?}");
    let done = logged.lines("commit one task success");
    assert_eq!(done.len(), 2, "{done:?}");
    assert!(done[0].contains("[conn=1701] [session_alias=] [\"commit time usage\"="), "{done:?}");
    assert!(done[0].ends_with("[\"keys processed\"=1000] [\"taskCnt processed\"=1]"), "{done:?}");
    assert!(done[1].ends_with("[\"keys processed\"=500] [\"taskCnt processed\"=2]"), "{done:?}");
    assert!(logged.lines("load local data failed").is_empty());

    let _failure = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/CommitWorkError", "return(1)");
    assert_eq!(load_local(&mut tk, sql, "2000\n".to_owned()), Err("mock commit work error".to_owned()));
    let failed = logged.lines("load local data failed");
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert!(failed[0].contains("[conn=1701] [session_alias=] [error=\"mock commit work error\"]"), "{failed:?}");
}

/// Go `ChecksumTableExec.Open`: one line for each request's answer.
#[test]
fn a_checksum_logs_each_result() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1702);
    exec_all(&mut tk, &["create table test.t (a int, b int, index ib(b))", "insert into test.t values (1, 1)"]);
    let id = table_id(&stack, "t");
    let logged = Logged::new();
    q(&mut tk, "admin checksum table test.t");
    let mut results = logged.lines("got one checksum result");
    results.sort();
    assert_eq!(results.len(), 2, "{results:?}");
    for (line, index) in results.iter().zip([-1, 1]) {
        assert!(
            line.contains(&format!("[conn=1702] [session_alias=] [tableID={id}] [physicalTableID={id}] [indexID={index}] [checksum=")),
            "{line}"
        );
        assert!(line.contains("[totalKvs=") && line.contains("[totalBytes="), "{line}");
    }
}

/// Go `InsertValues.removeRow` and `InsertExec.batchUpdateDupRows` over a
/// unique entry whose row is gone, and the check that finds it.
#[test]
fn a_unique_entry_without_its_row_is_logged() {
    let mut tk = Session::new();
    exec_all(
        &mut tk,
        &[
            "create table test.t (a int primary key, b int, unique index ub(b))",
            "insert into test.t values (1, 10), (2, 20)",
        ],
    );
    let id = q(&mut tk, "select tidb_table_id from information_schema.tables where table_schema = 'test' and table_name = 't'");
    let record = tidb_tablecodec::table_key::encode_row_key_with_handle(
        id[0][0].parse().unwrap(),
        &tidb_tablecodec::table_key::RecordHandle::Int(1),
    );
    tk.delete_store_key_for_test(&record).unwrap();

    let logged = Logged::new();
    let refused = error(&mut tk, "replace into test.t values (3, 10)");
    assert_eq!(
        (refused.code, refused.message.as_str()),
        (1105, "can not be duplicated row, due to old row not found. handle 1 not found")
    );
    let replace = logged.lines("get old row failed when replace");
    assert_eq!(replace.len(), 1, "{replace:?}");
    assert!(replace[0].contains("[handle=1] [toBeInsertedRow=\"(3, 10)\"]"), "{replace:?}");

    let refused = error(&mut tk, "insert into test.t values (3, 10) on duplicate key update a = 4");
    assert_eq!((refused.code, refused.message.as_str()), (8021, "Error: key not exist"));
    let update = logged.lines("get old row failed when insert on dup");
    assert_eq!(update.len(), 1, "{update:?}");
    assert!(update[0].contains("[uniqueKey=74"), "{update:?}");
    assert!(update[0].contains("[handle=1] [toBeInsertedRow=\"(3, 10)\"]"), "{update:?}");
}

/// Go `memtableRetriever.setDataForAttributes`: a rule that names no table is
/// left out of the answer with a line.
#[test]
fn a_malformed_label_rule_is_logged() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1704);
    let _rules = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/mockOutputOfAttributes", "return");
    let logged = Logged::new();
    assert_eq!(q(&mut tk, "select id from information_schema.attributes"), [["schema/test/test_label"]]);
    let refused = logged.lines("check table-rule failed");
    assert_eq!(refused.len(), 1, "{refused:?}");
    assert!(refused[0].contains("[ID=invalidIDtest] [error=\"invalid label rule ID: invalidIDtest\"]"), "{refused:?}");
    let refused = logged.lines("decode table ID from rule failed");
    assert_eq!(refused.len(), 1, "{refused:?}");
    assert!(
        refused[0].contains("[ID=schema/test/test_label] [error=\"decode key from start_key aaaaa in rule schema/test/test_label failed\"]"),
        "{refused:?}"
    );
}

/// Go `dataForAnalyzeStatusHelper`: a running job of a table that is gone has
/// no remaining time.
#[test]
fn a_running_analyze_of_a_dropped_table_is_logged() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1705);
    exec_all(
        &mut tk,
        &["insert into mysql.analyze_jobs (table_schema, table_name, partition_name, job_info, state, start_time, instance)
           values ('test', 'gone', '', 'analyze table', 'running', now(), '127.0.0.1:4000')"],
    );
    let logged = Logged::new();
    let status = q(&mut tk, "show analyze status where table_name = 'gone'");
    assert_eq!(status.len(), 1, "{status:?}");
    let failed = logged.lines("get remaining duration failed");
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert!(failed[0].contains("[error=\"[schema:1146]Table 'test.gone' doesn't exist\"]"), "{failed:?}");
}

/// Answers the coprocessor requests over records (or over index entries)
/// with an error.
fn break_reads(stack: &UnistoreClusterStack, records: bool) {
    stack.rpc.set_client_hijacker(Some(Arc::new(move |_, request| {
        let request = request.as_any().downcast_ref::<tikv_client::proto::coprocessor::Request>()?;
        let reads_records = request.ranges.first().is_some_and(|range| range.start.windows(2).any(|part| part == b"_r"));
        (reads_records == records).then(|| {
            Ok(Box::new(tikv_client::proto::coprocessor::Response {
                other_error: "the store is broken".to_owned(),
                ..Default::default()
            }) as Box<dyn std::any::Any>)
        })
    })));
}

/// Go `tableWorker.executeTask`, `indexMergeTableScanWorker.executeTask` and
/// `syncErr`: the worker that fails logs it, whoever reads the answer.
#[test]
fn a_failed_reader_worker_is_logged() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1706);
    exec_all(
        &mut tk,
        &[
            "create table test.t (a int, b int, c int, index ia(a), index ib(b))",
            "insert into test.t values (1, 1, 1), (2, 2, 2)",
        ],
    );
    let lookup = "select /*+ use_index(t, ia) */ * from test.t where a = 1";
    let merge = "select /*+ use_index_merge(t, ia, ib) */ * from test.t where a = 1 or b = 2";
    assert_eq!(q(&mut tk, lookup).len(), 1);
    assert_eq!(q(&mut tk, merge).len(), 2);

    break_reads(&stack, true);
    for sql in [lookup, merge] {
        let logged = Logged::new();
        assert!(error(&mut tk, sql).message.contains("the store is broken"), "{sql}");
        let failed = logged.lines("table reader fetch next chunk failed");
        assert_eq!(failed.len(), 1, "{sql}: {}", logged.0.string());
        assert!(failed[0].starts_with("[WARN]") && failed[0].contains("[conn=1706]"), "{failed:?}");
        assert!(failed[0].contains("the store is broken"), "{failed:?}");
        assert!(logged.lines("IndexMergeReaderExecutor.syncErr").is_empty());
    }

    break_reads(&stack, false);
    let logged = Logged::new();
    assert!(error(&mut tk, merge).message.contains("the store is broken"));
    let failed = logged.lines("IndexMergeReaderExecutor.syncErr");
    assert!(!failed.is_empty(), "{}", logged.0.string());
    assert!(failed[0].starts_with("[ERROR]") && failed[0].contains("the store is broken"), "{failed:?}");
    stack.rpc.set_client_hijacker(None);
}
