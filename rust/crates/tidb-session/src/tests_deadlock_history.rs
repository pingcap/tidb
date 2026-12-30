// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#![cfg(test)]

use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use std::time::Duration;

use tidb_datatype::{CoreTime, Datum, FieldTypeCode, StringDatum, Time, TimeType};
use tidb_charset::Collation;
use tidb_deadlockhistory::{DeadlockRecord, WaitChainItem, GLOBAL_DEADLOCK_HISTORY};
use tidb_infoschema::TableEntry;
use tidb_stmtsummary::statement_summary::{
    EncodedPlanError, StmtExecInfo, StmtExecLazyInfo, StmtSummaryStmtCtx,
    STMT_SUMMARY_BY_DIGEST_MAP,
};
use tidb_tablecodec::table_key::is_index_key;
use tidb_tablecodec::table_key::RecordHandle;
use tidb_tablecodec::table_key::encode_row_key_with_handle;

use crate::{Session, StmtOutput};

static GLOBAL_HISTORY_TEST: Mutex<()> = Mutex::new(());

struct ResetHistory;

impl Drop for ResetHistory {
    fn drop(&mut self) {
        GLOBAL_DEADLOCK_HISTORY.clear();
        STMT_SUMMARY_BY_DIGEST_MAP.clear();
        tidb_deadlockhistory::recording::configure_deadlock_history(0, false);
    }
}

#[derive(Debug)]
struct LazyInfo;

impl StmtExecLazyInfo for LazyInfo {
    fn get_original_sql(&self) -> String {
        "select * from t where id = 1".to_owned()
    }

    fn encoded_plan(&self) -> Result<(String, String), EncodedPlanError> {
        Ok((String::new(), String::new()))
    }

    fn get_binary_plan(&self) -> String {
        String::new()
    }

    fn get_plan_digest(&self) -> String {
        String::new()
    }

    fn get_binding_sql_and_digest(&self) -> (String, String) {
        (String::new(), String::new())
    }
}

fn add_statement_summary(digest: &str, normalized_sql: &str) {
    let mut stmt_ctx = StmtSummaryStmtCtx::new();
    stmt_ctx.stmt_type = "Select".into();
    STMT_SUMMARY_BY_DIGEST_MAP.add_statement(&StmtExecInfo {
        schema_name: "test".to_owned().into(),
        charset: "utf8mb4".to_owned().into(),
        collation: "utf8mb4_bin".to_owned().into(),
        normalized_sql: normalized_sql.to_owned().into(),
        sensitive_stmt: None,
        sample_params: None,
        digest: digest.to_owned().into(),
        prev_sql: String::new().into(),
        prev_sql_digest: String::new().into(),
        plan_digest: String::new().into(),
        user: "root".to_owned().into(),
        total_latency: Duration::ZERO,
        parse_latency: Duration::ZERO,
        compile_latency: Duration::ZERO,
        stmt_ctx: Arc::new(stmt_ctx),
        cop_tasks: None,
        exec_detail: tidb_execdetails::exec_details::ExecDetails::default(),
        mem_max: 0,
        mem_arbitration: 0.0,
        disk_max: 0,
        start_time: chrono::Utc::now(),
        is_internal: false,
        succeed: true,
        plan_in_cache: false,
        plan_in_binding: false,
        exec_retry_count: 0,
        exec_retry_time: Duration::ZERO,
        write_sql_resp_duration: Duration::ZERO,
        result_rows: 0,
        tikv_exec_details: None,
        prepared: false,
        keyspace_name: String::new().into(),
        keyspace_id: 0,
        resource_group_name: "default".to_owned().into(),
        ru_detail: None,
        cpu_usages: tidb_ppcpuusage::CpuUsages::default(),
        plan_cache_unqualified: String::new().into(),
        lazy_info: &LazyInfo,
    });
}

#[test]
fn deadlocks_table_exposes_package_rows_and_requires_process() {
    let _serial = GLOBAL_HISTORY_TEST.lock().unwrap();
    let _reset = ResetHistory;
    tidb_deadlockhistory::recording::configure_deadlock_history(10, false);
    STMT_SUMMARY_BY_DIGEST_MAP.clear();
    add_statement_summary("aabbccdd", "select * from t where id = ?");
    let history = &*GLOBAL_DEADLOCK_HISTORY;
    history.clear();
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (id BIGINT PRIMARY KEY, v VARCHAR(10), KEY idx_v (v))")
        .unwrap();
    session.run("INSERT INTO t VALUES (1, 'abc')").unwrap();
    let store = session.transaction_store().expect("a node session has a store");
    let (table_id, index_key, db_id) = session
        .with_committed_catalog_mut(|catalog| {
            let db_id = catalog.database_id("test").expect("the test database");
            let TableEntry::Kv(table) = catalog.table_mut_in("test", "t").unwrap() else {
                panic!("t must be a KV table");
            };
            let table = std::sync::Arc::make_mut(table);
            let index_key = table
                .stored_keys(&*store)
                .unwrap()
                .into_iter()
                .find(|key| is_index_key(key))
                .expect("the inserted row must have one secondary-index key");
            Ok((table.table_id(), index_key, db_id))
        })
        .unwrap();
    let key = encode_row_key_with_handle(table_id, &RecordHandle::Int(1));
    let row_key_hex = key
        .iter()
        .map(|byte| format!("{byte:02X}"))
        .collect::<String>();
    let index_key_hex = index_key
        .iter()
        .map(|byte| format!("{byte:02X}"))
        .collect::<String>();
    let occur_time = Time::new(
        CoreTime::from_date(2021, 5, 14, 15, 28, 30, 123_456),
        TimeType::Timestamp,
        6,
    )
    .unwrap();
    history.push(DeadlockRecord {
        occur_time,
        wait_chain: vec![
            WaitChainItem {
                sql_digest: "aabbccdd".to_owned(),
                key,
                all_sql_digests: Vec::new(),
                try_lock_txn: 101,
                txn_holding_lock: 102,
            },
            WaitChainItem {
                sql_digest: String::new(),
                key: index_key,
                all_sql_digests: Vec::new(),
                try_lock_txn: 201,
                txn_holding_lock: 202,
            },
        ],
        id: 0,
        is_retryable: false,
    });

    let schema = tidb_infoschema::infoschema_meta::table_schema("DEADLOCKS").unwrap();
    assert_eq!(
        schema
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        [
            "DEADLOCK_ID",
            "OCCUR_TIME",
            "RETRYABLE",
            "TRY_LOCK_TRX_ID",
            "CURRENT_SQL_DIGEST",
            "CURRENT_SQL_DIGEST_TEXT",
            "KEY",
            "KEY_INFO",
            "TRX_HOLDING_LOCK",
        ]
    );
    assert_eq!(schema[1].1.code(), FieldTypeCode::Timestamp);
    assert_eq!(schema[1].1.flen(), 26);
    assert_eq!(schema[1].1.decimal(), 6);
    assert_eq!(schema[3].1.flags(), 1 | 32);
    assert_eq!(schema[8].1.flags(), 1 | 32);

    session.set_user(tidb_parser::auth::UserIdentity::authenticated("bob", "127.0.0.1", "bob", "%"));
    let error = session
        .run_with_columns("SELECT * FROM information_schema.DEADLOCKS")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1227, "{}", error.message);
    assert!(error.message.contains("PROCESS"), "{}", error.message);

    session.set_process_privilege(true);
    let StmtOutput::Rows { columns, rows } = session
        .run_with_columns(
            "SELECT DEADLOCK_ID, OCCUR_TIME, RETRYABLE, TRY_LOCK_TRX_ID, CURRENT_SQL_DIGEST, \
             CURRENT_SQL_DIGEST_TEXT, `KEY`, KEY_INFO, TRX_HOLDING_LOCK \
             FROM information_schema.DEADLOCKS",
        )
        .unwrap()
    else {
        panic!("DEADLOCKS must return rows");
    };
    assert_eq!(
        columns
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        [
            "DEADLOCK_ID",
            "OCCUR_TIME",
            "RETRYABLE",
            "TRY_LOCK_TRX_ID",
            "CURRENT_SQL_DIGEST",
            "CURRENT_SQL_DIGEST_TEXT",
            "KEY",
            "KEY_INFO",
            "TRX_HOLDING_LOCK",
        ]
    );
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[0],
        vec![
            Datum::Int(1),
            Datum::Time(occur_time),
            Datum::Int(0),
            Datum::UInt(101),
            Datum::String(StringDatum::new(
                b"aabbccdd".to_vec(),
                Collation::Utf8Mb4Bin,
            )),
            Datum::String(StringDatum::new(
                b"select * from t where id = ?".to_vec(),
                Collation::Utf8Mb4Bin,
            )),
            Datum::String(StringDatum::new(
                row_key_hex.into_bytes(),
                Collation::Utf8Mb4Bin,
            )),
            Datum::String(StringDatum::new(
                format!(r#"{{"db_name":"test","table_name":"t","handle_type":"int","handle_value":"1","db_id":{db_id},"table_id":{table_id}}}"#).into_bytes(),
                Collation::Utf8Mb4Bin,
            )),
            Datum::UInt(102),
        ]
    );
    assert_eq!(
        rows[1],
        vec![
            Datum::Int(1),
            Datum::Time(occur_time),
            Datum::Int(0),
            Datum::UInt(201),
            Datum::Null,
            Datum::Null,
            Datum::String(StringDatum::new(
                index_key_hex.into_bytes(),
                Collation::Utf8Mb4Bin,
            )),
            Datum::String(StringDatum::new(
                format!(r#"{{"db_name":"test","table_name":"t","index_name":"idx_v","index_values":["abc","1"],"db_id":{db_id},"table_id":{table_id},"index_id":1}}"#).into_bytes(),
                Collation::Utf8Mb4Bin,
            )),
            Datum::UInt(202),
        ]
    );
}

#[test]
fn skip_grant_bypasses_process_for_deadlocks_table() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("recovery", "127.0.0.1", "recovery", "%"));
    session.enable_privilege_bypass();
    session.attach_privileges(tidb_privilege::PrivilegeRegistry::default());

    let StmtOutput::Rows { columns, .. } = session
        .run_with_columns("SELECT DEADLOCK_ID FROM information_schema.DEADLOCKS")
        .expect("skip-grant-table bypasses the PROCESS gate")
    else {
        panic!("DEADLOCKS must return rows");
    };
    assert_eq!(columns[0].0, "DEADLOCK_ID");
}
