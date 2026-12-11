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

//! Go `pkg/executor/lock_hint_test.go` (Go master ead9d38239a): a read
//! whose retry carries a resolved-lock hint that TiKV ignores backs off
//! once per ignored hint instead of spinning.

use std::any::Any;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, Ordering};
use std::sync::Arc;

use tikv_client::proto::{coprocessor, kvrpcpb};
use tikv_client::tikv::Request;

use crate::testkit::TestKit;

const IGNORED_LOCK_HINT_TXN_ID: u64 = 42;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum CmdType {
    Get,
    BatchGet,
    Cop,
}

/// Go `ignoredLockHintSQLClient`.
#[derive(Default)]
struct IgnoredLockHintSqlClient {
    table_id: AtomicI64,
    armed: AtomicBool,
    read_requests: AtomicI32,
    status_requests: AtomicI32,
    missing_hint: AtomicBool,
}

impl IgnoredLockHintSqlClient {
    /// Go `SendRequest`: `None` sends the request on to the store.
    fn send_request(
        &self,
        target_cmd: CmdType,
        req: &dyn Request,
    ) -> Option<tikv_client::Result<Box<dyn Any>>> {
        if !self.armed.load(Ordering::SeqCst) {
            return None;
        }
        let any = req.as_any();
        if any
            .downcast_ref::<kvrpcpb::CheckTxnStatusRequest>()
            .is_some_and(|req| req.lock_ts == IGNORED_LOCK_HINT_TXN_ID)
        {
            self.status_requests.fetch_add(1, Ordering::SeqCst);
            return Some(Ok(Box::<kvrpcpb::CheckTxnStatusResponse>::default()));
        }
        let (cmd, context) = request_cmd(req)?;
        if cmd != target_cmd || request_table_id(req) != self.table_id.load(Ordering::SeqCst) {
            return None;
        }
        let request_count = self.read_requests.fetch_add(1, Ordering::SeqCst) + 1;

        if request_count >= 2
            && !context
                .is_some_and(|context| context.resolved_locks.contains(&IGNORED_LOCK_HINT_TXN_ID))
        {
            self.missing_hint.store(true, Ordering::SeqCst);
        }
        // The first response discovers the lock. The next two responses
        // simulate TiKV ignoring the resolved-lock hint carried by the
        // retries.
        if request_count <= 3 {
            return Some(Ok(ignored_lock_hint_response(cmd, &keyspace_prefix(req, context))));
        }
        None
    }
}

fn request_cmd(req: &dyn Request) -> Option<(CmdType, Option<&kvrpcpb::Context>)> {
    let any = req.as_any();
    if let Some(req) = any.downcast_ref::<kvrpcpb::GetRequest>() {
        return Some((CmdType::Get, req.context.as_ref()));
    }
    if let Some(req) = any.downcast_ref::<kvrpcpb::BatchGetRequest>() {
        return Some((CmdType::BatchGet, req.context.as_ref()));
    }
    if let Some(req) = any.downcast_ref::<coprocessor::Request>() {
        return Some((CmdType::Cop, req.context.as_ref()));
    }
    None
}

/// The keyspace prefix of the request's wire keys: empty under API V1.
fn keyspace_prefix(req: &dyn Request, context: Option<&kvrpcpb::Context>) -> Vec<u8> {
    let api_version = context.map_or(Default::default(), kvrpcpb::Context::api_version);
    tikv_client::request::decode_api_key(request_key(req), api_version)
        .ok()
        .and_then(|(prefix, _)| prefix)
        .map_or_else(Vec::new, |prefix| prefix.to_vec())
}

/// The first key a read request names.
fn request_key(req: &dyn Request) -> &[u8] {
    let any = req.as_any();
    if let Some(req) = any.downcast_ref::<kvrpcpb::GetRequest>() {
        &req.key
    } else if let Some(req) = any.downcast_ref::<kvrpcpb::BatchGetRequest>() {
        req.keys.first().map_or(&[][..], Vec::as_slice)
    } else if let Some(req) = any.downcast_ref::<coprocessor::Request>() {
        req.ranges.first().map_or(&[][..], |range| &range.start[..])
    } else {
        &[]
    }
}

/// Go `requestTableID` (after `rowcodec.RemoveKeyspacePrefix`: the hijacked
/// client sees API V2 wire keys).
fn request_table_id(req: &dyn Request) -> i64 {
    let key = tidb_rowcodec::remove_keyspace_prefix(
        request_key(req),
        tidb_config_kerneltype::is_classic(),
        true,
        false,
    );
    tidb_tablecodec::table_key::decode_table_id(key)
}

/// Go `ignoredLockHintResponse`. Go's hijacker wraps client-go's
/// `CodecClient`, so its lock key is a logical one; this hijacker answers
/// below the keyspace codec, so the key carries the wire prefix.
fn ignored_lock_hint_response(cmd: CmdType, keyspace_prefix: &[u8]) -> Box<dyn Any> {
    let key = [keyspace_prefix, b"ignored-lock-hint-key"].concat();
    let lock = kvrpcpb::LockInfo {
        key: key.clone(),
        primary_lock: key,
        lock_version: IGNORED_LOCK_HINT_TXN_ID,
        lock_ttl: 1,
        txn_size: 1,
        lock_type: kvrpcpb::Op::Put as i32,
        ..Default::default()
    };
    let key_err = Box::new(kvrpcpb::KeyError {
        locked: Some(lock.clone()),
        ..Default::default()
    });
    match cmd {
        CmdType::Get => Box::new(kvrpcpb::GetResponse {
            error: Some(key_err),
            ..Default::default()
        }),
        CmdType::BatchGet => Box::new(kvrpcpb::BatchGetResponse {
            error: Some(key_err),
            ..Default::default()
        }),
        CmdType::Cop => Box::new(coprocessor::Response {
            locked: Some(lock),
            ..Default::default()
        }),
    }
}

/// Go `TestSQLReadBacksOffWhenTiKVIgnoresLockHint`.
#[test]
fn test_sql_read_backs_off_when_tikv_ignores_lock_hint() {
    let tests = [
        (
            "point-get",
            CmdType::Get,
            "Point_Get",
            "select v from t where id = 1",
            vec!["10"],
        ),
        (
            "batch-point-get",
            CmdType::BatchGet,
            "Batch_Point_Get",
            "select id, v from t where id in (1, 2) order by id",
            vec!["1 10", "2 20"],
        ),
        (
            "cop-task",
            CmdType::Cop,
            "TableReader",
            "select sum(v) from t",
            vec!["30"],
        ),
    ];
    for (name, cmd, plan, sql, expected) in tests {
        let client = Arc::new(IgnoredLockHintSqlClient::default());
        let mut tk = TestKit::new();
        let hijacked = Arc::clone(&client);
        tk.session()
            .set_store_client_hijacker(Some(Arc::new(move |_addr, req| {
                hijacked.send_request(cmd, req)
            })));
        tk.must_exec("use test");
        tk.must_exec("create table t (id int primary key, v int)");
        tk.must_exec("insert into t values (1, 10), (2, 20)");
        tk.must_exec("set @@tidb_backoff_lock_fast = 1");
        tk.must_have_plan(sql, plan);

        let tidb_infoschema::TableEntry::Kv(table) = tk.get_table_by_name("test", "t") else {
            panic!("test.t is not a storage-backed table");
        };
        client
            .table_id
            .store(table.meta().read().id, Ordering::SeqCst);
        client.armed.store(true, Ordering::SeqCst);
        // Go `context.WithValue(ctx, clientutil.ExecDetailsKey, detail)`.
        let detail = Arc::new(tikv_client::util::ExecDetails::default());
        tk.must_query_with_exec_details(&detail, sql)
            .check(expected);
        tk.session().set_store_client_hijacker(None);

        assert_eq!(client.read_requests.load(Ordering::SeqCst), 4, "{name}");
        assert_eq!(client.status_requests.load(Ordering::SeqCst), 1, "{name}");
        assert!(!client.missing_hint.load(Ordering::SeqCst), "{name}");
        assert_eq!(detail.snapshot().backoff_count, 2, "{name}");
    }
}
