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

//! Go `pkg/ddl/integration_test.go`'s "standalone transactional merge"
//! (455bee4611b): standalone TiDB adds partial indexes with a transactional
//! backfill and a temporary-index merge.

use std::sync::{Arc, Mutex};

use crate::support::testkit::TestKit;

const UNSUPPORTED: &str = "Unsupported add partial index";
/// Go `kv.ErrKeyExists`.
const DUP_ENTRY: u16 = 1062;

#[test]
fn standalone_transactional_merge() {
    // Sets `tidb_ddl_enable_fast_reorg` / `tidb_enable_dist_task`, which Go's
    // NextGen kernel refuses (add-index always runs on DXF with ingest there).
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    tidb_kv::set_standalone_tidb(true);
    let mut tk = TestKit::new();
    tk.must_exec("set global tidb_ddl_enable_fast_reorg = on");
    tk.must_exec("set tidb_enable_fast_table_check = on");
    tk.must_exec("create table standalone_idx (id int primary key, b int)");
    tk.must_exec("insert into standalone_idx values (1, 10), (2, 10), (3, 10), (4, 20)");
    tk.must_exec("alter table standalone_idx add column enabled int default 1");
    tk.must_exec("update standalone_idx set enabled = 0 where id = 2");
    tk.must_exec("update standalone_idx set enabled = null where id = 3");

    let reorg_type = Arc::new(Mutex::new(None));
    let _hook = {
        let reorg_type = Arc::clone(&reorg_type);
        tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced",
            move |job: &mut dyn std::any::Any| {
                let Some(job) = job.downcast_ref::<tidb_model::Job>() else {
                    return;
                };
                if job.type_ == tidb_model::ActionType::ACTION_ADD_INDEX
                    && job.schema_state == tidb_model::SchemaState::WRITE_REORGANIZATION
                {
                    *reorg_type.lock().unwrap() =
                        job.reorg_meta.as_ref().map(|meta| meta.read().reorg_type);
                }
            },
        )
    };
    let dml = Arc::new(Mutex::new(tk.new_tk()));
    let merge_dml: Arc<Mutex<Option<Result<(), String>>>> = Arc::new(Mutex::new(None));
    let before_merge = {
        let (dml, merge_dml) = (Arc::clone(&dml), Arc::clone(&merge_dml));
        tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/beforeBackfillMerge",
            move |_| {
                let result = dml
                .lock()
                .unwrap()
                .exec("update standalone_idx set b = b + 20, enabled = 1 - enabled where id in (2, 4)")
                .map(|_| ())
                .map_err(|error| error.to_string());
                *merge_dml.lock().unwrap() = Some(result);
            },
        )
    };
    tk.must_exec("create unique index idx_partial on standalone_idx(b) where enabled = 1");
    drop(before_merge);
    assert_eq!(
        reorg_type.lock().unwrap().take(),
        Some(tidb_model::ReorgType::TXN_MERGE)
    );
    assert_eq!(merge_dml.lock().unwrap().take(), Some(Ok(())));
    tk.must_exec("create index idx_normal on standalone_idx(b)");
    assert_eq!(
        *reorg_type.lock().unwrap(),
        Some(tidb_model::ReorgType::TXN_MERGE)
    );
    tk.must_exec("create index idx_sparse on standalone_idx(b) where enabled = 2");
    // Index entries written are zero, but all four table rows were scanned.
    assert_eq!(tk.must_query("admin show ddl jobs 1").rows()[0][7], "4");
    let multi_index_rows = Arc::new(Mutex::new(-1_i64));
    let running_done = {
        let multi_index_rows = Arc::clone(&multi_index_rows);
        tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/afterBackfillStateRunningDone",
            move |job: &mut dyn std::any::Any| {
                if let Some(job) = job.downcast_ref::<tidb_model::Job>() {
                    *multi_index_rows.lock().unwrap() = job.get_row_count();
                }
            },
        )
    };
    tk.must_exec("alter table standalone_idx add index idx_empty(b) where enabled = 2, add index idx_mixed(id)");
    drop(running_done);
    assert_eq!(*multi_index_rows.lock().unwrap(), 4);
    tk.must_exec("admin check table standalone_idx");
    tk.must_get_err_code("insert into standalone_idx values (5, 10, 1)", DUP_ENTRY);
    tk.must_get_err_code("insert into standalone_idx values (5, 30, 1)", DUP_ENTRY);
    tk.must_exec("insert into standalone_idx values (5, 20, 1), (6, 10, 0)");

    // timestamp predicate
    tk.must_exec("set time_zone = '+00:00'");
    tk.must_exec("create table standalone_ts (id int primary key, k int, ts timestamp null)");
    tk.must_exec("insert into standalone_ts values (1, 10, '2025-07-28 00:00:00')");
    tk.must_exec("set time_zone = '+08:00'");
    // Backfill and DML in different time zones must not disagree on index membership.
    for condition in [
        "ts = '2025-07-28 00:00:00'",
        "ts != '2025-07-28 00:00:00'",
        "ts > '2025-07-28 00:00:00'",
        "ts < '2025-07-28 00:00:00'",
        "ts >= '2025-07-28 00:00:00'",
        "ts <= '2025-07-28 00:00:00'",
        "'2025-07-28 00:00:00' = ts",
    ] {
        tk.must_contain_err_msg(
            &format!("create unique index idx_ts on standalone_ts(k) where {condition}"),
            UNSUPPORTED,
        );
    }
    tk.must_exec("create table standalone_ts_empty like standalone_ts");
    tk.must_contain_err_msg(
        "alter table standalone_ts_empty add index idx_ts(k) where ts = '2025-07-28 00:00:00'",
        UNSUPPORTED,
    );
    // NULL predicates do not depend on the session time zone and remain supported.
    tk.must_exec("insert into standalone_ts values (2, 10, null)");
    tk.must_exec("create unique index idx_not_null on standalone_ts(k) where ts is not null");
    tk.must_exec("create unique index idx_null on standalone_ts(k) where ts is null");
    tk.must_exec("create index idx_ts_key on standalone_ts(ts) where k > 0");
    tk.must_exec("set time_zone = '+00:00'");
    tk.must_get_err_code(
        "insert into standalone_ts values (3, 10, '2025-07-28 00:00:00')",
        DUP_ENTRY,
    );
    tk.must_get_err_code("insert into standalone_ts values (3, 10, null)", DUP_ENTRY);
    tk.must_exec("admin check table standalone_ts");
}
