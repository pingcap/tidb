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

//! Go `pkg/ddl/column_modify_test.go`'s `TestModifyColumnReorgCheckpoint`:
//! a MODIFY COLUMN whose owner resigns after a reorg checkpoint resumes from
//! the checkpoint, loading fewer table ranges the second time.

use crate::testkit::TestKit;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;

/// Go `TestModifyColumnReorgCheckpoint`.
#[test]
fn test_modify_column_reorg_checkpoint() {
    let mut tk = TestKit::new_with_schema_lease(std::time::Duration::from_millis(600));
    tk.must_exec("use test");
    let mut tk2 = tk.new_tk();
    tk2.must_exec("use test");
    // Go: NextGen sizes the concurrency itself, so the test pins it.
    let _concurrency = tidb_config_kerneltype::is_next_gen().then(|| {
        tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeInitReorgMeta", |meta| {
            meta.downcast_mut::<tidb_model::DDLReorgMeta>().expect("the reorg meta").set_concurrency(1);
        })
    });
    tk.must_exec("set @@tidb_ddl_reorg_worker_cnt = 1;");
    tk.must_exec("create table t (a int primary key, b varchar(16));");
    let row_cnt = 10;
    for i in 0..row_cnt {
        tk.must_exec(&format!("insert into t values ({}, {})", i * 10000, i * 10000));
    }
    tk.must_query(&format!("split table t between (0) and ({row_cnt}*10000) regions {row_cnt};"))
        .check([format!("{} 1", row_cnt - 1)]);

    let domain = crate::domain::mock_store::domain_of(tk.session()).expect("a mock-store session");
    let owner = domain.domain().ddl.owner_manager().expect("the DDL started");
    let retire_owner = AtomicBool::new(false);
    let _resign = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterUpdateReorgMeta", move |_| {
        if !retire_owner.swap(true, Ordering::SeqCst) {
            owner.resign_owner(&tidb_owner::Context::background()).expect("resign the DDL owner");
        }
    });
    let range_cnts = Arc::new(Mutex::new(Vec::new()));
    let seen = range_cnts.clone();
    let _ranges = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterLoadTableRanges", move |range_cnt| {
        seen.lock().unwrap().push(*range_cnt.downcast_mut::<usize>().expect("the range count"));
    });

    tk.must_exec("alter table t modify column b int;");
    let range_cnts = range_cnts.lock().unwrap().clone();
    // It should have two rounds for loading table ranges.
    assert_eq!(range_cnts.len(), 2, "{range_cnts:?}");
    // Verify if the checkpoint is progressing.
    assert!(range_cnts[1] < range_cnts[0], "{range_cnts:?}");
}

/// Go `TestModifyColumnResumeLegacyReorgStageAfterOwnerChange` (40314ab235e),
/// on one node: a MODIFY COLUMN job written before staged reorg reaches
/// WRITE_REORGANIZATION with no `reorg_meta.stage`. The worker picks the stage
/// from the job's reorg checkpoint (an index checkpoint of the single
/// changing index resumes recreating it, anything else updates the column)
/// and forces transactional backfill, so the data and index come out whole.
#[test]
fn test_modify_column_resume_legacy_reorg_stage() {
    use tidb_model::reorg::ReorgStage;
    for (name, stage, before_backfill) in [
        ("column", ReorgStage::MODIFY_COLUMN_UPDATE_COLUMN, false),
        ("index", ReorgStage::MODIFY_COLUMN_RECREATE_INDEX, false),
        ("beforeBackfillWithFastReorg", ReorgStage::MODIFY_COLUMN_UPDATE_COLUMN, true),
    ] {
        let domain = crate::domain::mock_store::MockStoreDomain::create().expect("boot the mock store");
        let mut tk = TestKit::from_session(domain.new_session().expect("a session"));
        tk.must_exec("use test");
        tk.must_exec("create table t (id int primary key, b varchar(16), key idx(b))");
        let mut expected_rows = Vec::new();
        for i in 0..10 {
            let id = i * 10000;
            tk.must_exec(&format!("insert into t values ({id}, '{id}')"));
            expected_rows.push(format!("{id} {id}"));
        }
        tk.must_query("split table t between (0) and (100000) regions 10").check(["10 1"]);

        let stripped = Arc::new(AtomicBool::new(false));
        let hook_stripped = Arc::clone(&stripped);
        let hook_domain = Arc::clone(&domain);
        let _hook = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", move |job| {
            let job = job.downcast_mut::<tidb_model::Job>().expect("the step's job");
            let Some(meta) = job.reorg_meta.clone() else { return };
            if job.type_ != tidb_model::ActionType::ACTION_MODIFY_COLUMN
                || job.schema_state != tidb_model::SchemaState::WRITE_REORGANIZATION
                || meta.read().stage != stage
                || (job.snapshot_version == 0) != before_backfill
                || hook_stripped.swap(true, Ordering::SeqCst)
            {
                return;
            }
            // Rewrite the job as a legacy one: no stage, and before its first
            // reorg step a fast reorg inherited from a multi-schema parent.
            let mut patch = "json_remove(cast(convert(job_meta using utf8mb4) as json), '$.reorg_meta.stage')".to_owned();
            {
                let mut meta = meta.write();
                meta.stage = ReorgStage::NONE;
                if before_backfill {
                    meta.is_fast_reorg = true;
                    meta.reorg_type = tidb_model::ReorgType::NONE;
                    patch = format!("json_set(json_remove({patch}, '$.reorg_meta.reorg_tp'), '$.reorg_meta.is_fast_reorg', true)");
                }
            }
            let mut admin = TestKit::from_session(hook_domain.new_session().expect("a second session"));
            admin.must_exec(&format!("update mysql.tidb_ddl_job set job_meta = {patch} where job_id = {}", job.id));
        });
        tk.must_exec("alter table t modify column b int");
        assert!(stripped.load(Ordering::SeqCst), "{name}: the job never reached the checkpoint");
        tk.must_query("select id, b from t order by id").check(expected_rows.clone());
        tk.must_query("select id, b from t force index(idx) order by id").check(expected_rows.clone());
        tk.must_exec("admin check table t");
    }
}
