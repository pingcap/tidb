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
use std::sync::{Arc, Mutex};

/// Go `TestModifyColumnReorgCheckpoint`.
#[test]
fn test_modify_column_reorg_checkpoint() {
    let mut tk = TestKit::new_with_schema_lease(std::time::Duration::from_millis(600));
    tk.must_exec("use test");
    let mut tk2 = tk.new_tk();
    tk2.must_exec("use test");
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
