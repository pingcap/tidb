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

//! Go `pkg/ddl/column_test.go`, on the mock store through the session, as
//! Go's testkit runs it.

use crate::support::testkit::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Go `TestModifyColumnWithIndex`: a MODIFY COLUMN rewrites only the
/// indexes whose key changes (`addIndexTxnWorkerBackfillData` counts their
/// records).
#[test]
fn test_modify_column_with_index() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec(
        "create table t (a varchar(4), b int,
		index idx1 (a), index idx2 (a), index idx3 (a),
		index idx4 (b), index idx5 (b), index idx6 (b),
		index idx7 (a, b), index idx8 (a, b), index idx9 (a, b));",
    );
    tk.must_exec("insert into t values ('a ', 1)");
    tk.must_exec("set global tidb_ddl_reorg_worker_cnt = 1");

    let cnt = Arc::new(AtomicUsize::new(0));
    let _fp = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/addIndexTxnWorkerBackfillData",
        {
            let cnt = cnt.clone();
            move |arg| {
                let idx_record_num = arg
                    .downcast_mut::<usize>()
                    .expect("addIndexTxnWorkerBackfillData passes the record count");
                cnt.fetch_add(*idx_record_num, Ordering::SeqCst);
            }
        },
    );
    tk.must_exec("alter table t modify column a char(4)");
    assert_eq!(cnt.load(Ordering::SeqCst), 6);

    cnt.store(0, Ordering::SeqCst);
    tk.must_exec("alter table t modify column b bigint");
    assert_eq!(cnt.load(Ordering::SeqCst), 0);
    tk.must_exec("alter table t modify column b int UNSIGNED");
    assert_eq!(cnt.load(Ordering::SeqCst), 6);
    tk.must_exec("alter table t modify column a varchar(2), modify column b int");
    assert_eq!(cnt.load(Ordering::SeqCst), 18);
}
