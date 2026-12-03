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

//! Go `pkg/executor/insert_test.go`'s `TestInsertLargeRow`: unistore's lock
//! writer refuses a lock entry larger than an arena block holds
//! (`writeLockWorker`'s `MaxEntrySize` check).

use crate::testkit::TestKit;

/// Go `TestInsertLargeRow`.
#[test]
fn test_insert_large_row() {
    let mut tk = TestKit::new();
    let ver = tk.must_query("select tidb_version()").rows()[0][0].clone();
    assert!(ver.contains("Store: unistore"), "Only support 'Store: unistore'\n{ver}");
    tk.must_exec("use test");
    tk.must_exec("create table t (id int primary key, b longtext)");
    tk.must_exec("set tidb_txn_entry_size_limit = 1<<23");
    // the unistore arena blocksize is 8MB (8388608 bytes), so Unistore cannot
    // handle larger rows than that! since a row cannot span multiple arena
    // blocks.
    tk.must_contain_err_msg(
        "insert into t values (1, REPEAT('t',8388493))",
        "unistore lock entry too big",
    );
}
