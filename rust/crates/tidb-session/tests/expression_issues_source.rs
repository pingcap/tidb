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

//! Go `tests/integrationtest/t/expression/issues.test` cases, through the
//! session as the integration tester runs them.

use crate::support::testkit::*;

/// Go `TestIssue27831`: an ENUM join key compared with an int column hashes
/// as its number (`WrapWithCastAsInt` flags the key `EnumSetAsIntFlag`, and
/// `buildIndexLookUpJoin` hashes with the key's flags), so the index hash
/// join matches `'a'` with `1` as the hash join does.
#[test]
fn test_issue_27831() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t");
    tk.must_exec("create table t(a enum(\"a\", \"b\"), b enum(\"a\", \"b\"), c bool)");
    tk.must_exec("insert into t values(\"a\", \"a\", 1)");
    tk.must_query("select * from t t1 right join t t2 on t1.a=t2.b and t1.a= t2.c").check(["a a 1 a a 1"]);
    tk.must_exec("drop table if exists t");
    tk.must_exec("create table t(a enum(\"a\", \"b\"), b enum(\"a\", \"b\"), c bool, d int, index idx(d))");
    tk.must_exec("insert into t values(\"a\", \"a\", 1, 1)");
    tk.must_query("select /*+ inl_hash_join(t1) */  * from t t1 right join t t2 on t1.a=t2.b and t1.a= t2.c and t1.d=t2.d")
        .check(["a a 1 1 a a 1 1"]);
    // The index lookup join converts its lookup keys the same way (Go
    // `constructDatumLookupKey`; gorun-master answers the same row).
    tk.must_query("select /*+ inl_join(t1) */  * from t t1 right join t t2 on t1.a=t2.b and t1.a= t2.c and t1.d=t2.d")
        .check(["a a 1 1 a a 1 1"]);
}
