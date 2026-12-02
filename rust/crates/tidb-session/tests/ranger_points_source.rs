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

//! Go `pkg/util/ranger/points.go` behavior seen through SQL.

use crate::support::testkit::TestKit;

/// Go `builder.buildFromIn` resolves a string IN member of an ENUM column
/// with `types.ParseEnumName`, which compares under the column's collator:
/// `_bin` pads trailing spaces and `_general_ci` folds non-ASCII case, so
/// each query keeps its row. Oracle: Go master answers `a`, `é`, `a`.
#[test]
fn enum_in_members_match_under_the_column_collation() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec(
        "create table t(e enum('a','é','x') collate utf8mb4_bin, \
         f enum('a','é','x') collate utf8mb4_general_ci, key(e), key(f))",
    );
    tk.must_exec("insert into t values ('a','a'),('é','é'),('x','x')");
    tk.must_query("select e from t use index(e) where e in ('a ', 'zz') order by e")
        .check(["a"]);
    tk.must_query("select f from t use index(f) where f in ('É', 'zz') order by f")
        .check(["é"]);
    tk.must_query("select f from t use index(f) where f in ('A ', 'zz') order by f")
        .check(["a"]);
}
