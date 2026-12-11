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

//! Go `tests/integrationtest/t/executor/charset.test`.

use crate::support::testkit::*;

/// `TestGB8030`'s pushed-down filters over a GB18030 column: the
/// coprocessor's column type takes its charset from the collation id (Go
/// `fieldTypeFromPBColumn`), so `to_binary` encodes the stored text.
#[test]
fn test_gb18030_pushed_down_filters() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a char(20) charset gb18030)");
    tk.must_exec("insert into t values ('a'), ('一二三')");
    tk.must_query("select hex(a) from t where hex(a) = \"D2BBB6FEC8FD\"")
        .check(["D2BBB6FEC8FD"]);
    tk.must_query("select length(a) from t where length(a) = 6")
        .check(["6"]);
    tk.must_query("select bit_length(a) from t where bit_length(a) = 48")
        .check(["48"]);
    tk.must_query("select ascii(a) from t where ascii(a) = 210")
        .check(["210"]);
    tk.must_query("select md5(a) from t where md5(a) = \"a45d4af7b243e7f393fa09bed72ac73e\"")
        .check(["a45d4af7b243e7f393fa09bed72ac73e"]);
    tk.must_query(
        "select sha1(a) from t where sha1(a) = \"30cda4eed59a2ff592f2881f39d42fed6e10cad8\"",
    )
    .check(["30cda4eed59a2ff592f2881f39d42fed6e10cad8"]);
}
