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

//! Go `pkg/infoschema/test/clustertablestest/tables_test.go` (`TestAttributes`),
//! on the mock store through the session, as Go's testkit runs it.

use crate::support::testkit::*;

/// Go `TestAttributes`: the mock store has no label rule; the failpoint's
/// rules show the one well-formed rule naming a table.
#[test]
fn test_attributes() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_query("select * from information_schema.attributes")
        .check(Vec::<&str>::new());
    let _fp = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/mockOutputOfAttributes",
        "return",
    );
    tk.must_query("select * from information_schema.attributes").check([
        r#"schema/test/test_label key-range "merge_option=allow" [7480000000000000ff395f720000000000fa, 7480000000000000ff3a5f720000000000fa]"#,
    ]);
}
