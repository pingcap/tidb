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

//! Go `tests/integrationtest/t/ddl/multi_schema_change.test`.

use crate::support::testkit::*;

/// Go `TestMultiSchemaChangeNonPublicDefaultValue`: the CHANGE COLUMN reorg
/// re-encodes only the columns a row has (Go `getRowRecord`'s
/// `DecodeTheExistedColumnMap`), so the column added in the same statement
/// keeps reading its origin default (0 for `int not null`).
#[test]
fn test_multi_schema_change_non_public_default_value() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a tinyint)");
    tk.must_exec("insert into t set a = 10");
    tk.must_exec("alter table t add column b int not null, change column a c char(5) first");
    tk.must_query("select * from t").check(["10 0"]);
}
