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

//! Go `pkg/executor/test/infoschema/infoschema_test.go` (`TestShowColumnsWithSubQueryView`), on the mock store through the session, as Go's testkit
//! runs it.

use crate::support::testkit::*;

/// Go `TestShowColumnsWithSubQueryView` (issue 36426): reading a view's
/// columns never builds its data source nor sends a coprocessor request.
#[test]
fn test_show_columns_with_sub_query_view() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");

    tk.must_exec("set @@global.tidb_schema_cache_size = 0;");

    tk.must_exec("CREATE TABLE added (`id` int(11), `name` text, `some_date` timestamp);");
    tk.must_exec("CREATE TABLE incremental (`id` int(11), `name`text, `some_date` timestamp);");
    tk.must_exec("create view temp_view as (select * from `added` where id > (select max(id) from `incremental`));");
    // Show columns should not send coprocessor request to the storage.
    let _send = tidb_failpoint::enable_for_test("tikvStoreSendReqResult", "return(timeout)");
    let _build = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/planner/core/BuildDataSourceFailed", "panic");

    // `int`, not Go testkit's `int(11)`: integer types print as tidb-server
    // prints them (`main.go` applies `deprecate-integer-display-length`,
    // which Go's testkit never runs).
    tk.must_query("show columns from temp_view;").check([
        "id int YES  <nil> ",
        "name text YES  <nil> ",
        "some_date timestamp YES  <nil> ",
    ]);
    tk.must_query("select COLUMN_NAME from information_schema.columns where table_name = 'temp_view';")
        .check(["id", "name", "some_date"]);
    tk.must_exec("set @@global.tidb_schema_cache_size = default;");
}
