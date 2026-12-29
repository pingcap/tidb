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

//! Go `pkg/planner/core/casetest/plan_test.go`.

use crate::support::testkit::TestKit;

/// Go `TestAffinityTableGroupSyntaxUnsupported`.
#[test]
fn test_affinity_table_group_syntax_unsupported() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int) comment = 'c'");
    for (sql, name) in [
        ("admin repair affinity table group g", "ADMIN REPAIR AFFINITY TABLE GROUP"),
        ("admin repair affinity table group g force", "ADMIN REPAIR AFFINITY TABLE GROUP"),
        ("/*T![affinity_table_group] admin repair affinity table group g */", "ADMIN REPAIR AFFINITY TABLE GROUP"),
        ("show affinity table groups", "SHOW AFFINITY TABLE GROUPS"),
        ("show affinity table groups like 'g%'", "SHOW AFFINITY TABLE GROUPS"),
        ("show affinity table group status g where single_region = 'NO'", "SHOW AFFINITY TABLE GROUP STATUS"),
        ("show create affinity table group g", "SHOW CREATE AFFINITY TABLE GROUP"),
        ("create table t1 (a int) affinity table group = g partition by hash (a) partitions 4", "AFFINITY TABLE GROUP"),
        (
            "create table t1 (a int) /*T![affinity_table_group] AFFINITY TABLE GROUP = `g` */ partition by hash (a) partitions 4",
            "AFFINITY TABLE GROUP",
        ),
        ("create temporary table t1 (a int) affinity table group 'g'", "AFFINITY TABLE GROUP"),
        ("alter table t affinity table group = g", "AFFINITY TABLE GROUP"),
        ("alter table t /*T![affinity_table_group] AFFINITY TABLE GROUP = `g` */", "AFFINITY TABLE GROUP"),
        ("alter table t comment = 'x' affinity table group = g", "AFFINITY TABLE GROUP"),
    ] {
        let error = tk.must_exec_to_err(sql).error_string();
        assert_eq!(error, format!("[planner:1235]This version of TiDB doesn't yet support '{name}'"), "{sql}");
    }
    // Rejected statements leave no table behind and no option applied.
    tk.must_query("show tables like 't1'").check_empty();
    tk.must_query("select table_comment from information_schema.tables where table_schema = 'test' and table_name = 't'")
        .check(["c"]);
}
