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

//! Go `pkg/executor/test/showtest/show_test.go` `TestShowLimitReturnRow`:
//! `sql_select_limit` caps the SHOW forms Go's `NeedLimitRSRow` names
//! (`TryAddExtraLimit`), prepared ones included.

use crate::support::testkit::*;

/// Go `TestShowLimitReturnRow`.
#[test]
fn test_show_limit_return_row() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t");
    tk.must_exec("create table t1(a int, b int, c int, d int, index idx_a(a), index idx_b(b))");
    tk.must_exec("create table t2(a int, b int, c int, d int, index idx_a(a), index idx_b(b))");
    tk.must_exec("INSERT INTO t1 VALUES(1,2,3,4)");
    tk.must_exec("INSERT INTO t1 VALUES(4,3,1,2)");
    let max_allowed_packet =
        tk.must_query("select @@global.max_allowed_packet").rows()[0][0].clone();
    tk.must_exec("SET @@sql_select_limit=1");
    tk.must_exec("PREPARE stmt FROM \"SHOW COLUMNS FROM t1\"");
    assert_eq!(tk.must_query("EXECUTE stmt").rows().len(), 1);

    tk.must_exec("PREPARE stmt FROM \"select * FROM t1\"");
    assert_eq!(tk.must_query("EXECUTE stmt").rows().len(), 1);

    // Test case for other scenarios.
    assert_eq!(tk.must_query("SHOW ENGINES").rows().len(), 1);

    tk.must_query("SHOW DATABASES like '%SCHEMA'")
        .check_with_sep("|", ["INFORMATION_SCHEMA"]);

    tk.must_query("SHOW TABLES where tables_in_test='t2'")
        .check_with_sep("|", ["t2"]);

    assert_eq!(
        tk.must_query("SHOW TABLE STATUS where name='t2'").rows()[0][0],
        "t2"
    );

    // `int`, not Go testkit's `int(11)`: integer types print as tidb-server
    // prints them (`main.go` applies `deprecate-integer-display-length`,
    // which Go's testkit never runs).
    tk.must_query("SHOW COLUMNS FROM t1 where Field ='d'")
        .check_with_sep("|", ["d int YES  <nil> "]);

    tk.must_query("Show Charset where charset='gbk'")
        .check_with_sep(
            "|",
            ["gbk Chinese Internal Code Specification gbk_chinese_ci 2"],
        );

    tk.must_query("Show Variables where variable_name ='max_allowed_packet'")
        .check_with_sep("|", [format!("max_allowed_packet {max_allowed_packet}")]);

    assert_eq!(
        tk.must_query("SHOW status where variable_name ='server_id'")
            .rows()[0][0],
        "server_id"
    );

    tk.must_query("Show Collation where collation='utf8_bin'")
        .check_with_sep("|", ["utf8_bin utf8 83 Yes Yes 1 PAD SPACE"]);

    assert_eq!(
        tk.must_query("show index from t1 where key_name='idx_b'")
            .rows()[0][2],
        "idx_b"
    );
}
