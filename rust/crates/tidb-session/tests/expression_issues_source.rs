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
    tk.must_query("select * from t t1 right join t t2 on t1.a=t2.b and t1.a= t2.c")
        .check(["a a 1 a a 1"]);
    tk.must_exec("drop table if exists t");
    tk.must_exec(
        "create table t(a enum(\"a\", \"b\"), b enum(\"a\", \"b\"), c bool, d int, index idx(d))",
    );
    tk.must_exec("insert into t values(\"a\", \"a\", 1, 1)");
    tk.must_query("select /*+ inl_hash_join(t1) */  * from t t1 right join t t2 on t1.a=t2.b and t1.a= t2.c and t1.d=t2.d")
        .check(["a a 1 1 a a 1 1"]);
    // The index lookup join converts its lookup keys the same way (Go
    // `constructDatumLookupKey`; gorun-master answers the same row).
    tk.must_query("select /*+ inl_join(t1) */  * from t t1 right join t t2 on t1.a=t2.b and t1.a= t2.c and t1.d=t2.d")
        .check(["a a 1 1 a a 1 1"]);
}

/// Go `TestIssue31600`'s COALESCE over DATETIME columns of different FSPs:
/// the selected value takes the result's FSP (`builtinCoalesceTimeSig`
/// stamps it in both `evalTime` and `vecEvalTime`).
#[test]
fn test_coalesce_datetime_takes_the_result_fsp() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("set time_zone = '+00:00'");
    tk.must_exec("create table t (tm_fsp0 time(0), tm_fsp1 time(1), tm_fsp3 time(3),tm_fsp6 time(6), d date, dt_fsp0 datetime(0), dt_fsp1 datetime(1), dt_fsp3 datetime(3), dt_fsp6 datetime(6))");
    tk.must_exec("insert into t values(null, '12:12:01.1', '12:12:02.123', '12:12:03.123456', '20221212', null, '2020/12/11 12:12:11.1', '2020/12/12 12:12:12.123', '2020/12/13 12:12:13.123456')");
    tk.must_exec("insert into t values('12:12:00', null, '12:12:02.123', '12:12:03.123456', '20221212', '2020/12/10 12:12:10', null, '2020/12/12 12:12:12.123', '2020/12/13 12:12:13.123456')");
    tk.must_exec("insert into t values('12:12:00', '12:12:01.1', null, '12:12:03.123456', '20221212', '2020/12/10 12:12:10', '2020/12/11 12:12:11.1', null, '2020/12/13 12:12:13.123456')");
    tk.must_exec("insert into t values('12:12:00', '12:12:01.1', '12:12:02.123', null, '20221212', '2020/12/10 12:12:10', '2020/12/11 12:12:11.1', '2020/12/12 12:12:12.123', null)");
    tk.must_query("select coalesce(null, dt_fsp0, dt_fsp1, dt_fsp3, dt_fsp6) from t")
        .check([
            "2020-12-11 12:12:11.100000",
            "2020-12-10 12:12:10.000000",
            "2020-12-10 12:12:10.000000",
            "2020-12-10 12:12:10.000000",
        ]);
    tk.must_query("select coalesce(dt_fsp0, dt_fsp1, dt_fsp3) from t")
        .check([
            "2020-12-11 12:12:11.100",
            "2020-12-10 12:12:10.000",
            "2020-12-10 12:12:10.000",
            "2020-12-10 12:12:10.000",
        ]);
}
