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

//! Go `pkg/ddl/tests/partition/db_partition_test.go` (`TestExchangePartitionAutoID`),
//! on the mock store through the session, as Go's testkit runs it.

use crate::support::testkit::*;

/// Go `TestExchangePartitionAutoID`: a row written into the partitioned
/// table while the exchange runs moves both tables' auto IDs past it.
#[test]
fn test_exchange_partition_auto_id() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    tk.must_exec("set @@tidb_enable_exchange_partition=1");
    tk.must_exec("use test");
    tk.must_exec(
        "create table pt (a int primary key auto_increment) partition by range(a) (
		partition p0 values less than (3),
		partition p1 values less than (6),
        PARTITION p2 values less than (9),
        PARTITION p3 values less than (50000000)
		);",
    );
    tk.must_exec("create table nt(a int primary key auto_increment);");
    tk.must_exec("insert into pt values (0), (4)");
    tk.must_exec("insert into nt values (1)");

    let _fp = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/exchangePartitionAutoID",
        "return(true)",
    );
    tk.must_exec("alter table pt exchange partition p0 with table nt");
    tk.must_exec("insert into nt values (NULL)");
    tk.must_query("select count(*) from nt where a >= 4000000")
        .check(["1"]);
    tk.must_query("select count(*) from pt where a >= 4000000")
        .check(["1"]);
}
