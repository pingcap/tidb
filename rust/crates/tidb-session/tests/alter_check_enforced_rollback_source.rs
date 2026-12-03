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

//! ALTER CONSTRAINT ... ENFORCED over a stored row the constraint refuses:
//! Go's `onAlterCheckConstraint` validates in its WRITE_ONLY arm, rolls the
//! job back, and the constraint stays NOT ENFORCED (Go master
//! 727915525b9, confirmed with gorun-master).

use crate::support::testkit::TestKit;

#[test]
fn alter_check_enforced_over_a_violating_row_rolls_back_to_not_enforced() {
    let mut tk = TestKit::new();
    tk.must_exec("set global tidb_enable_check_constraint=1");
    tk.must_exec("use test");
    tk.must_exec("create table queued_alter_rollback (a int, constraint c_positive check (a > 0) not enforced)");
    tk.must_exec("insert into queued_alter_rollback values (0)");
    tk.must_get_err_msg(
        "alter table queued_alter_rollback alter constraint c_positive enforced",
        "[ddl:3819]Check constraint 'c_positive' is violated.",
    );
    tk.must_query("show create table queued_alter_rollback")
        .check_contain("CONSTRAINT `c_positive` CHECK ((`a` > 0)) /*!80016 NOT ENFORCED */");
    tk.must_query(
        "select job_type, state, schema_state from information_schema.ddl_jobs \
         where table_name='queued_alter_rollback' order by job_id desc limit 1",
    )
    .check(["alter check constraint rollback done write only"]);
}
