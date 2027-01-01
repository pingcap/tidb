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

//! Go `pkg/ddl/tests/metadatalock/mdl_test.go`.

use crate::testkit::TestKit;

/// Go `TestMDLUpdateEtcdFail`: the MDL check loop retries a failed
/// self-version update (`MemSyncer.UpdateSelfVersion`'s
/// `mockUpdateMDLToETCDError`) until the DDL's schema version is acknowledged.
#[test]
fn test_mdl_update_etcd_fail() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(a int);");

    let _fail = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/schemaver/mockUpdateMDLToETCDError",
        "3*return(true)",
    );

    tk.must_exec("alter table test.t add column c int");
}

/// Go `TestMDLDisable2Enable`.
#[test]
fn test_mdl_disable_2_enable() {
    switching_mdl_in_a_transaction_fails_its_commit(false);
}

/// Go `TestMDLEnable2Disable`.
#[test]
fn test_mdl_enable_2_disable() {
    switching_mdl_in_a_transaction_fails_its_commit(true);
}

/// A transaction that wrote a table while the metadata lock was `enabled`
/// cannot commit once the lock is switched and a DDL has changed the table.
fn switching_mdl_in_a_transaction_fails_its_commit(enabled: bool) {
    // "MDL is always enabled and read only in nextgen"
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let mut tk = TestKit::new();
    let mut tk_ddl = tk.new_tk();
    let mut tk3 = tk.new_tk();
    tk.must_exec("use test");
    tk.must_exec(&format!("set global tidb_enable_metadata_lock={}", u8::from(enabled)));
    tk.must_exec("create table t(a int);");
    tk.must_exec("insert into t values(1), (2), (3), (4);");

    tk.must_exec("begin");
    tk.must_exec("insert into t values (10);");
    tk3.must_exec("use test");
    tk3.must_exec("begin");
    tk3.must_query("select * from t;");

    tk_ddl.must_exec(&format!("set global tidb_enable_metadata_lock={}", u8::from(!enabled)));
    tk_ddl.must_exec("alter table test.t add index idx(a);");

    tk.must_get_err_code("commit", tidb_errno::errcode::ErrInfoSchemaChanged);
    tk3.must_exec("commit");
    tk.must_exec("admin check table t");
}
