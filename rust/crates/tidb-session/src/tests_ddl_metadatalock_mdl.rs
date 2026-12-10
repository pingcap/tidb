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

//! Go `pkg/ddl/tests/metadatalock/mdl_test.go`'s `TestMDLUpdateEtcdFail`:
//! the MDL check loop retries a failed self-version update
//! (`MemSyncer.UpdateSelfVersion`'s `mockUpdateMDLToETCDError`) until the
//! DDL's schema version is acknowledged.

use crate::testkit::TestKit;

/// Go `TestMDLUpdateEtcdFail`.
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
