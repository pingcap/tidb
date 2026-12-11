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

//! Go `pkg/session/test/session_test.go`, on the mock store through the
//! session, as Go's testkit runs it.

use crate::support::testkit::*;

/// Go `TestDoDDLJobQuit` (issue #18714): a statement waiting on its DDL job
/// returns once the DDL stops (`storeCloseInLoop`) instead of looping.
#[test]
fn test_do_ddl_job_quit() {
    let _paging = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/store/copr/DisablePaging",
        "return",
    );

    // use isolated store, because in below failpoint we will cancel its context
    let mut tk = TestKit::new();
    let ddl = tk.session().ddl_for_test();
    let _close = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/storeCloseInLoop",
        move |_| {
            ddl.stop();
        },
    );

    // this DDL call will enter deadloop before this fix
    let err = tk.exec("create database testschema").unwrap_err();
    assert_eq!(err.to_string(), "context canceled");
}
