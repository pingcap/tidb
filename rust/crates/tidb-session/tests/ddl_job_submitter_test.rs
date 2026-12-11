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

//! Go `pkg/ddl/job_submitter_test.go`.

use std::sync::{Arc, Mutex};

use crate::support::testkit::TestKit;

/// Go `TestSubmitJobAfterDDLIsClosed`: a DDL submitted once the DDL's
/// context is cancelled answers `context canceled`.
#[test]
fn test_submit_job_after_ddl_is_closed() {
    let mut tk = TestKit::new();
    let ddl = tk.session().ddl_for_test();
    let tk = Arc::new(Mutex::new(tk));
    let ddl_err = Arc::new(Mutex::new(None));
    let _cancel = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterDDLCloseCancel",
        {
            let tk = Arc::clone(&tk);
            let ddl_err = Arc::clone(&ddl_err);
            move |_| {
                *ddl_err.lock().unwrap() = tk.lock().unwrap().exec_to_err("create database test2;");
            }
        },
    );
    ddl.stop();
    let ddl_err = ddl_err
        .lock()
        .unwrap()
        .take()
        .expect("the DDL fails once the DDL is closed");
    assert_eq!(ddl_err.error_string(), "context canceled");
}
