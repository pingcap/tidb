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

//! Go `pkg/resourcegroup/tests/resource_group_test.go`, on the mock store
//! through the session, as Go's testkit runs it.

use crate::support::testkit::*;

/// Go `TestAlreadyExistsDefaultResourceGroup`: a resource manager that
/// already holds `default` and `oltp` (`managerAlreadyCreateSomeGroups`)
/// keeps both through the domain's start.
#[test]
fn test_already_exists_default_resource_group() {
    let _fp = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/domain/infosync/managerAlreadyCreateSomeGroups",
        "return(true)",
    );
    let _tk = TestKit::new();
    let groups =
        tidb_domain_infosync::resource_manager_client::list_resource_groups().unwrap_or_default();
    assert_eq!(groups.len(), 2, "{groups:?}");
}
