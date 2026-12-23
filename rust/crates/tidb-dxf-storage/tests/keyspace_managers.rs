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

//! A multi-keyspace node reaches the task managers of the calling keyspace.
//! The mode is the process's, so this test has a process of its own.

use std::sync::Arc;

use tidb_dxf_storage::{KeyspaceManagers, SessionContext, TaskManager, get_dxf_svc_task_mgr, get_task_manager};
use tidb_jemalloc as _;
use tidb_vardef::{VardefSnapshot, snapshot};

fn manager() -> Arc<TaskManager> {
    let pool = tidb_syssession::AdvancedSessionPool::<dyn SessionContext>::new(1, || {
        panic!("a lookup of a manager opens no session")
    });
    Arc::new(TaskManager::new(Arc::new(pool)))
}

fn check(own: &Arc<TaskManager>, service: &Arc<TaskManager>) {
    assert!(Arc::ptr_eq(&get_task_manager().unwrap(), own));
    assert!(Arc::ptr_eq(&get_dxf_svc_task_mgr().unwrap(), service));
}

#[test]
fn a_keyspace_opened_later_leaves_the_first_its_managers() {
    let (a, b) = (snapshot::process(), Arc::new(VardefSnapshot::per_keyspace()));
    let (own_a, service_a, own_b, service_b) = (manager(), manager(), manager(), manager());
    // What a single-keyspace node uses must not answer for a tenant.
    tidb_dxf_storage::set_task_manager(Some(own_b.clone()));
    tidb_dxf_storage::set_dxf_svc_task_mgr(service_b.clone());
    tidb_keyspace::set_multi_keyspace_mode(true);
    let _first = KeyspaceManagers::bind(a.clone(), own_a.clone(), service_a.clone()).unwrap();
    let second = KeyspaceManagers::bind(b.clone(), own_b.clone(), service_b.clone()).unwrap();
    assert!(get_task_manager().is_err() && get_dxf_svc_task_mgr().is_err());
    let _a = snapshot::enter(a);
    check(&own_a, &service_a);
    {
        let _b = snapshot::enter(b);
        check(&own_b, &service_b);
        drop(second);
        assert!(get_task_manager().is_err() && get_dxf_svc_task_mgr().is_err());
    }
    check(&own_a, &service_a);
    tidb_keyspace::set_multi_keyspace_mode(false);
    assert!(Arc::ptr_eq(&get_task_manager().unwrap(), &own_b));
}
