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

//! Statements about the task framework, ingest and import whose answers differed from Go's
//! (`testdata/fix_a10_go.txt`, each section run on Go master).

use super::sql_kit::replay_go_answers;
use super::{cop_backed_stack, displayed, rows, session_context, UnistoreClusterStack};
use crate::domain::cluster_session_node::DomainSessions as _;
use tidb_ddl_serverstate::Syncer as _;

struct NoTaskManager;

impl Drop for NoTaskManager {
    fn drop(&mut self) {
        tidb_dxf_storage::set_task_manager(None);
    }
}

/// `stack` with a task manager, until the guard goes.
fn with_task_manager(stack: &UnistoreClusterStack) -> NoTaskManager {
    let manager = tidb_dxf_storage::TaskManager::new(stack.factory.dxf_session_pool());
    // Go `InitMeta`: the node with its CPU count.
    manager.init_meta(&tidb_gocontext::Context::background(), ":4000", "").unwrap();
    tidb_dxf_storage::set_task_manager(Some(std::sync::Arc::new(manager)));
    NoTaskManager
}

/// Go `SyncNormalRunning`: the end of an upgrade lowers a task's concurrency
/// to the node's CPU count (`AdjustTaskOverflowConcurrency`), which v7.5
/// hard-coded to 16 (pingcap/tidb#50894).
#[test]
fn the_end_of_an_upgrade_lowers_an_overflowing_task_concurrency() {
    let (stack, _users) = cop_backed_stack();
    let _reset = with_task_manager(&stack);
    let mut session = stack.factory.open_session(session_context(1010)).unwrap();
    rows(
        &mut session,
        "insert into mysql.tidb_global_task(task_key, type, state, step, concurrency) values ('a', 'x', 'paused', 0, 100000), ('b', 'x', 'paused', 0, 1)",
    );
    let syncer = tidb_ddl_serverstate::MemSyncer::new();
    syncer.init(&tidb_gocontext::Context::background()).unwrap();
    let pool = crate::ddl_session_pool::NodeDdlSessionPool::mock_storage();
    pool.bind(&stack.factory);
    crate::sync_upgrade::sync_normal_running(&syncer, &pool).unwrap();
    let cpu = displayed(rows(&mut session, "select cpu_count from mysql.dist_framework_meta"));
    assert_eq!(
        displayed(rows(&mut session, "select concurrency from mysql.tidb_global_task order by task_key")),
        vec![cpu[0].clone(), vec!["1".to_owned()]],
    );
}

/// Replays a section with a task manager, which IMPORT INTO asks for the
/// nodes' CPU count before it reads its options.
fn replay_with_task_manager(name: &str) {
    let (stack, _users) = cop_backed_stack();
    let _reset = with_task_manager(&stack);
    replay_go_answers(include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/testdata/fix_a10_go.txt")), name);
}

#[test]
fn import_options_are_checked_once() {
    replay_with_task_manager("import_options_are_checked_once");
}

#[test]
fn import_cloud_storage_uri_is_parsed() {
    replay_with_task_manager("import_cloud_storage_uri_is_parsed");
}

#[test]
fn import_source_errors_have_no_class_code() {
    replay_with_task_manager("import_source_errors_have_no_class_code");
}
