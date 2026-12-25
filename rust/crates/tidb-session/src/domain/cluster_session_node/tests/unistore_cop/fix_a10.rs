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

use super::cop_backed_stack;
use super::sql_kit::replay_go_answers;

/// Replays a section with a task manager, which IMPORT INTO asks for the
/// nodes' CPU count before it reads its options.
fn replay_with_task_manager(name: &str) {
    struct NoTaskManager;
    impl Drop for NoTaskManager {
        fn drop(&mut self) {
            tidb_dxf_storage::set_task_manager(None);
        }
    }
    let (stack, _users) = cop_backed_stack();
    let _reset = NoTaskManager;
    let manager = tidb_dxf_storage::TaskManager::new(stack.factory.dxf_session_pool());
    // Go `InitMeta`: the node with its CPU count.
    manager.init_meta(&tidb_gocontext::Context::background(), ":4000", "").unwrap();
    tidb_dxf_storage::set_task_manager(Some(std::sync::Arc::new(manager)));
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
