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

//! Go `balancer_test.go`.

use std::collections::HashMap;
use std::sync::Arc;

use tidb_dxf::{
    ManagedNode, SubtaskBase, SubtaskState, Task, TaskBase, SUBTASK_STATE_PENDING,
    SUBTASK_STATE_RUNNING,
};
use tidb_dxf_storage::StorageError;
use tidb_gocontext::Context;

use super::Balancer;
use crate::interface::{Error, Param};
use crate::mock::{MockScheduler, MockTaskManager};
use crate::scheduler::plain;
use crate::{NodeManager, Scheduler, SlotManager, TaskManager};

fn st(id: i64, exec_id: &str, state: &SubtaskState) -> SubtaskBase {
    SubtaskBase {
        id,
        exec_id: exec_id.to_owned(),
        state: state.clone(),
        ..SubtaskBase::default()
    }
}

fn slots(entries: &[(&str, isize)]) -> HashMap<String, isize> {
    entries
        .iter()
        .map(|(id, n)| ((*id).to_owned(), *n))
        .collect()
}

fn strs(ids: &[&str]) -> Vec<String> {
    ids.iter().map(|id| (*id).to_owned()).collect()
}

/// Subtasks compared as Go's `require.Equal` does on these fields.
fn view(subtasks: &[SubtaskBase]) -> Vec<(i64, String, String)> {
    subtasks
        .iter()
        .map(|st| (st.id, st.exec_id.clone(), st.state.to_string()))
        .collect()
}

/// Go `balanceTestCase`.
#[derive(Default)]
struct BalanceTestCase {
    subtasks: Vec<SubtaskBase>,
    eligible_nodes: Vec<String>,
    max_node_count: isize,
    non_preemptible: bool,
    init_used_slots: HashMap<String, isize>,
    expected_subtasks: Vec<SubtaskBase>,
    expected_used_slots: HashMap<String, isize>,
}

fn new_balancer(task_mgr: Arc<MockTaskManager>, slot_mgr: SlotManager) -> Balancer {
    Balancer::new(Param {
        task_mgr: task_mgr as Arc<dyn TaskManager>,
        node_mgr: Arc::new(NodeManager::new("")),
        slot_mgr: Arc::new(slot_mgr),
        server_id: String::new(),
        allocated_slots: false,
        node_res: None,
        task_runtime: None,
    })
}

fn slot_manager_of(capacity: isize) -> SlotManager {
    let slot_mgr = SlotManager::new();
    slot_mgr.update_capacity(capacity);
    slot_mgr
}

fn task_of(base: TaskBase) -> Task {
    Task {
        base,
        ..Task::default()
    }
}

/// Go `TestBalanceOneTask`.
#[test]
fn test_balance_one_task() {
    let test_cases = vec![
        // no subtasks to balance, no need to do anything.
        BalanceTestCase {
            subtasks: vec![],
            eligible_nodes: strs(&["tidb1"]),
            init_used_slots: slots(&[("tidb1", 0)]),
            expected_subtasks: vec![],
            expected_used_slots: slots(&[("tidb1", 0)]),
            ..BalanceTestCase::default()
        },
        // balanced, no need to do anything.
        BalanceTestCase {
            subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb2", &SUBTASK_STATE_RUNNING),
                st(3, "tidb2", &SUBTASK_STATE_PENDING),
            ],
            eligible_nodes: strs(&["tidb1", "tidb2"]),
            init_used_slots: slots(&[("tidb1", 0), ("tidb2", 0)]),
            expected_subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb2", &SUBTASK_STATE_RUNNING),
                st(3, "tidb2", &SUBTASK_STATE_PENDING),
            ],
            expected_used_slots: slots(&[("tidb1", 16), ("tidb2", 16)]),
            ..BalanceTestCase::default()
        },
        // balanced case 2, make sure the remainder calculate part is right, so we don't
        // balance subtasks to 2:2:0
        BalanceTestCase {
            subtasks: vec![
                st(1, "tidb2", &SUBTASK_STATE_RUNNING),
                st(2, "tidb2", &SUBTASK_STATE_PENDING),
                st(3, "tidb1", &SUBTASK_STATE_PENDING),
                st(4, "tidb3", &SUBTASK_STATE_PENDING),
            ],
            eligible_nodes: strs(&["tidb1", "tidb2", "tidb3"]),
            init_used_slots: slots(&[("tidb1", 0), ("tidb2", 0), ("tidb3", 0)]),
            expected_subtasks: vec![
                st(1, "tidb2", &SUBTASK_STATE_RUNNING),
                st(2, "tidb2", &SUBTASK_STATE_PENDING),
                st(3, "tidb1", &SUBTASK_STATE_PENDING),
                st(4, "tidb3", &SUBTASK_STATE_PENDING),
            ],
            expected_used_slots: slots(&[("tidb1", 16), ("tidb2", 16), ("tidb3", 16)]),
            ..BalanceTestCase::default()
        },
        // no eligible nodes to run those subtasks, leave it unbalanced.
        // used slots will not be changed.
        BalanceTestCase {
            subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb1", &SUBTASK_STATE_PENDING),
            ],
            eligible_nodes: strs(&["tidb1", "tidb2"]),
            init_used_slots: slots(&[("tidb1", 8), ("tidb2", 8)]),
            expected_subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb1", &SUBTASK_STATE_PENDING),
            ],
            expected_used_slots: slots(&[("tidb1", 8), ("tidb2", 8)]),
            ..BalanceTestCase::default()
        },
        // balance subtasks to eligible nodes, tidb1 has 8 used slots cannot run target subtasks.
        // all subtasks will be balanced to tidb2.
        BalanceTestCase {
            subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb1", &SUBTASK_STATE_PENDING),
            ],
            eligible_nodes: strs(&["tidb1", "tidb2"]),
            init_used_slots: slots(&[("tidb1", 8), ("tidb2", 0)]),
            expected_subtasks: vec![
                st(1, "tidb2", &SUBTASK_STATE_RUNNING),
                st(2, "tidb2", &SUBTASK_STATE_PENDING),
            ],
            expected_used_slots: slots(&[("tidb1", 8), ("tidb2", 16)]),
            ..BalanceTestCase::default()
        },
        // for a non-preemptible task, running subtasks stay on eligible live tidb1
        // (lacking slots), while its pending subtask, dead tidb3's running subtask,
        // and ineligible tidb4's subtasks (e.g. after a background node joins) move to tidb2.
        BalanceTestCase {
            subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb1", &SUBTASK_STATE_PENDING),
                st(3, "tidb3", &SUBTASK_STATE_RUNNING),
                st(4, "tidb4", &SUBTASK_STATE_RUNNING),
                st(5, "tidb4", &SUBTASK_STATE_PENDING),
            ],
            eligible_nodes: strs(&["tidb1", "tidb2"]),
            non_preemptible: true,
            init_used_slots: slots(&[("tidb1", 8), ("tidb2", 0), ("tidb4", 0)]),
            expected_subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb2", &SUBTASK_STATE_PENDING),
                st(3, "tidb2", &SUBTASK_STATE_RUNNING),
                st(4, "tidb2", &SUBTASK_STATE_RUNNING),
                st(5, "tidb2", &SUBTASK_STATE_PENDING),
            ],
            expected_used_slots: slots(&[("tidb1", 24), ("tidb2", 16), ("tidb4", 0)]),
            ..BalanceTestCase::default()
        },
        // retained running subtasks on eligible nodes lacking slots are excluded from
        // averageSubtaskCnt, so the 3 remaining pending subtasks balance 2:1 across tidb2 and tidb5.
        BalanceTestCase {
            subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb4", &SUBTASK_STATE_RUNNING),
                st(3, "tidb2", &SUBTASK_STATE_PENDING),
                st(4, "tidb2", &SUBTASK_STATE_PENDING),
                st(5, "tidb2", &SUBTASK_STATE_PENDING),
            ],
            eligible_nodes: strs(&["tidb1", "tidb4", "tidb2", "tidb5"]),
            non_preemptible: true,
            init_used_slots: slots(&[("tidb1", 8), ("tidb2", 0), ("tidb4", 8), ("tidb5", 0)]),
            expected_subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb4", &SUBTASK_STATE_RUNNING),
                st(3, "tidb2", &SUBTASK_STATE_PENDING),
                st(4, "tidb2", &SUBTASK_STATE_PENDING),
                st(5, "tidb5", &SUBTASK_STATE_PENDING),
            ],
            expected_used_slots: slots(&[
                ("tidb1", 24),
                ("tidb2", 16),
                ("tidb4", 24),
                ("tidb5", 16),
            ]),
            ..BalanceTestCase::default()
        },
        // After maxNodeCount is capped at 2, eligible tidb1 (lacking slots) and tidb2
        // both run protected subtasks, so only tidb2 can accept pending subtasks from tidb3.
        BalanceTestCase {
            subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb2", &SUBTASK_STATE_RUNNING),
                st(3, "tidb3", &SUBTASK_STATE_PENDING),
                st(4, "tidb3", &SUBTASK_STATE_PENDING),
            ],
            eligible_nodes: strs(&["tidb1", "tidb3", "tidb2"]),
            max_node_count: 2,
            non_preemptible: true,
            init_used_slots: slots(&[("tidb1", 8), ("tidb2", 0), ("tidb3", 0)]),
            expected_subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb2", &SUBTASK_STATE_RUNNING),
                st(3, "tidb2", &SUBTASK_STATE_PENDING),
                st(4, "tidb2", &SUBTASK_STATE_PENDING),
            ],
            expected_used_slots: slots(&[("tidb1", 24), ("tidb2", 16), ("tidb3", 0)]),
            ..BalanceTestCase::default()
        },
        // When maxNodeCount shrinks from 3 to 1 while 3 eligible nodes run protected subtasks,
        // limit stays 1 (tidb1): running subtasks on tidb2/tidb3 stay, while their pending
        // subtasks consolidate onto tidb1.
        BalanceTestCase {
            subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb1", &SUBTASK_STATE_PENDING),
                st(3, "tidb2", &SUBTASK_STATE_RUNNING),
                st(4, "tidb2", &SUBTASK_STATE_PENDING),
                st(5, "tidb3", &SUBTASK_STATE_RUNNING),
                st(6, "tidb3", &SUBTASK_STATE_PENDING),
            ],
            eligible_nodes: strs(&["tidb1", "tidb2", "tidb3"]),
            max_node_count: 1,
            non_preemptible: true,
            init_used_slots: slots(&[("tidb1", 0), ("tidb2", 0), ("tidb3", 0)]),
            expected_subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb1", &SUBTASK_STATE_PENDING),
                st(3, "tidb2", &SUBTASK_STATE_RUNNING),
                st(4, "tidb1", &SUBTASK_STATE_PENDING),
                st(5, "tidb3", &SUBTASK_STATE_RUNNING),
                st(6, "tidb1", &SUBTASK_STATE_PENDING),
            ],
            expected_used_slots: slots(&[("tidb1", 16), ("tidb2", 16), ("tidb3", 16)]),
            ..BalanceTestCase::default()
        },
        // Scale out for a non-preemptible task with maxNodeCount=2 across 3 eligible nodes:
        // tidb1 is inside eligibleNodes (runningOutside=0), so limit stays 2 (tidb1 + tidb2).
        BalanceTestCase {
            subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb1", &SUBTASK_STATE_PENDING),
                st(3, "tidb1", &SUBTASK_STATE_PENDING),
                st(4, "tidb1", &SUBTASK_STATE_PENDING),
            ],
            eligible_nodes: strs(&["tidb1", "tidb2", "tidb3"]),
            max_node_count: 2,
            non_preemptible: true,
            init_used_slots: slots(&[("tidb1", 0), ("tidb2", 0), ("tidb3", 0)]),
            expected_subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb1", &SUBTASK_STATE_PENDING),
                st(3, "tidb2", &SUBTASK_STATE_PENDING),
                st(4, "tidb2", &SUBTASK_STATE_PENDING),
            ],
            expected_used_slots: slots(&[("tidb1", 16), ("tidb2", 16), ("tidb3", 0)]),
            ..BalanceTestCase::default()
        },
        // no node has enough slots, skip balance, but still charge the live node running
        // a protected subtask so lower-ranking tasks are not balanced onto it.
        BalanceTestCase {
            subtasks: vec![st(1, "tidb1", &SUBTASK_STATE_RUNNING)],
            eligible_nodes: strs(&["tidb1", "tidb2"]),
            non_preemptible: true,
            init_used_slots: slots(&[("tidb1", 8), ("tidb2", 8)]),
            expected_subtasks: vec![st(1, "tidb1", &SUBTASK_STATE_RUNNING)],
            expected_used_slots: slots(&[("tidb1", 24), ("tidb2", 8)]),
            ..BalanceTestCase::default()
        },
        // maxNodeCount is exhausted by eligible tidb1 (lacking slots) running a protected
        // subtask, so leave assignments alone and charge tidb1.
        BalanceTestCase {
            subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb1", &SUBTASK_STATE_PENDING),
            ],
            eligible_nodes: strs(&["tidb1", "tidb2"]),
            max_node_count: 1,
            non_preemptible: true,
            init_used_slots: slots(&[("tidb1", 8), ("tidb2", 0)]),
            expected_subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb1", &SUBTASK_STATE_PENDING),
            ],
            expected_used_slots: slots(&[("tidb1", 24), ("tidb2", 0)]),
            ..BalanceTestCase::default()
        },
        // running subtasks are not re-scheduled if the node is eligible, we leave it un-balanced.
        // task executor should mark those subtasks as pending, then we can balance them.
        BalanceTestCase {
            subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb1", &SUBTASK_STATE_RUNNING),
                st(3, "tidb1", &SUBTASK_STATE_RUNNING),
            ],
            eligible_nodes: strs(&["tidb1", "tidb2"]),
            init_used_slots: slots(&[("tidb1", 0), ("tidb2", 0)]),
            expected_subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb1", &SUBTASK_STATE_RUNNING),
                st(3, "tidb1", &SUBTASK_STATE_RUNNING),
            ],
            expected_used_slots: slots(&[("tidb1", 16), ("tidb2", 0)]),
            ..BalanceTestCase::default()
        },
        // balance from 1:4 to 2:3
        BalanceTestCase {
            subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb2", &SUBTASK_STATE_RUNNING),
                st(3, "tidb2", &SUBTASK_STATE_PENDING),
                st(4, "tidb2", &SUBTASK_STATE_PENDING),
                st(5, "tidb2", &SUBTASK_STATE_PENDING),
            ],
            eligible_nodes: strs(&["tidb1", "tidb2"]),
            init_used_slots: slots(&[("tidb1", 0), ("tidb2", 0)]),
            expected_subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb2", &SUBTASK_STATE_RUNNING),
                st(3, "tidb2", &SUBTASK_STATE_PENDING),
                st(4, "tidb2", &SUBTASK_STATE_PENDING),
                st(5, "tidb1", &SUBTASK_STATE_PENDING),
            ],
            expected_used_slots: slots(&[("tidb1", 16), ("tidb2", 16)]),
            ..BalanceTestCase::default()
        },
        // scale out, balance from 5 to 2:2:1
        BalanceTestCase {
            subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb1", &SUBTASK_STATE_PENDING),
                st(3, "tidb1", &SUBTASK_STATE_PENDING),
                st(4, "tidb1", &SUBTASK_STATE_PENDING),
                st(5, "tidb1", &SUBTASK_STATE_PENDING),
            ],
            eligible_nodes: strs(&["tidb1", "tidb2", "tidb3"]),
            init_used_slots: slots(&[("tidb1", 0), ("tidb2", 0), ("tidb3", 0)]),
            expected_subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb1", &SUBTASK_STATE_PENDING),
                st(3, "tidb2", &SUBTASK_STATE_PENDING),
                st(4, "tidb2", &SUBTASK_STATE_PENDING),
                st(5, "tidb3", &SUBTASK_STATE_PENDING),
            ],
            expected_used_slots: slots(&[("tidb1", 16), ("tidb2", 16), ("tidb3", 16)]),
            ..BalanceTestCase::default()
        },
        // scale out case 2: balance from 4 to 2:1:1
        // this case checks the remainder part is right, so we don't balance it as 2:2:0.
        BalanceTestCase {
            subtasks: vec![
                st(1, "tidb2", &SUBTASK_STATE_RUNNING),
                st(2, "tidb2", &SUBTASK_STATE_PENDING),
                st(3, "tidb2", &SUBTASK_STATE_PENDING),
                st(4, "tidb2", &SUBTASK_STATE_PENDING),
            ],
            eligible_nodes: strs(&["tidb1", "tidb2", "tidb3"]),
            init_used_slots: slots(&[("tidb1", 0), ("tidb2", 0), ("tidb3", 0)]),
            expected_subtasks: vec![
                st(1, "tidb2", &SUBTASK_STATE_RUNNING),
                st(2, "tidb2", &SUBTASK_STATE_PENDING),
                st(3, "tidb1", &SUBTASK_STATE_PENDING),
                st(4, "tidb3", &SUBTASK_STATE_PENDING),
            ],
            expected_used_slots: slots(&[("tidb1", 16), ("tidb2", 16), ("tidb3", 16)]),
            ..BalanceTestCase::default()
        },
        // scale in, balance from 1:3:1 to 3:2
        BalanceTestCase {
            subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb2", &SUBTASK_STATE_RUNNING),
                st(3, "tidb2", &SUBTASK_STATE_PENDING),
                st(4, "tidb2", &SUBTASK_STATE_PENDING),
                st(5, "tidb3", &SUBTASK_STATE_RUNNING),
            ],
            eligible_nodes: strs(&["tidb1", "tidb3"]),
            init_used_slots: slots(&[("tidb1", 0), ("tidb3", 0)]),
            expected_subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb1", &SUBTASK_STATE_RUNNING),
                st(3, "tidb1", &SUBTASK_STATE_PENDING),
                st(4, "tidb3", &SUBTASK_STATE_PENDING),
                st(5, "tidb3", &SUBTASK_STATE_RUNNING),
            ],
            expected_used_slots: slots(&[("tidb1", 16), ("tidb3", 16)]),
            ..BalanceTestCase::default()
        },
        // scale in and out at the same time, balance from 2:1 to 2:1
        BalanceTestCase {
            subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb1", &SUBTASK_STATE_PENDING),
                st(3, "tidb2", &SUBTASK_STATE_PENDING),
            ],
            eligible_nodes: strs(&["tidb2", "tidb3"]),
            init_used_slots: slots(&[("tidb2", 0), ("tidb3", 0)]),
            expected_subtasks: vec![
                st(1, "tidb2", &SUBTASK_STATE_RUNNING),
                st(2, "tidb3", &SUBTASK_STATE_PENDING),
                st(3, "tidb2", &SUBTASK_STATE_PENDING),
            ],
            expected_used_slots: slots(&[("tidb2", 16), ("tidb3", 16)]),
            ..BalanceTestCase::default()
        },
        // balanced, but max node count is limited.
        BalanceTestCase {
            subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb2", &SUBTASK_STATE_RUNNING),
                st(3, "tidb2", &SUBTASK_STATE_PENDING),
            ],
            max_node_count: 1,
            eligible_nodes: strs(&["tidb1", "tidb2"]),
            init_used_slots: slots(&[("tidb1", 0), ("tidb2", 0)]),
            expected_subtasks: vec![
                st(1, "tidb2", &SUBTASK_STATE_RUNNING),
                st(2, "tidb2", &SUBTASK_STATE_RUNNING),
                st(3, "tidb2", &SUBTASK_STATE_PENDING),
            ],
            expected_used_slots: slots(&[("tidb1", 0), ("tidb2", 16)]),
            ..BalanceTestCase::default()
        },
        // scale out, but max node count is limited.
        BalanceTestCase {
            subtasks: vec![
                st(1, "tidb3", &SUBTASK_STATE_RUNNING),
                st(2, "tidb3", &SUBTASK_STATE_PENDING),
                st(3, "tidb3", &SUBTASK_STATE_PENDING),
                st(4, "tidb3", &SUBTASK_STATE_PENDING),
                st(5, "tidb3", &SUBTASK_STATE_PENDING),
            ],
            eligible_nodes: strs(&["tidb1", "tidb2", "tidb3"]),
            max_node_count: 2,
            init_used_slots: slots(&[("tidb1", 0), ("tidb2", 0), ("tidb3", 0)]),
            expected_subtasks: vec![
                st(1, "tidb3", &SUBTASK_STATE_RUNNING),
                st(2, "tidb3", &SUBTASK_STATE_PENDING),
                st(3, "tidb3", &SUBTASK_STATE_PENDING),
                st(4, "tidb1", &SUBTASK_STATE_PENDING),
                st(5, "tidb1", &SUBTASK_STATE_PENDING),
            ],
            expected_used_slots: slots(&[("tidb1", 16), ("tidb2", 0), ("tidb3", 16)]),
            ..BalanceTestCase::default()
        },
    ];

    let ctx = Context::background();
    for (i, mut c) in test_cases.into_iter().enumerate() {
        let mock_task_mgr = Arc::new(MockTaskManager::default());
        mock_task_mgr.expect::<tidb_dxf_storage::Result<Vec<SubtaskBase>>>(
            "GetActiveSubtasks",
            Ok(c.subtasks.clone()),
        );
        *mock_task_mgr.used_slots_any_times.lock().unwrap() = true;
        let needs_update = view(&c.subtasks) != view(&c.expected_subtasks);
        if needs_update {
            mock_task_mgr.expect::<tidb_dxf_storage::Result<()>>("UpdateSubtasksExecIDs", Ok(()));
        }
        let mock_scheduler = MockScheduler::new(task_of(TaskBase {
            id: 1,
            required_slots: 16,
            max_node_count: c.max_node_count,
            extra_params: tidb_dxf::ExtraParams {
                non_preemptible: c.non_preemptible,
                ..Default::default()
            },
            ..TaskBase::default()
        }));
        mock_scheduler
            .ext
            .expect::<Result<Vec<String>, Error>>("GetEligibleInstances", Ok(Vec::new()));

        let b = new_balancer(Arc::clone(&mock_task_mgr), slot_manager_of(16));
        b.set_curr_used_slots(c.init_used_slots.clone());
        b.balance_subtasks(&ctx, &mock_scheduler, c.eligible_nodes.clone())
            .unwrap();
        assert_eq!(b.curr_used_slots(), c.expected_used_slots, "case {i}");
        // c.subtasks is updated in-place
        mock_task_mgr.apply_updated_exec_ids(&mut c.subtasks);
        assert_eq!(view(&c.subtasks), view(&c.expected_subtasks), "case {i}");
        mock_task_mgr.assert_satisfied();
        mock_scheduler.ext.assert_satisfied();
    }

    // scheduler err or no instance
    let mock_task_mgr = Arc::new(MockTaskManager::default());
    let mock_scheduler = MockScheduler::new(task_of(TaskBase {
        id: 1,
        ..TaskBase::default()
    }));
    mock_scheduler
        .ext
        .expect::<Result<Vec<String>, Error>>("GetEligibleInstances", Err(plain("mock error")));
    let b = new_balancer(Arc::clone(&mock_task_mgr), slot_manager_of(16));
    let error = b
        .balance_subtasks(&ctx, &mock_scheduler, strs(&["tidb1"]))
        .unwrap_err();
    assert!(error.to_string().contains("mock error"));
    mock_scheduler.ext.assert_satisfied();

    mock_scheduler
        .ext
        .expect::<Result<Vec<String>, Error>>("GetEligibleInstances", Ok(Vec::new()));
    let error = b
        .balance_subtasks(&ctx, &mock_scheduler, Vec::new())
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("no eligible nodes to balance subtasks"));
    mock_scheduler.ext.assert_satisfied();

    // task mgr failed
    let mock_task_mgr = Arc::new(MockTaskManager::default());
    mock_task_mgr.expect::<tidb_dxf_storage::Result<Vec<SubtaskBase>>>(
        "GetActiveSubtasks",
        Err(StorageError::Other("mock error".to_owned())),
    );
    let mock_scheduler = MockScheduler::new(task_of(TaskBase {
        id: 1,
        required_slots: 16,
        ..TaskBase::default()
    }));
    mock_scheduler
        .ext
        .expect::<Result<Vec<String>, Error>>("GetEligibleInstances", Ok(strs(&["tidb1"])));

    let b = new_balancer(Arc::clone(&mock_task_mgr), slot_manager_of(16));
    let error = b
        .balance_subtasks(&ctx, &mock_scheduler, strs(&["tidb1"]))
        .unwrap_err();
    assert!(error.to_string().contains("mock error"));
    mock_task_mgr.assert_satisfied();
    mock_scheduler.ext.assert_satisfied();

    b.set_curr_used_slots(slots(&[("tidb1", 0), ("tidb2", 0)]));
    mock_task_mgr.expect::<tidb_dxf_storage::Result<Vec<SubtaskBase>>>(
        "GetActiveSubtasks",
        Ok(vec![
            st(1, "tidb1", &SUBTASK_STATE_RUNNING),
            st(2, "tidb1", &SUBTASK_STATE_PENDING),
        ]),
    );
    mock_task_mgr.expect::<tidb_dxf_storage::Result<HashMap<String, isize>>>(
        "GetUsedSlotsOnNodes",
        Ok(HashMap::new()),
    );
    mock_task_mgr.expect::<tidb_dxf_storage::Result<()>>(
        "UpdateSubtasksExecIDs",
        Err(StorageError::Other("mock error2".to_owned())),
    );
    mock_scheduler
        .ext
        .expect::<Result<Vec<String>, Error>>("GetEligibleInstances", Ok(Vec::new()));
    let error = b
        .balance_subtasks(&ctx, &mock_scheduler, strs(&["tidb1", "tidb2"]))
        .unwrap_err();
    assert!(error.to_string().contains("mock error2"));
    // not updated
    assert_eq!(b.curr_used_slots(), slots(&[("tidb1", 0), ("tidb2", 0)]));
    mock_task_mgr.assert_satisfied();
    mock_scheduler.ext.assert_satisfied();
}

/// Go's `TestBalanceMultipleTasks` case.
#[derive(Default)]
struct TaskCase {
    required_slots: isize,
    subtasks: Vec<SubtaskBase>,
    expected_subtasks: Vec<SubtaskBase>,
}

/// Go `TestBalanceMultipleTasks`.
#[test]
fn test_balance_multiple_tasks() {
    let mock_task_mgr = Arc::new(MockTaskManager::default());

    let mut task_cases = vec![
        // task 1 is balanced
        // used slots will be {tidb1: 8, tidb2: 8, tidb3: 0}
        TaskCase {
            required_slots: 8,
            subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb2", &SUBTASK_STATE_RUNNING),
            ],
            expected_subtasks: vec![
                st(1, "tidb1", &SUBTASK_STATE_RUNNING),
                st(2, "tidb2", &SUBTASK_STATE_RUNNING),
            ],
            ..TaskCase::default()
        },
        // task 2 require balance
        // used slots will be {tidb1: 16, tidb2: 16, tidb3: 8}
        TaskCase {
            required_slots: 8,
            subtasks: vec![
                st(3, "tidb1", &SUBTASK_STATE_RUNNING),
                st(4, "tidb4", &SUBTASK_STATE_RUNNING),
                st(5, "tidb4", &SUBTASK_STATE_PENDING),
            ],
            expected_subtasks: vec![
                st(3, "tidb1", &SUBTASK_STATE_RUNNING),
                st(4, "tidb2", &SUBTASK_STATE_RUNNING),
                st(5, "tidb3", &SUBTASK_STATE_PENDING),
            ],
            ..TaskCase::default()
        },
        // task 3 require balance, but no eligible node, so it's not balanced, and
        // used slots are not updated
        // used slots will be {tidb1: 16, tidb2: 16, tidb3: 8}
        TaskCase {
            required_slots: 16,
            subtasks: vec![
                st(6, "tidb4", &SUBTASK_STATE_PENDING),
                st(7, "tidb4", &SUBTASK_STATE_PENDING),
            ],
            expected_subtasks: vec![
                st(6, "tidb4", &SUBTASK_STATE_PENDING),
                st(7, "tidb4", &SUBTASK_STATE_PENDING),
            ],
            ..TaskCase::default()
        },
        // task 4 require balance
        // used slots will be {tidb1: 16, tidb2: 16, tidb3: 16}
        TaskCase {
            required_slots: 8,
            subtasks: vec![st(8, "tidb1", &SUBTASK_STATE_PENDING)],
            expected_subtasks: vec![st(8, "tidb3", &SUBTASK_STATE_PENDING)],
            ..TaskCase::default()
        },
    ];
    let ctx = Context::background();

    let manager = crate::Manager::new(
        &ctx,
        None,
        Arc::clone(&mock_task_mgr) as Arc<dyn TaskManager>,
        "1",
        tidb_dxf::NODE_RESOURCE_FOR_TEST.clone(),
        Arc::new(crate::mock::MockServerInfo::new(&[])),
    );
    manager.slot_mgr().update_capacity(16);
    let node = |id: &str| ManagedNode {
        id: id.to_owned(),
        ..ManagedNode::default()
    };
    manager
        .node_mgr()
        .store_nodes(vec![node("tidb1"), node("tidb2"), node("tidb3")]);
    let b = Balancer::new(Param {
        task_mgr: Arc::clone(&mock_task_mgr) as Arc<dyn TaskManager>,
        node_mgr: Arc::clone(manager.node_mgr()),
        slot_mgr: Arc::clone(manager.slot_mgr()),
        server_id: String::new(),
        allocated_slots: false,
        node_res: None,
        task_runtime: None,
    });
    let mut schedulers = Vec::new();
    for (i, tc) in task_cases.iter().enumerate() {
        let task_id = i as i64 + 1;
        let sch = Arc::new(MockScheduler::new(task_of(TaskBase {
            id: task_id,
            required_slots: tc.required_slots,
            ..TaskBase::default()
        })));
        manager.add_scheduler_for_test(task_id, Arc::clone(&sch) as Arc<dyn Scheduler>);
        schedulers.push(sch);
    }
    assert_eq!(manager.get_schedulers().len(), 4);

    // fail fast if balance failed on some task
    schedulers[0]
        .ext
        .expect::<Result<Vec<String>, Error>>("GetEligibleInstances", Err(plain("mock error")));
    b.balance(&ctx, &manager);
    for sch in &schedulers {
        sch.ext.assert_satisfied();
    }
    mock_task_mgr.assert_satisfied();

    // A failed slot query stops this round without updating assignments.
    schedulers[0]
        .ext
        .expect::<Result<Vec<String>, Error>>("GetEligibleInstances", Ok(Vec::new()));
    mock_task_mgr.expect::<tidb_dxf_storage::Result<Vec<SubtaskBase>>>(
        "GetActiveSubtasks",
        Ok(task_cases[0].subtasks.clone()),
    );
    mock_task_mgr.expect::<tidb_dxf_storage::Result<HashMap<String, isize>>>(
        "GetUsedSlotsOnNodes",
        Err(StorageError::Other("mock slot query error".to_owned())),
    );
    b.balance(&ctx, &manager);
    mock_task_mgr.assert_satisfied();
    for sch in &schedulers {
        sch.ext.assert_satisfied();
    }
    assert_eq!(
        b.curr_used_slots(),
        slots(&[("tidb1", 0), ("tidb2", 0), ("tidb3", 0)])
    );

    // The next round reloads slots and balances all tasks.
    mock_task_mgr.expect::<tidb_dxf_storage::Result<HashMap<String, isize>>>(
        "GetUsedSlotsOnNodes",
        Ok(HashMap::new()),
    );
    for (i, c) in task_cases.iter().enumerate() {
        schedulers[i]
            .ext
            .expect::<Result<Vec<String>, Error>>("GetEligibleInstances", Ok(Vec::new()));
        mock_task_mgr.expect::<tidb_dxf_storage::Result<Vec<SubtaskBase>>>(
            "GetActiveSubtasks",
            Ok(c.subtasks.clone()),
        );
        if view(&c.subtasks) != view(&c.expected_subtasks) {
            mock_task_mgr.expect::<tidb_dxf_storage::Result<()>>("UpdateSubtasksExecIDs", Ok(()));
        }
    }
    b.balance(&ctx, &manager);
    assert_eq!(
        b.curr_used_slots(),
        slots(&[("tidb1", 16), ("tidb2", 16), ("tidb3", 16)])
    );
    mock_task_mgr.assert_satisfied();
    for sch in &schedulers {
        sch.ext.assert_satisfied();
    }
    for c in &mut task_cases {
        mock_task_mgr.apply_updated_exec_ids(&mut c.subtasks);
        assert_eq!(view(&c.subtasks), view(&c.expected_subtasks));
    }
}

/// Go `TestBalancerUpdateUsedNodes`.
#[test]
fn test_balancer_update_used_nodes() {
    let b = new_balancer(Arc::new(MockTaskManager::default()), SlotManager::new());
    b.update_used_nodes(
        &TaskBase {
            required_slots: 16,
            ..TaskBase::default()
        },
        &[
            st(1, "tidb1", &SUBTASK_STATE_RUNNING),
            st(2, "tidb1", &SUBTASK_STATE_PENDING),
        ],
    );
    assert_eq!(b.curr_used_slots(), slots(&[("tidb1", 16)]));
    b.update_used_nodes(
        &TaskBase {
            required_slots: 12,
            ..TaskBase::default()
        },
        &[
            st(3, "tidb1", &SUBTASK_STATE_RUNNING),
            st(4, "tidb2", &SUBTASK_STATE_PENDING),
            st(5, "tidb3", &SUBTASK_STATE_PENDING),
        ],
    );
    assert_eq!(
        b.curr_used_slots(),
        slots(&[("tidb1", 28), ("tidb2", 12), ("tidb3", 12)])
    );
}

/// Go `TestBalanceAvoidPreemptingRunningSubtasks`'s `balanceTask`.
struct BalanceTask {
    required_slots: isize,
    max_node_count: isize,
    subtasks: Vec<SubtaskBase>,
}

/// Go `TestBalanceAvoidPreemptingRunningSubtasks`'s `runBalanceWithTasks`:
/// balances the tasks once and applies the exec IDs it moved to them.
fn run_balance_with_tasks(
    capacity: isize,
    node_ids: &[&str],
    actual_used_slots: HashMap<String, isize>,
    tasks: &mut [BalanceTask],
) -> Balancer {
    let ctx = Context::background();
    let mock_task_mgr = Arc::new(MockTaskManager::default());
    let manager = crate::Manager::new(
        &ctx,
        None,
        Arc::clone(&mock_task_mgr) as Arc<dyn TaskManager>,
        "1",
        tidb_dxf::NODE_RESOURCE_FOR_TEST.clone(),
        Arc::new(crate::mock::MockServerInfo::new(&[])),
    );
    manager.slot_mgr().update_capacity(capacity);
    manager.node_mgr().store_nodes(
        node_ids
            .iter()
            .map(|id| ManagedNode {
                id: (*id).to_owned(),
                ..ManagedNode::default()
            })
            .collect(),
    );
    let b = Balancer::new(Param {
        task_mgr: Arc::clone(&mock_task_mgr) as Arc<dyn TaskManager>,
        node_mgr: Arc::clone(manager.node_mgr()),
        slot_mgr: Arc::clone(manager.slot_mgr()),
        server_id: String::new(),
        allocated_slots: false,
        node_res: None,
        task_runtime: None,
    });
    let mut schedulers = Vec::new();
    for (i, task) in tasks.iter().enumerate() {
        let task_id = i as i64 + 1;
        let sch = Arc::new(MockScheduler::new(task_of(TaskBase {
            id: task_id,
            required_slots: task.required_slots,
            max_node_count: task.max_node_count,
            ..TaskBase::default()
        })));
        sch.ext
            .expect::<Result<Vec<String>, Error>>("GetEligibleInstances", Ok(Vec::new()));
        manager.add_scheduler_for_test(task_id, Arc::clone(&sch) as Arc<dyn Scheduler>);
        mock_task_mgr.expect::<tidb_dxf_storage::Result<Vec<SubtaskBase>>>(
            "GetActiveSubtasks",
            Ok(task.subtasks.clone()),
        );
        schedulers.push(sch);
    }
    mock_task_mgr.expect::<tidb_dxf_storage::Result<HashMap<String, isize>>>(
        "GetUsedSlotsOnNodes",
        Ok(actual_used_slots),
    );
    for _ in 0..tasks.len() {
        mock_task_mgr.expect::<tidb_dxf_storage::Result<()>>("UpdateSubtasksExecIDs", Ok(()));
    }
    b.balance(&ctx, &manager);
    for sch in &schedulers {
        sch.ext.assert_satisfied();
    }
    for task in tasks.iter_mut() {
        mock_task_mgr.apply_updated_exec_ids(&mut task.subtasks);
    }
    b
}

/// Go `runBalance`: tasks of 3 slots and max node count 1 on nodes of 3
/// slots.
fn run_balance(
    node_ids: &[&str],
    actual_used_slots: HashMap<String, isize>,
    task_subtasks: Vec<Vec<SubtaskBase>>,
) -> (Balancer, Vec<BalanceTask>) {
    let mut tasks: Vec<BalanceTask> = task_subtasks
        .into_iter()
        .map(|subtasks| BalanceTask {
            required_slots: 3,
            max_node_count: 1,
            subtasks,
        })
        .collect();
    let b = run_balance_with_tasks(3, node_ids, actual_used_slots, &mut tasks);
    (b, tasks)
}

fn exec_ids(tasks: &[BalanceTask]) -> Vec<Vec<String>> {
    tasks
        .iter()
        .map(|task| task.subtasks.iter().map(|st| st.exec_id.clone()).collect())
        .collect()
}

/// Go `TestBalanceAvoidPreemptingRunningSubtasks` (e04f0af14ed).
#[test]
fn test_balance_avoid_preempting_running_subtasks() {
    let r = &SUBTASK_STATE_RUNNING;
    let p = &SUBTASK_STATE_PENDING;

    // move to idle node: n1 is full, n2 and n3 are running subtasks of lower
    // ranking tasks, n4 and n5 are idle.
    let (b, tasks) = run_balance(
        &["n1", "n2", "n3", "n4", "n5"],
        slots(&[("n1", 6), ("n2", 3), ("n3", 3)]),
        vec![
            vec![st(1, "n1", r)],
            vec![st(2, "n1", p)],
            vec![st(3, "n2", r)],
            vec![st(4, "n3", r)],
        ],
    );
    assert_eq!(
        exec_ids(&tasks),
        vec![strs(&["n1"]), strs(&["n4"]), strs(&["n2"]), strs(&["n3"])]
    );
    assert_eq!(
        b.actual_used_slots(),
        Some(slots(&[("n1", 3), ("n2", 3), ("n3", 3), ("n4", 3)]))
    );

    // retain existing pending subtask
    let (b, tasks) = run_balance(
        &["n1", "n2"],
        slots(&[("n1", 6)]),
        vec![vec![st(1, "n1", p)], vec![st(2, "n1", r)]],
    );
    assert_eq!(exec_ids(&tasks), vec![strs(&["n1"]), strs(&["n2"])]);
    assert_eq!(b.actual_used_slots(), Some(slots(&[("n1", 3), ("n2", 3)])));

    // preempt lower ranking task if no idle node
    let (b, tasks) = run_balance(
        &["n1", "n2"],
        slots(&[("n1", 6), ("n2", 3)]),
        vec![
            vec![st(1, "n1", r)],
            vec![st(2, "n1", p)],
            vec![st(3, "n2", r)],
        ],
    );
    // no node has enough slots for task 3, it's not balanced.
    assert_eq!(
        exec_ids(&tasks),
        vec![strs(&["n1"]), strs(&["n2"]), strs(&["n2"])]
    );
    assert_eq!(b.actual_used_slots(), Some(slots(&[("n1", 3), ("n2", 6)])));

    // partial slots update actualUsedSlots across relocations: capacity 8,
    // task 1 (8 slots) fills n1, task 4 (4 slots) runs on n2. Task 2 (4
    // slots) packs onto n2 without preempting task 4, raising
    // actualUsedSlots[n2] to 8. Task 3 (4 slots) still sees
    // currUsedSlots[n2]=4, so updated actualUsedSlots[n2]=8 steers task 3
    // onto idle n3 instead.
    let mut tasks = vec![
        BalanceTask {
            required_slots: 8,
            max_node_count: 1,
            subtasks: vec![st(1, "n1", r)],
        },
        BalanceTask {
            required_slots: 4,
            max_node_count: 1,
            subtasks: vec![st(2, "n1", p)],
        },
        BalanceTask {
            required_slots: 4,
            max_node_count: 1,
            subtasks: vec![st(3, "n1", p)],
        },
        BalanceTask {
            required_slots: 4,
            max_node_count: 1,
            subtasks: vec![st(4, "n2", r)],
        },
    ];
    let b = run_balance_with_tasks(
        8,
        &["n1", "n2", "n3", "n4"],
        slots(&[("n1", 16), ("n2", 4)]),
        &mut tasks,
    );
    assert_eq!(
        exec_ids(&tasks),
        vec![strs(&["n1"]), strs(&["n2"]), strs(&["n3"]), strs(&["n2"])]
    );
    assert_eq!(
        b.actual_used_slots(),
        Some(slots(&[("n1", 8), ("n2", 8), ("n3", 4)]))
    );

    // clamp stale actualUsedSlots on relocation: a stale snapshot that missed
    // task 2's newly inserted subtask on n1.
    let (b, tasks) = run_balance(
        &["n1", "n2"],
        HashMap::new(),
        vec![vec![st(1, "n1", r)], vec![st(2, "n1", p)]],
    );
    assert_eq!(exec_ids(&tasks), vec![strs(&["n1"]), strs(&["n2"])]);
    assert_eq!(b.actual_used_slots(), Some(slots(&[("n1", 0), ("n2", 3)])));

    // unbounded max node count avoids busy node
    let mut tasks = vec![
        BalanceTask {
            required_slots: 3,
            max_node_count: 0,
            subtasks: vec![st(1, "n1", r), st(2, "n1", p)],
        },
        BalanceTask {
            required_slots: 3,
            max_node_count: 1,
            subtasks: vec![st(3, "n2", r)],
        },
    ];
    let b = run_balance_with_tasks(
        3,
        &["n1", "n2", "n3"],
        slots(&[("n1", 3), ("n2", 3)]),
        &mut tasks,
    );
    assert_eq!(exec_ids(&tasks), vec![strs(&["n1", "n3"]), strs(&["n2"])]);
    assert_eq!(
        b.actual_used_slots(),
        Some(slots(&[("n1", 3), ("n2", 3), ("n3", 3)]))
    );

    // max node count 2 keeps existing node and picks idle node
    let mut tasks = vec![
        BalanceTask {
            required_slots: 3,
            max_node_count: 2,
            subtasks: vec![st(1, "n1", r), st(2, "n1", p)],
        },
        BalanceTask {
            required_slots: 3,
            max_node_count: 1,
            subtasks: vec![st(3, "n2", r)],
        },
    ];
    let b = run_balance_with_tasks(
        3,
        &["n1", "n2", "n3", "n4"],
        slots(&[("n1", 3), ("n2", 3)]),
        &mut tasks,
    );
    assert_eq!(exec_ids(&tasks), vec![strs(&["n1", "n3"]), strs(&["n2"])]);
    assert_eq!(
        b.actual_used_slots(),
        Some(slots(&[("n1", 3), ("n2", 3), ("n3", 3)]))
    );
}
