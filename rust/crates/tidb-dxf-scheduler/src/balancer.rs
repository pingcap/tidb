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

//! Go `balancer.go`.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::Duration;

use tidb_dxf::{SubtaskBase, Task, TaskBase, SUBTASK_STATE_RUNNING};
use tidb_gocontext::Context;
use tidb_log::{Field, Value};

use crate::interface::{Error, Param};
use crate::nodes::filter_by_scope;
use crate::scheduler::{get_eligible_nodes, plain};
use crate::scheduler_manager::Manager;
use crate::slots::filter_nodes_with_enough_slots;
use crate::Scheduler;

/// Go `balanceCheckInterval`: the interval of checking whether to balance
/// subtasks.
fn balance_check_interval() -> Duration {
    3 * crate::scheduler::check_task_finished_interval()
}

/// Go `balancer`: balances subtasks over the managed nodes, when nodes scale
/// in or out, and when nodes run their subtasks at different speeds or the
/// data of subtasks differs. Tasks are balanced in task order; subtasks go to
/// nodes with enough slots, and a task without such nodes is skipped.
pub(crate) struct Balancer {
    param: Param,
    logger: tidb_logutil::Logger,
    /// The used slots of each node during a balance, to avoid passing it
    /// around.
    curr_used_slots: Mutex<HashMap<String, isize>>,
    /// Go `actualUsedSlots`: best-effort estimate of slots used by active
    /// subtasks of all tasks (including lower-ranking ones) on each node.
    /// Loaded lazily once per balance round and updated in memory on
    /// relocation; concurrent task activity can make it stale.
    actual_used_slots: Mutex<Option<HashMap<String, isize>>>,
}

impl Balancer {
    /// Go `newBalancer`.
    pub(crate) fn new(param: Param) -> Self {
        let mut logger = tidb_logutil::err_verbose_logger();
        if tidb_intest::in_test() {
            logger =
                logger.with_fields(&[Field::new("server-id", Value::Str(param.server_id.clone()))]);
        }
        Self {
            param,
            logger,
            curr_used_slots: Mutex::new(HashMap::new()),
            actual_used_slots: Mutex::new(None),
        }
    }

    /// Go `balanceLoop`.
    pub(crate) fn balance_loop(&self, ctx: &Context, sm: &Manager) {
        loop {
            if ctx.sleep(balance_check_interval()) {
                return;
            }
            self.balance(ctx, sm);
        }
    }

    /// Go `balance`.
    pub(crate) fn balance(&self, ctx: &Context, sm: &Manager) {
        // we will use currUsedSlots to calculate adjusted eligible nodes during balance,
        // it's initial value depends on the managed nodes, to have a consistent view,
        // DO NOT call getNodes twice during 1 balance.
        let managed_nodes = self.param.node_mgr.get_nodes();
        *self
            .curr_used_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            managed_nodes.iter().map(|n| (n.id.clone(), 0)).collect();
        *self
            .actual_used_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;

        for sch in sm.get_schedulers() {
            let task = sch.get_task();
            let node_ids = filter_by_scope(&managed_nodes, &task.base.target_scope);
            if let Err(err) = self.balance_subtasks(ctx, sch.as_ref(), node_ids) {
                self.logger.warn(
                    "failed to balance subtasks",
                    &[
                        Field::new("task-id", Value::I64(task.base.id)),
                        Field::new("task-key", Value::Str(task.base.key.clone())),
                        Field::new("error", Value::Str(err.to_string())),
                    ],
                );
                return;
            }
        }
    }

    /// Go `liveRunningNodes` (9439cca2440).
    fn live_running_nodes(
        &self,
        subtasks: &[SubtaskBase],
        eligible_nodes: &[String],
    ) -> HashSet<String> {
        let curr_used_slots = self
            .curr_used_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        subtasks
            .iter()
            .filter(|st| {
                curr_used_slots.contains_key(&st.exec_id)
                    && st.state == SUBTASK_STATE_RUNNING
                    && eligible_nodes.contains(&st.exec_id)
            })
            .map(|st| st.exec_id.clone())
            .collect()
    }

    /// Go `balanceSubtasks`.
    pub(crate) fn balance_subtasks(
        &self,
        ctx: &Context,
        sch: &dyn Scheduler,
        managed_nodes: Vec<String>,
    ) -> Result<(), Error> {
        let task = sch.get_task();
        let eligible_nodes = get_eligible_nodes(ctx, sch, &task, managed_nodes)?;
        if eligible_nodes.is_empty() {
            return Err(plain("no eligible nodes to balance subtasks"));
        }
        self.do_balance_subtasks(ctx, &task, eligible_nodes)
    }

    /// Go `orderAndFilterNodes`: sorts nodes in place and limits their number
    /// to MaxNodeCount. `pinned_nodes` holds live nodes running
    /// non-preemptible subtasks of this task; those outside nodes still count
    /// towards MaxNodeCount, and those inside nodes are kept first when
    /// excluding nodes, followed by nodes with more subtasks of this task,
    /// then those that need no preemption. Otherwise, prefer nodes that need
    /// no preemption. Ties keep their original order. Sorting alone does not
    /// move existing subtasks.
    pub(crate) fn order_and_filter_nodes(
        &self,
        task: &Task,
        mut nodes: Vec<String>,
        subtasks: &[SubtaskBase],
        task_nodes: &HashSet<String>,
        pinned_nodes: &HashSet<String>,
    ) -> Vec<String> {
        let mut limit = task.base.max_node_count.max(0) as usize;
        if limit > 0 && !pinned_nodes.is_empty() {
            let running_outside = pinned_nodes.len()
                - nodes
                    .iter()
                    .filter(|node| pinned_nodes.contains(*node))
                    .count();
            // Running nodes outside the candidate set still count towards MaxNodeCount.
            limit = limit.saturating_sub(running_outside);
        }
        let limit_node_cnt = task.base.max_node_count > 0 && nodes.len() > limit;
        let mut subtask_cnts: HashMap<&str, usize> = HashMap::new();
        if limit_node_cnt {
            for st in subtasks {
                *subtask_cnts.entry(st.exec_id.as_str()).or_insert(0) += 1;
            }
        }
        let cnt = |node: &String| subtask_cnts.get(node.as_str()).copied().unwrap_or(0);
        let no_preempt: HashMap<String, bool> = nodes
            .iter()
            .map(|node| {
                (
                    node.clone(),
                    self.can_run_without_preempt(task, task_nodes, node),
                )
            })
            .collect();
        // Go `sort.SliceStable` with a less function; `sort_by` is stable.
        nodes.sort_by(|a, b| {
            let less = |i: &String, j: &String| {
                if limit_node_cnt && pinned_nodes.contains(i) != pinned_nodes.contains(j) {
                    return pinned_nodes.contains(i);
                }
                if limit_node_cnt && cnt(i) != cnt(j) {
                    return cnt(i) > cnt(j);
                }
                no_preempt[i] && !no_preempt[j]
            };
            if less(a, b) {
                std::cmp::Ordering::Less
            } else if less(b, a) {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Equal
            }
        });
        if limit_node_cnt {
            nodes.truncate(limit);
        }
        nodes
    }

    /// Go `canRunWithoutPreempt`.
    fn can_run_without_preempt(
        &self,
        task: &Task,
        task_nodes: &HashSet<String>,
        node: &str,
    ) -> bool {
        let actual = self
            .actual_used_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut required = actual
            .as_ref()
            .and_then(|slots| slots.get(node))
            .copied()
            .unwrap_or(0);
        if !task_nodes.contains(node) {
            required += task.base.required_slots;
        }
        required <= self.param.slot_mgr.get_capacity()
    }

    /// Go `updateActualUsedSlots`.
    fn update_actual_used_slots(
        &self,
        task: &Task,
        old_nodes: &HashSet<String>,
        new_nodes: &HashSet<String>,
    ) {
        let mut actual = self
            .actual_used_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let actual = actual.get_or_insert_with(HashMap::new);
        for node in old_nodes {
            // Clamp if stale; nodes also in newNodes then keep max(actual, task.RequiredSlots).
            let slots = actual.entry(node.clone()).or_insert(0);
            *slots = (*slots - task.base.required_slots).max(0);
        }
        for node in new_nodes {
            *actual.entry(node.clone()).or_insert(0) += task.base.required_slots;
        }
    }

    /// Go `doBalanceSubtasks`.
    pub(crate) fn do_balance_subtasks(
        &self,
        ctx: &tidb_gocontext::Context,
        task: &Task,
        eligible_nodes: Vec<String>,
    ) -> Result<(), Error> {
        let mut subtasks = self
            .param
            .task_mgr
            .get_active_subtasks(ctx, task.base.id)
            .map_err(|err| std::sync::Arc::new(err) as Error)?;
        if subtasks.is_empty() {
            return Ok(());
        }
        let running_nodes = if task.base.extra_params.non_preemptible {
            self.live_running_nodes(&subtasks, &eligible_nodes)
        } else {
            HashSet::new()
        };
        let add_running_used_slots = || {
            let mut curr_used_slots = self
                .curr_used_slots
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for node in &running_nodes {
                *curr_used_slots.entry(node.clone()).or_insert(0) += task.base.required_slots;
            }
        };

        // balance subtasks only to nodes with enough slots, from the view of all
        // managed nodes, subtasks of task might not be balanced.
        let curr_used_slots = self
            .curr_used_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let mut adjusted_nodes = filter_nodes_with_enough_slots(
            &curr_used_slots,
            self.param.slot_mgr.get_capacity(),
            &eligible_nodes,
            task.base.required_slots,
        );
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/dxf/framework/scheduler/mockNoEnoughSlots",
            |_| adjusted_nodes = Vec::new(),
        );
        if adjusted_nodes.is_empty() {
            // no node has enough slots to run the subtasks, skip balance and charge
            // only protected running subtasks that keep running on live nodes.
            add_running_used_slots();
            return Ok(());
        }
        {
            let mut actual = self
                .actual_used_slots
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if actual.is_none() {
                *actual = Some(
                    self.param
                        .task_mgr
                        .get_used_slots_on_nodes(ctx)
                        .map_err(|err| std::sync::Arc::new(err) as Error)?,
                );
            }
        }
        let old_task_nodes = get_nodes_of_subtasks(&subtasks);
        let adjusted_nodes = self.order_and_filter_nodes(
            task,
            adjusted_nodes,
            &subtasks,
            &old_task_nodes,
            &running_nodes,
        );
        if adjusted_nodes.is_empty() {
            // All MaxNodeCount slots are occupied by running subtasks on eligible live
            // nodes lacking free slots. Leave assignments alone and charge those nodes.
            add_running_used_slots();
            return Ok(());
        }
        let adjusted_node_map: HashSet<&String> = adjusted_nodes.iter().collect();
        // Go balances the subtasks through pointers, so the exec IDs it
        // rewrites are the subtasks' own, which updateUsedNodes then counts
        // (its deferred call on success); here the lists hold indexes into
        // `subtasks`.

        let mut executor_subtasks: HashMap<String, Vec<usize>> = adjusted_nodes
            .iter()
            .map(|node| {
                (
                    node.clone(),
                    Vec::with_capacity(subtasks.len() / adjusted_nodes.len() + 1),
                )
            })
            .collect();
        let mut executor_pending_cnts: HashMap<String, usize> =
            HashMap::with_capacity(adjusted_nodes.len());
        let mut balanceable_cnt = subtasks.len();
        for (idx, subtask) in subtasks.iter().enumerate() {
            if !adjusted_node_map.contains(&subtask.exec_id)
                && running_nodes.contains(&subtask.exec_id)
                && subtask.state == SUBTASK_STATE_RUNNING
            {
                // Running subtasks can finish on an eligible live node even if it lacks free slots.
                balanceable_cnt -= 1;
                continue;
            }
            // put running subtask in the front of slice.
            // if subtask fail-over, it's possible that there are multiple running
            // subtasks for one task executor.
            let sts = executor_subtasks
                .entry(subtask.exec_id.clone())
                .or_default();
            if subtask.state == SUBTASK_STATE_RUNNING {
                sts.insert(0, idx);
            } else {
                sts.push(idx);
                *executor_pending_cnts
                    .entry(subtask.exec_id.clone())
                    .or_insert(0) += 1;
            }
        }

        if balanceable_cnt == 0 {
            self.update_used_nodes(&task.base, &subtasks);
            return Ok(());
        }
        let average_subtask_cnt = balanceable_cnt / adjusted_nodes.len();
        let mut remainder = balanceable_cnt - average_subtask_cnt * adjusted_nodes.len();
        let mut subtasks_need_schedule: Vec<usize> = Vec::new();
        let mut executor_with_one_more_subtask: HashSet<String> = HashSet::with_capacity(remainder);
        let nodes: Vec<String> = executor_subtasks.keys().cloned().collect();
        for node in nodes {
            let sts = executor_subtasks.get(&node).expect("listed above").clone();
            if !adjusted_node_map.contains(&node) {
                self.logger.info(
                    "dead node or not have enough slots, schedule subtasks away",
                    &[
                        Field::new("task-id", Value::I64(task.base.id)),
                        Field::new("task-key", Value::Str(task.base.key.clone())),
                        Field::new("node", Value::Str(node.clone())),
                        Field::new(
                            "slot-capacity",
                            Value::I64(self.param.slot_mgr.get_capacity() as i64),
                        ),
                        Field::new(
                            "used-slots",
                            Value::I64(curr_used_slots.get(&node).copied().unwrap_or(0) as i64),
                        ),
                    ],
                );
                // dead node or not have enough slots
                subtasks_need_schedule.extend(sts);
                executor_subtasks.remove(&node);
                continue;
            }
            let pending = executor_pending_cnts.get(&node).copied().unwrap_or(0);
            if remainder > 0 {
                // first remainder nodes will get 1 more subtask.
                if sts.len() >= average_subtask_cnt + 1 {
                    let need_schedule_cnt = sts.len() - (average_subtask_cnt + 1);
                    // running subtasks are never balanced.
                    let need_schedule_cnt = pending.min(need_schedule_cnt);
                    subtasks_need_schedule.extend_from_slice(&sts[sts.len() - need_schedule_cnt..]);
                    executor_subtasks
                        .insert(node.clone(), sts[..sts.len() - need_schedule_cnt].to_vec());

                    executor_with_one_more_subtask.insert(node);
                    remainder -= 1;
                }
            } else if sts.len() > average_subtask_cnt {
                // running subtasks are never balanced.
                let cnt = pending.min(sts.len() - average_subtask_cnt);
                subtasks_need_schedule.extend_from_slice(&sts[sts.len() - cnt..]);
                executor_subtasks.insert(node, sts[..sts.len() - cnt].to_vec());
            }
        }
        if subtasks_need_schedule.is_empty() {
            self.update_used_nodes(&task.base, &subtasks);
            return Ok(());
        }

        for node in &adjusted_nodes {
            if remainder == 0 {
                break;
            }
            if executor_with_one_more_subtask.insert(node.clone()) {
                remainder -= 1;
            }
        }

        let mut fill_idx = 0;
        for node in &adjusted_nodes {
            let sts_len = executor_subtasks.get(node).map_or(0, Vec::len);
            let target_subtask_cnt = if executor_with_one_more_subtask.contains(node) {
                average_subtask_cnt + 1
            } else {
                average_subtask_cnt
            };
            let mut i = sts_len;
            while i < target_subtask_cnt && fill_idx < subtasks_need_schedule.len() {
                subtasks[subtasks_need_schedule[fill_idx]].exec_id = node.clone();
                fill_idx += 1;
                i += 1;
            }
        }

        let rescheduled: Vec<SubtaskBase> = subtasks_need_schedule
            .iter()
            .map(|idx| subtasks[*idx].clone())
            .collect();
        self.param
            .task_mgr
            .update_subtasks_exec_ids(ctx, &rescheduled)
            .map_err(|err| std::sync::Arc::new(err) as Error)?;
        let new_task_nodes = get_nodes_of_subtasks(&subtasks);
        self.update_actual_used_slots(task, &old_task_nodes, &new_task_nodes);
        self.logger.info(
            "balance subtasks",
            &[Field::new(
                "subtasks",
                Value::Str(format!(
                    "{:?}",
                    rescheduled
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                )),
            )],
        );
        self.update_used_nodes(&task.base, &subtasks);
        Ok(())
    }

    /// Go `updateUsedNodes`: see the task executor's `slotManager.alloc`.
    pub(crate) fn update_used_nodes(&self, task: &TaskBase, subtasks: &[SubtaskBase]) {
        let mut used: HashMap<&str, isize> = HashMap::new();
        for st in subtasks {
            used.entry(st.exec_id.as_str())
                .or_insert(task.required_slots);
        }

        let mut curr_used_slots = self
            .curr_used_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (node, slots) in used {
            *curr_used_slots.entry(node.to_owned()).or_insert(0) += slots;
        }
    }

    #[cfg(test)]
    pub(crate) fn curr_used_slots(&self) -> HashMap<String, isize> {
        self.curr_used_slots.lock().unwrap().clone()
    }

    #[cfg(test)]
    pub(crate) fn set_curr_used_slots(&self, slots: HashMap<String, isize>) {
        *self.curr_used_slots.lock().unwrap() = slots;
    }

    #[cfg(test)]
    pub(crate) fn actual_used_slots(&self) -> Option<HashMap<String, isize>> {
        self.actual_used_slots.lock().unwrap().clone()
    }
}

/// Go `getNodesOfSubtasks`.
fn get_nodes_of_subtasks(subtasks: &[SubtaskBase]) -> HashSet<String> {
    subtasks.iter().map(|st| st.exec_id.clone()).collect()
}

#[cfg(test)]
#[path = "balancer_tests.rs"]
mod tests;
