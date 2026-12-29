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

//! Go `scheduler.go`.

use std::collections::HashMap;
use std::error::Error as StdError;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Weak};

use tidb_dxf::{Modification, Step, Task, TaskBase, AUTO_ANALYZE_STEP_RUN, STEP_DONE, STEP_INIT};
use tidb_dxf_scheduler::{BaseScheduler, Error, Extension, Param, Scheduler};
use tidb_dxf_storage::TaskHandle;
use tidb_gocontext::Context;
use tidb_goruntime::sync::Mutex;

/// Go `placements`: remembers the node that each new task got, until the
/// subtask of that task is in the storage. The used slots come from the
/// stored subtasks, so a task that reads them in that time would not see the
/// new task and could take the same node.
#[derive(Default)]
pub(crate) struct Placements {
    nodes: Mutex<HashMap<i64, String>>,
}

/// Go `placed`: the placements of all schedulers of this process.
/// `get_eligible_instances` adds the entry of a task, and `on_tick`,
/// `on_done` or `close` removes it.
pub(crate) static PLACED: LazyLock<Placements> = LazyLock::new(Placements::default);

impl Placements {
    /// Go `placements.place`: the nodes for the task, fewest used slots
    /// first; the first is recorded as the place of the task. Each place of
    /// another task counts as one used slot: a task asks for one.
    pub(crate) fn place(&self, task_id: i64, nodes: &[String], used_slots: &HashMap<String, isize>) -> Vec<String> {
        let mut placed = self.nodes.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        // A task that is placed again must not count its own earlier place.
        placed.remove(&task_id);
        let mut used: HashMap<String, isize> =
            nodes.iter().map(|node| (node.clone(), used_slots.get(node).copied().unwrap_or(0))).collect();
        for node in placed.values() {
            *used.entry(node.clone()).or_default() += 1;
        }
        let ordered = order_by_used_slots(nodes, &used, task_id);
        placed.insert(task_id, ordered[0].clone());
        ordered
    }

    /// The number of tasks that hold a place (Go's test export `PlacedTasks`).
    pub(crate) fn len(&self) -> usize {
        self.nodes.lock().unwrap_or_else(std::sync::PoisonError::into_inner).len()
    }

    /// Go `placements.release`.
    pub(crate) fn release(&self, task_id: i64) {
        self.nodes.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&task_id);
    }
}

/// Go `schedulerImpl`.
pub(crate) struct SchedulerImpl {
    base: BaseScheduler,
    /// Set by `close`. The balancer can still call `get_eligible_instances`
    /// after that, and a place taken then would stay for ever, because no
    /// later call releases it.
    closed: AtomicBool,
    /// The scheduler itself, which `Init` makes the base's extension (Go's
    /// `s.BaseScheduler.Extension = s`).
    this: Weak<SchedulerImpl>,
}

/// Go `newScheduler`.
pub(crate) fn new_scheduler(ctx: &Context, task: Task, param: Param) -> Arc<SchedulerImpl> {
    Arc::new_cyclic(|this| SchedulerImpl {
        base: BaseScheduler::new(ctx, task, param),
        closed: AtomicBool::new(false),
        this: this.clone(),
    })
}

impl Scheduler for SchedulerImpl {
    fn init(&self) -> Result<(), Error> {
        self.base.set_extension(self.this.clone());
        self.base.init()
    }
    fn schedule_task(&self) {
        self.base.schedule_task();
    }
    /// Releases the place of the task when the scheduler stops before the
    /// task is done, e.g. when this node is no longer the DXF owner.
    fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        PLACED.release(self.base.get_task().base.id);
        self.base.close();
    }
    fn get_task(&self) -> Arc<Task> {
        self.base.get_task()
    }
}

impl Extension for SchedulerImpl {
    /// Releases the place of the task. It is called once the subtask exists,
    /// and from then on the used slots in the storage count it.
    fn on_tick(&self, _: &Context, task: &Task) {
        PLACED.release(task.base.id);
    }

    /// Generates the only subtask, which carries the task meta as is.
    fn on_next_subtasks_batch(
        &self,
        _: &Context,
        _: &dyn TaskHandle,
        task: &mut Task,
        _: usize,
        _: Step,
    ) -> Result<Vec<Vec<u8>>, Error> {
        Ok(vec![task.meta.clone()])
    }

    /// Releases the place of the task: a subtask that ends within a tick
    /// never reaches `on_tick`.
    fn on_done(&self, _: &Context, _: &dyn TaskHandle, task: &mut Task) -> Result<(), Error> {
        PLACED.release(task.base.id);
        Ok(())
    }

    /// The nodes of the target scope, fewest used slots first. The framework
    /// runs this one-node task on the first node. With none, it uses the
    /// nodes sorted by host.
    fn get_eligible_instances(&self, ctx: &Context, task: &Task) -> Result<Vec<String>, Error> {
        let nodes = self.base.get_nodes_in_scope();
        if nodes.is_empty() {
            return Ok(Vec::new());
        }
        let used_slots = match self.base.get_task_mgr().get_used_slots_on_nodes(ctx) {
            Ok(used_slots) => used_slots,
            Err(error) => {
                self.base.get_logger().warn(
                    "get used slots on nodes failed, place auto analyze task by host order",
                    &[tidb_logutil::zap_error(error)],
                );
                return Ok(Vec::new());
            }
        };
        if task.base.step != STEP_INIT {
            // The subtask exists and usedSlots counts it. Only the balancer asks for such a task,
            // to move the subtask away from a lost node.
            return Ok(order_by_used_slots(&nodes, &used_slots, task.base.id));
        }
        let ordered = PLACED.place(task.base.id, &nodes, &used_slots);
        // After `close`, no callback releases this place, so release it here. `close` sets closed
        // before its own release: if this check misses the flag, that release comes later.
        if self.closed.load(Ordering::SeqCst) {
            PLACED.release(task.base.id);
        }
        Ok(ordered)
    }

    /// The priority queue of the stats owner analyzes the table again later
    /// if the task fails.
    fn is_retryable_err(&self, _: &(dyn StdError + 'static)) -> bool {
        false
    }

    fn get_next_step(&self, task: &TaskBase) -> Step {
        if task.step == STEP_INIT {
            AUTO_ANALYZE_STEP_RUN
        } else {
            STEP_DONE
        }
    }

    fn on_prepare(&self, _: &Context, _: &dyn TaskHandle, _: &mut Task) -> Result<(), Error> {
        Ok(())
    }

    /// The task meta is never modified.
    fn modify_meta(&self, old_meta: &[u8], _: &[Modification]) -> Result<Vec<u8>, Error> {
        Ok(old_meta.to_vec())
    }
}

/// Go `orderByUsedSlots`: the nodes sorted by used slots, fewest first;
/// `nodes` must not be empty. Nodes with equal used slots rotate by the task
/// ID, so that tasks do not all prefer the first one.
pub(crate) fn order_by_used_slots(nodes: &[String], used_slots: &HashMap<String, isize>, task_id: i64) -> Vec<String> {
    // Rotate the list by the task ID, then sort it by used slots. The sort is stable, so nodes with
    // equal used slots keep the rotated order.
    let mut ordered = nodes.to_vec();
    ordered.rotate_left((task_id % nodes.len() as i64) as usize);
    ordered.sort_by_key(|node| used_slots.get(node).copied().unwrap_or(0));
    ordered
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nodes(names: &[&str]) -> Vec<String> {
        names.iter().map(ToString::to_string).collect()
    }

    fn slots(used: &[(&str, isize)]) -> HashMap<String, isize> {
        used.iter().map(|(node, used)| ((*node).to_owned(), *used)).collect()
    }

    /// Go `TestAutoAnalyzeThroughDXF`'s placement part. The storage shows the
    /// same used slots to all four tasks. Each task also counts the places of
    /// the tasks before it, so the tasks spread over the nodes. Without that,
    /// all would go to b.
    #[test]
    fn placed_tasks_spread_over_the_nodes() {
        let placed = Placements::default();
        let all = nodes(&["a", "b"]);
        let used = slots(&[("a", 1)]);
        let first_nodes: Vec<String> = (1..=4).map(|task_id| placed.place(task_id, &all, &used).remove(0)).collect();
        assert_eq!(first_nodes, ["b", "a", "b", "a"]);
        // A task that is placed again does not count its own place.
        assert_eq!(placed.place(4, &all, &used), ["a", "b"]);
        // A released place no longer counts.
        for task_id in 1..=4 {
            placed.release(task_id);
        }
        assert_eq!(placed.len(), 0);
    }

    /// The statement goes to the node with the fewest used slots. With equal
    /// used slots, tasks with consecutive IDs start at consecutive nodes.
    #[test]
    fn nodes_are_ordered_by_used_slots() {
        let all = nodes(&["a", "b", "c"]);
        assert_eq!(order_by_used_slots(&all, &slots(&[]), 3), ["a", "b", "c"]);
        assert_eq!(order_by_used_slots(&all, &slots(&[]), 4), ["b", "c", "a"]);
        // Only the nodes with equal used slots rotate. A node without an entry, as b, has zero used
        // slots, and an entry of a node outside the list, as other-scope, is ignored.
        let all = nodes(&["a", "b", "c", "d"]);
        let used = slots(&[("a", 3), ("c", 5), ("d", 0), ("other-scope", 1)]);
        assert_eq!(order_by_used_slots(&all, &used, 4), ["b", "d", "a", "c"]);
        assert_eq!(order_by_used_slots(&all, &used, 7), ["d", "b", "a", "c"]);
    }
}
