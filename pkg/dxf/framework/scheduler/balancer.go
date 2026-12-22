// Copyright 2023 PingCAP, Inc.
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

package scheduler

import (
	"context"
	"slices"
	"sort"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	llog "github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

var (
	// balanceCheckInterval is the interval to check whether we need to balance the subtasks.
	balanceCheckInterval = 3 * CheckTaskFinishedInterval
)

// balancer is used to balance subtasks on managed nodes
// it handles 2 cases:
//   - managed node scale in/out.
//   - nodes might run subtasks in different speed, the amount of data processed by subtasks varies, cause the subtasks are not balanced.
//
// we will try balance in task order, subtasks will be scheduled to the node with
// enough slots to run them, if there is no such node, we will skip balance for
// the task and try next one.
type balancer struct {
	Param
	logger *zap.Logger
	// a helper temporary map to record the used slots of each node during balance
	// to avoid passing it around.
	currUsedSlots map[string]int
	// Best-effort estimate of slots used by active subtasks of all tasks (including
	// lower-ranking ones) on each node. Loaded lazily once per balance round and
	// updated in memory on relocation; concurrent task activity can make it stale.
	actualUsedSlots map[string]int
}

func newBalancer(param Param) *balancer {
	logger := logutil.ErrVerboseLogger()
	if intest.EnableInternalCheck {
		logger = logger.With(zap.String("server-id", param.serverID))
	}
	return &balancer{
		Param:         param,
		logger:        logger,
		currUsedSlots: make(map[string]int),
	}
}

func (b *balancer) balanceLoop(ctx context.Context, sm *Manager) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(balanceCheckInterval):
		}
		b.balance(ctx, sm)
	}
}

func (b *balancer) balance(ctx context.Context, sm *Manager) {
	// we will use currUsedSlots to calculate adjusted eligible nodes during balance,
	// it's initial value depends on the managed nodes, to have a consistent view,
	// DO NOT call getNodes twice during 1 balance.
	managedNodes := b.nodeMgr.getNodes()
	b.currUsedSlots = make(map[string]int, len(managedNodes))
	for _, n := range managedNodes {
		b.currUsedSlots[n.ID] = 0
	}
	b.actualUsedSlots = nil

	schedulers := sm.getSchedulers()
	for _, sch := range schedulers {
		task := sch.GetTask()
		nodeIDs := filterByScope(managedNodes, task.TargetScope)
		if err := b.balanceSubtasks(ctx, sch, nodeIDs); err != nil {
			b.logger.Warn("failed to balance subtasks",
				zap.Int64("task-id", task.ID), zap.String("task-key", task.Key), llog.ShortError(err))
			return
		}
	}
}

func (b *balancer) liveRunningNodes(subtasks []*proto.SubtaskBase, eligibleNodes []string) map[string]bool {
	var nodes map[string]bool
	for _, st := range subtasks {
		_, alive := b.currUsedSlots[st.ExecID]
		// A stale task snapshot or missing registration is not proof of exit.
		writer := st.Type == proto.ImportInto && st.Step == proto.ImportStepWriteAndIngest
		if st.State == proto.SubtaskStateRunning && (storage.TracksImportAttempt(st.Type, st.Step) ||
			(alive && (writer || slices.Contains(eligibleNodes, st.ExecID)))) {
			if nodes == nil {
				nodes = make(map[string]bool)
			}
			nodes[st.ExecID] = true
		}
	}
	return nodes
}

func (b *balancer) balanceSubtasks(ctx context.Context, sch Scheduler, managedNodes []string) error {
	task := sch.GetTask()
	eligibleNodes, err := getEligibleNodes(ctx, sch, managedNodes)
	if err != nil {
		return err
	}
	if len(eligibleNodes) == 0 {
		return errors.New("no eligible nodes to balance subtasks")
	}
	return b.doBalanceSubtasks(ctx, task, eligibleNodes)
}

// orderAndFilterNodes sorts nodes in place and limits their number to MaxNodeCount.
// pinnedNodes holds live nodes running non-preemptible subtasks of this task;
// those outside nodes still count towards MaxNodeCount, and those inside nodes
// are kept first when excluding nodes, followed by nodes with more subtasks of
// this task, then those that need no preemption. Otherwise, prefer nodes that
// need no preemption. Ties keep their original order. Sorting alone does not
// move existing subtasks.
func (b *balancer) orderAndFilterNodes(
	task *proto.Task, nodes []string,
	subtasks []*proto.SubtaskBase,
	taskNodes map[string]struct{},
	pinnedNodes map[string]bool,
) []string {
	limit := task.MaxNodeCount
	if limit > 0 && len(pinnedNodes) > 0 {
		runningOutside := len(pinnedNodes)
		for _, node := range nodes {
			if pinnedNodes[node] {
				runningOutside--
			}
		}
		// Running nodes outside the candidate set still count towards MaxNodeCount.
		limit = max(0, limit-runningOutside)
	}
	limitNodeCnt := task.MaxNodeCount > 0 && len(nodes) > limit
	var subtaskCnts map[string]int
	if limitNodeCnt {
		subtaskCnts = make(map[string]int, len(nodes))
		for _, st := range subtasks {
			subtaskCnts[st.ExecID]++
		}
	}
	sort.SliceStable(nodes, func(i, j int) bool {
		if limitNodeCnt && pinnedNodes[nodes[i]] != pinnedNodes[nodes[j]] {
			return pinnedNodes[nodes[i]]
		}
		if limitNodeCnt && subtaskCnts[nodes[i]] != subtaskCnts[nodes[j]] {
			return subtaskCnts[nodes[i]] > subtaskCnts[nodes[j]]
		}
		return b.canRunWithoutPreempt(task, taskNodes, nodes[i]) &&
			!b.canRunWithoutPreempt(task, taskNodes, nodes[j])
	})
	if limitNodeCnt {
		return nodes[:limit]
	}
	return nodes
}

func (b *balancer) canRunWithoutPreempt(task *proto.Task, taskNodes map[string]struct{}, node string) bool {
	required := b.actualUsedSlots[node]
	if _, ok := taskNodes[node]; !ok {
		required += task.RequiredSlots
	}
	return required <= b.slotMgr.getCapacity()
}

func (b *balancer) updateActualUsedSlots(task *proto.Task, oldNodes, newNodes map[string]struct{}) {
	for node := range oldNodes {
		// Clamp if stale; nodes also in newNodes then keep max(actual, task.RequiredSlots).
		b.actualUsedSlots[node] = max(0, b.actualUsedSlots[node]-task.RequiredSlots)
	}
	for node := range newNodes {
		b.actualUsedSlots[node] += task.RequiredSlots
	}
}

func getNodesOfSubtasks(subtasks []*proto.SubtaskBase) map[string]struct{} {
	nodes := make(map[string]struct{}, len(subtasks))
	for _, st := range subtasks {
		nodes[st.ExecID] = struct{}{}
	}
	return nodes
}

func (b *balancer) doBalanceSubtasks(ctx context.Context, task *proto.Task, eligibleNodes []string) (err error) {
	subtasks, err := b.taskMgr.GetActiveSubtasks(ctx, task.ID)
	if err != nil {
		return err
	}
	if len(subtasks) == 0 {
		return nil
	}
	var runningNodes map[string]bool
	if task.ExtraParams.NonPreemptible {
		runningNodes = b.liveRunningNodes(subtasks, eligibleNodes)
	} else if task.Type == proto.ImportInto {
		runningNodes = b.liveRunningNodes(subtasks, nil)
	}
	addRunningUsedSlots := func() {
		for node := range runningNodes {
			if _, live := b.currUsedSlots[node]; live {
				b.currUsedSlots[node] += task.RequiredSlots
			}
		}
	}

	// balance subtasks only to nodes with enough slots, from the view of all
	// managed nodes, subtasks of task might not be balanced.
	adjustedNodes := filterNodesWithEnoughSlots(b.currUsedSlots, b.slotMgr.getCapacity(),
		eligibleNodes, task.RequiredSlots)
	failpoint.Inject("mockNoEnoughSlots", func(_ failpoint.Value) {
		adjustedNodes = []string{}
	})
	if len(adjustedNodes) == 0 {
		// no node has enough slots to run the subtasks, skip balance and charge
		// only protected running subtasks that keep running on live nodes.
		addRunningUsedSlots()
		return nil
	}
	if b.actualUsedSlots == nil {
		if b.actualUsedSlots, err = b.taskMgr.GetUsedSlotsOnNodes(ctx); err != nil {
			return err
		}
	}
	oldTaskNodes := getNodesOfSubtasks(subtasks)
	adjustedNodes = b.orderAndFilterNodes(task, adjustedNodes, subtasks, oldTaskNodes, runningNodes)
	if len(adjustedNodes) == 0 {
		// All MaxNodeCount slots are occupied by running subtasks on eligible live
		// nodes lacking free slots. Leave assignments alone and charge those nodes.
		addRunningUsedSlots()
		return nil
	}
	adjustedNodeMap := make(map[string]struct{}, len(adjustedNodes))
	for _, n := range adjustedNodes {
		adjustedNodeMap[n] = struct{}{}
	}

	defer func() {
		if err == nil {
			b.updateUsedNodes(&task.TaskBase, subtasks)
		}
	}()

	executorSubtasks := make(map[string][]*proto.SubtaskBase, len(adjustedNodes))
	executorPendingCnts := make(map[string]int, len(adjustedNodes))
	for _, node := range adjustedNodes {
		executorSubtasks[node] = make([]*proto.SubtaskBase, 0, len(subtasks)/len(adjustedNodes)+1)
	}
	balanceableCnt := len(subtasks)
	for _, subtask := range subtasks {
		if _, ok := adjustedNodeMap[subtask.ExecID]; !ok && runningNodes[subtask.ExecID] &&
			subtask.State == proto.SubtaskStateRunning {
			// Running subtasks can finish on an eligible live node even if it lacks free slots.
			balanceableCnt--
			continue
		}
		// put running subtask in the front of slice.
		// if subtask fail-over, it's possible that there are multiple running
		// subtasks for one task executor.
		if subtask.State == proto.SubtaskStateRunning {
			executorSubtasks[subtask.ExecID] = append([]*proto.SubtaskBase{subtask}, executorSubtasks[subtask.ExecID]...)
		} else {
			executorSubtasks[subtask.ExecID] = append(executorSubtasks[subtask.ExecID], subtask)
			executorPendingCnts[subtask.ExecID]++
		}
	}

	if balanceableCnt == 0 {
		return nil
	}
	averageSubtaskCnt := balanceableCnt / len(adjustedNodes)
	remainder := balanceableCnt - averageSubtaskCnt*len(adjustedNodes)
	subtasksNeedSchedule := make([]*proto.SubtaskBase, 0)
	executorWithOneMoreSubtask := make(map[string]struct{}, remainder)
	for node, sts := range executorSubtasks {
		if _, ok := adjustedNodeMap[node]; !ok {
			b.logger.Info("dead node or not have enough slots, schedule subtasks away",
				zap.Int64("task-id", task.ID),
				zap.String("task-key", task.Key),
				zap.String("node", node),
				zap.Int("slot-capacity", b.slotMgr.getCapacity()),
				zap.Int("used-slots", b.currUsedSlots[node]))
			// dead node or not have enough slots
			subtasksNeedSchedule = append(subtasksNeedSchedule, sts...)
			delete(executorSubtasks, node)
			continue
		}
		if remainder > 0 {
			// first remainder nodes will get 1 more subtask.
			if len(sts) >= averageSubtaskCnt+1 {
				needScheduleCnt := len(sts) - (averageSubtaskCnt + 1)
				// running subtasks are never balanced.
				needScheduleCnt = min(executorPendingCnts[node], needScheduleCnt)
				subtasksNeedSchedule = append(subtasksNeedSchedule, sts[len(sts)-needScheduleCnt:]...)
				executorSubtasks[node] = sts[:len(sts)-needScheduleCnt]

				executorWithOneMoreSubtask[node] = struct{}{}
				remainder--
			}
		} else if len(sts) > averageSubtaskCnt {
			// running subtasks are never balanced.
			cnt := min(executorPendingCnts[node], len(sts)-averageSubtaskCnt)
			subtasksNeedSchedule = append(subtasksNeedSchedule, sts[len(sts)-cnt:]...)
			executorSubtasks[node] = sts[:len(sts)-cnt]
		}
	}
	if len(subtasksNeedSchedule) == 0 {
		return nil
	}

	for i := 0; i < len(adjustedNodes) && remainder > 0; i++ {
		if _, ok := executorWithOneMoreSubtask[adjustedNodes[i]]; !ok {
			executorWithOneMoreSubtask[adjustedNodes[i]] = struct{}{}
			remainder--
		}
	}

	fillIdx := 0
	for _, node := range adjustedNodes {
		sts := executorSubtasks[node]
		targetSubtaskCnt := averageSubtaskCnt
		if _, ok := executorWithOneMoreSubtask[node]; ok {
			targetSubtaskCnt = averageSubtaskCnt + 1
		}
		for i := len(sts); i < targetSubtaskCnt && fillIdx < len(subtasksNeedSchedule); i++ {
			subtasksNeedSchedule[fillIdx].ExecID = node
			fillIdx++
		}
	}

	if err = b.taskMgr.UpdateSubtasksExecIDs(ctx, subtasksNeedSchedule); err != nil {
		return err
	}
	newTaskNodes := getNodesOfSubtasks(subtasks)
	b.updateActualUsedSlots(task, oldTaskNodes, newTaskNodes)
	b.logger.Info("balance subtasks", zap.Stringers("subtasks", subtasksNeedSchedule))
	return nil
}

func (b *balancer) updateUsedNodes(task *proto.TaskBase, subtasks []*proto.SubtaskBase) {
	used := make(map[string]int, len(b.currUsedSlots))
	// see slotManager.alloc in task executor.
	for _, st := range subtasks {
		if _, ok := used[st.ExecID]; !ok {
			used[st.ExecID] = task.RequiredSlots
		}
	}

	for node, slots := range used {
		b.currUsedSlots[node] += slots
	}
}
