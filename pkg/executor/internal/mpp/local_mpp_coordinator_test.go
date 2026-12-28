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

package mpp

import (
	"testing"

	mpppb "github.com/pingcap/kvproto/pkg/mpp"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/stretchr/testify/require"
)

func TestDispatchCancelRace(t *testing.T) {
	t.Run("cancel wins", func(t *testing.T) {
		coordinator := &localMppCoordinator{}
		task := &kv.MPPDispatchRequest{State: kv.MppTaskReady}

		// Hold the coordinator lock so the dispatch goroutine cannot inspect the
		// task until cancellation has changed its state.
		coordinator.mu.Lock()
		dispatchStarted := make(chan struct{})
		dispatchResult := make(chan bool, 1)
		go func() {
			close(dispatchStarted)
			dispatchResult <- coordinator.tryStartDispatch(task)
		}()
		<-dispatchStarted
		task.State = kv.MppTaskCancelled
		coordinator.mu.Unlock()

		require.False(t, <-dispatchResult)
		require.Equal(t, kv.MppTaskCancelled, task.State)
	})

	t.Run("dispatch wins", func(t *testing.T) {
		coordinator := &localMppCoordinator{}
		task := &kv.MPPDispatchRequest{State: kv.MppTaskReady}

		require.True(t, coordinator.tryStartDispatch(task))

		// cancelMppTasks takes the same lock and includes stores for tasks in the
		// running state before marking all tasks as cancelled.
		coordinator.mu.Lock()
		stateWhenCancelStarted := task.State
		task.State = kv.MppTaskCancelled
		coordinator.mu.Unlock()
		require.Equal(t, kv.MppTaskRunning, stateWhenCancelStarted)
	})
}

func TestNeedReportExecutionSummary(t *testing.T) {
	tableScan := &physicalop.PhysicalTableScan{}
	limit := &physicalop.PhysicalLimit{}
	passSender := &physicalop.PhysicalExchangeSender{
		ExchangeType: tipb.ExchangeType_PassThrough,
	}
	passSender.SetID(10)
	tableReader := &physicalop.PhysicalTableReader{}
	tableReader.SetTablePlanForTest(passSender)
	limitTIDB := &physicalop.PhysicalLimit{}
	limitTIDB.SetChildren(tableReader)
	passSender.SetChildren(limit)
	limit.SetChildren(tableScan)

	require.True(t, needReportExecutionSummary(limitTIDB, 10, false))
	require.False(t, needReportExecutionSummary(limitTIDB, 11, false))

	projection := &physicalop.PhysicalProjection{}
	projection.SetChildren(tableReader)
	require.False(t, needReportExecutionSummary(projection, 10, false))

	join := &physicalop.PhysicalHashJoin{}
	tableScan2 := &physicalop.PhysicalTableScan{}
	tableScan2.SetID(20)
	tableReader2 := &physicalop.PhysicalTableReader{}
	tableReader2.SetTablePlanForTest(tableScan2)
	join.SetChildren(tableReader2, projection)
	limitTIDB2 := &physicalop.PhysicalLimit{}
	limitTIDB2.SetChildren(join)
	require.True(t, needReportExecutionSummary(limitTIDB2, 10, false))

	// HashJoin with MPP TableReader as probe, but WITHOUT Limit above.
	// This matches the production case (empty build + canSkipProbe early close):
	// ReportMPPTaskStatus is NOT enabled today, so summary relies on the trailing
	// MPP packet which can be dropped when HashJoin closes after the first probe Next().
	hashJoinOnly := &physicalop.PhysicalHashJoin{}
	hashJoinOnly.SetChildren(tableReader2, tableReader)
	require.False(t, needReportExecutionSummary(hashJoinOnly, 10, false),
		"HashJoin without Limit should not enable ReportMPPTaskStatus today; "+
			"empty-build early close can therefore lose MPP execution summaries")
}

func mockTaskZoneInfoHelper(isRoot bool, taskZone string, tidbZone string, storeZoneMpp map[string]string, exchangeZoneInfo map[string][]string) taskZoneInfoHelper {
	allTiFlashStoreInfo := make(map[string]tiFlashStoreInfo, len(storeZoneMpp))
	for addr, zone := range storeZoneMpp {
		allTiFlashStoreInfo[addr] = tiFlashStoreInfo{zone: zone}
	}
	helper := taskZoneInfoHelper{
		tidbZone:            tidbZone,
		currentTaskZone:     taskZone,
		isRoot:              isRoot,
		allTiFlashStoreInfo: allTiFlashStoreInfo,
		exchangeZoneInfo:    exchangeZoneInfo,
	}
	return helper
}

func TestZoneHelperTryQuickFill(t *testing.T) {
	slots := 3
	allTiflashZoneInfo := make(map[string]string, slots)
	exchangeZoneInfo := make(map[string][]string, 2)
	helper := mockTaskZoneInfoHelper(false, "", "east", allTiflashZoneInfo, exchangeZoneInfo)
	exchangeSenderID := "ExchangeSender_1"
	sender := &tipb.Executor{
		ExecutorId: &exchangeSenderID,
		Tp:         tipb.ExecType_TypeExchangeSender,
		ExchangeSender: &tipb.ExchangeSender{
			UpstreamCteTaskMeta: nil,
		},
	}
	sameZoneFlags := make([]bool, 0, slots)
	quickFill := false
	// When task zone is empty, then the function returns true, and all sameZoneFlags are true
	quickFill, sameZoneFlags = helper.tryQuickFillWithUncertainZones(sender, slots, sameZoneFlags)
	require.True(t, quickFill)
	require.Equal(t, slots, len(sameZoneFlags))
	for i := range slots {
		require.True(t, sameZoneFlags[i])
	}

	// When task is root task, and executor is exchangeSender then the function compares tidbZone with currentTaskZone
	helper.isRoot = true
	helper.currentTaskZone = "west"
	slots = 1
	sameZoneFlags = make([]bool, 0, slots)
	quickFill, sameZoneFlags = helper.tryQuickFillWithUncertainZones(sender, slots, sameZoneFlags)
	require.True(t, quickFill)
	require.Equal(t, slots, len(sameZoneFlags))
	for i := range slots {
		require.False(t, sameZoneFlags[i])
	}

	helper.currentTaskZone = "east"
	sameZoneFlags = make([]bool, 0, slots)
	quickFill, sameZoneFlags = helper.tryQuickFillWithUncertainZones(sender, slots, sameZoneFlags)
	require.True(t, quickFill)
	require.Equal(t, slots, len(sameZoneFlags))
	for i := range slots {
		require.True(t, sameZoneFlags[i])
	}

	// When task is neither root exchange sender nor current task zone is empty, return false, and empty sameZoneFlags
	helper.isRoot = false
	helper.currentTaskZone = "west"
	slots = 3
	sameZoneFlags = make([]bool, 0, slots)
	quickFill, sameZoneFlags = helper.tryQuickFillWithUncertainZones(sender, slots, sameZoneFlags)
	require.False(t, quickFill)
	require.Equal(t, 0, len(sameZoneFlags))

	helper.isRoot = true
	helper.currentTaskZone = "west"
	slots = 3
	sameZoneFlags = make([]bool, 0, slots)
	exchangeReceiverID := "ExchangeReceiver_2"
	receiver := &tipb.Executor{
		ExecutorId: &exchangeReceiverID,
		Tp:         tipb.ExecType_TypeExchangeReceiver,
		ExchangeReceiver: &tipb.ExchangeReceiver{
			OriginalCtePrdocuerTaskMeta: nil,
		},
	}
	quickFill, sameZoneFlags = helper.tryQuickFillWithUncertainZones(receiver, slots, sameZoneFlags)
	require.False(t, quickFill)
	require.Equal(t, 0, len(sameZoneFlags))
}

func TestSetMPPEncodeTypeRespectsChunkRPCSetting(t *testing.T) {
	sctx := mock.NewContext()
	for _, enabled := range []bool{false, true} {
		sctx.GetSessionVars().EnableChunkRPC = enabled
		root := &tipb.DAGRequest{}
		setMPPEncodeType(sctx, root, true)
		if enabled {
			require.Equal(t, tipb.EncodeType_TypeChunk, root.EncodeType)
		} else {
			require.Equal(t, tipb.EncodeType_TypeDefault, root.EncodeType)
		}

		intermediate := &tipb.DAGRequest{}
		setMPPEncodeType(sctx, intermediate, false)
		require.Equal(t, tipb.EncodeType_TypeCHBlock, intermediate.EncodeType)
	}
}

func TestDispatchLocalCTECounts(t *testing.T) {
	sctx := mock.NewContext()
	coord := &localMppCoordinator{
		sessionCtx: sctx,
		is:         infoschema.MockInfoSchema(nil),
		reqMap:     make(map[int64]*mppRequestReport),
	}
	// A fragment can read one CTE while producing another. Both counts must
	// be refreshed when the same DAG is serialized for the next address.
	source := physicalop.PhysicalCTESource{IDForStorage: 1}.Init(sctx, nil, expression.NewSchema())
	sink := physicalop.PhysicalCTESink{IDForStorage: 2}.Init(sctx, nil)
	sink.SetChildren(source)
	sink.SetSelfTasks([]*kv.MPPTask{
		{ID: 1, Meta: &mpppb.TaskMeta{Address: "a"}},
		{ID: 2, Meta: &mpppb.TaskMeta{Address: "b"}},
	})
	counts := physicalop.CTECountsByAddress{
		"a": {1: {SinkNum: 1, SourceNum: 2}, 2: {SinkNum: 2, SourceNum: 1}},
		"b": {1: {SinkNum: 2, SourceNum: 1}, 2: {SinkNum: 1, SourceNum: 2}},
	}
	frag := &physicalop.Fragment{Sink: sink}
	require.NoError(t, coord.appendMPPDispatchReq(frag, nil, counts))
	require.Len(t, coord.mppReqs, 2)
	for _, req := range coord.mppReqs {
		var dag tipb.DAGRequest
		require.NoError(t, dag.Unmarshal(req.Data))
		local := counts[req.Meta.GetAddress()]
		out := dag.RootExecutor.CteSink
		require.Equal(t, local[2].SinkNum, out.CteSinkNum)
		require.Equal(t, local[2].SourceNum, out.CteSourceNum)
		in := out.Child.CteSource
		require.Equal(t, local[1].SinkNum, in.CteSinkNum)
		require.Equal(t, local[1].SourceNum, in.CteSourceNum)
	}

	// Missing counts must not silently turn into zeroes in a dispatch request.
	delete(counts["a"], 1)
	require.ErrorContains(t, coord.appendMPPDispatchReq(frag, nil, counts), "missing local counts for MPP shared CTE 1")
	require.Len(t, coord.mppReqs, 2)
}
