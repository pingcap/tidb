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

package gcworker

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/domain/affinity"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/session/sessionapi"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikvrpc"
	pdhttp "github.com/tikv/pd/client/http"
)

type gcAffinityMockPDClient struct {
	pdhttp.Client
	mu             sync.Mutex
	groups         map[string]*pdhttp.AffinityGroupState
	deleteErr      error
	deleteCalls    int
	deletedBatches [][]string
}

func newGCAffinityMockPDClient() *gcAffinityMockPDClient {
	return &gcAffinityMockPDClient{
		groups: make(map[string]*pdhttp.AffinityGroupState),
	}
}

func (c *gcAffinityMockPDClient) CreateAffinityGroups(_ context.Context, groups map[string][]pdhttp.AffinityGroupKeyRange, _ ...pdhttp.CreateAffinityGroupsOption) (map[string]*pdhttp.AffinityGroupState, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	res := make(map[string]*pdhttp.AffinityGroupState, len(groups))
	for id, ranges := range groups {
		st := &pdhttp.AffinityGroupState{
			AffinityGroup: pdhttp.AffinityGroup{ID: id},
			RangeCount:    len(ranges),
		}
		c.groups[id] = st
		copied := *st
		res[id] = &copied
	}
	return res, nil
}

func (c *gcAffinityMockPDClient) BatchDeleteAffinityGroups(_ context.Context, ids []string, _ bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deleteCalls++
	c.deletedBatches = append(c.deletedBatches, slices.Clone(ids))
	if c.deleteErr != nil {
		return c.deleteErr
	}
	for _, id := range ids {
		delete(c.groups, id)
	}
	return nil
}

func (c *gcAffinityMockPDClient) GetAffinityGroups(_ context.Context, ids []string) (map[string]*pdhttp.AffinityGroupState, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	res := make(map[string]*pdhttp.AffinityGroupState, len(ids))
	for _, id := range ids {
		if st, ok := c.groups[id]; ok {
			copied := *st
			res[id] = &copied
		}
	}
	return res, nil
}

func (c *gcAffinityMockPDClient) GetAllAffinityGroups(_ context.Context) (map[string]*pdhttp.AffinityGroupState, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	res := make(map[string]*pdhttp.AffinityGroupState, len(c.groups))
	for id, st := range c.groups {
		copied := *st
		res[id] = &copied
	}
	return res, nil
}

func (c *gcAffinityMockPDClient) seed(ids ...string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, id := range ids {
		c.groups[id] = &pdhttp.AffinityGroupState{AffinityGroup: pdhttp.AffinityGroup{ID: id}}
	}
}

func (c *gcAffinityMockPDClient) has(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.groups[id]
	return ok
}

func encodeDecodeJob(t *testing.T, j *model.Job) *model.Job {
	t.Helper()
	b, err := j.Encode(true)
	require.NoError(t, err)
	out := &model.Job{}
	require.NoError(t, out.Decode(b))
	return out
}

// decodeStoredJob round-trips j with its existing RawArgs, as a history job
// read back from storage.
func decodeStoredJob(t *testing.T, j *model.Job) *model.Job {
	t.Helper()
	b, err := j.Encode(false)
	require.NoError(t, err)
	out := &model.Job{}
	require.NoError(t, out.Decode(b))
	return out
}

func mustExecSQL(t *testing.T, se sessionapi.Session, sql string) {
	t.Helper()
	rs, err := se.Execute(gcContext(), sql)
	require.NoError(t, err, "sql=%s", sql)
	for _, r := range rs {
		if r != nil {
			require.NoError(t, r.Close())
		}
	}
}

func TestDoGCAffinityGroups(t *testing.T) {
	s := createGCWorkerSuite(t)
	cli := newGCAffinityMockPDClient()
	affinity.InitManager(cli)
	t.Cleanup(func() { affinity.InitManager(nil) })

	se := createSession(s.store)
	defer se.Close()

	var currentJob *model.Job
	require.NoError(t, failpoint.EnableCall("github.com/pingcap/tidb/pkg/store/gcworker/mockGCAffinityHistoryJob", func(_ int64, dst **model.Job) {
		*dst = currentJob
	}))
	t.Cleanup(func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/store/gcworker/mockGCAffinityHistoryJob"))
	})

	codec := s.store.GetCodec()
	tableAff := &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable}
	partAff := &model.TableAffinityInfo{Level: ast.TableAffinityLevelPartition}

	t.Run("non-affinity table makes zero PD calls", func(t *testing.T) {
		j := &model.Job{Version: model.JobVersion2, ID: 101, Type: model.ActionDropTable, TableID: 10, BinlogInfo: &model.HistoryInfo{}}
		j.FinishTableJob(model.JobStateDone, model.StateNone, 1, &model.TableInfo{ID: 10})
		j.FillFinishedArgs(&model.DropTableArgs{OldPartitionIDs: []int64{11}})
		currentJob = encodeDecodeJob(t, j)

		var cache sync.Map
		require.NoError(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: 101, ElementID: 1}, &cache))
		require.Zero(t, cli.deleteCalls)
		_, cached := cache.Load(int64(101))
		require.True(t, cached)
	})

	t.Run("drop table and concurrent dedup by jobID", func(t *testing.T) {
		g1 := ddl.GetPartitionAffinityGroupID(codec, 20, 21)
		g2 := ddl.GetPartitionAffinityGroupID(codec, 20, 22)
		cli.seed(g1, g2)
		j := &model.Job{Version: model.JobVersion2, ID: 102, Type: model.ActionDropTable, TableID: 20, BinlogInfo: &model.HistoryInfo{}}
		j.FinishTableJob(model.JobStateDone, model.StateNone, 1, &model.TableInfo{ID: 20, Affinity: partAff})
		j.FillFinishedArgs(&model.DropTableArgs{OldPartitionIDs: []int64{21, 22}})
		currentJob = encodeDecodeJob(t, j)

		var cache sync.Map
		beforeCalls := cli.deleteCalls
		const workers = 8
		startCh := make(chan struct{})
		var wg sync.WaitGroup
		errs := make([]error, workers)
		for i := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-startCh
				errs[idx] = s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: 102, ElementID: int64(idx + 1)}, &cache)
			}(i)
		}
		close(startCh)
		wg.Wait()
		for _, err := range errs {
			require.NoError(t, err)
		}
		require.Equal(t, beforeCalls+1, cli.deleteCalls)
		require.False(t, cli.has(g1))
		require.False(t, cli.has(g2))
	})

	t.Run("drop schema batches over 100 groups", func(t *testing.T) {
		ids := make([]string, 0, 125)
		droppedTableIDs := make([]int64, 0, 125)
		for i := 1; i <= 125; i++ {
			tid := int64(5000 + i)
			id := ddl.GetTableAffinityGroupID(codec, tid)
			ids = append(ids, id)
			droppedTableIDs = append(droppedTableIDs, tid)
			cli.seed(id)
		}
		j := &model.Job{Version: model.JobVersion2, ID: 103, Type: model.ActionDropSchema, State: model.JobStateDone}
		j.FillFinishedArgs(&model.DropSchemaArgs{
			AllDroppedTableIDs: droppedTableIDs,
		})
		currentJob = encodeDecodeJob(t, j)

		beforeCalls := cli.deleteCalls
		beforeBatches := len(cli.deletedBatches)
		var cache sync.Map
		require.NoError(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: 103, ElementID: 1}, &cache))
		require.Equal(t, beforeCalls+2, cli.deleteCalls)
		require.Len(t, cli.deletedBatches[beforeBatches], 100)
		require.Len(t, cli.deletedBatches[beforeBatches+1], 25)
		for _, id := range ids {
			require.False(t, cli.has(id))
		}
	})

	t.Run("truncate table, truncate partition, and mview cutover", func(t *testing.T) {
		gTrunc := ddl.GetTableAffinityGroupID(codec, 30)
		gTruncPart := ddl.GetPartitionAffinityGroupID(codec, 31, 32)
		gMV := ddl.GetTableAffinityGroupID(codec, 33)
		cases := []struct {
			jobID int64
			job   *model.Job
			id    string
		}{
			{
				jobID: 104,
				id:    gTrunc,
				job: func() *model.Job {
					j := &model.Job{Version: model.JobVersion2, ID: 104, Type: model.ActionTruncateTable, TableID: 30, BinlogInfo: &model.HistoryInfo{}}
					j.FinishTableJob(model.JobStateDone, model.StatePublic, 1, &model.TableInfo{ID: 300, Affinity: tableAff})
					j.FillFinishedArgs(&model.TruncateTableArgs{})
					return j
				}(),
			},
			{
				jobID: 105,
				id:    gTruncPart,
				job: func() *model.Job {
					j := &model.Job{Version: model.JobVersion2, ID: 105, Type: model.ActionTruncateTablePartition, TableID: 31, BinlogInfo: &model.HistoryInfo{}}
					j.FinishTableJob(model.JobStateDone, model.StateNone, 1, &model.TableInfo{ID: 31, Affinity: partAff})
					j.FillFinishedArgs(&model.TruncateTableArgs{OldPartitionIDs: []int64{32}})
					return j
				}(),
			},
			{
				jobID: 106,
				id:    gMV,
				job: func() *model.Job {
					j := &model.Job{Version: model.JobVersion2, ID: 106, Type: model.ActionMViewRefreshOutOfPlaceCutover, TableID: 33, State: model.JobStateDone}
					j.FillArgs(&model.RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs{
						OldMViewID:          33,
						ShadowTableID:       34,
						BuildReadTSO:        1,
						OldMViewHasAffinity: true,
					})
					return j
				}(),
			},
		}
		for _, tc := range cases {
			cli.seed(tc.id)
			currentJob = encodeDecodeJob(t, tc.job)
			var cache sync.Map
			require.NoError(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: tc.jobID, ElementID: 1}, &cache))
			require.False(t, cli.has(tc.id))
		}
	})

	t.Run("transient PD error deduplicates within round and retries next round", func(t *testing.T) {
		g40 := ddl.GetTableAffinityGroupID(codec, 40)
		cli.seed(g40)
		j := &model.Job{Version: model.JobVersion2, ID: 107, Type: model.ActionDropTable, TableID: 40, BinlogInfo: &model.HistoryInfo{}}
		j.FinishTableJob(model.JobStateDone, model.StateNone, 1, &model.TableInfo{ID: 40, Affinity: tableAff})
		j.FillFinishedArgs(&model.DropTableArgs{})
		currentJob = encodeDecodeJob(t, j)

		cli.mu.Lock()
		cli.deleteErr = fmt.Errorf("request pd http api failed with status: '503 Service Unavailable', body: 'busy'")
		beforeCalls := cli.deleteCalls
		cli.mu.Unlock()
		var sameRoundCache sync.Map
		err := s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: 107, ElementID: 1}, &sameRoundCache)
		require.Error(t, err)
		v, loaded := sameRoundCache.Load(int64(107))
		require.True(t, loaded)
		require.True(t, v.(*gcAffinityJobState).tried)
		require.Error(t, v.(*gcAffinityJobState).err)
		require.True(t, cli.has(g40))

		// Second range of the same JobID in the same deleteRanges round must reuse
		// the cached failure without issuing another PD call.
		err2 := s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: 107, ElementID: 2}, &sameRoundCache)
		require.Error(t, err2)
		cli.mu.Lock()
		require.Equal(t, beforeCalls+1, cli.deleteCalls)
		cli.mu.Unlock()

		// Next GC round uses a fresh per-round cache and succeeds after PD recovers.
		cli.mu.Lock()
		cli.deleteErr = nil
		cli.mu.Unlock()
		var nextRoundCache sync.Map
		require.NoError(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: 107, ElementID: 1}, &nextRoundCache))
		v, loaded = nextRoundCache.Load(int64(107))
		require.True(t, loaded)
		require.True(t, v.(*gcAffinityJobState).tried)
		require.NoError(t, v.(*gcAffinityJobState).err)
		require.False(t, cli.has(g40))
	})

	t.Run("unsupported old PD 404 returns nil and does not block GC", func(t *testing.T) {
		g41 := ddl.GetTableAffinityGroupID(codec, 41)
		cli.seed(g41)
		j := &model.Job{Version: model.JobVersion2, ID: 108, Type: model.ActionDropTable, TableID: 41, BinlogInfo: &model.HistoryInfo{}}
		j.FinishTableJob(model.JobStateDone, model.StateNone, 1, &model.TableInfo{ID: 41, Affinity: tableAff})
		j.FillFinishedArgs(&model.DropTableArgs{})
		currentJob = encodeDecodeJob(t, j)

		cli.mu.Lock()
		cli.deleteErr = fmt.Errorf("request pd http api failed with status: '%d %s', body: '404 page not found'", http.StatusNotFound, http.StatusText(http.StatusNotFound))
		cli.mu.Unlock()
		t.Cleanup(func() {
			cli.mu.Lock()
			cli.deleteErr = nil
			cli.mu.Unlock()
		})
		var cache sync.Map
		require.NoError(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: 108, ElementID: 1}, &cache))
		v, cached := cache.Load(int64(108))
		require.True(t, cached)
		require.True(t, v.(*gcAffinityJobState).tried)
		require.NoError(t, v.(*gcAffinityJobState).err)
	})

	t.Run("legacy #73720 cutover V1 slot 12 compatibility", func(t *testing.T) {
		oldMVID := int64(3301)
		shadowID := int64(3302)
		oldMLogID := int64(3303)
		oldMVGroup := ddl.GetTableAffinityGroupID(s.store.GetCodec(), oldMVID)
		shadowGroup := ddl.GetTableAffinityGroupID(s.store.GetCodec(), shadowID)
		oldMLogGroup := ddl.GetTableAffinityGroupID(s.store.GetCodec(), oldMLogID)

		// Case 1: #73720 V1 12-slot job with OldMViewHasAffinity=true and empty OldAffinityGroupIDs.
		// Transient PD 503 fails and preserves group; next round deletes ONLY oldMVGroup while
		// preserving shadowGroup and oldMLogGroup (cannot be inferred from OldMViewHasAffinity).
		cli.seed(oldMVGroup, shadowGroup, oldMLogGroup)
		legacyTrue := &model.Job{
			Version: model.JobVersion1,
			ID:      109,
			Type:    model.ActionMViewRefreshOutOfPlaceCutover,
			State:   model.JobStateDone,
			TableID: oldMVID,
		}
		// Fixed payloads in the #73720 12-slot layout keep this test independent
		// of the current encoder, which omits slot 12 when it is false.
		legacyTrue.RawArgs = []byte(fmt.Sprintf(`[%d,%d,1,0,false,null,false,null,null,%d,0,true]`, oldMVID, shadowID, oldMLogID))
		currentJob = decodeStoredJob(t, legacyTrue)

		cli.mu.Lock()
		cli.deleteErr = fmt.Errorf("request pd http api failed with status: '503 Service Unavailable', body: 'busy'")
		cli.mu.Unlock()
		var cache1 sync.Map
		require.Error(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: 109, ElementID: 1}, &cache1))
		require.True(t, cli.has(oldMVGroup))

		cli.mu.Lock()
		cli.deleteErr = nil
		cli.mu.Unlock()
		var cache2 sync.Map
		require.NoError(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: 109, ElementID: 1}, &cache2))
		require.False(t, cli.has(oldMVGroup), "legacy #73720 true job must delete retired MV group")
		require.True(t, cli.has(shadowGroup), "shadow MV group must be preserved")
		require.True(t, cli.has(oldMLogGroup), "old MLog group must not be inferred from OldMViewHasAffinity")

		// Case 2: Already-deleted old MV group stays idempotent with no error.
		var cache3 sync.Map
		require.NoError(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: 109, ElementID: 1}, &cache3))

		// Case 3: OldMViewHasAffinity=false must NOT issue any PD delete RPC.
		cli.seed(oldMVGroup)
		legacyFalse := &model.Job{
			Version: model.JobVersion1,
			ID:      110,
			Type:    model.ActionMViewRefreshOutOfPlaceCutover,
			State:   model.JobStateDone,
			TableID: oldMVID,
		}
		legacyFalse.RawArgs = []byte(fmt.Sprintf(`[%d,%d,1,0,false,null,false,null,null,0,0,false]`, oldMVID, shadowID))
		currentJob = decodeStoredJob(t, legacyFalse)
		cli.mu.Lock()
		callsBeforeFalse := cli.deleteCalls
		cli.mu.Unlock()
		var cache4 sync.Map
		require.NoError(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: 110, ElementID: 1}, &cache4))
		cli.mu.Lock()
		require.Equal(t, callsBeforeFalse, cli.deleteCalls)
		cli.mu.Unlock()
		require.True(t, cli.has(oldMVGroup))

		// Case 4: Cancelled job with OldMViewHasAffinity=true must NOT issue any PD delete RPC.
		legacyCancelled := &model.Job{
			Version: model.JobVersion1,
			ID:      111,
			Type:    model.ActionMViewRefreshOutOfPlaceCutover,
			State:   model.JobStateCancelled,
			TableID: oldMVID,
		}
		legacyCancelled.FillArgs(&model.RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs{
			OldMViewID:          oldMVID,
			ShadowTableID:       shadowID,
			BuildReadTSO:        1,
			OldMViewHasAffinity: true,
		})
		currentJob = encodeDecodeJob(t, legacyCancelled)
		cli.mu.Lock()
		callsBeforeCancel := cli.deleteCalls
		cli.mu.Unlock()
		var cache5 sync.Map
		require.NoError(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: 111, ElementID: 1}, &cache5))
		cli.mu.Lock()
		require.Equal(t, callsBeforeCancel, cli.deleteCalls)
		cli.mu.Unlock()
		require.True(t, cli.has(oldMVGroup))
	})

	t.Run("old owner re-encodes drop schema history and GC still deletes every retired group", func(t *testing.T) {
		const (
			tableID = int64(101)
			partTbl = int64(202)
			partID  = int64(203)
		)
		tableGroup := ddl.GetTableAffinityGroupID(codec, tableID)
		partGroup := ddl.GetPartitionAffinityGroupID(codec, partTbl, partID)
		unrelated := ddl.GetTableAffinityGroupID(codec, 999001)
		droppedIDs := []int64{tableID, partTbl, partID}
		want := []string{partGroup, tableGroup}
		slices.Sort(want)

		for _, tc := range []struct {
			name  string
			jobID int64
			ver   model.JobVersion
			raw   string
		}{
			{name: "v1", jobID: 121, ver: model.JobVersion1, raw: `[[101,202,203]]`},
			{name: "v2", jobID: 122, ver: model.JobVersion2, raw: `{"all_dropped_table_ids":[101,202,203]}`},
		} {
			t.Run(tc.name, func(t *testing.T) {
				newOwner := &model.Job{
					Version: tc.ver,
					ID:      tc.jobID,
					Type:    model.ActionDropSchema,
					State:   model.JobStateDone,
				}
				newOwner.FillFinishedArgs(&model.DropSchemaArgs{AllDroppedTableIDs: droppedIDs})
				doneBytes, err := newOwner.Encode(true)
				require.NoError(t, err)
				var decoded model.Job
				require.NoError(t, decoded.Decode(doneBytes))
				require.Equal(t, model.JobStateDone, decoded.State)
				decodedArgs, err := model.GetFinishedDropSchemaArgs(&decoded)
				require.NoError(t, err)
				require.Equal(t, droppedIDs, decodedArgs.AllDroppedTableIDs)

				history := &model.Job{
					Version: tc.ver,
					ID:      tc.jobID,
					Type:    model.ActionDropSchema,
					State:   model.JobStateSynced,
				}
				history.FillFinishedArgs(&model.DropSchemaArgs{AllDroppedTableIDs: slices.Clone(decodedArgs.AllDroppedTableIDs)})
				archived, err := history.Encode(true)
				require.NoError(t, err)
				require.Equal(t, tc.raw, string(history.RawArgs))
				if tc.ver == model.JobVersion1 {
					var slots []json.RawMessage
					require.NoError(t, json.Unmarshal(history.RawArgs, &slots))
					require.Len(t, slots, 1)
				}
				var stored model.Job
				require.NoError(t, stored.Decode(archived))
				require.Equal(t, model.JobStateSynced, stored.State)
				storedArgs, err := model.GetFinishedDropSchemaArgs(&stored)
				require.NoError(t, err)
				require.Equal(t, droppedIDs, storedArgs.AllDroppedTableIDs)

				cli.seed(tableGroup, partGroup, unrelated)
				resolved, err := ddl.ResolveRetiredAffinityGroupIDs(context.Background(), codec, &stored)
				require.NoError(t, err)
				require.Equal(t, want, resolved)
				require.NotContains(t, resolved, unrelated)

				currentJob = &stored
				var cache sync.Map
				require.NoError(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: tc.jobID, ElementID: 1}, &cache))
				require.False(t, cli.has(tableGroup))
				require.False(t, cli.has(partGroup))
				require.True(t, cli.has(unrelated))
			})
		}
	})
}

func TestDeleteRangesGCAffinityEndToEnd(t *testing.T) {
	util.EmulatorGCDisable()
	t.Cleanup(util.EmulatorGCEnable)

	s := createGCWorkerSuite(t, withSchemaLease(220*time.Minute))
	cli := newGCAffinityMockPDClient()
	affinity.InitManager(cli)
	t.Cleanup(func() { affinity.InitManager(nil) })

	se := createSession(s.store)
	defer se.Close()
	mustExecSQL(t, se, "use test")
	mustExecSQL(t, se, "create table t_drop(a int) affinity='table'")
	mustExecSQL(t, se, "create table tp_drop(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
	mustExecSQL(t, se, "create table t_trunc(a int) affinity='table'")
	mustExecSQL(t, se, "create table tp_trunc(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
	mustExecSQL(t, se, "create database db_drop_aff")
	mustExecSQL(t, se, "create table db_drop_aff.td1(a int) affinity='table'")

	is := s.dom.InfoSchema()
	tDrop, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_drop"))
	require.NoError(t, err)
	tpDrop, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("tp_drop"))
	require.NoError(t, err)
	tTrunc, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_trunc"))
	require.NoError(t, err)
	tpTrunc, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("tp_trunc"))
	require.NoError(t, err)
	td1, err := is.TableByName(context.Background(), ast.NewCIStr("db_drop_aff"), ast.NewCIStr("td1"))
	require.NoError(t, err)

	codec := s.store.GetCodec()
	dropGroup := ddl.GetTableAffinityGroupID(codec, tDrop.Meta().ID)
	tpDropGroups := make([]string, 0, len(tpDrop.Meta().Partition.Definitions))
	for _, def := range tpDrop.Meta().Partition.Definitions {
		tpDropGroups = append(tpDropGroups, ddl.GetPartitionAffinityGroupID(codec, tpDrop.Meta().ID, def.ID))
	}
	truncOldGroup := ddl.GetTableAffinityGroupID(codec, tTrunc.Meta().ID)
	partOldGroup := ddl.GetPartitionAffinityGroupID(codec, tpTrunc.Meta().ID, tpTrunc.Meta().Partition.Definitions[0].ID)
	dropDBGroup := ddl.GetTableAffinityGroupID(codec, td1.Meta().ID)

	mustExecSQL(t, se, "drop table t_drop")
	mustExecSQL(t, se, "drop table tp_drop")
	mustExecSQL(t, se, "truncate table t_trunc")
	mustExecSQL(t, se, "alter table tp_trunc truncate partition p0")
	mustExecSQL(t, se, "drop database db_drop_aff")

	// Before GC safe point passes, all old affinity groups remain in PD.
	require.True(t, cli.has(dropGroup))
	for _, g := range tpDropGroups {
		require.True(t, cli.has(g))
	}
	require.True(t, cli.has(truncOldGroup))
	require.True(t, cli.has(partOldGroup))
	require.True(t, cli.has(dropDBGroup))

	s.client.unsafeDestroyRangeHandler = func(_ string, _ *tikvrpc.Request) (*tikvrpc.Response, error) {
		return &tikvrpc.Response{Resp: &kvrpcpb.UnsafeDestroyRangeResponse{}}, nil
	}
	t.Cleanup(func() { s.client.unsafeDestroyRangeHandler = nil })

	ctx := gcContext()
	futureSP := s.mustAllocTs(t) + 1000
	cli.mu.Lock()
	cli.deleteErr = fmt.Errorf("request pd http api failed with status: '503 Service Unavailable', body: 'temporary'")
	cli.mu.Unlock()
	require.NoError(t, s.gcWorker.deleteRanges(ctx, futureSP, gcConcurrency{v: 1}))
	require.True(t, cli.has(dropGroup))
	for _, g := range tpDropGroups {
		require.True(t, cli.has(g))
	}
	require.True(t, cli.has(truncOldGroup))
	require.True(t, cli.has(partOldGroup))
	require.True(t, cli.has(dropDBGroup))
	pendingRanges, err := util.LoadDeleteRanges(ctx, se, futureSP)
	require.NoError(t, err)
	require.NotEmpty(t, pendingRanges, "failed affinity GC must keep rows in mysql.gc_delete_range for retry")

	// Clear error and rerun deleteRanges: old affinity groups are deleted and ranges completed.
	cli.mu.Lock()
	cli.deleteErr = nil
	cli.mu.Unlock()
	require.NoError(t, s.gcWorker.deleteRanges(ctx, futureSP, gcConcurrency{v: 1}))
	require.False(t, cli.has(dropGroup))
	for _, g := range tpDropGroups {
		require.False(t, cli.has(g))
	}
	require.False(t, cli.has(truncOldGroup))
	require.False(t, cli.has(partOldGroup))
	require.False(t, cli.has(dropDBGroup))
	pendingRanges, err = util.LoadDeleteRanges(ctx, se, futureSP)
	require.NoError(t, err)
	require.Empty(t, pendingRanges)

	// Active replacement groups must still exist.
	is = s.dom.InfoSchema()
	tTruncNew, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_trunc"))
	require.NoError(t, err)
	tpTruncNew, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("tp_trunc"))
	require.NoError(t, err)
	require.True(t, cli.has(ddl.GetTableAffinityGroupID(codec, tTruncNew.Meta().ID)))
	for _, def := range tpTruncNew.Meta().Partition.Definitions {
		require.True(t, cli.has(ddl.GetPartitionAffinityGroupID(codec, tpTruncNew.Meta().ID, def.ID)))
	}
}

func TestDeleteRangesDedupsSameJobAffinityFailurePerRound(t *testing.T) {
	util.EmulatorGCDisable()
	t.Cleanup(util.EmulatorGCEnable)

	s := createGCWorkerSuite(t, withSchemaLease(220*time.Minute))
	cli := newGCAffinityMockPDClient()
	affinity.InitManager(cli)
	t.Cleanup(func() { affinity.InitManager(nil) })

	s.client.unsafeDestroyRangeHandler = func(_ string, _ *tikvrpc.Request) (*tikvrpc.Response, error) {
		return &tikvrpc.Response{Resp: &kvrpcpb.UnsafeDestroyRangeResponse{}}, nil
	}
	t.Cleanup(func() { s.client.unsafeDestroyRangeHandler = nil })

	se := createSession(s.store)
	defer se.Close()
	mustExecSQL(t, se, "create database db_drop_12")
	const tableCount = 12
	codec := s.store.GetCodec()
	groupIDs := make([]string, 0, tableCount)
	for i := range tableCount {
		tblName := fmt.Sprintf("t%d", i)
		mustExecSQL(t, se, fmt.Sprintf("create table db_drop_12.%s(a int) affinity='table'", tblName))
		tbl, err := s.dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("db_drop_12"), ast.NewCIStr(tblName))
		require.NoError(t, err)
		groupIDs = append(groupIDs, ddl.GetTableAffinityGroupID(codec, tbl.Meta().ID))
	}
	mustExecSQL(t, se, "drop database db_drop_12")

	ctx := gcContext()
	futureSP := s.mustAllocTs(t) + 1000
	pendingBefore, err := util.LoadDeleteRanges(ctx, se, futureSP)
	require.NoError(t, err)
	require.Len(t, pendingBefore, tableCount)

	// Persistent PD 503 during round 1: all 12 ranges share one JobID, so only 1 PD
	// batch delete call may be issued in this round, and all 12 rows stay pending.
	cli.mu.Lock()
	cli.deleteErr = fmt.Errorf("request pd http api failed with status: '503 Service Unavailable', body: 'temporary'")
	callsBefore := cli.deleteCalls
	cli.mu.Unlock()
	require.NoError(t, s.gcWorker.deleteRanges(ctx, futureSP, gcConcurrency{v: 4}))
	cli.mu.Lock()
	require.Equal(t, callsBefore+1, cli.deleteCalls, "12 ranges of same JobID must issue only 1 PD batch delete call per round on 503")
	cli.mu.Unlock()
	pendingAfterErr, err := util.LoadDeleteRanges(ctx, se, futureSP)
	require.NoError(t, err)
	require.Len(t, pendingAfterErr, tableCount)
	for _, g := range groupIDs {
		require.True(t, cli.has(g))
	}

	// Recover PD in round 2: 1 PD batch delete call completes all 12 ranges.
	cli.mu.Lock()
	cli.deleteErr = nil
	callsBeforeRecover := cli.deleteCalls
	cli.mu.Unlock()
	require.NoError(t, s.gcWorker.deleteRanges(ctx, futureSP, gcConcurrency{v: 4}))
	cli.mu.Lock()
	require.Equal(t, callsBeforeRecover+1, cli.deleteCalls, "recovery round must issue only 1 PD batch delete call for all 12 ranges")
	cli.mu.Unlock()
	pendingAfterRecover, err := util.LoadDeleteRanges(ctx, se, futureSP)
	require.NoError(t, err)
	require.Empty(t, pendingAfterRecover)
	for _, g := range groupIDs {
		require.False(t, cli.has(g))
	}
}
