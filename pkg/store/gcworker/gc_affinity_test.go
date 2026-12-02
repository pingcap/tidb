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
	getAllErr      error
	getAllCalls    int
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
	c.getAllCalls++
	if c.getAllErr != nil {
		return nil, c.getAllErr
	}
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

func (c *gcAffinityMockPDClient) deleteCallCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.deleteCalls
}

func (c *gcAffinityMockPDClient) getAllCallCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.getAllCalls
}

func (c *gcAffinityMockPDClient) deletedBatchSnapshot() [][]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([][]string, len(c.deletedBatches))
	for i, b := range c.deletedBatches {
		out[i] = slices.Clone(b)
	}
	return out
}

func (c *gcAffinityMockPDClient) setDeleteErr(t *testing.T, err error) {
	t.Helper()
	c.mu.Lock()
	c.deleteErr = err
	c.mu.Unlock()
	if err != nil {
		t.Cleanup(func() {
			c.mu.Lock()
			c.deleteErr = nil
			c.mu.Unlock()
		})
	}
}

func (c *gcAffinityMockPDClient) setGetAllErr(t *testing.T, err error) {
	t.Helper()
	c.mu.Lock()
	c.getAllErr = err
	c.mu.Unlock()
	if err != nil {
		t.Cleanup(func() {
			c.mu.Lock()
			c.getAllErr = nil
			c.mu.Unlock()
		})
	}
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
		require.Zero(t, cli.deleteCallCount())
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
		beforeCalls := cli.deleteCallCount()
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
		require.Equal(t, beforeCalls+1, cli.deleteCallCount())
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
		hasAff := true
		j := &model.Job{Version: model.JobVersion2, ID: 103, Type: model.ActionDropSchema, State: model.JobStateDone}
		j.FillFinishedArgs(&model.DropSchemaArgs{
			AllDroppedTableIDs: droppedTableIDs,
			HasAffinityTables:  &hasAff,
		})
		currentJob = encodeDecodeJob(t, j)

		beforeCalls := cli.deleteCallCount()
		beforeBatches := len(cli.deletedBatchSnapshot())
		var cache sync.Map
		require.NoError(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: 103, ElementID: 1}, &cache))
		require.Equal(t, beforeCalls+2, cli.deleteCallCount())
		batches := cli.deletedBatchSnapshot()
		require.Len(t, batches[beforeBatches], 100)
		require.Len(t, batches[beforeBatches+1], 25)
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

		cli.setDeleteErr(t, fmt.Errorf("request pd http api failed with status: '503 Service Unavailable', body: 'busy'"))
		beforeCalls := cli.deleteCallCount()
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
		require.Equal(t, beforeCalls+1, cli.deleteCallCount())

		// Next GC round uses a fresh per-round cache and succeeds after PD recovers.
		cli.setDeleteErr(t, nil)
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

		cli.setDeleteErr(t, fmt.Errorf("request pd http api failed with status: '%d %s', body: '404 page not found'", http.StatusNotFound, http.StatusText(http.StatusNotFound)))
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

		// Case 1: #73720 V1 12-slot job with OldMViewHasAffinity=true.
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
		// Fixed payloads in the #73720 12-slot layout exercise raw historical V1 decoding directly.
		legacyTrue.RawArgs = []byte(fmt.Sprintf(`[%d,%d,1,0,false,null,false,null,null,%d,0,true]`, oldMVID, shadowID, oldMLogID))
		currentJob = decodeStoredJob(t, legacyTrue)

		cli.setDeleteErr(t, fmt.Errorf("request pd http api failed with status: '503 Service Unavailable', body: 'busy'"))
		var cache1 sync.Map
		require.Error(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: 109, ElementID: 1}, &cache1))
		require.True(t, cli.has(oldMVGroup))

		cli.setDeleteErr(t, nil)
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
		callsBeforeFalse := cli.deleteCallCount()
		var cache4 sync.Map
		require.NoError(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: 110, ElementID: 1}, &cache4))
		require.Equal(t, callsBeforeFalse, cli.deleteCallCount())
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
		callsBeforeCancel := cli.deleteCallCount()
		var cache5 sync.Map
		require.NoError(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: 111, ElementID: 1}, &cache5))
		require.Equal(t, callsBeforeCancel, cli.deleteCallCount())
		require.True(t, cli.has(oldMVGroup))
	})

	t.Run("drop schema tri-state HasAffinityTables and old-owner history rewrite", func(t *testing.T) {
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
		pd503 := fmt.Errorf("request pd http api failed with status: '503 Service Unavailable', body: 'busy'")

		for _, tc := range []struct {
			name    string
			baseJob int64
			ver     model.JobVersion
			raw     string
		}{
			{name: "v1", baseJob: 120, ver: model.JobVersion1, raw: `[[101,202,203]]`},
			{name: "v2", baseJob: 130, ver: model.JobVersion2, raw: `{"all_dropped_table_ids":[101,202,203]}`},
		} {
			t.Run(tc.name, func(t *testing.T) {
				// 1. Explicit false (ordinary schema): zero PD GetAllGroups or Delete calls even on 503.
				hasFalse := false
				plainJob := &model.Job{Version: tc.ver, ID: tc.baseJob + 1, Type: model.ActionDropSchema, State: model.JobStateSynced}
				plainJob.FillFinishedArgs(&model.DropSchemaArgs{AllDroppedTableIDs: droppedIDs, HasAffinityTables: &hasFalse})
				currentJob = encodeDecodeJob(t, plainJob)
				cli.setGetAllErr(t, pd503)
				getAllBefore := cli.getAllCallCount()
				deleteBefore := cli.deleteCallCount()
				var plainCache sync.Map
				require.NoError(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: tc.baseJob + 1, ElementID: 1}, &plainCache))
				require.Equal(t, getAllBefore, cli.getAllCallCount(), "explicit false must not call GetAllAffinityGroups")
				require.Equal(t, deleteBefore, cli.deleteCallCount(), "explicit false must not call BatchDeleteAffinityGroups")
				cli.setGetAllErr(t, nil)

				// 2. Explicit true (affinity schema): GetAllAffinityGroups 503 fails closed so range retries.
				// At GC time (after safe point), any orphaned earlier partition group of a dropped table is also removed.
				hasTrue := true
				orphanEarlierPartGroup := ddl.GetPartitionAffinityGroupID(codec, partTbl, partID+900)
				affJob := &model.Job{Version: tc.ver, ID: tc.baseJob + 2, Type: model.ActionDropSchema, State: model.JobStateSynced}
				affJob.FillFinishedArgs(&model.DropSchemaArgs{AllDroppedTableIDs: droppedIDs, HasAffinityTables: &hasTrue})
				currentJob = encodeDecodeJob(t, affJob)
				cli.seed(tableGroup, partGroup, orphanEarlierPartGroup, unrelated)
				cli.setGetAllErr(t, pd503)
				var errCache sync.Map
				require.Error(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: tc.baseJob + 2, ElementID: 1}, &errCache))
				require.True(t, cli.has(tableGroup))
				require.True(t, cli.has(partGroup))
				require.True(t, cli.has(orphanEarlierPartGroup))
				cli.setGetAllErr(t, nil)
				var recoverCache sync.Map
				require.NoError(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: tc.baseJob + 2, ElementID: 1}, &recoverCache))
				require.False(t, cli.has(tableGroup))
				require.False(t, cli.has(partGroup))
				require.False(t, cli.has(orphanEarlierPartGroup))
				require.True(t, cli.has(unrelated))

				// 3. Unknown nil (old owner re-encodes new-owner JobStateDone history without HasAffinityTables):
				// 503 on GetAllAffinityGroups fails closed (deduplicated per job within the round) so deleteRanges
				// keeps the pending row and retries discovery after PD recovers.
				newOwner := &model.Job{Version: tc.ver, ID: tc.baseJob + 3, Type: model.ActionDropSchema, State: model.JobStateDone}
				newOwner.FillFinishedArgs(&model.DropSchemaArgs{AllDroppedTableIDs: droppedIDs, HasAffinityTables: &hasTrue})
				doneBytes, err := newOwner.Encode(true)
				require.NoError(t, err)
				var decoded model.Job
				require.NoError(t, decoded.Decode(doneBytes))
				decodedArgs, err := model.GetFinishedDropSchemaArgs(&decoded)
				require.NoError(t, err)
				require.Equal(t, droppedIDs, decodedArgs.AllDroppedTableIDs)
				require.NotNil(t, decodedArgs.HasAffinityTables)
				require.True(t, *decodedArgs.HasAffinityTables)

				// Simulate an older DDL owner re-encoding DropSchemaArgs with only AllDroppedTableIDs.
				history := &model.Job{Version: tc.ver, ID: tc.baseJob + 3, Type: model.ActionDropSchema, State: model.JobStateSynced}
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
				storedArgs, err := model.GetFinishedDropSchemaArgs(&stored)
				require.NoError(t, err)
				require.Equal(t, droppedIDs, storedArgs.AllDroppedTableIDs)
				require.Nil(t, storedArgs.HasAffinityTables)

				currentJob = &stored
				cli.seed(tableGroup, partGroup, unrelated)
				cli.setGetAllErr(t, pd503)
				getAllBeforeUnknown := cli.getAllCallCount()
				var unknownErrCache sync.Map
				require.Error(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: tc.baseJob + 3, ElementID: 1}, &unknownErrCache))
				require.Error(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: tc.baseJob + 3, ElementID: 2}, &unknownErrCache))
				require.Equal(t, getAllBeforeUnknown+1, cli.getAllCallCount(), "unknown-affinity fallback probe must deduplicate per job within a GC round")
				require.True(t, cli.has(tableGroup))
				require.True(t, cli.has(partGroup))
				cli.setGetAllErr(t, nil)

				resolved, err := ddl.ResolveRetiredAffinityGroupIDs(context.Background(), codec, &stored)
				require.NoError(t, err)
				require.Equal(t, want, resolved)
				require.NotContains(t, resolved, unrelated)

				var unknownOKCache sync.Map
				require.NoError(t, s.gcWorker.doGCAffinityGroups(context.Background(), se, util.DelRangeTask{JobID: tc.baseJob + 3, ElementID: 1}, &unknownOKCache))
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
	mustExecSQL(t, se, "create database db_drop_rewritten")
	mustExecSQL(t, se, "create table db_drop_rewritten.tr1(a int) affinity='table'")
	mustExecSQL(t, se, "create database db_drop_plain")
	mustExecSQL(t, se, "create table db_drop_plain.tp1(a int)")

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
	tr1, err := is.TableByName(context.Background(), ast.NewCIStr("db_drop_rewritten"), ast.NewCIStr("tr1"))
	require.NoError(t, err)
	rewrittenDB, ok := is.SchemaByName(ast.NewCIStr("db_drop_rewritten"))
	require.True(t, ok)
	plainDB, ok := is.SchemaByName(ast.NewCIStr("db_drop_plain"))
	require.True(t, ok)

	codec := s.store.GetCodec()
	dropGroup := ddl.GetTableAffinityGroupID(codec, tDrop.Meta().ID)
	tpDropGroups := make([]string, 0, len(tpDrop.Meta().Partition.Definitions))
	for _, def := range tpDrop.Meta().Partition.Definitions {
		tpDropGroups = append(tpDropGroups, ddl.GetPartitionAffinityGroupID(codec, tpDrop.Meta().ID, def.ID))
	}
	truncOldGroup := ddl.GetTableAffinityGroupID(codec, tTrunc.Meta().ID)
	partOldGroup := ddl.GetPartitionAffinityGroupID(codec, tpTrunc.Meta().ID, tpTrunc.Meta().Partition.Definitions[0].ID)
	dropDBGroup := ddl.GetTableAffinityGroupID(codec, td1.Meta().ID)
	rewrittenDBGroup := ddl.GetTableAffinityGroupID(codec, tr1.Meta().ID)

	mustExecSQL(t, se, "drop table t_drop")
	mustExecSQL(t, se, "drop table tp_drop")
	mustExecSQL(t, se, "truncate table t_trunc")
	mustExecSQL(t, se, "alter table tp_trunc truncate partition p0")
	mustExecSQL(t, se, "drop database db_drop_aff")
	mustExecSQL(t, se, "drop database db_drop_rewritten")
	mustExecSQL(t, se, "drop database db_drop_plain")

	// Before GC safe point passes, all old affinity groups remain in PD.
	require.True(t, cli.has(dropGroup))
	for _, g := range tpDropGroups {
		require.True(t, cli.has(g))
	}
	require.True(t, cli.has(truncOldGroup))
	require.True(t, cli.has(partOldGroup))
	require.True(t, cli.has(dropDBGroup))
	require.True(t, cli.has(rewrittenDBGroup))

	s.client.unsafeDestroyRangeHandler = func(_ string, _ *tikvrpc.Request) (*tikvrpc.Response, error) {
		return &tikvrpc.Response{Resp: &kvrpcpb.UnsafeDestroyRangeResponse{}}, nil
	}
	t.Cleanup(func() { s.client.unsafeDestroyRangeHandler = nil })

	ctx := gcContext()
	futureSP := s.mustAllocTs(t) + 1000
	pendingBefore, err := util.LoadDeleteRanges(ctx, se, futureSP)
	require.NoError(t, err)
	var plainJobID, rewrittenJobID int64
	var rewrittenHistoryJob *model.Job
	for _, r := range pendingBefore {
		hJob, hErr := ddl.GetHistoryJobByID(se, r.JobID)
		require.NoError(t, hErr)
		if hJob == nil || hJob.Type != model.ActionDropSchema {
			continue
		}
		switch hJob.SchemaID {
		case plainDB.ID:
			plainJobID = r.JobID
		case rewrittenDB.ID:
			rewrittenJobID = r.JobID
			origArgs, aErr := model.GetFinishedDropSchemaArgs(hJob)
			require.NoError(t, aErr)
			rewritten := &model.Job{
				Version:    hJob.Version,
				ID:         hJob.ID,
				Type:       model.ActionDropSchema,
				SchemaID:   hJob.SchemaID,
				SchemaName: hJob.SchemaName,
				State:      model.JobStateSynced,
			}
			rewritten.FillFinishedArgs(&model.DropSchemaArgs{AllDroppedTableIDs: slices.Clone(origArgs.AllDroppedTableIDs)})
			rewrittenHistoryJob = encodeDecodeJob(t, rewritten)
			rewrittenArgs, aErr := model.GetFinishedDropSchemaArgs(rewrittenHistoryJob)
			require.NoError(t, aErr)
			require.Nil(t, rewrittenArgs.HasAffinityTables)
		}
	}
	require.NotZero(t, plainJobID, "ordinary DROP DATABASE delete-range row must exist before GC")
	require.NotZero(t, rewrittenJobID, "rewritten DROP DATABASE delete-range row must exist before GC")
	require.NoError(t, failpoint.EnableCall("github.com/pingcap/tidb/pkg/store/gcworker/mockGCAffinityHistoryJob", func(jobID int64, dst **model.Job) {
		if jobID == rewrittenJobID {
			*dst = rewrittenHistoryJob
		}
	}))
	t.Cleanup(func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/store/gcworker/mockGCAffinityHistoryJob"))
	})

	pd503 := fmt.Errorf("request pd http api failed with status: '503 Service Unavailable', body: 'temporary'")
	cli.setGetAllErr(t, pd503)
	cli.setDeleteErr(t, pd503)
	require.NoError(t, s.gcWorker.deleteRanges(ctx, futureSP, gcConcurrency{v: 1}))
	require.True(t, cli.has(dropGroup))
	for _, g := range tpDropGroups {
		require.True(t, cli.has(g))
	}
	require.True(t, cli.has(truncOldGroup))
	require.True(t, cli.has(partOldGroup))
	require.True(t, cli.has(dropDBGroup))
	require.True(t, cli.has(rewrittenDBGroup))
	pendingRanges, err := util.LoadDeleteRanges(ctx, se, futureSP)
	require.NoError(t, err)
	require.NotEmpty(t, pendingRanges, "failed affinity GC must keep rows in mysql.gc_delete_range for retry")
	hasRewrittenPending := false
	for _, r := range pendingRanges {
		require.NotEqual(t, plainJobID, r.JobID, "non-affinity DROP DATABASE range must complete even when PD affinity endpoints fail")
		if r.JobID == rewrittenJobID {
			hasRewrittenPending = true
		}
	}
	require.True(t, hasRewrittenPending, "old-owner rewritten DROP DATABASE range must stay pending on transient PD 503")

	// Clear errors and rerun deleteRanges: old affinity groups (including the rewritten job's) are deleted and ranges completed.
	cli.setGetAllErr(t, nil)
	cli.setDeleteErr(t, nil)
	require.NoError(t, s.gcWorker.deleteRanges(ctx, futureSP, gcConcurrency{v: 1}))
	require.False(t, cli.has(dropGroup))
	for _, g := range tpDropGroups {
		require.False(t, cli.has(g))
	}
	require.False(t, cli.has(truncOldGroup))
	require.False(t, cli.has(partOldGroup))
	require.False(t, cli.has(dropDBGroup))
	require.False(t, cli.has(rewrittenDBGroup))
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
	cli.setDeleteErr(t, fmt.Errorf("request pd http api failed with status: '503 Service Unavailable', body: 'temporary'"))
	callsBefore := cli.deleteCallCount()
	require.NoError(t, s.gcWorker.deleteRanges(ctx, futureSP, gcConcurrency{v: 4 * ConcurrencyDivisor}))
	require.Equal(t, callsBefore+1, cli.deleteCallCount(), "12 ranges of same JobID must issue only 1 PD batch delete call per round on 503")
	pendingAfterErr, err := util.LoadDeleteRanges(ctx, se, futureSP)
	require.NoError(t, err)
	require.Len(t, pendingAfterErr, tableCount)
	for _, g := range groupIDs {
		require.True(t, cli.has(g))
	}

	// Recover PD in round 2: 1 PD batch delete call completes all 12 ranges.
	cli.setDeleteErr(t, nil)
	callsBeforeRecover := cli.deleteCallCount()
	require.NoError(t, s.gcWorker.deleteRanges(ctx, futureSP, gcConcurrency{v: 4 * ConcurrencyDivisor}))
	require.Equal(t, callsBeforeRecover+1, cli.deleteCallCount(), "recovery round must issue only 1 PD batch delete call for all 12 ranges")
	pendingAfterRecover, err := util.LoadDeleteRanges(ctx, se, futureSP)
	require.NoError(t, err)
	require.Empty(t, pendingAfterRecover)
	for _, g := range groupIDs {
		require.False(t, cli.has(g))
	}
}
