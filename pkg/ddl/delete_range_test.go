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

package ddl

import (
	"context"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/stretchr/testify/require"
)

type delRangeExecWrapperForTest struct {
	rewrite  map[int64]int64
	consumed int
	sql      string
	params   []any
	batches  [][]any
}

func (*delRangeExecWrapperForTest) UpdateTSOForJob() error { return nil }

func (w *delRangeExecWrapperForTest) PrepareParamsList(_ int) {
	w.params = nil
}

func (w *delRangeExecWrapperForTest) RewriteTableID(tableID int64) (int64, bool) {
	newID, ok := w.rewrite[tableID]
	return newID, ok
}

func (w *delRangeExecWrapperForTest) AppendParamsList(jobID, elemID int64, startKey, endKey string) {
	w.params = append(w.params, jobID, elemID, startKey, endKey)
}

func (w *delRangeExecWrapperForTest) ConsumeDeleteRange(_ context.Context, sql string) error {
	w.consumed++
	w.sql = sql
	batch := make([]any, len(w.params))
	copy(batch, w.params)
	w.batches = append(w.batches, batch)
	return nil
}

func TestDoBatchDeleteTablesRangeSkipsRewrittenIDs(t *testing.T) {
	tests := []struct {
		name          string
		tableIDs      []int64
		rewrite       map[int64]int64
		expectedRows  int
		expectedComma bool
	}{
		{
			name:          "all IDs skipped",
			tableIDs:      []int64{1, 2},
			rewrite:       map[int64]int64{},
			expectedRows:  0,
			expectedComma: false,
		},
		{
			name:          "first ID kept",
			tableIDs:      []int64{1, 2},
			rewrite:       map[int64]int64{1: 11},
			expectedRows:  1,
			expectedComma: false,
		},
		{
			name:          "second ID kept",
			tableIDs:      []int64{1, 2},
			rewrite:       map[int64]int64{2: 22},
			expectedRows:  1,
			expectedComma: false,
		},
		{
			name:          "both IDs kept",
			tableIDs:      []int64{1, 2},
			rewrite:       map[int64]int64{1: 11, 2: 22},
			expectedRows:  2,
			expectedComma: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wrapper := &delRangeExecWrapperForTest{rewrite: tt.rewrite}
			err := doBatchDeleteTablesRange(context.Background(), wrapper, 100, tt.tableIDs, &elementIDAlloc{}, "test")
			require.NoError(t, err)
			require.Equal(t, bool(tt.expectedRows > 0), wrapper.consumed > 0)
			if tt.expectedRows == 0 {
				require.Empty(t, wrapper.params)
				return
			}
			require.Len(t, wrapper.params, tt.expectedRows*4)
			require.Equal(t, tt.expectedComma, strings.Contains(wrapper.sql, insertDeleteRangeSQLValue+","+insertDeleteRangeSQLValue))
			require.False(t, strings.HasSuffix(wrapper.sql, ","))
		})
	}
}

func TestActionSpecDeleteRangeDispatch(t *testing.T) {
	tableRangeHex := func(tid int64) (string, string) {
		return hex.EncodeToString(tablecodec.EncodeTablePrefix(tid)), hex.EncodeToString(tablecodec.EncodeTablePrefix(tid + 1))
	}
	decodeFreshJob := func(job *model.Job) *model.Job {
		raw, err := job.Encode(true)
		require.NoError(t, err)
		decoded := &model.Job{}
		require.NoError(t, decoded.Decode(raw))
		return decoded
	}

	start20, end20 := tableRangeHex(20)
	start21, end21 := tableRangeHex(21)
	start22, end22 := tableRangeHex(22)

	// Full-table TRUNCATE emits both partition ranges (batch 1) and the logical table range (batch 2) for V1 and V2.
	for _, ver := range []model.JobVersion{model.JobVersion1, model.JobVersion2} {
		truncTableJob := &model.Job{
			ID:      101,
			TableID: 20,
			Version: ver,
			Type:    model.ActionTruncateTable,
			State:   model.JobStateDone,
		}
		truncTableJob.FillFinishedArgs(&model.TruncateTableArgs{OldPartitionIDs: []int64{21, 22}})
		decoded := decodeFreshJob(truncTableJob)
		cnt, err := expectedDeleteRangeCnt(delRangeCntCtx{idxIDs: map[int64]struct{}{}}, decoded)
		require.NoError(t, err)
		require.Equal(t, 3, cnt)

		w := &delRangeExecWrapperForTest{rewrite: map[int64]int64{20: 20, 21: 21, 22: 22}}
		require.NoError(t, AddDelRangeJobInternal(context.Background(), w, decoded))
		require.Equal(t, [][]any{
			{int64(101), int64(1), start21, end21, int64(101), int64(2), start22, end22},
			{int64(101), int64(3), start20, end20},
		}, w.batches)

		// TRUNCATE PARTITION emits only the truncated partition ranges (not logical table 20) for V1 and V2.
		truncPartJob := &model.Job{
			ID:      102,
			TableID: 20,
			Version: ver,
			Type:    model.ActionTruncateTablePartition,
			State:   model.JobStateDone,
		}
		truncPartJob.FillFinishedArgs(&model.TruncateTableArgs{OldPartitionIDs: []int64{21, 22}})
		decodedPart := decodeFreshJob(truncPartJob)
		cnt, err = expectedDeleteRangeCnt(delRangeCntCtx{idxIDs: map[int64]struct{}{}}, decodedPart)
		require.NoError(t, err)
		require.Equal(t, 2, cnt)

		wPart := &delRangeExecWrapperForTest{rewrite: map[int64]int64{20: 20, 21: 21, 22: 22}}
		require.NoError(t, AddDelRangeJobInternal(context.Background(), wPart, decodedPart))
		require.Equal(t, [][]any{
			{int64(102), int64(1), start21, end21, int64(102), int64(2), start22, end22},
		}, wPart.batches)
	}

	// Cancelled MV cutover targets replacement log 31 (not live MV 30).
	cutoverCancelled := &model.Job{
		ID:      103,
		Version: model.JobVersion2,
		Type:    model.ActionMViewRefreshOutOfPlaceCutover,
		State:   model.JobStateCancelled,
		RawArgs: []byte(`{"old_mview_id":30,"new_mlog_id":31}`),
	}
	cnt, err := expectedDeleteRangeCnt(delRangeCntCtx{idxIDs: map[int64]struct{}{}}, cutoverCancelled)
	require.NoError(t, err)
	require.Equal(t, 1, cnt)
	wCutover := &delRangeExecWrapperForTest{rewrite: map[int64]int64{30: 30, 31: 31}}
	require.NoError(t, AddDelRangeJobInternal(context.Background(), wCutover, cutoverCancelled))
	start31, end31 := tableRangeHex(31)
	require.Equal(t, [][]any{{int64(103), int64(1), start31, end31}}, wCutover.batches)

	// Malformed V2 args fail explicitly instead of silently dropping cleanup or swallowing decode errors.
	for _, raw := range []string{`null`, `{"index_args":[]}`, `{"index_args":[null]}`} {
		for _, tp := range []model.ActionType{model.ActionDropIndex, model.ActionDropPrimaryKey} {
			job := &model.Job{ID: 104, Version: model.JobVersion2, Type: tp, State: model.JobStateSynced, RawArgs: []byte(raw)}
			_, err := expectedDeleteRangeCnt(delRangeCntCtx{idxIDs: map[int64]struct{}{}}, job)
			require.Error(t, err)
			w := &delRangeExecWrapperForTest{rewrite: map[int64]int64{10: 10}}
			require.Error(t, AddDelRangeJobInternal(context.Background(), w, job))
			require.Empty(t, w.batches)
		}
	}
	for _, job := range []*model.Job{
		{ID: 105, Version: model.JobVersion2, Type: model.ActionMViewRefreshOutOfPlaceCutover, State: model.JobStateSynced, RawArgs: []byte(`null`)},
		{ID: 106, Version: model.JobVersion2, Type: model.ActionMViewRefreshOutOfPlaceCutover, State: model.JobStateCancelled, RawArgs: []byte(`null`)},
		{ID: 107, Version: model.JobVersion2, Type: model.ActionMViewRefreshOutOfPlaceCutover, State: model.JobStateCancelled, RawArgs: []byte(`{"new_mlog_id":"bad"}`)},
	} {
		_, err := expectedDeleteRangeCnt(delRangeCntCtx{idxIDs: map[int64]struct{}{}}, job)
		require.Error(t, err)
		require.Error(t, AddDelRangeJobInternal(context.Background(), &delRangeExecWrapperForTest{}, job))
	}

	// Multi-schema skips nil and ErrCantDropFieldOrKey-warned sub-jobs in both writer and sanity counter.
	multiJob := &model.Job{
		ID:      108,
		TableID: 10,
		Version: model.JobVersion2,
		Type:    model.ActionMultiSchemaChange,
		State:   model.JobStateDone,
		MultiSchemaInfo: &model.MultiSchemaInfo{
			SubJobs: []*model.SubJob{
				nil,
				{
					Type:    model.ActionDropIndex,
					State:   model.JobStateDone,
					Warning: dbterror.ErrCantDropFieldOrKey,
					RawArgs: []byte(`{"index_args":[{"index_id":13}]}`),
				},
				{
					Type:    model.ActionDropColumn,
					State:   model.JobStateDone,
					RawArgs: []byte(`{"index_ids":[11,12]}`),
				},
			},
		},
	}
	cnt, err = expectedDeleteRangeCnt(delRangeCntCtx{idxIDs: map[int64]struct{}{}}, multiJob)
	require.NoError(t, err)
	require.Equal(t, 2, cnt)
	wMulti := &delRangeExecWrapperForTest{rewrite: map[int64]int64{10: 10}}
	require.NoError(t, AddDelRangeJobInternal(context.Background(), wMulti, multiJob))
	require.Len(t, wMulti.batches, 1)
	require.Len(t, wMulti.batches[0], 8) // 2 index ranges * 4 params each

	// Non-GC active action produces zero delete ranges.
	wNone := &delRangeExecWrapperForTest{rewrite: map[int64]int64{40: 40}}
	require.NoError(t, AddDelRangeJobInternal(context.Background(), wNone, &model.Job{ID: 109, TableID: 40, Type: model.ActionCreateTable, State: model.JobStateDone}))
	require.Empty(t, wNone.batches)
}
