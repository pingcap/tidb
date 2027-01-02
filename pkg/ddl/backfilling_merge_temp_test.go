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
	"encoding/json"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor/execute"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/stretchr/testify/require"
)

func TestMergeTempIndexWatermark(t *testing.T) {
	var w mergeWatermark

	// Out-of-order completion of task 2 and task 1 must not advance safeKey before task 0 starts.
	require.False(t, w.record(2, kv.Key("k30"), true))
	require.Nil(t, w.safeKey)
	require.False(t, w.record(1, kv.Key("k20"), true))
	require.Nil(t, w.safeKey)

	// Partial progress on task 0 advances safeKey monotonically within task 0.
	require.True(t, w.record(0, kv.Key("k05"), false))
	require.Equal(t, kv.Key("k05"), w.safeKey)
	require.False(t, w.record(0, kv.Key("k03"), false)) // stale key ignored
	require.Equal(t, kv.Key("k05"), w.safeKey)

	// Finishing task 0 cascades through already-finished tasks 1 and 2 and cleans map entries.
	require.True(t, w.record(0, kv.Key("k10"), true))
	require.Equal(t, kv.Key("k30"), w.safeKey)
	require.Equal(t, 3, w.nextTaskID)
	require.Empty(t, w.progress)

	// Task IDs below nextTaskID or empty keys are ignored.
	require.False(t, w.record(1, kv.Key("k99"), true))
	require.False(t, w.record(3, nil, false))
	require.Equal(t, kv.Key("k30"), w.safeKey)
}

func TestMergeTempIndexCheckpointResume(t *testing.T) {
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, store.Close())
	}()

	tblInfo := &model.TableInfo{
		ID:    120,
		Name:  ast.NewCIStr("t_cp"),
		State: model.StatePublic,
		Columns: []*model.ColumnInfo{
			{ID: 1, Name: ast.NewCIStr("id"), Offset: 0, FieldType: *types.NewFieldType(mysql.TypeLonglong), State: model.StatePublic},
			{ID: 2, Name: ast.NewCIStr("v"), Offset: 1, FieldType: *types.NewFieldType(mysql.TypeLonglong), State: model.StatePublic},
		},
		PKIsHandle: true,
	}
	idxInfo := &model.IndexInfo{
		ID:    1,
		Name:  ast.NewCIStr("idx_v"),
		Table: ast.NewCIStr("t_cp"),
		Columns: []*model.IndexColumn{
			{Name: ast.NewCIStr("v"), Offset: 1, Length: types.UnspecifiedLength},
		},
		State: model.StateWriteReorganization,
	}
	tblInfo.Indices = []*model.IndexInfo{idxInfo}
	tbl, err := tables.TableFromMeta(autoid.Allocators{}, tblInfo)
	require.NoError(t, err)
	ptbl := tbl.(table.PhysicalTable)

	ctx := context.Background()
	const totalRows = 100
	expectedOrig := make([]string, 0, totalRows)
	require.NoError(t, kv.RunInNewTxn(ctx, store, false, func(_ context.Context, txn kv.Transaction) error {
		for i := int64(1); i <= totalRows; i++ {
			encoded, encErr := codec.EncodeKey(time.UTC, nil, types.NewIntDatum(i), types.NewIntDatum(i))
			if encErr != nil {
				return encErr
			}
			tmpKey := tablecodec.EncodeIndexSeekKey(tblInfo.ID, tablecodec.TempIndexPrefix|idxInfo.ID, encoded)
			origKey := tmpKey.Clone()
			tablecodec.TempIndexKey2IndexKey(origKey)
			elem := &tablecodec.TempIndexValueElem{
				Value:  []byte{'0'},
				Handle: kv.IntHandle(i),
				KeyVer: tablecodec.TempIndexKeyTypeBackfill,
			}
			if setErr := txn.Set(tmpKey, elem.Encode(nil)); setErr != nil {
				return setErr
			}
			expectedOrig = append(expectedOrig, string(origKey))
		}
		return nil
	}))
	slices.Sort(expectedOrig)

	startKey := tablecodec.EncodeIndexSeekKey(tblInfo.ID, tablecodec.TempIndexPrefix|idxInfo.ID, nil)
	endKey := startKey.PrefixNext()
	metaBytes, err := json.Marshal(&BackfillSubTaskMeta{
		PhysicalTableID: tblInfo.ID,
		StartKey:        startKey,
		EndKey:          endKey,
	})
	require.NoError(t, err)

	var cpMu sync.Mutex
	var storedCP string
	var getErr error
	updateCP := func(_ context.Context, _ int64, cp any) error {
		b, mErr := json.Marshal(cp)
		if mErr != nil {
			return mErr
		}
		cpMu.Lock()
		storedCP = string(b)
		cpMu.Unlock()
		return nil
	}
	getCP := func(_ context.Context, _ int64) (string, error) {
		cpMu.Lock()
		defer cpMu.Unlock()
		return storedCP, getErr
	}

	reorgMeta := &model.DDLReorgMeta{}
	reorgMeta.BatchSize.Store(32)
	job := &model.Job{
		ID:         777,
		SchemaName: "test",
		ReorgMeta:  reorgMeta,
	}
	newExec := func() *mergeTempIndexExecutor {
		exec, newErr := newMergeTempIndexExecutor(&proto.TaskBase{ID: 1}, job, store, ptbl)
		require.NoError(t, newErr)
		execute.SetFrameworkInfo(exec, &proto.Task{TaskBase: proto.TaskBase{ID: 1}}, &proto.StepResource{
			CPU: proto.NewAllocatable(1),
		}, updateCP, getCP)
		return exec
	}

	// Verify loadCheckpointStartKey falls back on error / invalid JSON / out-of-range keys.
	exec := newExec()
	getErr = errors.New("transient read error")
	require.Equal(t, startKey, exec.loadCheckpointStartKey(ctx, 11, startKey, endKey))
	getErr = nil
	storedCP = "{invalid-json"
	require.Equal(t, startKey, exec.loadCheckpointStartKey(ctx, 11, startKey, endKey))
	storedCP = ""
	require.Equal(t, startKey, exec.loadCheckpointStartKey(ctx, 11, startKey, endKey))

	subtask := &proto.Subtask{SubtaskBase: proto.SubtaskBase{ID: 11}, Meta: metaBytes}

	// Run 1: fail after first committed range; checkpoint must be flushed and temp keys retained.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockMergeTempIndexFailAfterRange", "1*return()")
	err = exec.RunSubtask(ctx, subtask)
	require.Error(t, err)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/mockMergeTempIndexFailAfterRange")

	cpMu.Lock()
	rawCP := storedCP
	cpMu.Unlock()
	require.NotEmpty(t, rawCP)
	var cp mergeTempIndexCheckpoint
	require.NoError(t, json.Unmarshal([]byte(rawCP), &cp))
	require.Positive(t, cp.StartKey.Cmp(startKey))
	require.Negative(t, cp.StartKey.Cmp(endKey))

	// Run 2: resume from checkpoint; only the remaining rows (not the first batch of 32) are replayed.
	exec2 := newExec()
	require.NoError(t, exec2.RunSubtask(ctx, subtask))
	require.Equal(t, int64(totalRows-32), exec2.RowCnt.Load())

	// Verify all original index keys exist and temp index keys were left intact for DeleteRange.
	ver, err := store.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	snap := store.GetSnapshot(ver)
	origStart := tablecodec.EncodeIndexSeekKey(tblInfo.ID, idxInfo.ID, nil)
	origEnd := origStart.PrefixNext()
	it, err := snap.Iter(origStart, origEnd)
	require.NoError(t, err)
	gotOrig := make([]string, 0, totalRows)
	for it.Valid() {
		gotOrig = append(gotOrig, string(it.Key()))
		require.NoError(t, it.Next())
	}
	it.Close()
	require.Equal(t, expectedOrig, gotOrig)

	itTmp, err := snap.Iter(startKey, endKey)
	require.NoError(t, err)
	tmpCnt := 0
	for itTmp.Valid() {
		tmpCnt++
		require.NoError(t, itTmp.Next())
	}
	itTmp.Close()
	require.Equal(t, totalRows, tmpCnt)
}
