// Copyright 2016 PingCAP, Inc.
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

package executor

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/errctx"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	executil "github.com/pingcap/tidb/pkg/executor/internal/util"
	"github.com/pingcap/tidb/pkg/executor/join"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/inference"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/property"
	plannerutil "github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/ranger"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/pingcap/tidb/pkg/util/tableutil"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/tikvrpc/interceptor"
)

// Note: it's a tricky way to export the `inspectionSummaryRules` and `inspectionRules` for unit test but invisible for normal code
var (
	InspectionSummaryRules = inspectionSummaryRules
	InspectionRules        = inspectionRules
)

func TestLastQueryInfoRedactsMaskedErrors(t *testing.T) {
	const fixtureValue = "private-fixture"
	const redactedConversion = "Truncated incorrect INTEGER value: '?'"
	ctx := context.Background()
	conversionErr := types.ErrTruncatedWrongVal.GenWithStackByArgs("INTEGER", fixtureValue)
	annotatedErr := errors.Annotate(table.ErrColumnCantNull.GenWithStackByArgs("c"), fixtureValue)
	lengthErr := types.ErrDataTooLong.FastGen("Data Too Long, field len %d, data len %d", 5, 17)
	for _, tc := range []struct {
		name    string
		err     error
		wantMsg string
		masked  bool
	}{
		{name: "ordinary statement", err: conversionErr, wantMsg: conversionErr.Error()},
		{name: "protected statement", err: conversionErr, wantMsg: redactedConversion, masked: true},
		{
			name:    "protected statement with joined errors",
			err:     errors.Join(errors.Join(conversionErr), annotatedErr, fmt.Errorf("another %s", fixtureValue), lengthErr),
			wantMsg: redactedConversion,
			masked:  true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sctx := mock.NewContextDeprecated()
			vars := sctx.GetSessionVars()
			stmt := &ExecStmt{Ctx: sctx, GoCtx: ctx, StmtNode: &ast.SelectStmt{}}
			if tc.masked {
				vars.StmtCtx.SetRedactDiagnostics()
			}
			stmt.recordLastQueryInfo(tc.err, 0)
			info, err := vars.GetSessionOrGlobalSystemVar(ctx, vardef.TiDBLastQueryInfo)
			require.NoError(t, err)
			require.Contains(t, info, `"error":`)
			require.Contains(t, vars.LastQueryInfo.ErrMsg, tc.wantMsg)
			if tc.masked {
				require.Contains(t, vars.LastQueryInfo.ErrMsg, ":1292]")
				require.NotContains(t, info, fixtureValue)
			}
			if tc.name == "protected statement with joined errors" {
				require.Contains(t, vars.LastQueryInfo.ErrMsg, ":1048]")
				require.Contains(t, vars.LastQueryInfo.ErrMsg, "the error message is hidden because the statement reads a column masked by a masking policy")
				require.Contains(t, vars.LastQueryInfo.ErrMsg, ":1406]")
				require.NotContains(t, vars.LastQueryInfo.ErrMsg, "data len 17")
			}
		})
	}
}

type traceStatementObserver struct {
	*mock.Context
	onExecute func()
}

func (s *traceStatementObserver) ExecuteStmt(context.Context, ast.StmtNode) (sqlexec.RecordSet, error) {
	s.onExecute()
	return nil, fmt.Errorf("synthetic statement error")
}

func TestTraceChildMaskingAndAuditClassification(t *testing.T) {
	for _, tc := range []struct {
		name               string
		internal           bool
		restrictedAtFetch  bool
		inTraceStmtAtFetch bool
	}{
		{name: "user TRACE"},
		{name: "internal TRACE", internal: true, restrictedAtFetch: true},
		{name: "internal TRACE drained after session flags were restored", internal: true},
		{name: "internal TRACE drained in another TRACE", internal: true, restrictedAtFetch: true, inTraceStmtAtFetch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sctx := mock.NewContextDeprecated()
			vars := sctx.GetSessionVars()
			vars.InRestrictedSQL = tc.internal
			b := &executorBuilder{sctx: sctx}
			trace := b.buildTrace(&plannercore.Trace{StmtNode: &ast.SelectStmt{}}).(*TraceExec)
			vars.InRestrictedSQL = tc.restrictedAtFetch
			vars.InTraceStmt = tc.inTraceStmtAtFetch
			called := false
			se := &traceStatementObserver{
				Context: sctx,
				onExecute: func() {
					called = true
					require.True(t, vars.InRestrictedSQL, "the TRACE child should not emit a separate audit entry")
					require.Equal(t, tc.internal, vars.SkipMaskingPolicy())
				},
			}
			trace.executeChild(context.Background(), se)
			require.True(t, called)
			require.Equal(t, tc.restrictedAtFetch, vars.InRestrictedSQL)
			require.Equal(t, tc.inTraceStmtAtFetch, vars.InTraceStmt)
		})
	}
}

func TestPrefetchUniqueIndicesWithRetainedTempPuts(t *testing.T) {
	ctx := context.Background()
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	txn, err := store.Begin()
	require.NoError(t, err)

	const rowCount = 4
	rows := make([]toBeCheckedRow, rowCount)
	normalKeys := make([]kv.Key, rowCount)
	tempKeys := make([]kv.Key, rowCount)
	for i := range rows {
		normalKeys[i] = tablecodec.EncodeIndexSeekKey(1, 1, []byte{byte(i)})
		tempKeys[i] = normalKeys[i].Clone()
		tablecodec.IndexKey2TempIndexKey(tempKeys[i])
		value := tablecodec.EncodeHandleInUniqueIndexValue(kv.IntHandle(i+1), false)
		tempValue := tablecodec.TempIndexValueElem{
			Value: value, KeyVer: tablecodec.TempIndexKeyTypeMerge, Distinct: true,
		}
		require.NoError(t, txn.Set(normalKeys[i], value))
		require.NoError(t, txn.Set(tempKeys[i], tempValue.Encode(nil)))
		rows[i].uniqueKeys = []*keyValueWithDupInfo{{
			newKey: tempKeys[i].Clone(), dupErr: kv.ErrKeyExists, tempKeyVer: tablecodec.TempIndexKeyTypeMerge,
		}}
	}
	require.NoError(t, txn.Commit(ctx))

	// Start with a cold snapshot and count RPCs below its cache.
	txn, err = store.Begin()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, txn.Rollback()) })
	var gets, batchGets atomic.Int64
	txn.SetOption(kv.RPCInterceptor, interceptor.NewRPCInterceptor(t.Name(), func(next interceptor.RPCInterceptorFunc) interceptor.RPCInterceptorFunc {
		return func(target string, req *tikvrpc.Request) (*tikvrpc.Response, error) {
			switch req.Type {
			case tikvrpc.CmdGet:
				gets.Add(1)
			case tikvrpc.CmdBatchGet:
				batchGets.Add(1)
			}
			return next(target, req)
		}
	}))
	_, err = prefetchUniqueIndices(ctx, txn, rows)
	require.NoError(t, err)
	require.EqualValues(t, 1, batchGets.Load())

	sctx := mock.NewContext()
	e := &InsertValues{BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0)}
	for i, row := range rows {
		require.Equal(t, tempKeys[i], row.uniqueKeys[0].newKey)
		ignored, err := e.handleDuplicateKey(ctx, txn, row.uniqueKeys[0], false, row)
		require.NoError(t, err)
		require.True(t, ignored)
	}
	require.Len(t, sctx.GetSessionVars().StmtCtx.GetWarnings(), rowCount)
	require.Zero(t, gets.Load(), "retained temporary puts must not cause per-row normal-key RPCs")

	// Same-statement changes must override the normal keys warmed by prefetch.
	require.NoError(t, txn.GetMemBuffer().Delete(normalKeys[0]))
	ignored, err := e.handleDuplicateKey(ctx, txn, rows[0].uniqueKeys[0], false, rows[0])
	require.NoError(t, err)
	require.False(t, ignored)
	newOwner := kv.IntHandle(100)
	require.NoError(t, txn.GetMemBuffer().Set(normalKeys[1], tablecodec.EncodeHandleInUniqueIndexValue(newOwner, false)))
	owner, err := tables.FetchDuplicatedHandle(ctx, tempKeys[1], txn, tablecodec.TempIndexKeyTypeMerge)
	require.NoError(t, err)
	require.Equal(t, newOwner, owner)
	require.Zero(t, gets.Load())
	require.EqualValues(t, 1, batchGets.Load())
}

func TestDecodeOldRowValToChunkWithExtraCommitTS(t *testing.T) {
	sctx := mock.NewContext()
	col := &model.ColumnInfo{ID: 1, FieldType: *types.NewFieldType(mysql.TypeLonglong)}
	tblInfo := &model.TableInfo{Columns: []*model.ColumnInfo{col}}
	commitTSCol := model.NewExtraCommitTSColInfo()
	fieldTypes := []*types.FieldType{&col.FieldType, &commitTSCol.FieldType}
	schema := expression.NewSchema(
		&expression.Column{ID: col.ID, RetType: fieldTypes[0]},
		&expression.Column{ID: commitTSCol.ID, RetType: fieldTypes[1]},
	)

	for _, emptyRow := range []bool{false, true} {
		t.Run(fmt.Sprintf("empty_row=%t", emptyRow), func(t *testing.T) {
			values, colIDs := types.MakeDatums(42), []int64{col.ID}
			if emptyRow {
				values, colIDs = nil, nil
			}
			rowVal, err := tablecodec.EncodeOldRow(sctx.GetSessionVars().Location(), values, colIDs, nil, nil)
			require.NoError(t, err)
			chk := chunk.NewChunkWithCapacity(fieldTypes, 1)
			require.NoError(t, DecodeRowValToChunk(sctx, schema, tblInfo, kv.IntHandle(1), rowVal, chk, nil))
			require.Equal(t, 1, chk.NumRows())
			row := chk.GetRow(0)
			require.Equal(t, emptyRow, row.IsNull(0))
			if !emptyRow {
				require.Equal(t, int64(42), row.GetInt64(0))
			}
			// The synthetic column is absent from TableInfo and has a NULL default.
			require.True(t, row.IsNull(1))
		})
	}
}

func TestHistTimeUsesLocation(t *testing.T) {
	input := time.Date(2026, 6, 14, 12, 0, 0, 123456789, time.UTC)
	loc := time.FixedZone("UTC+8", 8*60*60)

	localTime := histTime(input, loc)
	utcTime := histTime(input, time.UTC)
	require.Equal(t, "2026-06-14 20:00:00.123456 +0800", localTime.Format("2006-01-02 15:04:05.000000 -0700"))
	require.Equal(t, "2026-06-14 12:00:00.123456 +0000", utcTime.Format("2006-01-02 15:04:05.000000 -0700"))
	require.Equal(t, 123456000, localTime.Nanosecond())
	require.Equal(t, 123456000, utcTime.Nanosecond())
}

func newTestMViewCompleteDeltaTargetTable(tp *types.FieldType) *tables.TableCommon {
	return tables.MockTableFromMeta(&model.TableInfo{
		ID:    1,
		Name:  ast.NewCIStr("mv"),
		State: model.StatePublic,
		Columns: []*model.ColumnInfo{
			{
				ID:        1,
				Name:      ast.NewCIStr("a"),
				Offset:    0,
				FieldType: *tp,
				State:     model.StatePublic,
			},
		},
	}).(*tables.TableCommon)
}

func TestValidateMViewCompleteDeltaWritableInputColTypesAllowsNullableInput(t *testing.T) {
	targetTp := types.NewFieldType(mysql.TypeLonglong)
	targetTp.AddFlag(mysql.NotNullFlag)
	targetTbl := newTestMViewCompleteDeltaTargetTable(targetTp)

	inputTp := targetTp.Clone()
	inputTp.DelFlag(mysql.NotNullFlag)
	require.NoError(t, validateMViewCompleteDeltaWritableInputColTypes(targetTbl, []*types.FieldType{inputTp}, []int{0}))

	unsignedInputTp := inputTp.Clone()
	unsignedInputTp.AddFlag(mysql.UnsignedFlag)
	err := validateMViewCompleteDeltaWritableInputColTypes(targetTbl, []*types.FieldType{unsignedInputTp}, []int{0})
	require.EqualError(t, err, fmt.Sprintf(
		"MViewCompleteDeltaApply writable input col id 0 type mismatch, target col `a` expects %s but input is %s",
		targetTp.String(), unsignedInputTp.String(),
	))
}

func TestMViewCompleteDeltaApplyMappingDiagnostics(t *testing.T) {
	tp := types.NewFieldType(mysql.TypeLonglong)
	valid := newTestMViewCompleteDeltaTargetTable(tp)
	nonPublic := newTestMViewCompleteDeltaTargetTable(tp)
	nonPublic.Columns[0].State = model.StateWriteOnly
	nonPublic.ResetColumnsCache()
	nilCol := newTestMViewCompleteDeltaTargetTable(tp)
	nilCol.WritableCols()[0] = nil
	negativeOffset := newTestMViewCompleteDeltaTargetTable(tp)
	negativeOffset.Columns[0].Offset = -1
	invalidOffset := newTestMViewCompleteDeltaTargetTable(tp)
	invalidOffset.Columns[0].Offset = 2

	for _, tc := range []struct {
		name     string
		target   table.Table
		inputIDs []int
		err      string
	}{
		{"nil_table", nil, nil, "MViewCompleteDeltaApply target table is nil"},
		{"empty_writable", &tables.TableCommon{}, nil, "MViewCompleteDeltaApply target table has no writable columns"},
		{"non_public", nonPublic, []int{0}, "MViewCompleteDeltaApply does not support target table with non-public writable columns"},
		{"input_count", valid, nil, "MViewCompleteDeltaApply row input column mapping length 0 != target public column count 1"},
		{"nil_column", nilCol, []int{0}, "MViewCompleteDeltaApply target writable column at offset 0 is nil"},
		{"negative_offset", negativeOffset, []int{0}, "MViewCompleteDeltaApply target writable column `a` offset -1 != writable ordinal 0"},
		{"invalid_offset", invalidOffset, []int{0}, "MViewCompleteDeltaApply target writable column `a` offset 2 != writable ordinal 0"},
	} {
		t.Run("writable/"+tc.name, func(t *testing.T) {
			_, err := buildMViewCompleteDeltaWritableInputColIDs(tc.target, tc.inputIDs)
			require.EqualError(t, err, tc.err)
		})
	}

	for _, tc := range []struct {
		name          string
		target        table.Table
		groupKeys     []int
		currentIDs    []int
		recomputedIDs []int
		err           string
	}{
		{"nil_table", nil, []int{0}, []int{0}, []int{1}, "MViewCompleteDeltaApply target table is nil"},
		{"input_count", valid, []int{0}, []int{0}, nil, "MViewCompleteDeltaApply writable input mapping length mismatch: current=1 recomputed=0"},
		{"non_public", nonPublic, []int{0}, []int{0}, []int{1}, "MViewCompleteDeltaApply does not support target table with non-public writable columns"},
		{"empty_group_keys", valid, nil, []int{0}, []int{1}, "MViewCompleteDeltaApply group key offsets are empty"},
		{"invalid_group_key", valid, []int{0, 2}, []int{0}, []int{1}, "MViewCompleteDeltaApply group key offset 2 at index 1 out of range [0,1)"},
		{"nil_column", nilCol, []int{0}, []int{0}, []int{1}, "MViewCompleteDeltaApply target writable column at offset 0 is nil"},
		{"negative_offset", negativeOffset, []int{0}, []int{0}, []int{1}, "MViewCompleteDeltaApply target writable column `a` offset -1 out of range [0,1)"},
		{"invalid_offset", invalidOffset, []int{0}, []int{0}, []int{1}, "MViewCompleteDeltaApply target writable column `a` offset 2 out of range [0,1)"},
	} {
		t.Run("compare/"+tc.name, func(t *testing.T) {
			_, _, _, err := buildMViewCompleteDeltaCompareMappings(tc.target, tc.groupKeys, tc.currentIDs, tc.recomputedIDs)
			require.EqualError(t, err, tc.err)
		})
	}

	ids, err := buildMViewCompleteDeltaWritableInputColIDs(valid, []int{4})
	require.NoError(t, err)
	require.Equal(t, []int{4}, ids)
	_, _, _, err = buildMViewCompleteDeltaCompareMappings(valid, []int{0}, []int{4}, []int{5})
	require.NoError(t, err)
}

type mviewCompleteDeltaApplyOpenProbeChild struct {
	exec.BaseExecutor
	opened bool
}

func (e *mviewCompleteDeltaApplyOpenProbeChild) Open(context.Context) error {
	e.opened = true
	return nil
}

func TestMViewCompleteDeltaApplyOpenValidatesMappingsBeforeOpeningChild(t *testing.T) {
	sctx := mock.NewContext()
	targetTp := types.NewFieldType(mysql.TypeLonglong)
	targetTbl := newTestMViewCompleteDeltaTargetTable(targetTp)
	childSchema := expression.NewSchema(&expression.Column{
		Index:   0,
		RetType: targetTp,
	})
	child := &mviewCompleteDeltaApplyOpenProbeChild{
		BaseExecutor: exec.NewBaseExecutor(sctx, childSchema, 0),
	}
	applyExec := &MViewCompleteDeltaApplyExec{
		BaseExecutor:                  exec.NewBaseExecutor(sctx, nil, 0, child),
		TargetTable:                   targetTbl,
		TargetHandleCols:              plannerutil.NewIntHandleCols(&expression.Column{Index: 0, RetType: targetTp}),
		CurrentWritableInputColIDs:    []int{1},
		RecomputedWritableInputColIDs: []int{0},
	}

	err := applyExec.Open(context.Background())
	require.ErrorContains(t, err, "writable input col id 1")
	require.False(t, child.opened)
}

func TestMViewRefreshSourceExecutorConcurrency(t *testing.T) {
	for _, tc := range []struct {
		name       string
		builder    executorBuilder
		numWorkers int64
	}{
		{name: "read", numWorkers: 4},
		{name: "insert", builder: executorBuilder{inInsertStmt: true}},
		{name: "update", builder: executorBuilder{inUpdateStmt: true}},
		{name: "delete", builder: executorBuilder{inDeleteStmt: true}},
		{name: "lock", builder: executorBuilder{hasLock: true}},
		{name: "fast_refresh", builder: executorBuilder{inMViewDeltaMergeStmt: true}},
		{name: "complete_delta_apply", builder: executorBuilder{inMViewCompleteDeltaApplyStmt: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sctx := mock.NewContext()
			sctx.GetSessionVars().SetProjectionConcurrency(4)
			b := tc.builder
			b.sctx = sctx
			col := &expression.Column{Index: 0, RetType: types.NewFieldType(mysql.TypeLonglong)}
			schema := expression.NewSchema(col)
			child := physicalop.PhysicalTableDual{RowCount: 1}.Init(sctx, &property.StatsInfo{RowCount: 1}, 0)
			child.SetSchema(schema)
			// Keep the estimate above the chunk threshold so the small-result shortcut
			// cannot hide a missing write-statement concurrency guard.
			stats := &property.StatsInfo{RowCount: float64(sctx.GetSessionVars().MaxChunkSize * 2)}

			t.Run("projection", func(t *testing.T) {
				plan := physicalop.PhysicalProjection{Exprs: []expression.Expression{col}}.Init(sctx, stats, 0)
				plan.SetSchema(schema)
				plan.SetChildren(child)
				e := b.build(plan)
				require.NoError(t, b.err)
				require.IsType(t, (*ProjectionExec)(nil), e)
				require.Equal(t, tc.numWorkers, e.(*ProjectionExec).numWorkers)
			})

			t.Run("expand", func(t *testing.T) {
				plan := physicalop.PhysicalExpand{LevelExprs: [][]expression.Expression{{col}}}.Init(sctx, stats, 0)
				plan.SetSchema(schema)
				plan.SetChildren(child)
				e := b.build(plan)
				require.NoError(t, b.err)
				require.IsType(t, (*ExpandExec)(nil), e)
				require.Equal(t, tc.numWorkers, e.(*ExpandExec).numWorkers)
			})
		})
	}
}

func TestMarkMViewCompleteDeltaTouchedRowsByColumnStringUsesBinaryCompare(t *testing.T) {
	testCases := []struct {
		name      string
		collation string
		oldVal    string
		newVal    string
		touched   bool
	}{
		{
			name:      "case-insensitive collation still compares bytes",
			collation: "utf8mb4_general_ci",
			oldVal:    "a",
			newVal:    "A",
			touched:   true,
		},
		{
			name:      "binary collation keeps byte-sensitive change",
			collation: "utf8mb4_bin",
			oldVal:    "a",
			newVal:    "A",
			touched:   true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ft := types.NewFieldTypeWithCollation(mysql.TypeVarString, tc.collation, types.UnspecifiedLength)
			input := chunk.NewChunkWithCapacity([]*types.FieldType{ft, ft}, 1)
			input.AppendString(0, tc.oldVal)
			input.AppendString(1, tc.newVal)

			updateTouchedBitmap := make([]uint8, 1)
			err := executil.MarkTouchedRowsByColumn(
				[]int{0},
				updateTouchedBitmap,
				1,
				0,
				input.Column(0),
				input.Column(1),
				ft,
				true,
				"test",
			)
			require.NoError(t, err)
			require.Equal(t, tc.touched, updateTouchedBitmap[0] != 0)
		})
	}
}

func TestMarkMViewCompleteDeltaTouchedRowsByColumnEnumSetUseBinaryNameCompare(t *testing.T) {
	enumFT := types.NewFieldType(mysql.TypeEnum)
	enumFT.SetCharset("utf8mb4")
	enumFT.SetCollate("utf8mb4_general_ci")
	enumChk := chunk.NewChunkWithCapacity([]*types.FieldType{enumFT, enumFT}, 1)
	enumChk.AppendEnum(0, types.Enum{Name: "x", Value: 1})
	enumChk.AppendEnum(1, types.Enum{Name: "x", Value: 2})

	enumBitmap := make([]uint8, 1)
	err := executil.MarkTouchedRowsByColumn(
		[]int{0},
		enumBitmap,
		1,
		0,
		enumChk.Column(0),
		enumChk.Column(1),
		enumFT,
		true,
		"test",
	)
	require.NoError(t, err)
	require.Equal(t, []uint8{0}, enumBitmap)

	setFT := types.NewFieldType(mysql.TypeSet)
	setFT.SetCharset("utf8mb4")
	setFT.SetCollate("utf8mb4_general_ci")
	setChk := chunk.NewChunkWithCapacity([]*types.FieldType{setFT, setFT}, 1)
	setChk.AppendSet(0, types.Set{Name: "a,b", Value: 3})
	setChk.AppendSet(1, types.Set{Name: "a,b", Value: 7})

	setBitmap := make([]uint8, 1)
	err = executil.MarkTouchedRowsByColumn(
		[]int{0},
		setBitmap,
		1,
		0,
		setChk.Column(0),
		setChk.Column(1),
		setFT,
		true,
		"test",
	)
	require.NoError(t, err)
	require.Equal(t, []uint8{0}, setBitmap)
}

func TestMViewCompleteDeltaApplyRuntimeStatsString(t *testing.T) {
	stats := &mviewCompleteDeltaApplyRuntimeStats{
		writerTime: 12 * time.Millisecond,
		writerDetail: mviewCompleteDeltaApplyWriterStats{
			chunks:     2,
			rowOps:     7,
			insertRows: 1,
			updateRows: 3,
			deleteRows: 2,
		},
	}
	s := stats.String()
	require.Contains(t, s, "mview_complete_delta_apply")
	require.Contains(t, s, "writer:{time:12ms")
	require.Contains(t, s, "chunks:2")
	require.Contains(t, s, "row_ops:7")
	require.Contains(t, s, "rows:{insert:1, update:3, delete:2}")
}

func TestMViewCompleteDeltaApplyRuntimeStatsMergeAndClone(t *testing.T) {
	left := &mviewCompleteDeltaApplyRuntimeStats{
		writerTime: 5 * time.Millisecond,
		writerDetail: mviewCompleteDeltaApplyWriterStats{
			chunks:     1,
			rowOps:     4,
			insertRows: 1,
			updateRows: 2,
			deleteRows: 1,
		},
	}
	right := &mviewCompleteDeltaApplyRuntimeStats{
		writerTime: 7 * time.Millisecond,
		writerDetail: mviewCompleteDeltaApplyWriterStats{
			chunks:     2,
			rowOps:     5,
			updateRows: 1,
			deleteRows: 1,
		},
	}

	left.Merge(right)
	require.Equal(t, 12*time.Millisecond, left.writerTime)
	require.Equal(t, int64(3), left.writerDetail.chunks)
	require.Equal(t, int64(9), left.writerDetail.rowOps)
	require.Equal(t, int64(1), left.writerDetail.insertRows)
	require.Equal(t, int64(3), left.writerDetail.updateRows)
	require.Equal(t, int64(2), left.writerDetail.deleteRows)

	cloned, ok := left.Clone().(*mviewCompleteDeltaApplyRuntimeStats)
	require.True(t, ok)
	require.Equal(t, left.writerTime, cloned.writerTime)
	require.Equal(t, left.writerDetail, cloned.writerDetail)
}

func TestStorageClassTransitionTimeZoneSetup(t *testing.T) {
	vars := variable.NewSessionVars(nil)
	internalTimeZone := time.FixedZone("internal", -12*60*60)
	callerTimeZone := time.FixedZone("caller", 14*60*60)
	vars.TimeZone = internalTimeZone

	restore := storageClassTransitionTimeZoneSetup(callerTimeZone)(vars)
	require.Same(t, callerTimeZone, vars.TimeZone)
	restore()
	require.Same(t, internalTimeZone, vars.TimeZone)
}

func TestFillEmbedTextValues(t *testing.T) {
	sctx := mock.NewContext()
	tblInfo := &model.TableInfo{
		ID:    1,
		Name:  ast.NewCIStr("t"),
		State: model.StatePublic,
		Columns: []*model.ColumnInfo{
			{
				ID:        1,
				Name:      ast.NewCIStr("id"),
				Offset:    0,
				State:     model.StatePublic,
				FieldType: *types.NewFieldType(mysql.TypeLong),
			},
			{
				ID:        2,
				Name:      ast.NewCIStr("text"),
				Offset:    1,
				State:     model.StatePublic,
				FieldType: *types.NewFieldType(mysql.TypeVarchar),
			},
			{
				ID:                  3,
				Name:                ast.NewCIStr("vec"),
				Offset:              2,
				State:               model.StatePublic,
				FieldType:           *types.NewFieldType(mysql.TypeTiDBVectorFloat32),
				GeneratedExprString: "embed_text('mock/json', text)",
				GeneratedStored:     true,
				Dependences:         map[string]struct{}{"text": {}},
			},
		},
	}
	tbl, err := tables.TableFromMeta(autoid.NewAllocators(false), tblInfo)
	require.NoError(t, err)

	rows := [][]types.Datum{nil}
	insertValues := &InsertValues{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0),
		Table:        tbl,
		GenExprs:     []expression.Expression{nil},
	}
	generatedCols := insertValues.getEmbedTextGeneratedCols()
	require.Len(t, generatedCols, 1)
	require.Equal(t, 2, generatedCols[0].offset)
	require.Same(t, tbl.Cols()[2], generatedCols[0].column)
	require.True(t, insertValues.embedTextGeneratedColsInitialized)
	require.Equal(t, generatedCols, insertValues.getEmbedTextGeneratedCols())

	emptyRows, err := insertValues.fillEmbedTextValues(context.Background(), nil)
	require.NoError(t, err)
	require.Nil(t, emptyRows)

	withoutGeneratedCols := &InsertValues{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0),
	}
	plainRows := [][]types.Datum{types.MakeDatums(1, "plain")}
	got, err := withoutGeneratedCols.fillEmbedTextValuesWithRowCount(context.Background(), plainRows, 1)
	require.NoError(t, err)
	require.Equal(t, plainRows, got)
	require.True(t, withoutGeneratedCols.embedTextGeneratedColsInitialized)

	if !kerneltype.IsNextGen() {
		return
	}
	originalMode := deploymode.Get()
	require.NoError(t, deploymode.Set(deploymode.Premium))
	t.Cleanup(func() {
		require.NoError(t, deploymode.Set(originalMode))
	})

	modelExpr := &expression.Constant{
		Value:   types.NewDatum("mock/json"),
		RetType: types.NewFieldType(mysql.TypeString),
	}
	textExpr := &expression.Column{
		Index:   1,
		RetType: types.NewFieldType(mysql.TypeString),
	}
	optionsExpr := &expression.Constant{
		Value:   types.NewDatum(`{"plus":1}`),
		RetType: types.NewFieldType(mysql.TypeString),
	}
	embedExpr, err := expression.NewFunction(
		sctx,
		ast.EmbedText,
		types.NewFieldType(mysql.TypeTiDBVectorFloat32),
		modelExpr,
		textExpr,
		optionsExpr,
	)
	require.NoError(t, err)
	insertValues = &InsertValues{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0),
		Table:        tbl,
		GenExprs:     []expression.Expression{embedExpr},
		rowCount:     4,
	}
	validRows := [][]types.Datum{
		types.MakeDatums(1, "[1,2,3]", nil),
		types.MakeDatums(2, "[4,5,6]", nil),
		types.MakeDatums(3, nil, nil),
		nil,
	}
	_, err = insertValues.fillEmbedTextValues(context.Background(), validRows)
	require.ErrorContains(t, err, "EMBED_TEXT is only supported in starter deployment mode")

	require.NoError(t, deploymode.Set(deploymode.Starter))
	embedFn := inference.NewEmbedFn()
	t.Cleanup(inference.SetDefaultEmbedFnForTest(embedFn))
	got, err = insertValues.fillEmbedTextValuesWithRowCount(context.Background(), rows, 1)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Nil(t, got[0])

	got, err = insertValues.fillEmbedTextValues(context.Background(), validRows)
	require.NoError(t, err)
	require.Equal(t, "[2,3,4]", got[0][2].GetVectorFloat32().String())
	require.Equal(t, "[5,6,7]", got[1][2].GetVectorFloat32().String())
	require.True(t, got[2][2].IsNull())
	require.Nil(t, got[3])

	invalidRows := [][]types.Datum{types.MakeDatums(3, "not-json", nil)}
	_, err = insertValues.fillEmbedTextValuesWithRowCount(context.Background(), invalidRows, 3)
	require.Error(t, err)

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = insertValues.fillEmbedTextValuesWithRowCount(canceledCtx, [][]types.Datum{
		types.MakeDatums(4, "[4,5,6]", nil),
	}, 4)
	require.ErrorIs(t, err, context.Canceled)
}

func TestBuildKvRangesForIndexJoinWithoutCwc(t *testing.T) {
	indexRanges := make([]*ranger.Range, 0, 6)
	indexRanges = append(indexRanges, generateIndexRange(1, 1, 1, 1, 1))
	indexRanges = append(indexRanges, generateIndexRange(1, 1, 2, 1, 1))
	indexRanges = append(indexRanges, generateIndexRange(1, 1, 2, 1, 2))
	indexRanges = append(indexRanges, generateIndexRange(1, 1, 3, 1, 1))
	indexRanges = append(indexRanges, generateIndexRange(2, 1, 1, 1, 1))
	indexRanges = append(indexRanges, generateIndexRange(2, 1, 2, 1, 1))

	joinKeyRows := make([]*join.IndexJoinLookUpContent, 0, 5)
	joinKeyRows = append(joinKeyRows, &join.IndexJoinLookUpContent{Keys: generateDatumSlice(1, 1)})
	joinKeyRows = append(joinKeyRows, &join.IndexJoinLookUpContent{Keys: generateDatumSlice(1, 2)})
	joinKeyRows = append(joinKeyRows, &join.IndexJoinLookUpContent{Keys: generateDatumSlice(2, 1)})
	joinKeyRows = append(joinKeyRows, &join.IndexJoinLookUpContent{Keys: generateDatumSlice(2, 2)})
	joinKeyRows = append(joinKeyRows, &join.IndexJoinLookUpContent{Keys: generateDatumSlice(2, 3)})

	keyOff2IdxOff := []int{1, 3}
	ctx := mock.NewContext()
	kvRanges, err := (&dataReaderBuilder{}).buildKvRangesForIndexJoin(ctx.GetDistSQLCtx(), ctx.GetRangerCtx(), 0, 0, joinKeyRows, indexRanges, keyOff2IdxOff, nil, nil, nil)
	require.NoError(t, err)
	// Check the kvRanges is in order.
	for i, kvRange := range kvRanges {
		require.True(t, kvRange.StartKey.Cmp(kvRange.EndKey) < 0)
		if i > 0 {
			require.True(t, kvRange.StartKey.Cmp(kvRanges[i-1].EndKey) >= 0)
		}
	}
}

func TestBuildKvRangesForIndexJoinWithoutCwcAndWithMemoryTracker(t *testing.T) {
	indexRanges := make([]*ranger.Range, 0, 6)
	indexRanges = append(indexRanges, generateIndexRange(1, 1, 1, 1, 1))
	indexRanges = append(indexRanges, generateIndexRange(1, 1, 2, 1, 1))
	indexRanges = append(indexRanges, generateIndexRange(1, 1, 2, 1, 2))
	indexRanges = append(indexRanges, generateIndexRange(1, 1, 3, 1, 1))
	indexRanges = append(indexRanges, generateIndexRange(2, 1, 1, 1, 1))
	indexRanges = append(indexRanges, generateIndexRange(2, 1, 2, 1, 1))

	bytesConsumed1 := int64(0)
	{
		joinKeyRows := make([]*join.IndexJoinLookUpContent, 0, 10)
		for i := int64(0); i < 10; i++ {
			joinKeyRows = append(joinKeyRows, &join.IndexJoinLookUpContent{Keys: generateDatumSlice(1, i)})
		}

		keyOff2IdxOff := []int{1, 3}
		ctx := mock.NewContext()
		memTracker := memory.NewTracker(memory.LabelForIndexWorker, -1)
		kvRanges, err := (&dataReaderBuilder{}).buildKvRangesForIndexJoin(ctx.GetDistSQLCtx(), ctx.GetRangerCtx(), 0, 0, joinKeyRows, indexRanges, keyOff2IdxOff, nil, memTracker, nil)
		require.NoError(t, err)
		// Check the kvRanges is in order.
		for i, kvRange := range kvRanges {
			require.True(t, kvRange.StartKey.Cmp(kvRange.EndKey) < 0)
			if i > 0 {
				require.True(t, kvRange.StartKey.Cmp(kvRanges[i-1].EndKey) >= 0)
			}
		}
		bytesConsumed1 = memTracker.BytesConsumed()
	}

	bytesConsumed2 := int64(0)
	{
		joinKeyRows := make([]*join.IndexJoinLookUpContent, 0, 20)
		for i := int64(0); i < 20; i++ {
			joinKeyRows = append(joinKeyRows, &join.IndexJoinLookUpContent{Keys: generateDatumSlice(1, i)})
		}

		keyOff2IdxOff := []int{1, 3}
		ctx := mock.NewContext()
		memTracker := memory.NewTracker(memory.LabelForIndexWorker, -1)
		kvRanges, err := (&dataReaderBuilder{}).buildKvRangesForIndexJoin(ctx.GetDistSQLCtx(), ctx.GetRangerCtx(), 0, 0, joinKeyRows, indexRanges, keyOff2IdxOff, nil, memTracker, nil)
		require.NoError(t, err)
		// Check the kvRanges is in order.
		for i, kvRange := range kvRanges {
			require.True(t, kvRange.StartKey.Cmp(kvRange.EndKey) < 0)
			if i > 0 {
				require.True(t, kvRange.StartKey.Cmp(kvRanges[i-1].EndKey) >= 0)
			}
		}
		bytesConsumed2 = memTracker.BytesConsumed()
	}

	require.Equal(t, 2*bytesConsumed1, bytesConsumed2)
	require.Equal(t, int64(23640), bytesConsumed1)
}

func TestIndexReaderPartitionRangesUseMemoryTracker(t *testing.T) {
	sctx := mock.NewContext()
	partition0 := tables.MockTableFromMeta(&model.TableInfo{ID: 101})
	partition1 := tables.MockTableFromMeta(&model.TableInfo{ID: 102})
	rangeMemTracker := memory.NewTracker(memory.LabelForIndexWorker, -1)
	e := &IndexReaderExecutor{
		indexReaderExecutorContext: newIndexReaderExecutorContext(sctx),
		BaseExecutorV2:             exec.NewBaseExecutorV2(sctx.GetSessionVars(), nil, 0),
		index:                      &model.IndexInfo{ID: 1},
		partitions:                 []table.PhysicalTable{partition0.(table.PhysicalTable), partition1.(table.PhysicalTable)},
		ranges:                     []*ranger.Range{generateIndexRange(1, 1)},
		rangeMemTracker:            rangeMemTracker,
		dummy:                      true,
	}

	require.NoError(t, e.Open(context.Background()))
	require.Greater(t, rangeMemTracker.BytesConsumed(), int64(0))
	require.Nil(t, e.memTracker)
}

func TestIndexLookUpPartitionRangesUseMemoryTracker(t *testing.T) {
	sctx := mock.NewContext()
	partition0 := tables.MockTableFromMeta(&model.TableInfo{ID: 101})
	partition1 := tables.MockTableFromMeta(&model.TableInfo{ID: 102})
	rangeMemTracker := memory.NewTracker(memory.LabelForIndexWorker, -1)
	e := &IndexLookUpExecutor{
		indexLookUpExecutorContext: newIndexLookUpExecutorContext(sctx),
		BaseExecutorV2:             exec.NewBaseExecutorV2(sctx.GetSessionVars(), nil, 0),
		index:                      &model.IndexInfo{ID: 1},
		prunedPartitions:           []table.PhysicalTable{partition0.(table.PhysicalTable), partition1.(table.PhysicalTable)},
		partitionTableMode:         true,
		ranges:                     []*ranger.Range{generateIndexRange(1, 1)},
		rangeMemTracker:            rangeMemTracker,
	}

	require.NoError(t, e.buildTableKeyRanges())
	require.Greater(t, rangeMemTracker.BytesConsumed(), int64(0))

	executorMemTracker := memory.NewTracker(memory.LabelForIndexWorker, -1)
	e.rangeMemTracker = nil
	e.memTracker = executorMemTracker
	require.NoError(t, e.buildTableKeyRanges())
	require.Greater(t, executorMemTracker.BytesConsumed(), int64(0))
}

func generateIndexRange(vals ...int64) *ranger.Range {
	lowDatums := generateDatumSlice(vals...)
	highDatums := slices.Clone(lowDatums)
	return &ranger.Range{LowVal: lowDatums, HighVal: highDatums, Collators: collate.GetBinaryCollatorSlice(len(lowDatums))}
}

func generateDatumSlice(vals ...int64) []types.Datum {
	datums := make([]types.Datum, len(vals))
	for i, val := range vals {
		datums[i].SetInt64(val)
	}
	return datums
}

func TestSlowQueryRuntimeStats(t *testing.T) {
	stats := &slowQueryRuntimeStats{
		totalFileNum: 2,
		readFileNum:  2,
		readFile:     time.Second,
		initialize:   time.Millisecond,
		readFileSize: 1024 * 1024 * 1024,
		parseLog:     int64(time.Millisecond * 100),
		concurrent:   15,
	}
	require.Equal(t, "initialize: 1ms, read_file: 1s, parse_log: {time:100ms, concurrency:15}, total_file: 2, read_file: 2, read_size: 1024 MB", stats.String())
	require.Equal(t, stats.Clone().String(), stats.String())
	stats.Merge(stats.Clone())
	require.Equal(t, "initialize: 2ms, read_file: 2s, parse_log: {time:200ms, concurrency:15}, total_file: 4, read_file: 4, read_size: 2 GB", stats.String())
}

func TestFilterTemporaryTableKeys(t *testing.T) {
	vars := variable.NewSessionVars(nil)
	const tableID int64 = 3
	vars.TxnCtx = &variable.TransactionContext{
		TxnCtxNoNeedToRestore: variable.TxnCtxNoNeedToRestore{
			TemporaryTables: map[int64]tableutil.TempTable{tableID: nil},
		},
	}

	res := filterTemporaryTableKeys(vars, []kv.Key{tablecodec.EncodeTablePrefix(tableID), tablecodec.EncodeTablePrefix(42)})
	require.Len(t, res, 1)
}

func TestErrLevelsForResetStmtContext(t *testing.T) {
	ctx := mock.NewContext()
	ctx.BindDomainAndSchValidator(&domain.Domain{}, nil)

	cases := []struct {
		name    string
		sqlMode mysql.SQLMode
		stmt    []ast.StmtNode
		levels  errctx.LevelMap
	}{
		{
			name:    "strict,write",
			sqlMode: mysql.ModeStrictAllTables | mysql.ModeErrorForDivisionByZero,
			stmt:    []ast.StmtNode{&ast.InsertStmt{}, &ast.UpdateStmt{}, &ast.DeleteStmt{}, &ast.RefreshMaterializedViewImplementStmt{}},
			levels: func() (l errctx.LevelMap) {
				l[errctx.ErrGroupTruncate] = errctx.LevelError
				l[errctx.ErrGroupDupKey] = errctx.LevelError
				l[errctx.ErrGroupBadNull] = errctx.LevelError
				l[errctx.ErrGroupNoDefault] = errctx.LevelError
				l[errctx.ErrGroupDividedByZero] = errctx.LevelError
				l[errctx.ErrGroupAutoIncReadFailed] = errctx.LevelError
				l[errctx.ErrGroupNoMatchedPartition] = errctx.LevelError
				return
			}(),
		},
		{
			name:    "non-strict,write",
			sqlMode: mysql.ModeErrorForDivisionByZero,
			stmt:    []ast.StmtNode{&ast.InsertStmt{}, &ast.UpdateStmt{}, &ast.DeleteStmt{}, &ast.RefreshMaterializedViewImplementStmt{}},
			levels: func() (l errctx.LevelMap) {
				l[errctx.ErrGroupTruncate] = errctx.LevelWarn
				l[errctx.ErrGroupDupKey] = errctx.LevelError
				l[errctx.ErrGroupBadNull] = errctx.LevelWarn
				l[errctx.ErrGroupNoDefault] = errctx.LevelWarn
				l[errctx.ErrGroupDividedByZero] = errctx.LevelWarn
				l[errctx.ErrGroupAutoIncReadFailed] = errctx.LevelError
				l[errctx.ErrGroupNoMatchedPartition] = errctx.LevelError
				return
			}(),
		},
		{
			name:    "strict,insert ignore",
			sqlMode: mysql.ModeStrictAllTables | mysql.ModeErrorForDivisionByZero,
			stmt:    []ast.StmtNode{&ast.InsertStmt{IgnoreErr: true}},
			levels: func() (l errctx.LevelMap) {
				l[errctx.ErrGroupTruncate] = errctx.LevelWarn
				l[errctx.ErrGroupDupKey] = errctx.LevelWarn
				l[errctx.ErrGroupBadNull] = errctx.LevelWarn
				l[errctx.ErrGroupNoDefault] = errctx.LevelWarn
				l[errctx.ErrGroupDividedByZero] = errctx.LevelWarn
				l[errctx.ErrGroupAutoIncReadFailed] = errctx.LevelWarn
				l[errctx.ErrGroupNoMatchedPartition] = errctx.LevelWarn
				return
			}(),
		},
		{
			name:    "strict,update ignore",
			sqlMode: mysql.ModeStrictAllTables | mysql.ModeErrorForDivisionByZero,
			stmt:    []ast.StmtNode{&ast.UpdateStmt{IgnoreErr: true}},
			levels: func() (l errctx.LevelMap) {
				l[errctx.ErrGroupTruncate] = errctx.LevelWarn
				l[errctx.ErrGroupDupKey] = errctx.LevelWarn
				l[errctx.ErrGroupBadNull] = errctx.LevelWarn
				l[errctx.ErrGroupNoDefault] = errctx.LevelWarn
				l[errctx.ErrGroupDividedByZero] = errctx.LevelWarn
				l[errctx.ErrGroupAutoIncReadFailed] = errctx.LevelError
				l[errctx.ErrGroupNoMatchedPartition] = errctx.LevelWarn
				return
			}(),
		},
		{
			name:    "strict,delete ignore",
			sqlMode: mysql.ModeStrictAllTables | mysql.ModeErrorForDivisionByZero,
			stmt:    []ast.StmtNode{&ast.DeleteStmt{IgnoreErr: true}},
			levels: func() (l errctx.LevelMap) {
				l[errctx.ErrGroupTruncate] = errctx.LevelWarn
				l[errctx.ErrGroupDupKey] = errctx.LevelWarn
				l[errctx.ErrGroupBadNull] = errctx.LevelWarn
				l[errctx.ErrGroupNoDefault] = errctx.LevelWarn
				l[errctx.ErrGroupDividedByZero] = errctx.LevelWarn
				l[errctx.ErrGroupAutoIncReadFailed] = errctx.LevelError
				l[errctx.ErrGroupNoMatchedPartition] = errctx.LevelError
				return
			}(),
		},
		{
			name:    "strict without error_for_division_by_zero,write",
			sqlMode: mysql.ModeStrictAllTables,
			stmt:    []ast.StmtNode{&ast.InsertStmt{}, &ast.UpdateStmt{}, &ast.DeleteStmt{}, &ast.RefreshMaterializedViewImplementStmt{}},
			levels: func() (l errctx.LevelMap) {
				l[errctx.ErrGroupTruncate] = errctx.LevelError
				l[errctx.ErrGroupDupKey] = errctx.LevelError
				l[errctx.ErrGroupBadNull] = errctx.LevelError
				l[errctx.ErrGroupNoDefault] = errctx.LevelError
				l[errctx.ErrGroupDividedByZero] = errctx.LevelIgnore
				l[errctx.ErrGroupAutoIncReadFailed] = errctx.LevelError
				l[errctx.ErrGroupNoMatchedPartition] = errctx.LevelError
				return
			}(),
		},
		{
			name:    "strict,select/union",
			sqlMode: mysql.ModeStrictAllTables | mysql.ModeErrorForDivisionByZero,
			stmt:    []ast.StmtNode{&ast.SelectStmt{}, &ast.SetOprStmt{}},
			levels: func() (l errctx.LevelMap) {
				l[errctx.ErrGroupTruncate] = errctx.LevelWarn
				l[errctx.ErrGroupDupKey] = errctx.LevelError
				l[errctx.ErrGroupBadNull] = errctx.LevelError
				l[errctx.ErrGroupNoDefault] = errctx.LevelError
				l[errctx.ErrGroupDividedByZero] = errctx.LevelWarn
				l[errctx.ErrGroupAutoIncReadFailed] = errctx.LevelError
				l[errctx.ErrGroupNoMatchedPartition] = errctx.LevelError
				return
			}(),
		},
		{
			name:    "non-strict,select/union",
			sqlMode: mysql.ModeStrictAllTables | mysql.ModeErrorForDivisionByZero,
			stmt:    []ast.StmtNode{&ast.SelectStmt{}, &ast.SetOprStmt{}},
			levels: func() (l errctx.LevelMap) {
				l[errctx.ErrGroupTruncate] = errctx.LevelWarn
				l[errctx.ErrGroupDupKey] = errctx.LevelError
				l[errctx.ErrGroupBadNull] = errctx.LevelError
				l[errctx.ErrGroupNoDefault] = errctx.LevelError
				l[errctx.ErrGroupDividedByZero] = errctx.LevelWarn
				l[errctx.ErrGroupAutoIncReadFailed] = errctx.LevelError
				l[errctx.ErrGroupNoMatchedPartition] = errctx.LevelError
				return
			}(),
		},
		{
			name:    "strict,load_data",
			sqlMode: mysql.ModeStrictAllTables | mysql.ModeErrorForDivisionByZero,
			stmt:    []ast.StmtNode{&ast.LoadDataStmt{}},
			levels: func() (l errctx.LevelMap) {
				l[errctx.ErrGroupTruncate] = errctx.LevelError
				l[errctx.ErrGroupDupKey] = errctx.LevelError
				l[errctx.ErrGroupBadNull] = errctx.LevelError
				l[errctx.ErrGroupNoDefault] = errctx.LevelError
				l[errctx.ErrGroupDividedByZero] = errctx.LevelWarn
				l[errctx.ErrGroupAutoIncReadFailed] = errctx.LevelError
				l[errctx.ErrGroupNoMatchedPartition] = errctx.LevelWarn
				return
			}(),
		},
		{
			name:    "non-strict,load_data",
			sqlMode: mysql.SQLMode(0),
			stmt:    []ast.StmtNode{&ast.LoadDataStmt{}},
			levels: func() (l errctx.LevelMap) {
				l[errctx.ErrGroupTruncate] = errctx.LevelError
				l[errctx.ErrGroupDupKey] = errctx.LevelError
				l[errctx.ErrGroupBadNull] = errctx.LevelError
				l[errctx.ErrGroupNoDefault] = errctx.LevelError
				l[errctx.ErrGroupDividedByZero] = errctx.LevelWarn
				l[errctx.ErrGroupAutoIncReadFailed] = errctx.LevelError
				l[errctx.ErrGroupNoMatchedPartition] = errctx.LevelWarn
				return
			}(),
		},
	}

	for i, c := range cases {
		require.NotEmpty(t, c.stmt, c.name)
		for _, stmt := range c.stmt {
			msg := fmt.Sprintf("%d: %s, stmt: %T", i, c.name, stmt)
			ctx.GetSessionVars().EnableStrictNotNullCheck = true
			ctx.GetSessionVars().SQLMode = c.sqlMode
			require.NoError(t, ResetContextOfStmt(ctx, stmt), msg)
			ec := ctx.GetSessionVars().StmtCtx.ErrCtx()
			require.Equal(t, c.levels, ec.LevelMap(), msg)
		}
	}
}

func TestAddUnchangedKeysForLockByRow_GlobalIndexNewTableID(t *testing.T) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().TxnCtx.IsPessimistic = true
	sctx.GetSessionVars().TxnCtx.ResetUnchangedKeysForLock()

	const (
		tableID    int64 = 1000
		newTableID int64 = 2000
		indexID    int64 = 10
		part0ID    int64 = 1001
		part1ID    int64 = 1002
		handleID   int64 = 999
	)

	tblInfo := &model.TableInfo{
		ID:   tableID,
		Name: ast.NewCIStr("t"),
		Columns: []*model.ColumnInfo{
			{
				ID:        1,
				Name:      ast.NewCIStr("a"),
				State:     model.StatePublic,
				Offset:    0,
				FieldType: *types.NewFieldType(mysql.TypeLonglong),
			},
			{
				ID:        2,
				Name:      ast.NewCIStr("b"),
				State:     model.StatePublic,
				Offset:    1,
				FieldType: *types.NewFieldType(mysql.TypeLonglong),
			},
		},
		Indices: []*model.IndexInfo{
			{
				ID:   indexID,
				Name: ast.NewCIStr("uk_b"),
				Columns: []*model.IndexColumn{
					{
						Name:   ast.NewCIStr("b"),
						Offset: 1,
						Length: types.UnspecifiedLength,
					},
				},
				Unique:             true,
				Global:             true,
				GlobalIndexVersion: model.GlobalIndexVersionV1,
				State:              model.StatePublic,
			},
		},
		Partition: &model.PartitionInfo{
			Enable: true,
			Type:   ast.PartitionTypeHash,
			Expr:   "a",
			Num:    2,
			Definitions: []model.PartitionDefinition{
				{ID: part0ID, Name: ast.NewCIStr("p0")},
				{ID: part1ID, Name: ast.NewCIStr("p1")},
			},
			NewTableID:      newTableID,
			DDLChangedIndex: map[int64]bool{indexID: true},
		},
		// Non-clustered table.
		PKIsHandle:     false,
		IsCommonHandle: false,
	}

	tbl := tables.MockTableFromMeta(tblInfo)
	require.NotNil(t, tbl)

	pt, ok := tbl.(table.PartitionedTable)
	require.True(t, ok)

	// a=1 => 1%2=1 => partition index 1 => part1ID.
	row := []types.Datum{
		types.NewIntDatum(1),
		types.NewDatum(nil), // NULL => distinct=false for UNIQUE index
	}
	h := kv.IntHandle(handleID)

	physicalTbl, err := pt.GetPartitionByRow(sctx.GetExprCtx().GetEvalCtx(), row)
	require.NoError(t, err)
	physicalID := physicalTbl.GetPhysicalID()
	require.Equal(t, part1ID, physicalID)

	// Expected: same key as idx.GenIndexKey, which switches to pi.NewTableID when
	// pi.DDLChangedIndex[idx.ID] is true.
	idx := tbl.Indices()[0]
	ukVals, err := idx.FetchValues(row, nil)
	require.NoError(t, err)
	fullHandle := kv.NewPartitionHandle(physicalID, h)
	expectedKey, _, err := idx.GenIndexKey(
		errctx.StrictNoWarningContext,
		sctx.GetSessionVars().StmtCtx.TimeZone(),
		ukVals,
		fullHandle,
		nil,
	)
	require.NoError(t, err)

	count, err := addUnchangedKeysForLockByRow(sctx, tbl, h, row, lockUniqueKeys)
	require.NoError(t, err)
	require.Equal(t, 1, count)

	gotKeys := sctx.GetSessionVars().TxnCtx.CollectUnchangedKeysForXLock(nil)
	require.Len(t, gotKeys, 1)
	require.Equal(t, expectedKey, []byte(gotKeys[0]))

	// REPLACE passes the already selected physical partition to the lock helper.
	for _, lockTable := range []table.Table{tbl, physicalTbl} {
		sctx.GetSessionVars().TxnCtx.ResetUnchangedKeysForLock()
		count, err = addUnchangedKeysForLockByRow(sctx, lockTable, h, row, lockRowKey)
		require.NoError(t, err)
		require.Equal(t, 1, count)
		gotKeys = sctx.GetSessionVars().TxnCtx.CollectUnchangedKeysForXLock(nil)
		require.Len(t, gotKeys, 1)
		require.Equal(t, []byte(tablecodec.EncodeRowKeyWithHandle(physicalID, h)), []byte(gotKeys[0]))
	}
}

func TestStrictNotNullCheckForInsert(t *testing.T) {
	ctx := mock.NewContext()
	ctx.BindDomainAndSchValidator(&domain.Domain{}, nil)

	cases := []struct {
		name                     string
		sqlMode                  mysql.SQLMode
		enableStrictNotNullCheck bool
		isSingleInsert           bool
		expectBadNullLevel       errctx.Level
		expectNoDefaultLevel     errctx.Level
	}{
		{
			name:                     "non-strict,single-row,disable",
			sqlMode:                  mysql.ModeErrorForDivisionByZero,
			enableStrictNotNullCheck: false,
			isSingleInsert:           true,
			expectBadNullLevel:       errctx.LevelWarn,
			expectNoDefaultLevel:     errctx.LevelWarn,
		},
		{
			name:                     "strict,single-row,disable",
			sqlMode:                  mysql.ModeStrictAllTables | mysql.ModeErrorForDivisionByZero,
			enableStrictNotNullCheck: false,
			isSingleInsert:           true,
			expectBadNullLevel:       errctx.LevelWarn,
			expectNoDefaultLevel:     errctx.LevelError,
		},
		{
			name:                     "non-strict,single-row,enable",
			sqlMode:                  mysql.ModeErrorForDivisionByZero,
			enableStrictNotNullCheck: true,
			isSingleInsert:           true,
			expectBadNullLevel:       errctx.LevelError,
			expectNoDefaultLevel:     errctx.LevelWarn,
		},
		{
			name:                     "strict,single-row,enable",
			sqlMode:                  mysql.ModeStrictAllTables | mysql.ModeErrorForDivisionByZero,
			enableStrictNotNullCheck: true,
			isSingleInsert:           true,
			expectBadNullLevel:       errctx.LevelError,
			expectNoDefaultLevel:     errctx.LevelError,
		},
		{
			name:                     "non-strict,multi-row,disable",
			sqlMode:                  mysql.ModeErrorForDivisionByZero,
			enableStrictNotNullCheck: false,
			isSingleInsert:           false,
			expectBadNullLevel:       errctx.LevelWarn,
			expectNoDefaultLevel:     errctx.LevelWarn,
		},
		{
			name:                     "strict,multi-row,disable",
			sqlMode:                  mysql.ModeStrictAllTables | mysql.ModeErrorForDivisionByZero,
			enableStrictNotNullCheck: false,
			isSingleInsert:           false,
			expectBadNullLevel:       errctx.LevelWarn,
			expectNoDefaultLevel:     errctx.LevelError,
		},
		{
			name:                     "non-strict,multi-row,enable",
			sqlMode:                  mysql.ModeErrorForDivisionByZero,
			enableStrictNotNullCheck: true,
			isSingleInsert:           false,
			expectBadNullLevel:       errctx.LevelWarn,
			expectNoDefaultLevel:     errctx.LevelWarn,
		},
		{
			name:                     "strict,multi-row,enable",
			sqlMode:                  mysql.ModeStrictAllTables | mysql.ModeErrorForDivisionByZero,
			enableStrictNotNullCheck: true,
			isSingleInsert:           false,
			expectBadNullLevel:       errctx.LevelError,
			expectNoDefaultLevel:     errctx.LevelError,
		},
	}

	for _, c := range cases {
		ctx.GetSessionVars().EnableStrictNotNullCheck = true
		ctx.GetSessionVars().SQLMode = c.sqlMode
		ctx.GetSessionVars().EnableStrictNotNullCheck = c.enableStrictNotNullCheck
		stmt := &ast.InsertStmt{Lists: [][]ast.ExprNode{{}}}
		if c.isSingleInsert {
			stmt.Lists = make([][]ast.ExprNode, 1)
		} else {
			stmt.Lists = make([][]ast.ExprNode, 2)
		}
		require.NoError(t, ResetContextOfStmt(ctx, stmt), c.name)
		ec := ctx.GetSessionVars().StmtCtx.ErrCtx()
		require.Equal(t, c.expectBadNullLevel, ec.LevelMap()[errctx.ErrGroupBadNull], "%s: BadNull level", c.name)
		require.Equal(t, c.expectNoDefaultLevel, ec.LevelMap()[errctx.ErrGroupNoDefault], "%s: NoDefault level", c.name)
	}
}

func TestGetMPPServerID(t *testing.T) {
	// A session without a Domain, like one of a cross-keyspace runtime, takes
	// the server ID from the server info of the process.
	_, err := infosync.GlobalInfoSyncerInit(context.Background(), t.Name(), func() uint64 { return 7 }, nil, nil, nil, nil, keyspace.CodecV1, true, nil)
	require.NoError(t, err)
	sctx := mock.NewContext()
	require.Nil(t, domain.GetDomain(sctx))
	serverID, err := getMPPServerID(sctx)
	require.NoError(t, err)
	require.EqualValues(t, 7, serverID)
}

func TestBuildMViewCompleteDeltaWritableInputColIDsColumnOffsets(t *testing.T) {
	for _, tc := range []struct {
		name    string
		offsets [2]int
		err     string
	}{
		{name: "dense", offsets: [2]int{0, 1}},
		{name: "reordered", offsets: [2]int{1, 0}, err: "column `a` offset 1 != writable ordinal 0"},
		{name: "gapped", offsets: [2]int{0, 2}, err: "column `b` offset 2 != writable ordinal 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tp := types.NewFieldType(mysql.TypeLonglong)
			target := tables.MockTableFromMeta(&model.TableInfo{
				ID:    1,
				Name:  ast.NewCIStr("mv"),
				State: model.StatePublic,
				Columns: []*model.ColumnInfo{
					{ID: 1, Name: ast.NewCIStr("a"), Offset: tc.offsets[0], FieldType: *tp, State: model.StatePublic},
					{ID: 2, Name: ast.NewCIStr("b"), Offset: tc.offsets[1], FieldType: *tp, State: model.StatePublic},
				},
			})
			require.Len(t, target.Cols(), 2)
			require.Len(t, target.WritableCols(), 2)
			mapping, err := buildMViewCompleteDeltaWritableInputColIDs(target, []int{4, 2})
			if tc.err != "" {
				require.ErrorContains(t, err, tc.err)
				require.Nil(t, mapping)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []int{4, 2}, mapping)
		})
	}
}

// countingVirtualExpr counts how many times the wrapped expression is
// evaluated.
type countingVirtualExpr struct {
	expression.Expression
	count atomic.Int64
}

func (e *countingVirtualExpr) Eval(
	ctx expression.EvalContext, row chunk.Row,
) (types.Datum, error) {
	e.count.Add(1)
	return e.Expression.Eval(ctx, row)
}

const (
	addedBaseA = 5
	addedBaseB = 10
	// snapshotBaseA / snapshotBaseB are the values of the two committed rows
	// the uncommitted row is merged with.
	snapshotBaseA = 3
	snapshotBaseB = 9
	// addedHandle is the handle of the uncommitted row.
	addedHandle = 3
	// mergedRows is the number of rows the merge of the two snapshot rows and
	// the uncommitted row returns.
	mergedRows = 3
	// mergedChunkCapacity holds all the merged rows in one batch.
	mergedChunkCapacity = 8
)

// countingSchema holds the schema and the column infos of a table whose only
// virtual generated column counts its evaluations.
type countingSchema struct {
	schema   *expression.Schema
	colInfos []*model.ColumnInfo
	counter  *countingVirtualExpr
}

// newCountingSchema builds the schema of a table whose only virtual generated
// column counts its evaluations.
func newCountingSchema() *countingSchema {
	longlong := types.NewFieldType(mysql.TypeLonglong)
	baseCol := &expression.Column{Index: 1, RetType: longlong}
	counter := &countingVirtualExpr{Expression: baseCol}
	virtualCol := &expression.Column{
		Index: 2, RetType: longlong, VirtualExpr: counter,
	}
	return &countingSchema{
		schema: expression.NewSchema(
			&expression.Column{Index: 0, RetType: longlong},
			baseCol, virtualCol),
		colInfos: []*model.ColumnInfo{
			{Offset: 0, State: model.StatePublic, FieldType: *longlong},
			{Offset: 1, State: model.StatePublic, FieldType: *longlong},
			{Offset: 2, State: model.StatePublic, FieldType: *longlong},
		},
		counter: counter,
	}
}

// newCountingUnionScan builds a UnionScanExec that has no snapshot rows, so
// Next only reads the two uncommitted rows.
func newCountingUnionScan(t *testing.T) (*UnionScanExec, *countingVirtualExpr) {
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	txn, err := store.Begin()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, txn.Rollback()) })

	cs := newCountingSchema()
	us := &UnionScanExec{
		BaseExecutor: exec.NewBaseExecutor(
			mock.NewContext(), cs.schema, 0),
		memBuf:             txn.GetMemBuffer(),
		cacheTable:         txn.GetMemBuffer(),
		columns:            cs.colInfos,
		virtualColumnIndex: []int{2},
		addedRowsIter: &defaultRowsIter{data: [][]types.Datum{
			types.MakeDatums(1, addedBaseA, nil),
			types.MakeDatums(2, addedBaseB, nil),
		}},
	}
	return us, cs.counter
}

func TestUnionScanAddedRowEvaluatedOnce(t *testing.T) {
	us, counter := newCountingUnionScan(t)
	req := us.NewChunk()
	require.NoError(t, us.Next(context.Background(), req))
	require.Equal(t, 2, req.NumRows())
	// Every uncommitted row is evaluated when it is fetched, and Next must not
	// evaluate it again.
	require.EqualValues(t, 2, counter.count.Load())
	require.EqualValues(t, addedBaseA, req.GetRow(0).GetInt64(2))
	require.EqualValues(t, addedBaseB, req.GetRow(1).GetInt64(2))
}

// emptySnapshotExec is a child executor without any row, so the snapshot rows
// of the union scan are exhausted after the prefilled ones.
type emptySnapshotExec struct {
	exec.BaseExecutor
}

func (*emptySnapshotExec) Open(context.Context) error { return nil }

func (*emptySnapshotExec) Next(_ context.Context, req *chunk.Chunk) error {
	req.Reset()
	return nil
}

func (*emptySnapshotExec) Close() error { return nil }

// newMockTxn starts a transaction on a mock store.
func newMockTxn(t *testing.T) kv.Transaction {
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	txn, err := store.Begin()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, txn.Rollback()) })
	return txn
}

// setCollators fills the collators of the executor like the builder does.
func setCollators(us *UnionScanExec) {
	for _, tp := range exec.RetTypes(us) {
		us.collators = append(us.collators,
			collate.GetCollator(tp.GetCollate()))
	}
}

// newMergeScan builds a UnionScanExec that merges two
// snapshot rows with one uncommitted row by the virtual generated column. The
// uncommitted row loses the first comparison and wins the second one, so it is
// compared with the snapshot rows twice.
func newMergeScan(t *testing.T) (*UnionScanExec, *countingVirtualExpr) {
	cs := newCountingSchema()
	child := &emptySnapshotExec{
		BaseExecutor: exec.NewBaseExecutor(mock.NewContext(), cs.schema, 0),
	}
	base := exec.NewBaseExecutor(mock.NewContext(), cs.schema, 0, child)
	us := &UnionScanExec{
		BaseExecutor: base,
		memBuf:       newMockTxn(t).GetMemBuffer(),
		columns:      cs.colInfos,
		// The snapshot rows already carry the value of the generated column,
		// like the rows filled by the table layer do.
		snapshotRows: [][]types.Datum{
			types.MakeDatums(1, snapshotBaseA, snapshotBaseA),
			types.MakeDatums(2, snapshotBaseB, snapshotBaseB),
		},
		virtualColumnIndex: []int{2},
		addedRowsIter: &defaultRowsIter{data: [][]types.Datum{
			types.MakeDatums(addedHandle, addedBaseA, nil),
		}},
		compareExec: compareExec{usedIndex: []int{2}},
	}
	setCollators(us)
	us.snapshotChunkBuffer = us.NewChunk()
	return us, cs.counter
}

func TestUnionScanAddedRowComparedWithSnapshotRows(t *testing.T) {
	us, counter := newMergeScan(t)
	// The chunk has to hold all the merged rows in one batch.
	req := chunk.NewChunkWithCapacity(exec.RetTypes(us), mergedChunkCapacity)
	require.NoError(t, us.Next(context.Background(), req))
	require.Equal(t, mergedRows, req.NumRows())
	// The uncommitted row is compared with both snapshot rows, so it must be
	// evaluated once when it is fetched and not once per comparison. The two
	// snapshot rows are evaluated when they are returned.
	require.EqualValues(t, mergedRows, counter.count.Load())
	// The uncommitted row is merged by its evaluated sort key, not as a NULL
	// one, so it stays between the two snapshot rows.
	require.EqualValues(t, snapshotBaseA, req.GetRow(0).GetInt64(2))
	require.EqualValues(t, addedBaseA, req.GetRow(1).GetInt64(2))
	require.EqualValues(t, snapshotBaseB, req.GetRow(2).GetInt64(2))
}
