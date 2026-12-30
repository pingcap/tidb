// Copyright 2024 PingCAP, Inc.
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

package join

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/executor/internal/testutil"
	"github.com/pingcap/tidb/pkg/executor/internal/util"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

var leftCols = []*expression.Column{
	{Index: 0, RetType: types.NewFieldType(mysql.TypeLonglong)},
	{Index: 1, RetType: types.NewFieldType(mysql.TypeLonglong)},
	{Index: 2, RetType: types.NewFieldType(mysql.TypeLonglong)},
	{Index: 3, RetType: types.NewFieldType(mysql.TypeVarString)},
	{Index: 4, RetType: types.NewFieldType(mysql.TypeLonglong)},
}

var rightCols = []*expression.Column{
	{Index: 0, RetType: types.NewFieldType(mysql.TypeLonglong)},
	{Index: 1, RetType: types.NewFieldType(mysql.TypeLonglong)},
	{Index: 2, RetType: types.NewFieldType(mysql.TypeVarString)},
	{Index: 3, RetType: types.NewFieldType(mysql.TypeLonglong)},
	{Index: 4, RetType: types.NewFieldType(mysql.TypeLonglong)},
}

var retTypes = []*types.FieldType{
	types.NewFieldType(mysql.TypeLonglong),
	types.NewFieldType(mysql.TypeLonglong),
	types.NewFieldType(mysql.TypeVarString),
	types.NewFieldType(mysql.TypeLonglong),
	types.NewFieldType(mysql.TypeLonglong),
	types.NewFieldType(mysql.TypeVarString),
	types.NewFieldType(mysql.TypeLonglong),
	types.NewFieldType(mysql.TypeLonglong),
}

type spillTestParam struct {
	rightAsBuildSide          bool
	leftKeys                  []*expression.Column
	rightKeys                 []*expression.Column
	leftTypes                 []*types.FieldType
	rightTypes                []*types.FieldType
	leftUsed                  []int
	rightUsed                 []int
	otherCondition            expression.CNFExprs
	leftUsedByOtherCondition  []int
	rightUsedByOtherCondition []int
	memoryLimits              []int64
	fileNamePrefixForTest     string
}

func getExpectedResults(t *testing.T, ctx *mock.Context, info *hashJoinInfo, resultTypes []*types.FieldType, leftDataSource *testutil.MockDataSource, rightDataSource *testutil.MockDataSource) []chunk.Row {
	ctx.GetSessionVars().MemTracker = memory.NewTracker(memory.LabelForSQLText, -1)
	ctx.GetSessionVars().StmtCtx.MemTracker = memory.NewTracker(memory.LabelForSQLText, -1)
	ctx.GetSessionVars().StmtCtx.MemTracker.AttachTo(ctx.GetSessionVars().MemTracker)

	leftDataSource.PrepareChunks()
	rightDataSource.PrepareChunks()

	// Execute no spill hash join to get expected result
	hashJoinExec := buildHashJoinV2Exec(info)
	results := executeHashJoinExec(t, hashJoinExec)
	require.False(t, hashJoinExec.spillHelper.isSpillTriggeredForTest())
	return sortRows(results, resultTypes)
}

func testInnerJoinSpillCase1(t *testing.T, ctx *mock.Context, expectedResult []chunk.Row, info *hashJoinInfo, retTypes []*types.FieldType, leftDataSource *testutil.MockDataSource, rightDataSource *testutil.MockDataSource, memoryLimit int64) {
	ctx.GetSessionVars().MemTracker = memory.NewTracker(memory.LabelForSQLText, memoryLimit)
	ctx.GetSessionVars().StmtCtx.MemTracker = memory.NewTracker(memory.LabelForSQLText, -1)
	ctx.GetSessionVars().StmtCtx.MemTracker.AttachTo(ctx.GetSessionVars().MemTracker)

	leftDataSource.PrepareChunks()
	rightDataSource.PrepareChunks()
	hashJoinExec := buildHashJoinV2Exec(info)
	result := getSortedResults(t, hashJoinExec, retTypes)
	require.True(t, hashJoinExec.isAllMemoryClearedForTest())
	require.True(t, hashJoinExec.spillHelper.isSpillTriggedInBuildingStageForTest())
	require.False(t, hashJoinExec.spillHelper.areAllPartitionsSpilledForTest())
	require.False(t, hashJoinExec.spillHelper.isRespillTriggeredForTest())
	checkResults(t, retTypes, result, expectedResult)
}

func testInnerJoinSpillCase2(t *testing.T, ctx *mock.Context, expectedResult []chunk.Row, info *hashJoinInfo, retTypes []*types.FieldType, leftDataSource *testutil.MockDataSource, rightDataSource *testutil.MockDataSource, memoryLimit int64) {
	ctx.GetSessionVars().MemTracker = memory.NewTracker(memory.LabelForSQLText, memoryLimit)
	ctx.GetSessionVars().StmtCtx.MemTracker = memory.NewTracker(memory.LabelForSQLText, -1)
	ctx.GetSessionVars().StmtCtx.MemTracker.AttachTo(ctx.GetSessionVars().MemTracker)

	leftDataSource.PrepareChunks()
	rightDataSource.PrepareChunks()
	hashJoinExec := buildHashJoinV2Exec(info)
	result := getSortedResults(t, hashJoinExec, retTypes)
	require.True(t, hashJoinExec.isAllMemoryClearedForTest())
	require.True(t, hashJoinExec.spillHelper.isSpillTriggedInBuildingStageForTest())
	require.False(t, hashJoinExec.spillHelper.isRespillTriggeredForTest())
	checkResults(t, retTypes, result, expectedResult)
}

func testInnerJoinSpillCase3(t *testing.T, ctx *mock.Context, expectedResult []chunk.Row, info *hashJoinInfo, retTypes []*types.FieldType, leftDataSource *testutil.MockDataSource, rightDataSource *testutil.MockDataSource, memoryLimit int64) {
	ctx.GetSessionVars().MemTracker = memory.NewTracker(memory.LabelForSQLText, memoryLimit)
	ctx.GetSessionVars().StmtCtx.MemTracker = memory.NewTracker(memory.LabelForSQLText, -1)
	ctx.GetSessionVars().StmtCtx.MemTracker.AttachTo(ctx.GetSessionVars().MemTracker)

	leftDataSource.PrepareChunks()
	rightDataSource.PrepareChunks()
	hashJoinExec := buildHashJoinV2Exec(info)
	result := getSortedResults(t, hashJoinExec, retTypes)
	require.True(t, hashJoinExec.isAllMemoryClearedForTest())
	require.False(t, hashJoinExec.spillHelper.isSpillTriggedInBuildingStageForTest())
	require.False(t, hashJoinExec.spillHelper.areAllPartitionsSpilledForTest())
	require.False(t, hashJoinExec.spillHelper.isRespillTriggeredForTest())
	require.True(t, hashJoinExec.spillHelper.isSpillTriggeredBeforeBuildingHashTableForTest())
	checkResults(t, retTypes, result, expectedResult)
}

func testInnerJoinSpillCase4(t *testing.T, ctx *mock.Context, expectedResult []chunk.Row, info *hashJoinInfo, retTypes []*types.FieldType, leftDataSource *testutil.MockDataSource, rightDataSource *testutil.MockDataSource, memoryLimit int64) {
	ctx.GetSessionVars().MemTracker = memory.NewTracker(memory.LabelForSQLText, memoryLimit)
	ctx.GetSessionVars().StmtCtx.MemTracker = memory.NewTracker(memory.LabelForSQLText, -1)
	ctx.GetSessionVars().StmtCtx.MemTracker.AttachTo(ctx.GetSessionVars().MemTracker)

	leftDataSource.PrepareChunks()
	rightDataSource.PrepareChunks()
	hashJoinExec := buildHashJoinV2Exec(info)
	result := getSortedResults(t, hashJoinExec, retTypes)
	require.True(t, hashJoinExec.isAllMemoryClearedForTest())
	require.True(t, hashJoinExec.spillHelper.isSpillTriggedInBuildingStageForTest())
	require.True(t, hashJoinExec.spillHelper.areAllPartitionsSpilledForTest())
	require.True(t, hashJoinExec.spillHelper.isRespillTriggeredForTest())
	require.True(t, hashJoinExec.spillHelper.isProbeSkippedInRestoreForTest())
	checkResults(t, retTypes, result, expectedResult)
}

func testInnerJoinSpillCase5(t *testing.T, ctx *mock.Context, info *hashJoinInfo, leftDataSource *testutil.MockDataSource, rightDataSource *testutil.MockDataSource, memoryLimit int64) {
	ctx.GetSessionVars().MemTracker = memory.NewTracker(memory.LabelForSQLText, memoryLimit)
	ctx.GetSessionVars().StmtCtx.MemTracker = memory.NewTracker(memory.LabelForSQLText, -1)
	ctx.GetSessionVars().StmtCtx.MemTracker.AttachTo(ctx.GetSessionVars().MemTracker)

	leftDataSource.PrepareChunks()
	rightDataSource.PrepareChunks()
	hashJoinExec := buildHashJoinV2Exec(info)
	err := executeHashJoinExecAndGetError(t, hashJoinExec)
	require.NotEqual(t, nil, err)
	require.Equal(t, exceedMaxSpillRoundErrInfo, err.Error())
}

func testUnderApplyExec(t *testing.T, ctx *mock.Context, expectedResult []chunk.Row, info *hashJoinInfo, retTypes []*types.FieldType, leftDataSource *testutil.MockDataSource, rightDataSource *testutil.MockDataSource) {
	ctx.GetSessionVars().MemTracker = memory.NewTracker(memory.LabelForSQLText, 3000000)
	ctx.GetSessionVars().StmtCtx.MemTracker = memory.NewTracker(memory.LabelForSQLText, -1)
	ctx.GetSessionVars().StmtCtx.MemTracker.AttachTo(ctx.GetSessionVars().MemTracker)

	hashJoinExec := buildHashJoinV2Exec(info)
	for range 10 {
		leftDataSource.PrepareChunks()
		rightDataSource.PrepareChunks()
		result := getSortedResults(t, hashJoinExec, retTypes)
		require.True(t, hashJoinExec.isAllMemoryClearedForTest())
		require.True(t, hashJoinExec.spillHelper.isSpillTriggedInBuildingStageForTest())
		require.False(t, hashJoinExec.spillHelper.areAllPartitionsSpilledForTest())
		require.False(t, hashJoinExec.spillHelper.isRespillTriggeredForTest())
		checkResults(t, retTypes, result, expectedResult)
	}
	snapshot, found := ctx.GetSessionVars().StmtCtx.RuntimeStatsColl.GetRootHashStateRowsSnapshot(hashJoinExec.ID())
	require.True(t, found)
	require.False(t, snapshot.Invalid())
	require.Positive(t, snapshot.Rows)
}

func getReturnTypes(joinType base.JoinType, param spillTestParam) []*types.FieldType {
	resultTypes := make([]*types.FieldType, 0, len(param.leftUsed)+len(param.rightUsed))
	for _, colIndex := range param.leftUsed {
		resultTypes = append(resultTypes, param.leftTypes[colIndex].Clone())
		if joinType == base.RightOuterJoin {
			resultTypes[len(resultTypes)-1].DelFlag(mysql.NotNullFlag)
		}
	}
	for _, colIndex := range param.rightUsed {
		resultTypes = append(resultTypes, param.rightTypes[colIndex].Clone())
		if joinType == base.LeftOuterJoin {
			resultTypes[len(resultTypes)-1].DelFlag(mysql.NotNullFlag)
		}
	}
	if joinType == base.LeftOuterSemiJoin || joinType == base.AntiLeftOuterSemiJoin {
		resultTypes = append(resultTypes, types.NewFieldType(mysql.TypeTiny))
	}
	return resultTypes
}

// Case 1: Trigger spill during the building of row table and spill partial partitions
// Case 2: Trigger spill during the building of row table and spill all partitions
// Case 3: Trigger spill between the creation of hash table and the completion of building row table, then spill partial partitions
// Case 4: Trigger re-spill
// Case 5: Trigger re-spill and exceed max spill round
func testSpill(t *testing.T, ctx *mock.Context, joinType base.JoinType, leftDataSource *testutil.MockDataSource, rightDataSource *testutil.MockDataSource, param spillTestParam) {
	returnTypes := getReturnTypes(joinType, param)

	var buildKeys []*expression.Column
	var probeKeys []*expression.Column
	if param.rightAsBuildSide {
		buildKeys = param.rightKeys
		probeKeys = param.leftKeys
	} else {
		buildKeys = param.leftKeys
		probeKeys = param.rightKeys
	}

	info := &hashJoinInfo{
		ctx:                   ctx,
		schema:                buildSchema(returnTypes),
		leftExec:              leftDataSource,
		rightExec:             rightDataSource,
		joinType:              joinType,
		rightAsBuildSide:      param.rightAsBuildSide,
		buildKeys:             buildKeys,
		probeKeys:             probeKeys,
		lUsed:                 param.leftUsed,
		rUsed:                 param.rightUsed,
		otherCondition:        param.otherCondition,
		lUsedInOtherCondition: param.leftUsedByOtherCondition,
		rUsedInOtherCondition: param.rightUsedByOtherCondition,
		fileNamePrefixForTest: param.fileNamePrefixForTest,
	}
	expectedResult := getExpectedResults(t, ctx, info, returnTypes, leftDataSource, rightDataSource)
	testInnerJoinSpillCase1(t, ctx, expectedResult, info, returnTypes, leftDataSource, rightDataSource, param.memoryLimits[0])
	testInnerJoinSpillCase2(t, ctx, expectedResult, info, returnTypes, leftDataSource, rightDataSource, param.memoryLimits[1])
	testInnerJoinSpillCase3(t, ctx, expectedResult, info, returnTypes, leftDataSource, rightDataSource, param.memoryLimits[2])
	testInnerJoinSpillCase4(t, ctx, expectedResult, info, returnTypes, leftDataSource, rightDataSource, param.memoryLimits[3])
	testInnerJoinSpillCase5(t, ctx, info, leftDataSource, rightDataSource, param.memoryLimits[4])
}

func TestInnerJoinSpillBasic(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TempStoragePath = t.TempDir()
	})
	testFuncName := util.GetFunctionName()

	ctx := mock.NewContext()
	ctx.GetSessionVars().InitChunkSize = 32
	ctx.GetSessionVars().MaxChunkSize = 32
	leftDataSource, rightDataSource := buildLeftAndRightDataSource(ctx, leftCols, rightCols, false)

	intTp := types.NewFieldType(mysql.TypeLonglong)
	intTp.AddFlag(mysql.NotNullFlag)
	stringTp := types.NewFieldType(mysql.TypeVarString)
	stringTp.AddFlag(mysql.NotNullFlag)

	leftTypes := []*types.FieldType{intTp, intTp, intTp, stringTp, intTp}
	rightTypes := []*types.FieldType{intTp, intTp, stringTp, intTp, intTp}

	leftKeys := []*expression.Column{
		{Index: 1, RetType: intTp},
		{Index: 3, RetType: stringTp},
	}
	rightKeys := []*expression.Column{
		{Index: 0, RetType: intTp},
		{Index: 2, RetType: stringTp},
	}

	params := []spillTestParam{
		// Normal case
		{true, leftKeys, rightKeys, leftTypes, rightTypes, []int{0, 1, 3, 4}, []int{0, 2, 3, 4}, nil, nil, nil, []int64{3000000, 2000000, 5000000, 400000, 10000}, testFuncName},
		{false, leftKeys, rightKeys, leftTypes, rightTypes, []int{0, 1, 3, 4}, []int{0, 2, 3, 4}, nil, nil, nil, []int64{3000000, 2000000, 5000000, 400000, 10000}, testFuncName},
		// rightUsed is empty
		{true, leftKeys, rightKeys, leftTypes, rightTypes, []int{0, 1, 3, 4}, []int{}, nil, nil, nil, []int64{2000000, 2000000, 3000000, 200000, 10000}, testFuncName},
		{false, leftKeys, rightKeys, leftTypes, rightTypes, []int{0, 1, 3, 4}, []int{}, nil, nil, nil, []int64{3000000, 2000000, 5000000, 400000, 10000}, testFuncName},
		// leftUsed is empty
		{true, leftKeys, rightKeys, leftTypes, rightTypes, []int{}, []int{0, 2, 3, 4}, nil, nil, nil, []int64{3000000, 2000000, 5000000, 400000, 10000}, testFuncName},
		{false, leftKeys, rightKeys, leftTypes, rightTypes, []int{}, []int{0, 2, 3, 4}, nil, nil, nil, []int64{2000000, 2000000, 3000000, 200000, 10000}, testFuncName},
	}

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/join/slowWorkers", "return(true)")

	spillChunkSize = 100

	for _, param := range params {
		testSpill(t, ctx, base.InnerJoin, leftDataSource, rightDataSource, param)
	}
	util.CheckNoLeakFiles(t, testFuncName)
}

func TestInnerJoinSpillWithOtherCondition(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TempStoragePath = t.TempDir()
	})
	testFuncName := util.GetFunctionName()

	ctx := mock.NewContext()
	ctx.GetSessionVars().InitChunkSize = 32
	ctx.GetSessionVars().MaxChunkSize = 32
	leftDataSource, rightDataSource := buildLeftAndRightDataSource(ctx, leftCols, rightCols, false)

	nullableIntTp := types.NewFieldType(mysql.TypeLonglong)
	intTp := types.NewFieldType(mysql.TypeLonglong)
	intTp.AddFlag(mysql.NotNullFlag)
	stringTp := types.NewFieldType(mysql.TypeVarString)
	stringTp.AddFlag(mysql.NotNullFlag)

	leftTypes := []*types.FieldType{intTp, intTp, intTp, stringTp, intTp}
	rightTypes := []*types.FieldType{intTp, intTp, stringTp, intTp, intTp}

	leftKeys := []*expression.Column{
		{Index: 1, RetType: intTp},
		{Index: 3, RetType: stringTp},
	}
	rightKeys := []*expression.Column{
		{Index: 0, RetType: intTp},
		{Index: 2, RetType: stringTp},
	}

	tinyTp := types.NewFieldType(mysql.TypeTiny)
	a := &expression.Column{Index: 0, RetType: nullableIntTp}
	b := &expression.Column{Index: 9, RetType: nullableIntTp}
	sf, err := expression.NewFunction(mock.NewContext(), ast.GT, tinyTp, a, b)
	require.NoError(t, err, "error when create other condition")
	otherCondition := make(expression.CNFExprs, 0)
	otherCondition = append(otherCondition, sf)

	params := []spillTestParam{
		{true, leftKeys, rightKeys, leftTypes, rightTypes, []int{0, 1, 3, 4}, []int{0, 2, 3, 4}, otherCondition, []int{0}, []int{4}, []int64{3000000, 2000000, 5000000, 400000, 10000}, testFuncName},
		{false, leftKeys, rightKeys, leftTypes, rightTypes, []int{0, 1, 3, 4}, []int{0, 2, 3, 4}, otherCondition, []int{0}, []int{4}, []int64{3000000, 2000000, 5000000, 400000, 10000}, testFuncName},
	}

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/join/slowWorkers", "return(true)")

	spillChunkSize = 100

	for _, param := range params {
		testSpill(t, ctx, base.InnerJoin, leftDataSource, rightDataSource, param)
	}
	util.CheckNoLeakFiles(t, testFuncName)
}

// Hash join executor may be repeatedly closed and opened
func TestInnerJoinUnderApplyExec(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TempStoragePath = t.TempDir()
	})
	testFuncName := util.GetFunctionName()

	ctx := mock.NewContext()
	ctx.GetSessionVars().InitChunkSize = 32
	ctx.GetSessionVars().MaxChunkSize = 32
	ctx.GetSessionVars().StmtCtx.RuntimeStatsColl = execdetails.NewRuntimeStatsColl(nil)
	leftDataSource, rightDataSource := buildLeftAndRightDataSource(ctx, leftCols, rightCols, false)

	info := &hashJoinInfo{
		ctx:              ctx,
		schema:           buildSchema(retTypes),
		planID:           1,
		leftExec:         leftDataSource,
		rightExec:        rightDataSource,
		joinType:         base.InnerJoin,
		rightAsBuildSide: true,
		buildKeys: []*expression.Column{
			{Index: 0, RetType: types.NewFieldType(mysql.TypeLonglong)},
			{Index: 2, RetType: types.NewFieldType(mysql.TypeVarString)},
		},
		probeKeys: []*expression.Column{
			{Index: 1, RetType: types.NewFieldType(mysql.TypeLonglong)},
			{Index: 3, RetType: types.NewFieldType(mysql.TypeVarString)},
		},
		lUsed:                 []int{0, 1, 3, 4},
		rUsed:                 []int{0, 2, 3, 4},
		otherCondition:        expression.CNFExprs{},
		lUsedInOtherCondition: []int{0},
		rUsedInOtherCondition: []int{4},
		fileNamePrefixForTest: testFuncName,
	}

	spillChunkSize = 100

	expectedResult := getExpectedResults(t, ctx, info, retTypes, leftDataSource, rightDataSource)
	testUnderApplyExec(t, ctx, expectedResult, info, retTypes, leftDataSource, rightDataSource)
	joinedRows, found := ctx.GetSessionVars().StmtCtx.RuntimeStatsColl.GetRootJoinedRows(info.planID)
	require.True(t, found)
	// One non-spilling reference run plus ten executions that spill and restore.
	require.Equal(t, int64(11*len(expectedResult)), joinedRows)
	util.CheckNoLeakFiles(t, testFuncName)
}

func TestHashJoinV2HashStateAcrossRepeatedOpen(t *testing.T) {
	ctx := mock.NewContext()
	ctx.GetSessionVars().InitChunkSize = 7
	ctx.GetSessionVars().MaxChunkSize = 7
	ctx.GetSessionVars().StmtCtx.RuntimeStatsColl = execdetails.NewRuntimeStatsColl(nil)

	intType := types.NewFieldType(mysql.TypeLonglong)
	intType.AddFlag(mysql.NotNullFlag)
	newSource := func() *testutil.MockDataSource {
		return testutil.BuildMockDataSource(testutil.MockDataSourceParameters{
			Ctx:        ctx,
			DataSchema: expression.NewSchema(&expression.Column{Index: 0, RetType: intType}),
			Rows:       11,
			GenDataFunc: func(row int, _ *types.FieldType) any {
				return int64(row)
			},
		})
	}
	leftDataSource := newSource()
	rightDataSource := newSource()
	allBuildChunks := rightDataSource.GenData
	require.Len(t, allBuildChunks, 2)

	joinKey := &expression.Column{Index: 0, RetType: intType}
	hashJoinExec := buildHashJoinV2Exec(&hashJoinInfo{
		ctx:              ctx,
		schema:           expression.NewSchema(&expression.Column{Index: 0, RetType: intType}),
		planID:           1,
		leftExec:         leftDataSource,
		rightExec:        rightDataSource,
		joinType:         base.InnerJoin,
		rightAsBuildSide: true,
		buildKeys:        []*expression.Column{joinKey},
		probeKeys:        []*expression.Column{joinKey},
		rUsed:            []int{0},
	})

	// The first execution builds seven rows. The second uses the same executor
	// with eleven build rows, exercising RuntimeStatsColl's repeated-open merge.
	rightDataSource.GenData = allBuildChunks[:1]
	leftDataSource.PrepareChunks()
	rightDataSource.PrepareChunks()
	executeHashJoinExec(t, hashJoinExec)
	rightDataSource.GenData = allBuildChunks
	leftDataSource.PrepareChunks()
	rightDataSource.PrepareChunks()
	executeHashJoinExec(t, hashJoinExec)

	snapshot, found := ctx.GetSessionVars().StmtCtx.RuntimeStatsColl.GetRootHashStateRowsSnapshot(hashJoinExec.ID())
	require.True(t, found)
	require.Equal(t, int64(18), snapshot.Rows)
	require.False(t, snapshot.Invalid())

	joinedRows, found := ctx.GetSessionVars().StmtCtx.RuntimeStatsColl.GetRootJoinedRows(hashJoinExec.ID())
	require.True(t, found)
	require.Equal(t, int64(18), joinedRows)

	// Opening and closing without probing must not publish the previous count again.
	require.NoError(t, hashJoinExec.Open(t.Context()))
	require.NoError(t, hashJoinExec.Close())
	joinedRows, found = ctx.GetSessionVars().StmtCtx.RuntimeStatsColl.GetRootJoinedRows(hashJoinExec.ID())
	require.True(t, found)
	require.Equal(t, int64(18), joinedRows)

	// A later attempt failing before lookup construction must retain the rows
	// already built. Statement outcome, not the counter, controls publication.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/join/issue51998", "return(true)")
	leftDataSource.PrepareChunks()
	rightDataSource.PrepareChunks()
	err := executeHashJoinExecAndGetError(t, hashJoinExec)
	require.EqualError(t, err, "issue51998 build return error")
	snapshot, found = ctx.GetSessionVars().StmtCtx.RuntimeStatsColl.GetRootHashStateRowsSnapshot(hashJoinExec.ID())
	require.True(t, found)
	require.False(t, snapshot.Invalid())
	require.Equal(t, int64(18), snapshot.Rows)
	joinedRows, found = ctx.GetSessionVars().StmtCtx.RuntimeStatsColl.GetRootJoinedRows(hashJoinExec.ID())
	require.True(t, found)
	require.Equal(t, int64(18), joinedRows)
}

func prepareCorruptedRestorePartitions(t *testing.T, e *HashJoinV2Exec, tmpDir, prefix string) string {
	t.Helper()
	e.spillHelper.init()
	payload := []byte(strings.Repeat("x", 1024))
	newPartition := func(corrupt bool) (*restorePartition, string) {
		buildDisks := make([]*chunk.DataInDiskByChunks, e.Concurrency)
		probeDisks := make([]*chunk.DataInDiskByChunks, e.Concurrency)
		filePrefix := prefix
		if corrupt {
			filePrefix = prefix + "_corrupt_"
		} else {
			filePrefix = prefix + "_extra_"
		}
		for i := range int(e.Concurrency) {
			bd := chunk.NewDataInDiskByChunks(e.spillHelper.buildSpillChkFieldTypes, filePrefix)
			bd.GetDiskTracker().AttachTo(e.diskTracker)
			buildDisks[i] = bd

			pd := chunk.NewDataInDiskByChunks(e.spillHelper.probeSpillFieldTypes, filePrefix)
			pd.GetDiskTracker().AttachTo(e.diskTracker)
			probeDisks[i] = pd
		}

		chk := chunk.NewChunkWithCapacity(e.spillHelper.buildSpillChkFieldTypes, 32)
		for rowIdx := range 32 {
			chk.AppendUint64(0, uint64(rowIdx))
			chk.AppendBytes(1, []byte{1})
			chk.AppendBytes(2, payload)
		}
		require.NoError(t, buildDisks[0].Add(chk))

		entries, err := os.ReadDir(tmpDir)
		require.NoError(t, err)
		var spillFile string
		matched := 0
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), filePrefix) {
				spillFile = filepath.Join(tmpDir, entry.Name())
				matched++
			}
		}
		require.Equal(t, 1, matched)
		if corrupt {
			require.NoError(t, os.Truncate(spillFile, 0))
		}
		return &restorePartition{
			buildSideChunks: buildDisks,
			probeSideChunks: probeDisks,
			round:           1,
		}, spillFile
	}

	// Push an extra untouched partition with a real spill file underneath the
	// corrupted top partition to verify Close() cleans up remaining stacked
	// partitions after a restore error.
	extraPartition, extraSpillFile := newPartition(false)
	corruptPartition, _ := newPartition(true)
	e.spillHelper.stack.push(extraPartition)
	e.spillHelper.stack.push(corruptPartition)
	return extraSpillFile
}

func TestHashJoinV2RestoreBuildError(t *testing.T) {
	defer config.RestoreFunc()()
	tmpDir := t.TempDir()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TempStoragePath = tmpDir
	})
	testFuncName := util.GetFunctionName()

	intType := types.NewFieldType(mysql.TypeLonglong)
	intType.AddFlag(mysql.NotNullFlag)
	joinKey := &expression.Column{Index: 0, RetType: intType}
	colSchema := expression.NewSchema(&expression.Column{Index: 0, RetType: intType})
	joinSchema := expression.NewSchema(
		&expression.Column{Index: 0, RetType: intType},
		&expression.Column{Index: 1, RetType: intType},
	)

	newSource := func(ctx *mock.Context, rows int) *testutil.MockDataSource {
		return testutil.BuildMockDataSource(testutil.MockDataSourceParameters{
			Ctx:        ctx,
			DataSchema: colSchema,
			Rows:       rows,
			GenDataFunc: func(row int, _ *types.FieldType) any {
				return int64(row)
			},
		})
	}

	joinTypes := []struct {
		name     string
		joinType base.JoinType
	}{
		{name: "InnerJoin", joinType: base.InnerJoin},
		{name: "LeftOuterJoin", joinType: base.LeftOuterJoin},
	}
	modes := []struct {
		name       string
		round0Rows int
	}{
		{name: "AllSpilledRound0", round0Rows: 0},
		{name: "PartialSpilledRound0", round0Rows: 5},
	}

	caseIdx := 0
	for _, jt := range joinTypes {
		for _, mode := range modes {
			caseIdx++
			t.Run(jt.name+"_"+mode.name, func(t *testing.T) {
				ctx := mock.NewContext()
				ctx.GetSessionVars().InitChunkSize = 4
				ctx.GetSessionVars().MaxChunkSize = 4

				leftDS := newSource(ctx, mode.round0Rows)
				rightDS := newSource(ctx, mode.round0Rows)
				leftDS.PrepareChunks()
				rightDS.PrepareChunks()

				prefix := testFuncName + "_" + jt.name + "_" + mode.name
				e := buildHashJoinV2Exec(&hashJoinInfo{
					ctx:                   ctx,
					schema:                joinSchema,
					planID:                caseIdx,
					leftExec:              leftDS,
					rightExec:             rightDS,
					joinType:              jt.joinType,
					rightAsBuildSide:      true,
					buildKeys:             []*expression.Column{joinKey},
					probeKeys:             []*expression.Column{joinKey},
					lUsed:                 []int{0},
					rUsed:                 []int{0},
					fileNamePrefixForTest: prefix,
				})

				runCtx := context.Background()
				require.NoError(t, e.Open(runCtx))
				closed := false
				defer func() {
					if !closed {
						_ = e.Close()
					}
				}()
				extraSpillFile := prepareCorruptedRestorePartitions(t, e, tmpDir, prefix)
				_, statErr := os.Stat(extraSpillFile)
				require.NoError(t, statErr)
				require.Positive(t, e.diskTracker.BytesConsumed())
				if mode.round0Rows == 0 {
					e.spillHelper.spillTriggered = true
				}

				chk := exec.NewFirstChunk(e)
				round0Produced := 0
				var gotErr error
				for {
					gotErr = exec.Next(runCtx, e, chk)
					if gotErr != nil || chk.NumRows() == 0 {
						break
					}
					round0Produced += chk.NumRows()
				}

				require.Error(t, gotErr)
				require.True(t, e.inRestore)
				require.Equal(t, mode.round0Rows, round0Produced)
				closed = true
				require.NoError(t, e.Close())
				_, statErr = os.Stat(extraSpillFile)
				require.ErrorIs(t, statErr, os.ErrNotExist)
				require.Equal(t, int64(0), e.diskTracker.BytesConsumed())
			})
		}
	}
	util.CheckNoLeakFiles(t, testFuncName)
}

func TestHashJoinV2RestoreBuildErrorOnEarlyClose(t *testing.T) {
	defer config.RestoreFunc()()
	tmpDir := t.TempDir()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TempStoragePath = tmpDir
	})
	testFuncName := util.GetFunctionName()

	intType := types.NewFieldType(mysql.TypeLonglong)
	intType.AddFlag(mysql.NotNullFlag)
	joinKey := &expression.Column{Index: 0, RetType: intType}
	colSchema := expression.NewSchema(&expression.Column{Index: 0, RetType: intType})
	joinSchema := expression.NewSchema(
		&expression.Column{Index: 0, RetType: intType},
		&expression.Column{Index: 1, RetType: intType},
	)

	for iter := range 10 {
		ctx := mock.NewContext()
		ctx.GetSessionVars().InitChunkSize = 2
		ctx.GetSessionVars().MaxChunkSize = 2

		newSource := func() *testutil.MockDataSource {
			return testutil.BuildMockDataSource(testutil.MockDataSourceParameters{
				Ctx:        ctx,
				DataSchema: colSchema,
				Rows:       6,
				GenDataFunc: func(row int, _ *types.FieldType) any {
					return int64(row)
				},
			})
		}
		leftDS := newSource()
		rightDS := newSource()
		leftDS.PrepareChunks()
		rightDS.PrepareChunks()

		prefix := testFuncName
		e := buildHashJoinV2Exec(&hashJoinInfo{
			ctx:                   ctx,
			schema:                joinSchema,
			planID:                100 + iter,
			leftExec:              leftDS,
			rightExec:             rightDS,
			joinType:              base.InnerJoin,
			rightAsBuildSide:      true,
			buildKeys:             []*expression.Column{joinKey},
			probeKeys:             []*expression.Column{joinKey},
			lUsed:                 []int{0},
			rUsed:                 []int{0},
			fileNamePrefixForTest: prefix,
		})

		runCtx := context.Background()
		require.NoError(t, e.Open(runCtx))
		extraSpillFile := prepareCorruptedRestorePartitions(t, e, tmpDir, prefix)
		_, statErr := os.Stat(extraSpillFile)
		require.NoError(t, statErr)
		require.Positive(t, e.diskTracker.BytesConsumed())

		chk := exec.NewFirstChunk(e)
		require.NoError(t, exec.Next(runCtx, e, chk))
		require.Positive(t, chk.NumRows())
		// Simulate an upstream Limit closing the executor before draining restore results.
		require.NoError(t, e.Close())
		_, statErr = os.Stat(extraSpillFile)
		require.ErrorIs(t, statErr, os.ErrNotExist)
		require.Equal(t, int64(0), e.diskTracker.BytesConsumed())
	}
	util.CheckNoLeakFiles(t, testFuncName)
}
