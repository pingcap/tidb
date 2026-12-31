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

package aggregate_test

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/executor/aggfuncs"
	"github.com/pingcap/tidb/pkg/executor/aggregate"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/executor/internal/testutil"
	"github.com/pingcap/tidb/pkg/executor/internal/util"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/aggregation"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
	"github.com/stretchr/testify/require"
)

// Chunk schema in this test file: | column0: string | column1: float64 |

const hashAggRuntimeStatsPlanID = 1

func generateData(rowNum int, ndv int) ([]string, []float64) {
	keys := make([]string, 0)
	for range ndv {
		keys = append(keys, util.GenerateRandomString(5))
	}

	col0Data := make([]string, 0)
	col1Data := make([]float64, 0)

	// Generate data
	for range rowNum {
		key := keys[rand.Intn(ndv)]
		col0Data = append(col0Data, key)
		col1Data = append(col1Data, float64(rand.Intn(10000000)))
	}

	// Shuffle data
	rand.Shuffle(rowNum, func(i, j int) {
		col0Data[i], col0Data[j] = col0Data[j], col0Data[i]
		// There is no need to shuffle col2Data as all of it's values are 1.
	})
	return col0Data, col1Data
}

func buildMockDataSource(opt testutil.MockDataSourceParameters, col0Data []string, col1Data []float64) *testutil.MockDataSource {
	baseExec := exec.NewBaseExecutor(opt.Ctx, opt.DataSchema, 0)
	mockDatasource := &testutil.MockDataSource{
		BaseExecutor: baseExec,
		ChunkPtr:     0,
		P:            opt,
		GenData:      nil,
		Chunks:       nil}

	maxChunkSize := mockDatasource.MaxChunkSize()
	rowNum := len(col0Data)
	mockDatasource.GenData = make([]*chunk.Chunk, (rowNum+maxChunkSize-1)/maxChunkSize)
	for i := range mockDatasource.GenData {
		mockDatasource.GenData[i] = chunk.NewChunkWithCapacity(exec.RetTypes(mockDatasource), maxChunkSize)
	}

	for i := range rowNum {
		chkIdx := i / maxChunkSize
		mockDatasource.GenData[chkIdx].AppendString(0, col0Data[i])
		mockDatasource.GenData[chkIdx].AppendFloat64(1, col1Data[i])
	}

	return mockDatasource
}

func generateCMPFunc(fieldTypes []*types.FieldType) func(chunk.Row, chunk.Row) int {
	cmpFuncs := make([]chunk.CompareFunc, 0, len(fieldTypes))
	for _, colType := range fieldTypes {
		cmpFuncs = append(cmpFuncs, chunk.GetCompareFunc(colType))
	}

	cmp := func(rowI, rowJ chunk.Row) int {
		for i, cmpFunc := range cmpFuncs {
			cmp := cmpFunc(rowI, i, rowJ, i)
			if cmp != 0 {
				return cmp
			}
		}
		return 0
	}

	return cmp
}

func sortRows(rows []chunk.Row, fieldTypes []*types.FieldType) []chunk.Row {
	cmp := generateCMPFunc(fieldTypes)

	sort.Slice(rows, func(i, j int) bool {
		return cmp(rows[i], rows[j]) < 0
	})
	return rows
}

func generateResult(t *testing.T, ctx *mock.Context, dataSource *testutil.MockDataSource, fileNamePrefixForTest string) []chunk.Row {
	aggExec := buildHashAggExecutor(t, ctx, dataSource, fileNamePrefixForTest)
	dataSource.PrepareChunks()
	tmpCtx := context.Background()
	resultRows := make([]chunk.Row, 0)
	aggExec.Open(tmpCtx)
	for {
		chk := exec.NewFirstChunk(aggExec)
		err := aggExec.Next(tmpCtx, chk)
		require.Equal(t, nil, err)
		if chk.NumRows() == 0 {
			break
		}

		rowNum := chk.NumRows()
		for i := range rowNum {
			resultRows = append(resultRows, chk.GetRow(i))
		}
	}
	require.False(t, aggExec.IsInvalidMemoryUsageTrackingForTest())
	aggExec.Close()

	require.False(t, aggExec.IsSpillTriggeredForTest())
	return sortRows(resultRows, getRetTypes())
}

func getRetTypes() []*types.FieldType {
	return []*types.FieldType{
		types.NewFieldType(mysql.TypeVarString),
		types.NewFieldType(mysql.TypeDouble),
		types.NewFieldType(mysql.TypeLonglong),
		types.NewFieldType(mysql.TypeDouble),
		types.NewFieldType(mysql.TypeDouble),
		types.NewFieldType(mysql.TypeDouble),
		types.NewFieldType(mysql.TypeDouble),
		types.NewFieldType(mysql.TypeDouble),
		types.NewFieldType(mysql.TypeDouble),
		types.NewFieldType(mysql.TypeDouble),
		types.NewFieldType(mysql.TypeDouble),
	}
}

func getDistinctRetTypes() []*types.FieldType {
	return []*types.FieldType{
		types.NewFieldType(mysql.TypeVarString),
		types.NewFieldType(mysql.TypeLonglong),
		types.NewFieldType(mysql.TypeLonglong),
		types.NewFieldType(mysql.TypeDouble),
		types.NewFieldType(mysql.TypeDouble),
		types.NewFieldType(mysql.TypeDouble),
		types.NewFieldType(mysql.TypeDouble),
		types.NewFieldType(mysql.TypeLonglong),
	}
}

func getDistinctOutputSchema() *expression.Schema {
	retTypes := getDistinctRetTypes()
	cols := make([]*expression.Column, 0, len(retTypes))
	for i, retType := range retTypes {
		cols = append(cols, &expression.Column{Index: i, RetType: retType})
	}
	return expression.NewSchema(cols...)
}

func getColumns() []*expression.Column {
	return []*expression.Column{
		{Index: 0, RetType: types.NewFieldType(mysql.TypeVarString)},
		{Index: 1, RetType: types.NewFieldType(mysql.TypeDouble)},
		{Index: 1, RetType: types.NewFieldType(mysql.TypeDouble)},
		{Index: 1, RetType: types.NewFieldType(mysql.TypeDouble)},
		{Index: 1, RetType: types.NewFieldType(mysql.TypeDouble)},
		{Index: 1, RetType: types.NewFieldType(mysql.TypeDouble)},
		{Index: 1, RetType: types.NewFieldType(mysql.TypeDouble)},
		{Index: 1, RetType: types.NewFieldType(mysql.TypeDouble)},
		{Index: 1, RetType: types.NewFieldType(mysql.TypeDouble)},
		{Index: 1, RetType: types.NewFieldType(mysql.TypeDouble)},
		{Index: 1, RetType: types.NewFieldType(mysql.TypeDouble)},
	}
}

func getSchema() *expression.Schema {
	return expression.NewSchema(getColumns()...)
}

func getMockDataSourceParameters(ctx sessionctx.Context) testutil.MockDataSourceParameters {
	return testutil.MockDataSourceParameters{
		DataSchema: getSchema(),
		Ctx:        ctx,
	}
}

func buildHashAggExecutor(t *testing.T, ctx sessionctx.Context, child exec.Executor, fileNamePrefixForTest string) *aggregate.HashAggExec {
	if err := ctx.GetSessionVars().SetSystemVar(vardef.TiDBHashAggFinalConcurrency, fmt.Sprintf("%v", 5)); err != nil {
		t.Fatal(err)
	}
	if err := ctx.GetSessionVars().SetSystemVar(vardef.TiDBHashAggPartialConcurrency, fmt.Sprintf("%v", 5)); err != nil {
		t.Fatal(err)
	}

	childCols := getColumns()
	schema := expression.NewSchema(childCols...)
	groupItems := []expression.Expression{childCols[0]}

	var err error
	var aggFirstRow *aggregation.AggFuncDesc
	var aggSum *aggregation.AggFuncDesc
	var aggCount *aggregation.AggFuncDesc
	var aggAvg *aggregation.AggFuncDesc
	var aggMin *aggregation.AggFuncDesc
	var aggMax *aggregation.AggFuncDesc
	var aggVarPop *aggregation.AggFuncDesc
	var aggVarSamp *aggregation.AggFuncDesc
	var aggStddevPop *aggregation.AggFuncDesc
	var aggStddevSamp *aggregation.AggFuncDesc
	var aggApproxPercentile *aggregation.AggFuncDesc
	aggFirstRow, err = aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncFirstRow, []expression.Expression{childCols[0]}, false)
	if err != nil {
		t.Fatal(err)
	}

	aggSum, err = aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncSum, []expression.Expression{childCols[1]}, false)
	if err != nil {
		t.Fatal(err)
	}

	aggCount, err = aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{childCols[1]}, false)
	if err != nil {
		t.Fatal(err)
	}

	aggAvg, err = aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncAvg, []expression.Expression{childCols[1]}, false)
	if err != nil {
		t.Fatal(err)
	}

	aggMin, err = aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncMin, []expression.Expression{childCols[1]}, false)
	if err != nil {
		t.Fatal(err)
	}

	aggMax, err = aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncMax, []expression.Expression{childCols[1]}, false)
	if err != nil {
		t.Fatal(err)
	}

	aggVarPop, err = aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncVarPop, []expression.Expression{childCols[1]}, false)
	if err != nil {
		t.Fatal(err)
	}

	aggVarSamp, err = aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncVarSamp, []expression.Expression{childCols[1]}, false)
	if err != nil {
		t.Fatal(err)
	}

	aggStddevPop, err = aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncStddevPop, []expression.Expression{childCols[1]}, false)
	if err != nil {
		t.Fatal(err)
	}

	aggStddevSamp, err = aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncStddevSamp, []expression.Expression{childCols[1]}, false)
	if err != nil {
		t.Fatal(err)
	}

	percentile := &expression.Constant{Value: types.NewIntDatum(50), RetType: types.NewFieldType(mysql.TypeLong)}
	aggApproxPercentile, err = aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncApproxPercentile,
		[]expression.Expression{childCols[1], percentile}, false)
	if err != nil {
		t.Fatal(err)
	}

	aggFuncs := []*aggregation.AggFuncDesc{
		aggFirstRow,
		aggSum,
		aggCount,
		aggAvg,
		aggMin,
		aggMax,
		aggVarPop,
		aggVarSamp,
		aggStddevPop,
		aggStddevSamp,
		aggApproxPercentile,
	}

	aggExec := &aggregate.HashAggExec{
		BaseExecutor:          exec.NewBaseExecutor(ctx, schema, hashAggRuntimeStatsPlanID, child),
		Sc:                    ctx.GetSessionVars().StmtCtx,
		PartialAggFuncs:       make([]aggfuncs.AggFunc, 0, len(aggFuncs)),
		FinalAggFuncs:         make([]aggfuncs.AggFunc, 0, len(aggFuncs)),
		GroupByItems:          groupItems,
		IsUnparallelExec:      false,
		FileNamePrefixForTest: fileNamePrefixForTest,
	}

	partialOrdinal := 0
	for i, aggDesc := range aggFuncs {
		ordinal := []int{partialOrdinal}
		partialOrdinal++
		if aggDesc.Name == ast.AggFuncAvg {
			ordinal = append(ordinal, partialOrdinal+1)
			partialOrdinal++
		}
		partialAggDesc, finalDesc := aggDesc.Split(ordinal)
		partialAggFunc := aggfuncs.Build(ctx.GetExprCtx(), partialAggDesc, i)
		finalAggFunc := aggfuncs.Build(ctx.GetExprCtx(), finalDesc, i)
		aggExec.PartialAggFuncs = append(aggExec.PartialAggFuncs, partialAggFunc)
		aggExec.FinalAggFuncs = append(aggExec.FinalAggFuncs, finalAggFunc)
	}

	aggExec.SetChildren(0, child)
	return aggExec
}

func buildDistinctHashAggExecutor(t *testing.T, ctx sessionctx.Context, child exec.Executor, fileNamePrefixForTest string) *aggregate.HashAggExec {
	if err := ctx.GetSessionVars().SetSystemVar(vardef.TiDBHashAggFinalConcurrency, fmt.Sprintf("%v", 5)); err != nil {
		t.Fatal(err)
	}
	if err := ctx.GetSessionVars().SetSystemVar(vardef.TiDBHashAggPartialConcurrency, fmt.Sprintf("%v", 5)); err != nil {
		t.Fatal(err)
	}

	childCols := getColumns()
	groupItems := []expression.Expression{childCols[0]}

	aggFirstRow, err := aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncFirstRow, []expression.Expression{childCols[0]}, false)
	require.NoError(t, err)
	aggCount, err := aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{childCols[1]}, true)
	require.NoError(t, err)
	aggCountMultiArgs, err := aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{childCols[0], childCols[1]}, true)
	require.NoError(t, err)
	aggSum, err := aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncSum, []expression.Expression{childCols[1]}, true)
	require.NoError(t, err)
	aggAvg, err := aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncAvg, []expression.Expression{childCols[1]}, true)
	require.NoError(t, err)
	aggVarPop, err := aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncVarPop, []expression.Expression{childCols[1]}, true)
	require.NoError(t, err)
	aggStddevSamp, err := aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncStddevSamp, []expression.Expression{childCols[1]}, true)
	require.NoError(t, err)
	aggApproxCountDistinct, err := aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncApproxCountDistinct, []expression.Expression{childCols[1]}, false)
	require.NoError(t, err)

	aggFuncs := []*aggregation.AggFuncDesc{
		aggFirstRow,
		aggCount,
		aggCountMultiArgs,
		aggSum,
		aggAvg,
		aggVarPop,
		aggStddevSamp,
		aggApproxCountDistinct,
	}

	aggExec := &aggregate.HashAggExec{
		BaseExecutor:          exec.NewBaseExecutor(ctx, getDistinctOutputSchema(), 0, child),
		Sc:                    ctx.GetSessionVars().StmtCtx,
		PartialAggFuncs:       make([]aggfuncs.AggFunc, 0, len(aggFuncs)),
		FinalAggFuncs:         make([]aggfuncs.AggFunc, 0, len(aggFuncs)),
		GroupByItems:          groupItems,
		IsUnparallelExec:      false,
		HasDistinct:           true,
		FileNamePrefixForTest: fileNamePrefixForTest,
	}

	partialOrdinal := 0
	for i, aggDesc := range aggFuncs {
		ordinal := []int{partialOrdinal}
		partialOrdinal++
		if aggDesc.Name == ast.AggFuncAvg {
			ordinal = append(ordinal, partialOrdinal+1)
			partialOrdinal++
		}
		partialAggDesc, finalDesc := aggDesc.Split(ordinal)
		partialAggFunc := aggfuncs.Build(ctx.GetExprCtx(), partialAggDesc, i)
		finalAggFunc := aggfuncs.Build(ctx.GetExprCtx(), finalDesc, i)
		aggExec.PartialAggFuncs = append(aggExec.PartialAggFuncs, partialAggFunc)
		aggExec.FinalAggFuncs = append(aggExec.FinalAggFuncs, finalAggFunc)
	}

	aggExec.SetChildren(0, child)
	return aggExec
}

func initCtx(ctx *mock.Context, newRootExceedAction *testutil.MockActionOnExceed, hardLimitBytesNum int64, chkSize int) {
	ctx.GetSessionVars().InitChunkSize = chkSize
	ctx.GetSessionVars().MaxChunkSize = chkSize
	ctx.GetSessionVars().MemTracker = memory.NewTracker(memory.LabelForSession, hardLimitBytesNum)
	ctx.GetSessionVars().TrackAggregateMemoryUsage = true
	ctx.GetSessionVars().EnableParallelHashaggSpill = true
	ctx.GetSessionVars().StmtCtx.MemTracker = memory.NewTracker(memory.LabelForSQLText, -1)
	ctx.GetSessionVars().StmtCtx.MemTracker.AttachTo(ctx.GetSessionVars().MemTracker)
	ctx.GetSessionVars().MemTracker.SetActionOnExceed(newRootExceedAction)
}

func checkResult(expectResult []chunk.Row, actualResult []chunk.Row, retTypes []*types.FieldType) (bool, string) {
	if len(expectResult) != len(actualResult) {
		return false, fmt.Sprintf("row count mismatch, expected %d, actual %d", len(expectResult), len(actualResult))
	}

	rowNum := len(expectResult)
	for i := range rowNum {
		for colIdx := range retTypes {
			if expectResult[i].IsNull(colIdx) != actualResult[i].IsNull(colIdx) {
				return false, fmt.Sprintf("row %d column %d null mismatch", i, colIdx)
			}
			if expectResult[i].IsNull(colIdx) {
				continue
			}

			switch colIdx {
			case 0:
				if expectResult[i].GetString(colIdx) != actualResult[i].GetString(colIdx) {
					return false, fmt.Sprintf("row %d column %d mismatch, expected %q, actual %q",
						i, colIdx, expectResult[i].GetString(colIdx), actualResult[i].GetString(colIdx))
				}
			case 2:
				if expectResult[i].GetInt64(colIdx) != actualResult[i].GetInt64(colIdx) {
					return false, fmt.Sprintf("row %d column %d mismatch, expected %d, actual %d",
						i, colIdx, expectResult[i].GetInt64(colIdx), actualResult[i].GetInt64(colIdx))
				}
			default:
				expected := expectResult[i].GetFloat64(colIdx)
				actual := actualResult[i].GetFloat64(colIdx)
				if colIdx >= 6 && colIdx <= 9 {
					tolerance := 1e-6
					if absExpected := math.Abs(expected); absExpected > 1 {
						tolerance = absExpected * 1e-12
					}
					if math.Abs(expected-actual) <= tolerance {
						continue
					}
				}
				if expected != actual {
					return false, fmt.Sprintf("row %d column %d mismatch, expected %v, actual %v", i, colIdx, expected, actual)
				}
			}
		}
	}

	return true, ""
}

func checkDistinctResult(expectResult []chunk.Row, actualResult []chunk.Row) (bool, string) {
	if len(expectResult) != len(actualResult) {
		return false, fmt.Sprintf("row count mismatch, expected %d, actual %d", len(expectResult), len(actualResult))
	}

	expectedByKey := make(map[string]chunk.Row, len(expectResult))
	for _, row := range expectResult {
		expectedByKey[row.GetString(0)] = row
	}

	for _, actual := range actualResult {
		key := actual.GetString(0)
		expected, ok := expectedByKey[key]
		if !ok {
			return false, fmt.Sprintf("unexpected or duplicate group key %q", key)
		}
		delete(expectedByKey, key)
		if expected.GetInt64(1) != actual.GetInt64(1) || expected.GetInt64(2) != actual.GetInt64(2) {
			return false, fmt.Sprintf("count mismatch for key %q: expected (%d, %d), actual (%d, %d)",
				key, expected.GetInt64(1), expected.GetInt64(2), actual.GetInt64(1), actual.GetInt64(2))
		}
		if expected.GetInt64(7) != actual.GetInt64(7) {
			return false, fmt.Sprintf("approx count distinct mismatch for key %q: expected %d, actual %d",
				key, expected.GetInt64(7), actual.GetInt64(7))
		}
		for i := 3; i < 7; i++ {
			if expected.IsNull(i) != actual.IsNull(i) {
				return false, fmt.Sprintf("null mismatch for key %q col %d", key, i)
			}
			if expected.IsNull(i) {
				continue
			}
			expectedValue := expected.GetFloat64(i)
			actualValue := actual.GetFloat64(i)
			tolerance := 1e-6
			if absExpected := math.Abs(expectedValue); absExpected > 1 {
				tolerance = absExpected * 1e-12
			}
			if math.Abs(expectedValue-actualValue) > tolerance {
				return false, fmt.Sprintf("float mismatch for key %q col %d: expected %v, actual %v",
					key, i, expectedValue, actualValue)
			}
		}
	}
	if len(expectedByKey) != 0 {
		return false, fmt.Sprintf("missing %d expected group keys", len(expectedByKey))
	}
	return true, ""
}

func generateDistinctResult(t *testing.T, ctx *mock.Context, dataSource *testutil.MockDataSource, fileNamePrefixForTest string) []chunk.Row {
	aggExec := buildDistinctHashAggExecutor(t, ctx, dataSource, fileNamePrefixForTest)
	dataSource.PrepareChunks()
	tmpCtx := context.Background()
	resultRows := make([]chunk.Row, 0)
	aggExec.Open(tmpCtx)
	for {
		chk := exec.NewFirstChunk(aggExec)
		err := aggExec.Next(tmpCtx, chk)
		require.NoError(t, err)
		if chk.NumRows() == 0 {
			break
		}

		rowNum := chk.NumRows()
		for i := range rowNum {
			resultRows = append(resultRows, chk.GetRow(i))
		}
	}
	require.False(t, aggExec.IsInvalidMemoryUsageTrackingForTest())
	aggExec.Close()

	require.False(t, aggExec.IsSpillTriggeredForTest())
	return sortRows(resultRows, getDistinctRetTypes())
}

func executeDistinctCorrectResultTest(t *testing.T, ctx *mock.Context, dataSource *testutil.MockDataSource, expectResult []chunk.Row, fileNamePrefixForTest string) {
	aggExec := buildDistinctHashAggExecutor(t, ctx, dataSource, fileNamePrefixForTest)
	dataSource.PrepareChunks()
	tmpCtx := context.Background()
	resultRows := make([]chunk.Row, 0)
	aggExec.Open(tmpCtx)
	for {
		chk := exec.NewFirstChunk(aggExec)
		err := aggExec.Next(tmpCtx, chk)
		require.NoError(t, err)
		if chk.NumRows() == 0 {
			break
		}

		rowNum := chk.NumRows()
		for i := range rowNum {
			resultRows = append(resultRows, chk.GetRow(i))
		}
	}
	require.False(t, aggExec.IsInvalidMemoryUsageTrackingForTest())
	aggExec.Close()

	require.True(t, aggExec.IsSpillTriggeredForTest())
	retTypes := getDistinctRetTypes()
	resultRows = sortRows(resultRows, retTypes)
	ok, reason := checkDistinctResult(expectResult, resultRows)
	require.True(t, ok, reason)
}

func executeCorrecResultTest(t *testing.T, ctx *mock.Context, aggExec *aggregate.HashAggExec, dataSource *testutil.MockDataSource, expectResult []chunk.Row, fileNamePrefixForTest string) {
	if aggExec == nil {
		aggExec = buildHashAggExecutor(t, ctx, dataSource, fileNamePrefixForTest)
	}
	dataSource.PrepareChunks()
	tmpCtx := context.Background()
	resultRows := make([]chunk.Row, 0)
	aggExec.Open(tmpCtx)
	for {
		chk := exec.NewFirstChunk(aggExec)
		err := aggExec.Next(tmpCtx, chk)
		require.Equal(t, nil, err)
		if chk.NumRows() == 0 {
			break
		}

		rowNum := chk.NumRows()
		for i := range rowNum {
			resultRows = append(resultRows, chk.GetRow(i))
		}
	}
	require.False(t, aggExec.IsInvalidMemoryUsageTrackingForTest())
	aggExec.Close()

	require.True(t, aggExec.IsSpillTriggeredForTest())
	retTypes := getRetTypes()
	resultRows = sortRows(resultRows, retTypes)
	ok, reason := checkResult(expectResult, resultRows, retTypes)
	require.True(t, ok, reason)
}

func fallBackActionTest(t *testing.T, fileNamePrefixForTest string) {
	newRootExceedAction := new(testutil.MockActionOnExceed)
	hardLimitBytesNum := int64(6000000)

	ctx := mock.NewContext()
	initCtx(ctx, newRootExceedAction, hardLimitBytesNum, 4096)

	// Consume lots of memory in advance to help to trigger fallback action.
	ctx.GetSessionVars().MemTracker.Consume(int64(float64(hardLimitBytesNum) * 0.799999))

	rowNum := 10000 + rand.Intn(10000)
	ndv := 5000 + rand.Intn(5000)
	col1, col2 := generateData(rowNum, ndv)
	opt := getMockDataSourceParameters(ctx)
	dataSource := buildMockDataSource(opt, col1, col2)

	aggExec := buildHashAggExecutor(t, ctx, dataSource, fileNamePrefixForTest)
	dataSource.PrepareChunks()
	tmpCtx := context.Background()
	chk := exec.NewFirstChunk(aggExec)
	aggExec.Open(tmpCtx)
	for {
		aggExec.Next(tmpCtx, chk)
		if chk.NumRows() == 0 {
			break
		}
		chk.Reset()
	}
	require.False(t, aggExec.IsInvalidMemoryUsageTrackingForTest())
	aggExec.Close()
	require.Less(t, 0, newRootExceedAction.GetTriggeredNum())
}

func randomFailTest(t *testing.T, ctx *mock.Context, aggExec *aggregate.HashAggExec, dataSource *testutil.MockDataSource, fileNamePrefixForTest string) {
	if aggExec == nil {
		aggExec = buildHashAggExecutor(t, ctx, dataSource, fileNamePrefixForTest)
	}
	dataSource.PrepareChunks()
	tmpCtx := context.Background()
	chk := exec.NewFirstChunk(aggExec)
	aggExec.Open(tmpCtx)

	goRoutineWaiter := sync.WaitGroup{}
	goRoutineWaiter.Add(1)
	defer goRoutineWaiter.Wait()

	once := sync.Once{}

	go func() {
		time.Sleep(time.Duration(rand.Int31n(300)) * time.Millisecond)
		once.Do(func() {
			require.False(t, aggExec.IsInvalidMemoryUsageTrackingForTest())
			aggExec.Close()
		})
		goRoutineWaiter.Done()
	}()

	for {
		err := aggExec.Next(tmpCtx, chk)
		if err != nil {
			once.Do(func() {
				require.False(t, aggExec.IsInvalidMemoryUsageTrackingForTest())
				err = aggExec.Close()
				require.Equal(t, nil, err)
			})
			break
		}
		if chk.NumRows() == 0 {
			break
		}
		chk.Reset()
	}
	once.Do(func() {
		require.False(t, aggExec.IsInvalidMemoryUsageTrackingForTest())
		aggExec.Close()
	})
}

type finalizationErrorAggFunc struct {
	aggfuncs.AggFunc
	err error
}

func (f finalizationErrorAggFunc) AppendFinalResult2Chunk(aggfuncs.AggFuncUpdateContext, aggfuncs.PartialResult, *chunk.Chunk) error {
	return f.err
}

func TestHashAggFinalizationErrorPropagation(t *testing.T) {
	for _, spill := range []bool{false, true} {
		t.Run(fmt.Sprintf("spill=%t", spill), func(t *testing.T) {
			t.Cleanup(config.RestoreFunc())
			config.UpdateGlobal(func(conf *config.Config) {
				conf.TempStoragePath = t.TempDir()
			})
			ctx := mock.NewContext()
			initCtx(ctx, new(testutil.MockActionOnExceed), -1, 32)
			dataSource := buildMockDataSource(getMockDataSourceParameters(ctx), []string{"key"}, []float64{1})
			prefix := util.GetFunctionName()
			aggExec := buildHashAggExecutor(t, ctx, dataSource, prefix)
			expectedErr := fmt.Errorf("finalization failed")
			// The first aggregate has already appended a column when the second fails.
			aggExec.FinalAggFuncs[1] = finalizationErrorAggFunc{AggFunc: aggExec.FinalAggFuncs[1], err: expectedErr}
			dataSource.PrepareChunks()
			require.NoError(t, aggExec.Open(context.Background()))
			t.Cleanup(func() {
				require.NoError(t, aggExec.Close())
				util.CheckNoLeakFiles(t, prefix)
			})
			if spill {
				aggExec.ActionSpill().Action(ctx.GetSessionVars().MemTracker)
			}
			chk := exec.NewFirstChunk(aggExec)
			require.ErrorIs(t, aggExec.Next(context.Background(), chk), expectedErr)
			require.Zero(t, chk.NumRows())
			require.Equal(t, spill, aggExec.IsSpillTriggeredForTest())
		})
	}
}

// sql: select col0, sum(col1), count(col1), avg(col1), min(col1), max(col1), var_pop(col1),
// var_samp(col1), stddev_pop(col1), stddev_samp(col1), approx_percentile(col1, 50) from t group by t.col0;
func TestGetCorrectResult(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TempStoragePath = t.TempDir()
	})
	testFuncName := util.GetFunctionName()

	newRootExceedAction := new(testutil.MockActionOnExceed)

	ctx := mock.NewContext()
	initCtx(ctx, newRootExceedAction, -1, 1024)

	rowNum := 100000
	ndv := 50000
	col0, col1 := generateData(rowNum, ndv)
	opt := getMockDataSourceParameters(ctx)
	dataSource := buildMockDataSource(opt, col0, col1)
	result := generateResult(t, ctx, dataSource, testFuncName)
	ctx.GetSessionVars().StmtCtx.RuntimeStatsColl = execdetails.NewRuntimeStatsColl(nil)

	err := failpoint.Enable("github.com/pingcap/tidb/pkg/executor/aggregate/slowSomePartialWorkers", `return(true)`)
	require.NoError(t, err)
	defer require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/executor/aggregate/slowSomePartialWorkers"))

	hardLimitBytesNum := int64(6000000)
	initCtx(ctx, newRootExceedAction, hardLimitBytesNum, 256)

	finished := atomic.Bool{}
	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		tracker := ctx.GetSessionVars().MemTracker
		for {
			if finished.Load() {
				break
			}
			// Mock consuming in another goroutine, so that we can test potential data race.
			tracker.Consume(1)
			time.Sleep(1 * time.Millisecond)
		}
		wg.Done()
	}()

	aggExec := buildHashAggExecutor(t, ctx, dataSource, testFuncName)
	executeCorrecResultTest(t, ctx, nil, dataSource, result, testFuncName)
	executeCorrecResultTest(t, ctx, aggExec, dataSource, result, testFuncName)
	hashState, found := ctx.GetSessionVars().StmtCtx.RuntimeStatsColl.GetRootHashStateRowsSnapshot(hashAggRuntimeStatsPlanID)
	require.True(t, found)
	require.False(t, hashState.Invalid())
	require.Equal(t, int64(len(result)*2), hashState.Rows)

	finished.Store(true)
	wg.Wait()
	util.CheckNoLeakFiles(t, testFuncName)
}

// sql: select col0, count(distinct col1), count(distinct col0, col1), sum(distinct col1),
// avg(distinct col1), var_pop(distinct col1), stddev_samp(distinct col1),
// approx_count_distinct(col1) from t group by col0;
func TestDistinctAggGetCorrectResult(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TempStoragePath = t.TempDir()
	})
	testFuncName := util.GetFunctionName()

	newRootExceedAction := new(testutil.MockActionOnExceed)

	ctx := mock.NewContext()
	initCtx(ctx, newRootExceedAction, -1, 1024)

	rowNum := 50000
	ndv := 10000
	col0, col1 := generateData(rowNum, ndv)
	opt := getMockDataSourceParameters(ctx)
	dataSource := buildMockDataSource(opt, col0, col1)
	result := generateDistinctResult(t, ctx, dataSource, testFuncName)

	err := failpoint.Enable("github.com/pingcap/tidb/pkg/executor/aggregate/slowSomePartialWorkers", `return(true)`)
	require.NoError(t, err)
	defer require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/executor/aggregate/slowSomePartialWorkers"))

	hardLimitBytesNum := int64(3000000)
	initCtx(ctx, newRootExceedAction, hardLimitBytesNum, 256)

	executeDistinctCorrectResultTest(t, ctx, dataSource, result, testFuncName)
	util.CheckNoLeakFiles(t, testFuncName)
}

func TestFallBackAction(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TempStoragePath = t.TempDir()
	})
	testFuncName := util.GetFunctionName()

	for range 50 {
		fallBackActionTest(t, testFuncName)
	}
	util.CheckNoLeakFiles(t, testFuncName)
}

func TestRandomFail(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TempStoragePath = t.TempDir()
	})
	testFuncName := util.GetFunctionName()

	newRootExceedAction := new(testutil.MockActionOnExceed)
	hardLimitBytesNum := int64(5000000)

	ctx := mock.NewContext()
	initCtx(ctx, newRootExceedAction, hardLimitBytesNum, 32)

	failpoint.Enable("github.com/pingcap/tidb/pkg/executor/aggregate/enableAggSpillIntest", `return(true)`)
	defer failpoint.Disable("github.com/pingcap/tidb/pkg/executor/aggregate/enableAggSpillIntest")
	failpoint.Enable("github.com/pingcap/tidb/pkg/util/chunk/ChunkInDiskError", `return(true)`)
	defer failpoint.Disable("github.com/pingcap/tidb/pkg/util/chunk/ChunkInDiskError")
	rowNum := 100000 + rand.Intn(100000)
	ndv := 50000 + rand.Intn(50000)
	col1, col2 := generateData(rowNum, ndv)
	opt := getMockDataSourceParameters(ctx)
	dataSource := buildMockDataSource(opt, col1, col2)

	finishChan := atomic.Bool{}
	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		tracker := ctx.GetSessionVars().MemTracker
		for {
			if finishChan.Load() {
				break
			}
			// Mock consuming in another goroutine, so that we can test potential data race.
			tracker.Consume(1)
			time.Sleep(3 * time.Millisecond)
		}
		wg.Done()
	}()

	// Test is successful when all sqls are not hung
	aggExec := buildHashAggExecutor(t, ctx, dataSource, testFuncName)
	for range 5 {
		randomFailTest(t, ctx, nil, dataSource, testFuncName)
		randomFailTest(t, ctx, aggExec, dataSource, testFuncName)
	}

	finishChan.Store(true)
	wg.Wait()
	util.CheckNoLeakFiles(t, testFuncName)
}

func TestCheckChunkSpill(t *testing.T) {
	fieldTypes := []*types.FieldType{types.NewFieldType(mysql.TypeVarString)}
	newEmptyChunkOverThreshold := func() *chunk.Chunk {
		memoryUsagePerColumn := chunk.New(fieldTypes, 0, 2).UsedMemoryUsage()
		columnNum := int64(aggregate.SpillChunkSizeThreshold)/memoryUsagePerColumn + 1
		wideFieldTypes := make([]*types.FieldType, columnNum)
		for i := range wideFieldTypes {
			wideFieldTypes[i] = fieldTypes[0]
		}
		return chunk.New(wideFieldTypes, 0, 2)
	}
	newChunkOverThreshold := func() *chunk.Chunk {
		chk := chunk.New(fieldTypes, 0, 2)
		chk.AppendBytes(0, make([]byte, aggregate.SpillChunkSizeThreshold))
		return chk
	}

	t.Run("empty chunk over threshold", func(t *testing.T) {
		chk := newEmptyChunkOverThreshold()
		require.GreaterOrEqual(t, chk.UsedMemoryUsage(), int64(aggregate.SpillChunkSizeThreshold))
		require.Zero(t, chk.NumRows())
		require.False(t, aggregate.CheckChunkSpill(chk))
	})

	t.Run("nonempty chunk over threshold", func(t *testing.T) {
		chk := newChunkOverThreshold()
		require.Equal(t, 1, chk.NumRows())
		require.False(t, chk.IsFull())
		require.True(t, aggregate.CheckChunkSpill(chk))
	})

	t.Run("full chunk below threshold", func(t *testing.T) {
		chk := chunk.New(fieldTypes, 1, 1)
		chk.AppendString(0, "value")
		require.Less(t, chk.UsedMemoryUsage(), int64(aggregate.SpillChunkSizeThreshold))
		require.True(t, chk.IsFull())
		require.True(t, aggregate.CheckChunkSpill(chk))
	})

	t.Run("non-full chunk below threshold", func(t *testing.T) {
		chk := chunk.New(fieldTypes, 1, 2)
		chk.AppendString(0, "value")
		require.Less(t, chk.UsedMemoryUsage(), int64(aggregate.SpillChunkSizeThreshold))
		require.False(t, chk.IsFull())
		require.False(t, aggregate.CheckChunkSpill(chk))
	})
}

type panicOnExceedAction struct {
	memory.BaseOOMAction
	msg     string
	trigger atomic.Int32
}

func (a *panicOnExceedAction) Action(*memory.Tracker) {
	a.trigger.Add(1)
	panic(a.msg)
}

func (*panicOnExceedAction) GetPriority() int64 {
	return memory.DefPanicPriority
}

func TestParallelHashAggSpillPanicAndKillNoDeadlock(t *testing.T) {
	cases := []struct {
		name               string
		partialConcurrency int
		finalConcurrency   int
	}{
		{name: "partial_gt_final", partialConcurrency: 8, finalConcurrency: 2},
		{name: "partial_eq_final", partialConcurrency: 8, finalConcurrency: 8},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(config.RestoreFunc())
			config.UpdateGlobal(func(conf *config.Config) {
				conf.TempStoragePath = t.TempDir()
			})
			testFuncName := util.GetFunctionName()

			ctx := mock.NewContext()
			initCtx(ctx, new(testutil.MockActionOnExceed), 256*1024, 32)
			ctx.GetSessionVars().MemTracker.IsRootTrackerOfSess = true
			ctx.GetSessionVars().MemTracker.Killer = &ctx.GetSessionVars().SQLKiller
			ctx.GetSessionVars().SQLKiller.ConnID.Store(1)

			const quotaErrMsg = "Out Of Quota For Local Temporary Space!"
			diskPanicAction := &panicOnExceedAction{msg: quotaErrMsg}
			diskQuotaTracker := memory.NewTracker(memory.LabelForGlobalStorage, 1)
			diskQuotaTracker.SetActionOnExceed(diskPanicAction)
			ctx.GetSessionVars().StmtCtx.DiskTracker = memory.NewTracker(memory.LabelForSQLText, -1)
			ctx.GetSessionVars().StmtCtx.DiskTracker.AttachTo(diskQuotaTracker)

			col0, col1 := generateData(100000, 50000)
			dataSource := buildMockDataSource(getMockDataSourceParameters(ctx), col0, col1)
			aggExec := buildHashAggExecutor(t, ctx, dataSource, testFuncName)
			require.NoError(t, ctx.GetSessionVars().SetSystemVar(vardef.TiDBHashAggPartialConcurrency, fmt.Sprintf("%d", tc.partialConcurrency)))
			require.NoError(t, ctx.GetSessionVars().SetSystemVar(vardef.TiDBHashAggFinalConcurrency, fmt.Sprintf("%d", tc.finalConcurrency)))

			dataSource.PrepareChunks()
			tmpCtx := context.Background()
			require.NoError(t, aggExec.Open(tmpCtx))

			chk := exec.NewFirstChunk(aggExec)
			nextDone := make(chan error, 1)
			go func() {
				nextDone <- aggExec.Next(tmpCtx, chk)
			}()
			var err error
			select {
			case err = <-nextDone:
			case <-time.After(10 * time.Second):
				require.Fail(t, "HashAggExec.Next() timed out waiting for spill panic error")
			}
			require.Error(t, err)
			require.Contains(t, err.Error(), quotaErrMsg)

			// Simulate a delay before Close() (e.g., upper executors unwinding) while KILL arrives.
			time.Sleep(50 * time.Millisecond)
			ctx.GetSessionVars().SQLKiller.SendKillSignal(sqlkiller.QueryInterrupted)
			time.Sleep(20 * time.Millisecond)

			closeDone := make(chan error, 1)
			go func() {
				closeDone <- aggExec.Close()
			}()

			select {
			case closeErr := <-closeDone:
				require.NoError(t, closeErr)
			case <-time.After(10 * time.Second):
				require.Fail(t, "HashAggExec.Close() deadlocked after spill panic and kill")
			}

			require.False(t, aggExec.IsInvalidMemoryUsageTrackingForTest())
			// After the first spill round panics, fetchChildData must stop rather than spilling repeatedly.
			require.LessOrEqual(t, int(diskPanicAction.trigger.Load()), tc.partialConcurrency)
			util.CheckNoLeakFiles(t, testFuncName)
		})
	}
}
