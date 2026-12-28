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

package cardinality_test

import (
	"context"
	"fmt"
	"math"
	"os"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/cardinality"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/planner/core/rule"
	"github.com/pingcap/tidb/pkg/planner/planctx"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/statistics/asyncload"
	statstestutil "github.com/pingcap/tidb/pkg/statistics/handle/ddl/testutil"
	statstypes "github.com/pingcap/tidb/pkg/statistics/handle/types"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/hint"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/ranger"
	"github.com/stretchr/testify/require"
)

func getColumnRowCount(sctx planctx.PlanContext, c *statistics.Column, ranges []*ranger.Range, realtimeRowCount, modifyCount int64, pkIsHandle bool) (statistics.RowEstimate, error) {
	hist := statistics.NewHistColl(1, realtimeRowCount, modifyCount, 1, 0)
	hist.SetCol(c.Info.ID, c)
	return cardinality.GetRowCountByColumnRanges(sctx, hist, c.Info.ID, ranges, pkIsHandle)
}

func TestCollationColumnEstimate(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a varchar(20) collate utf8mb4_general_ci)")
	tk.MustExec("insert into t values('aaa'), ('bbb'), ('AAA'), ('BBB')")
	tk.MustExec("set @@session.tidb_analyze_version=2")
	h := dom.StatsHandle()
	tk.MustExec("flush stats_delta *.*")
	tk.MustExec("analyze table t all columns")
	tk.MustExec("explain format = 'brief' select * from t where a = 'aaa'")
	require.Nil(t, h.Storage().LoadNeededHistograms(dom.InfoSchema()))
	var (
		input  []string
		output [][]string
	)
	statsSuiteData := cardinality.GetCardinalitySuiteData()
	statsSuiteData.LoadTestCases(t, &input, &output)
	for i := range input {
		testdata.OnRecord(func() {
			output[i] = testdata.ConvertRowsToStrings(tk.MustQuery(input[i]).Rows())
		})
		tk.MustQuery(input[i]).Check(testkit.Rows(output[i]...))
	}
}

func BenchmarkSelectivity(b *testing.B) {
	store, dom := testkit.CreateMockStoreAndDomain(b)
	testKit := testkit.NewTestKit(b, store)
	statsTbl, err := prepareSelectivity(testKit, dom)
	require.NoError(b, err)
	exprs := "a > 1 and b < 2 and c > 3 and d < 4 and e > 5"
	sql := "select * from t where " + exprs
	sctx := testKit.Session().(sessionctx.Context)
	stmts, err := session.Parse(sctx, sql)
	require.NoErrorf(b, err, "error %v, for expr %s", err, exprs)
	require.Len(b, stmts, 1)
	ret := &plannercore.PreprocessorReturn{}
	nodeW := resolve.NewNodeW(stmts[0])
	err = plannercore.Preprocess(context.Background(), sctx, nodeW, plannercore.WithPreprocessorReturn(ret))
	require.NoErrorf(b, err, "for %s", exprs)
	p, err := plannercore.BuildLogicalPlanForTest(context.Background(), sctx, nodeW, ret.InfoSchema)
	require.NoErrorf(b, err, "error %v, for building plan, expr %s", err, exprs)

	file, err := os.Create("cpu.profile")
	require.NoError(b, err)
	defer func() {
		err := file.Close()
		require.NoError(b, err)
	}()
	err = pprof.StartCPUProfile(file)
	require.NoError(b, err)

	b.Run("Selectivity", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, err := cardinality.Selectivity(sctx.GetPlanCtx(), &statsTbl.HistColl, p.(base.LogicalPlan).Children()[0].(*logicalop.LogicalSelection).Conditions, nil)
			require.NoError(b, err)
		}
		b.ReportAllocs()
	})
	pprof.StopCPUProfile()
}

func TestOutOfRangeEstimation(t *testing.T) {
	// Create mock table info
	tblInfo := &model.TableInfo{
		ID:    1,
		Name:  ast.NewCIStr("t"),
		State: model.StatePublic,
		Columns: []*model.ColumnInfo{
			{
				ID:        1,
				Name:      ast.NewCIStr("a"),
				Offset:    0,
				FieldType: *types.NewFieldType(mysql.TypeLonglong),
				State:     model.StatePublic,
			},
		},
		Indices: []*model.IndexInfo{
			{
				ID:    1,
				Name:  ast.NewCIStr("idx"),
				Table: ast.NewCIStr("t"),
				Columns: []*model.IndexColumn{
					{
						Name:   ast.NewCIStr("a"),
						Offset: 0,
						Length: -1,
					},
				},
				State: model.StatePublic,
			},
		},
	}

	// Create mock statistics table with 3000 rows
	statsTbl := mockStatsTable(tblInfo, 3000)

	// Generate mock histogram data for column 'a' with values [300, 900)
	// Each value appears 5 times (3000/600 = 5)
	colValues, err := generateIntDatum(1, 600) // 600 values from 0 to 599
	require.NoError(t, err)

	// Adjust the values to be in range [300, 900)
	for i := range colValues {
		colValues[i].SetInt64(int64(i) + 300)
	}

	// Create column statistics with uniform distribution
	col := &statistics.Column{
		Histogram:         *mockStatsHistogram(1, colValues, 5, types.NewFieldType(mysql.TypeLonglong)),
		Info:              tblInfo.Columns[0],
		StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
		StatsVer:          2,
	}
	statsTbl.SetCol(1, col)

	sctx := mock.NewContext()

	// Test a specific range first (900, 900) - should be out of range
	countEst, err := getColumnRowCount(sctx, col, getRange(900, 900), statsTbl.RealtimeCount, 0, false)
	require.NoError(t, err)
	count := countEst.Est
	// Because the mock data is uniform distribution, the result should be predictable
	require.Truef(t, count < 5.5, "expected: around 5.0, got: %v", count)
	require.Truef(t, count > 4.5, "expected: around 5.0, got: %v", count)

	// Check MinEst and MaxEst bounds for out-of-range case
	require.Truef(t, countEst.MinEst <= countEst.Est, "MinEst should be <= Est for out-of-range case, MinEst: %v, Est: %v", countEst.MinEst, countEst.Est)
	require.Truef(t, countEst.MaxEst >= countEst.Est, "MaxEst should be >= Est for out-of-range case, MaxEst: %v, Est: %v", countEst.MaxEst, countEst.Est)
	require.Truef(t, countEst.MinEst >= 0, "MinEst should be >= 0 for out-of-range case, got: %v", countEst.MinEst)
	require.Truef(t, countEst.MaxEst >= countEst.MinEst, "MaxEst should be >= MinEst for out-of-range case, MaxEst: %v, MinEst: %v", countEst.MaxEst, countEst.MinEst)

	var input []struct {
		Start int64
		End   int64
	}
	var output []struct {
		Start  int64
		End    int64
		Count  float64
		MinEst float64
		MaxEst float64
	}
	statsSuiteData := cardinality.GetCardinalitySuiteData()
	statsSuiteData.LoadTestCases(t, &input, &output)

	// Use the mock table row count
	increasedTblRowCount := int64(float64(statsTbl.RealtimeCount) * 1.5)
	modifyCount := int64(float64(statsTbl.RealtimeCount) * 0.5)

	for i, ran := range input {
		countEst, err = getColumnRowCount(sctx, col, getRange(ran.Start, ran.End), increasedTblRowCount, modifyCount, false)
		count = countEst.Est
		require.NoError(t, err)
		testdata.OnRecord(func() {
			output[i].Start = ran.Start
			output[i].End = ran.End
			output[i].Count = math.Round(count)            // Round to nearest whole number
			output[i].MinEst = math.Round(countEst.MinEst) // Round to nearest whole number
			output[i].MaxEst = math.Round(countEst.MaxEst) // Round to nearest whole number
		})
		require.Truef(t, count < output[i].Count*1.2, "for [%v, %v], needed: around %v, got: %v", ran.Start, ran.End, output[i].Count, count)
		require.Truef(t, count > output[i].Count*0.8, "for [%v, %v], needed: around %v, got: %v", ran.Start, ran.End, output[i].Count, count)

		// Check MinEst and MaxEst bounds
		require.Truef(t, countEst.MinEst <= countEst.Est, "MinEst should be <= Est for [%v, %v], MinEst: %v, Est: %v", ran.Start, ran.End, countEst.MinEst, countEst.Est)
		require.Truef(t, countEst.MaxEst >= countEst.Est, "MaxEst should be >= Est for [%v, %v], MaxEst: %v, Est: %v", ran.Start, ran.End, countEst.MaxEst, countEst.Est)
		require.Truef(t, countEst.MinEst >= 0, "MinEst should be >= 0 for [%v, %v], got: %v", ran.Start, ran.End, countEst.MinEst)
		require.Truef(t, countEst.MaxEst >= countEst.MinEst, "MaxEst should be >= MinEst for [%v, %v], MaxEst: %v, MinEst: %v", ran.Start, ran.End, countEst.MaxEst, countEst.MinEst)
	}
}

// TestRiskRangeSkewRatio tests that tidb_opt_risk_range_skew_ratio affects cardinality estimation
// for out-of-range queries. When the ratio is increased, the estimated count should be higher.
// This test specifically uses out-of-range queries where MaxEst > Est is expected.
func TestRiskRangeSkewRatio(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int, key idx(a))")
	testKit.MustExec("set @@tidb_analyze_version=2")
	testKit.MustExec("set @@global.tidb_enable_auto_analyze='OFF'")

	// Insert data with values 1-10, each appearing multiple times
	for i := 1; i <= 10; i++ {
		testKit.MustExec(fmt.Sprintf("insert into t values (%d)", i))
		testKit.MustExec(fmt.Sprintf("insert into t values (%d)", i))
		testKit.MustExec(fmt.Sprintf("insert into t values (%d)", i))
		testKit.MustExec(fmt.Sprintf("insert into t values (%d)", i))
		testKit.MustExec(fmt.Sprintf("insert into t values (%d)", i))
		testKit.MustExec(fmt.Sprintf("insert into t select a from t where a = %d", i))
	}

	// Analyze the table to collect statistics
	testKit.MustExec("analyze table t with 0 topn")
	h := dom.StatsHandle()
	testKit.MustExec("flush stats_delta *.*")

	table, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	statsTbl := h.GetPhysicalTableStats(table.Meta().ID, table.Meta())
	sctx := testKit.Session()
	col := statsTbl.GetCol(table.Meta().Columns[0].ID)

	// Increase RealTimeCount and ModifyCount to simulate changes to dataset
	RealTimeCount := statsTbl.RealtimeCount * 10
	ModifyCount := RealTimeCount * 2

	// Search for range outside of histogram buckets (data is 1-10, so 12-15 is out of range)
	testRange := getRange(12, 15)

	// Test with default risk range skew ratio (should be 0)
	testKit.MustExec("set @@session.tidb_opt_risk_range_skew_ratio = 0")
	countEst1, err := getColumnRowCount(sctx.GetPlanCtx(), col, testRange, RealTimeCount, ModifyCount, false)
	require.NoError(t, err)
	count1 := countEst1.Est

	// Set risk range skew ratio to 0.5
	testKit.MustExec("set @@session.tidb_opt_risk_range_skew_ratio = 0.5")
	countEst2, err := getColumnRowCount(sctx.GetPlanCtx(), col, testRange, RealTimeCount, ModifyCount, false)
	require.NoError(t, err)
	count2 := countEst2.Est

	// Verify that count2 is greater than count1 when risk range skew ratio is increased
	require.Truef(t, count2 > count1, "Expected count2 (%v) to be greater than count1 (%v) when risk range skew ratio is increased", count2, count1)

	// For out-of-range estimation, verify that MinEst and MaxEst are properly set
	// Note: This test specifically uses out-of-range queries, so MaxEst should be >= Est
	require.Truef(t, countEst1.MinEst <= countEst1.Est, "MinEst should be <= Est for default ratio, MinEst: %v, Est: %v", countEst1.MinEst, countEst1.Est)
	require.Truef(t, countEst1.MaxEst >= countEst1.Est, "MaxEst should be >= Est for default ratio (out-of-range), MaxEst: %v, Est: %v", countEst1.MaxEst, countEst1.Est)
	require.Truef(t, countEst2.MinEst <= countEst2.Est, "MinEst should be <= Est for increased ratio, MinEst: %v, Est: %v", countEst2.MinEst, countEst2.Est)
	require.Truef(t, countEst2.MaxEst >= countEst2.Est, "MaxEst should be >= Est for increased ratio (out-of-range), MaxEst: %v, Est: %v", countEst2.MaxEst, countEst2.Est)

	// Verify that the increased ratio also affects MinEst and MaxEst appropriately for out-of-range estimation
	require.Truef(t, countEst2.MinEst >= countEst1.MinEst, "MinEst should be >= when ratio is increased (out-of-range), MinEst1: %v, MinEst2: %v", countEst1.MinEst, countEst2.MinEst)
	require.Truef(t, countEst2.MaxEst >= countEst1.MaxEst, "MaxEst should be >= when ratio is increased (out-of-range), MaxEst1: %v, MaxEst2: %v", countEst1.MaxEst, countEst2.MaxEst)
}

// TestOutOfRangeEstimationAfterDelete tests the out-of-range estimation after deletion happen.
// The test result doesn't perfectly reflect the actual data distribution, but this is the expected behavior for now.
func TestOutOfRangeEstimationAfterDelete(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	h := dom.StatsHandle()
	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int unsigned)")
	err := statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)

	// Get table info for creating mock statistics
	is := dom.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tbl.Meta()

	// Ensure we have the column info
	require.Len(t, tblInfo.Columns, 1, "Table should have exactly one column")
	colInfo := tblInfo.Columns[0]
	require.Equal(t, "a", colInfo.Name.O, "Column should be named 'a'")

	// Create mock statistics table with 3000 rows initially
	statsTbl := mockStatsTable(tblInfo, 3000)
	// Ensure the PhysicalID is set correctly
	statsTbl.PhysicalID = tblInfo.ID
	// Set a version for the statistics
	statsTbl.Version = 1
	// Ensure the ColAndIdxExistenceMap is properly initialized
	statsTbl.ColAndIdxExistenceMap = statistics.NewColAndIndexExistenceMap(len(tblInfo.Columns), len(tblInfo.Indices))
	// Mark the column as existing in the map
	statsTbl.ColAndIdxExistenceMap.InsertCol(colInfo.ID, false)

	// Generate mock histogram data for column 'a' with values [300, 900)
	// Each value appears 5 times (3000/600 = 5)
	colValues, err := generateIntDatum(1, 600) // 600 values from 0 to 599
	require.NoError(t, err)

	// Adjust the values to be in range [300, 900)
	for i := range colValues {
		colValues[i].SetInt64(int64(i) + 300)
	}

	// Create column statistics with uniform distribution
	col := &statistics.Column{
		Histogram:         *mockStatsHistogram(colInfo.ID, colValues, 5, types.NewFieldType(mysql.TypeLonglong)),
		Info:              colInfo,
		StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
		StatsVer:          2,
	}
	statsTbl.SetCol(colInfo.ID, col)

	// Update the statistics cache with our mock data
	h.Cache().UpdateStatsCache(statstypes.CacheUpdate{
		Updated: []*statistics.Table{statsTbl},
	})

	// Force a refresh of the statistics cache
	require.Nil(t, h.Cache().Update(context.Background(), dom.InfoSchema()))

	// Simulate deletion by updating the table count to 2000 (after deleting 1000 rows)
	// and updating the statistics to reflect the new distribution
	statsTblAfterDelete := mockStatsTable(tblInfo, 2000)
	// Ensure the PhysicalID is set correctly
	statsTblAfterDelete.PhysicalID = tblInfo.ID
	// Set a version for the statistics
	statsTblAfterDelete.Version = 2
	// Ensure the ColAndIdxExistenceMap is properly initialized
	statsTblAfterDelete.ColAndIdxExistenceMap = statistics.NewColAndIndexExistenceMap(len(tblInfo.Columns), len(tblInfo.Indices))
	// Mark the column as existing in the map
	statsTblAfterDelete.ColAndIdxExistenceMap.InsertCol(colInfo.ID, false)

	// Generate new histogram data for the remaining values [500, 900)
	// Each value appears 5 times (2000/400 = 5)
	colValuesAfterDelete, err := generateIntDatum(1, 400) // 400 values from 0 to 399
	require.NoError(t, err)

	// Adjust the values to be in range [500, 900)
	for i := range colValuesAfterDelete {
		colValuesAfterDelete[i].SetInt64(int64(i) + 500)
	}

	// Create column statistics after deletion
	colAfterDelete := &statistics.Column{
		Histogram:         *mockStatsHistogram(colInfo.ID, colValuesAfterDelete, 5, types.NewFieldType(mysql.TypeLonglong)),
		Info:              colInfo,
		StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
		StatsVer:          2,
	}
	statsTblAfterDelete.SetCol(colInfo.ID, colAfterDelete)

	// Update the statistics cache with the new mock data
	h.Cache().UpdateStatsCache(statstypes.CacheUpdate{
		Updated: []*statistics.Table{statsTblAfterDelete},
	})

	// Force a refresh of the statistics cache
	require.Nil(t, h.Cache().Update(context.Background(), dom.InfoSchema()))

	// Now test the cardinality estimation using the same format as TestOutOfRangeEstimation
	sctx := mock.NewContext()

	var input []struct {
		Start int64
		End   int64
	}
	var output []struct {
		Start int64
		End   int64
		Count float64
	}
	statsSuiteData := cardinality.GetCardinalitySuiteData()
	statsSuiteData.LoadTestCases(t, &input, &output)

	// Test a specific range first - range [300, 500) should be affected by deletion
	countEst, err := getColumnRowCount(sctx, colAfterDelete, getRange(300, 500), statsTblAfterDelete.RealtimeCount, 1000, false)
	count := countEst.Est
	require.NoError(t, err)
	// After deletion, this range should estimate approximately 1 value since all data in [300, 500) was deleted
	require.Truef(t, count < 20, "expected: less than 20, got: %v", count)

	// Use the table row count after deletion (2000)
	increasedTblRowCount := int64(2000)
	modifyCount := int64(1000) // Number of deleted rows

	for i, ran := range input {
		countEst, err := getColumnRowCount(sctx, colAfterDelete, getRange(ran.Start, ran.End), increasedTblRowCount, modifyCount, false)
		count := countEst.Est
		require.NoError(t, err)

		testdata.OnRecord(func() {
			output[i].Start = ran.Start
			output[i].End = ran.End
			output[i].Count = math.Round(count) // Round to nearest whole number
		})

		// Verify the estimation is reasonable
		require.Truef(t, count >= 0, "for range [%v, %v], count should be non-negative, got: %v", ran.Start, ran.End, count)
		require.Truef(t, count <= 2000, "for range [%v, %v], count should not exceed table size, got: %v", ran.Start, ran.End, count)
	}
}

func TestEstimationForUnknownValues(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("set global tidb_analyze_column_options = 'PREDICATE'")
	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int, b int, key idx(a, b))")
	testKit.MustExec("set @@tidb_analyze_version=2")
	testKit.MustExec("analyze table t")
	for i := range 10 {
		testKit.MustExec(fmt.Sprintf("insert into t values (%d, %d)", i, i))
	}
	h := dom.StatsHandle()
	testKit.MustExec("flush stats_delta *.*")
	testKit.MustExec("analyze table t")
	for i := range 10 {
		testKit.MustExec(fmt.Sprintf("insert into t values (%d, %d)", i+10, i+10))
	}
	testKit.MustExec("flush stats_delta *.*")
	require.Nil(t, h.Cache().Update(context.Background(), dom.InfoSchema()))
	table, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	statsTbl := h.GetPhysicalTableStats(table.Meta().ID, table.Meta())

	sctx := mock.NewContext()
	colID := table.Meta().Columns[0].ID
	countEst, err := cardinality.GetRowCountByColumnRanges(sctx, &statsTbl.HistColl, colID, getRange(30, 30), false)
	count := countEst.Est
	require.NoError(t, err)
	require.Equal(t, 2.0, count)

	countEst, err = cardinality.GetRowCountByColumnRanges(sctx, &statsTbl.HistColl, colID, getRange(9, 30), false)
	count = countEst.Est
	require.NoError(t, err)
	require.Equal(t, 4.0, count)

	countEst, err = cardinality.GetRowCountByColumnRanges(sctx, &statsTbl.HistColl, colID, getRange(9, math.MaxInt64), false)
	count = countEst.Est
	require.NoError(t, err)
	require.Equal(t, 4.0, count)

	idxID := table.Meta().Indices[0].ID
	countResult, err := cardinality.GetRowCountByIndexRanges(sctx, &statsTbl.HistColl, idxID, getRange(30, 30), nil)
	require.NoError(t, err)
	require.Equal(t, 1.0, countResult.Est)

	countResult, err = cardinality.GetRowCountByIndexRanges(sctx, &statsTbl.HistColl, idxID, getRange(9, 30), nil)
	require.NoError(t, err)
	require.Equal(t, 2.0, countResult.Est)

	testKit.MustExec("truncate table t")
	testKit.MustExec("insert into t values (null, null)")
	testKit.MustExec("analyze table t")
	table, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	statsTbl = h.GetPhysicalTableStats(table.Meta().ID, table.Meta())

	colID = table.Meta().Columns[0].ID
	countEst, err = cardinality.GetRowCountByColumnRanges(sctx, &statsTbl.HistColl, colID, getRange(1, 30), false)
	count = countEst.Est
	require.NoError(t, err)
	require.Equal(t, 1.0, count)

	testKit.MustExec("drop table t")
	testKit.MustExec("create table t(a int, b int, index idx(b))")
	testKit.MustExec("insert into t values (1,1)")
	testKit.MustExec("analyze table t")
	table, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	statsTbl = h.GetPhysicalTableStats(table.Meta().ID, table.Meta())

	colID = table.Meta().Columns[0].ID
	countEst, err = cardinality.GetRowCountByColumnRanges(sctx, &statsTbl.HistColl, colID, getRange(2, 2), false)
	count = countEst.Est
	require.NoError(t, err)
	require.Equal(t, 0.001, count)

	idxID = table.Meta().Indices[0].ID
	countResult, err = cardinality.GetRowCountByIndexRanges(sctx, &statsTbl.HistColl, idxID, getRange(2, 2), nil)
	require.NoError(t, err)
	require.Equal(t, 1.0, countResult.Est)
}

// TestCanSkipIndexEstimation verifies that GetRowCountByIndexRanges uses the fast path
// (canSkipIndexEstimation) when ranges include a full range with NULLs [NULL, +inf),
// returning RealtimeCount directly without expensive histogram estimation.
func TestCanSkipIndexEstimation(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, b int, key idx(a))")
	is := dom.InfoSchema()
	tb, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tb.Meta()

	// Use mock stats so Idx2ColUniqueIDs is populated (required by getIndexRowCountForStatsV2).
	// 50 distinct non-NULL values + 10 NULL rows, so the not-null range produces a
	// strictly smaller estimate than RealtimeCount and catches a buggy fast-path that
	// returns RealtimeCount for [MinNotNull,+inf).
	const nonNullCount = 50
	const nullCount = 10
	realtimeCount := int64(nonNullCount + nullCount)
	statsTbl := mockStatsTable(tblInfo, realtimeCount)
	colValues, err := generateIntDatum(1, nonNullCount)
	require.NoError(t, err)
	for i := 1; i <= 2; i++ {
		colHist := mockStatsHistogram(int64(i), colValues, 1, types.NewFieldType(mysql.TypeLonglong))
		colHist.NullCount = nullCount
		statsTbl.SetCol(int64(i), &statistics.Column{
			Histogram:         *colHist,
			Info:              tblInfo.Columns[i-1],
			StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
			StatsVer:          2,
		})
	}
	// Index histogram must store encoded key bytes (same as getIndexRowCountForStatsV2 uses for l/r).
	idxValues := make([]types.Datum, nonNullCount)
	for i := range idxValues {
		enc, err := codec.EncodeKey(time.UTC, nil, types.NewIntDatum(int64(i)))
		require.NoError(t, err)
		idxValues[i].SetBytes(enc)
	}
	// Mark the index as NOT fully loaded so we can prove the fast path runs before
	// IndexStatsIsInvalid: under a not-fully-loaded status, the slow path would queue
	// this index into AsyncLoadHistogramNeededItems, and the assertion below would
	// fail if canSkipIndexEstimation no longer short-circuited the call.
	idxHist := mockStatsHistogram(tblInfo.Indices[0].ID, idxValues, 1, types.NewFieldType(mysql.TypeBlob))
	idxHist.NullCount = nullCount
	statsTbl.SetIdx(tblInfo.Indices[0].ID, &statistics.Index{
		Histogram:         *idxHist,
		Info:              tblInfo.Indices[0],
		StatsLoadedStatus: statistics.NewStatsAllEvictedStatus(),
		StatsVer:          2,
	})
	generateMapsForMockStatsTbl(statsTbl)

	idxID := tblInfo.Indices[0].ID
	// Use the testkit's real session so recordUsedItemStatsStatus can resolve the
	// table via domain.GetDomain(sctx).InfoSchema(); the bare mock.NewContext() has
	// no domain registered and would panic now that the index is not FullLoad.
	sctx := tk.Session().GetPlanCtx()
	idxItem := model.TableItemID{TableID: tblInfo.ID, ID: idxID, IsIndex: true}
	hasAsyncLoadEntry := func() bool {
		for _, item := range asyncload.AsyncLoadHistogramNeededItems.AllItems() {
			if item.TableItemID == idxItem {
				return true
			}
		}
		return false
	}

	// Full range including NULLs [NULL, +inf) triggers canSkipIndexEstimation fast path.
	// Result should equal RealtimeCount exactly (no histogram estimation), and the fast
	// path must run before IndexStatsIsInvalid so the evicted index is NOT queued for
	// async load — otherwise the optimization would still pay for the wasted I/O.
	asyncload.AsyncLoadHistogramNeededItems.Delete(idxItem)
	fullRanges := ranger.FullRange()
	countResult, err := cardinality.GetRowCountByIndexRanges(sctx, &statsTbl.HistColl, idxID, fullRanges, nil)
	require.NoError(t, err)
	require.Equal(t, float64(realtimeCount), countResult.Est,
		"full range [NULL,+inf) should use fast path and return RealtimeCount")
	require.False(t, hasAsyncLoadEntry(),
		"fast path must short-circuit before IndexStatsIsInvalid and not queue the evicted index for async load")

	// Full range excluding NULLs [MinNotNull, +inf) must NOT use the fast path.
	// With nullCount > 0, the histogram estimate must be strictly below RealtimeCount;
	// equality would mean the fast path was wrongly taken.
	fullNotNullRanges := ranger.FullNotNullRange()
	countResult2, err := cardinality.GetRowCountByIndexRanges(sctx, &statsTbl.HistColl, idxID, fullNotNullRanges, nil)
	require.NoError(t, err)
	require.Less(t, countResult2.Est, float64(realtimeCount),
		"full not-null range excludes %d NULL row(s), estimate must be < RealtimeCount", nullCount)

	// Bounded range should NOT use fast path.
	boundedRanges := getRange(1, 10)
	countResult3, err := cardinality.GetRowCountByIndexRanges(sctx, &statsTbl.HistColl, idxID, boundedRanges, nil)
	require.NoError(t, err)
	require.Less(t, countResult3.Est, float64(realtimeCount),
		"bounded range should use histogram estimation, not fast path")

	// (NULL, +inf) with an exclusive lower bound drops the NULL endpoint, so the
	// fast path must not apply — otherwise the NULL row would be silently counted.
	var nullDatum types.Datum
	nullDatum.SetNull()
	exclusiveNullRanges := []*ranger.Range{{
		LowVal:     []types.Datum{nullDatum},
		HighVal:    []types.Datum{types.MaxValueDatum()},
		LowExclude: true,
		Collators:  collate.GetBinaryCollatorSlice(1),
	}}
	countResult4, err := cardinality.GetRowCountByIndexRanges(sctx, &statsTbl.HistColl, idxID, exclusiveNullRanges, nil)
	require.NoError(t, err)
	require.Less(t, countResult4.Est, float64(realtimeCount),
		"exclusive lower bound on NULL must drop the NULL row, estimate must be < RealtimeCount")
}

// TestOutOfRangeEstimationWithoutIdx2ColMapping verifies that the StatsVer2 out-of-range
// estimation does not panic when the index-to-column mapping (Idx2ColUniqueIDs) is empty.
// getIndexRowCountForStatsV2 reads Idx2ColUniqueIDs[idx.Histogram.ID][0] to prefer the leading
// column's histogram for single-column ranges; if that mapping is not populated the
// access must be guarded and the estimation must fall back to the index histogram.
func TestOutOfRangeEstimationWithoutIdx2ColMapping(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, b int, key idx(a))")
	is := dom.InfoSchema()
	tb, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tb.Meta()

	// A fully-loaded StatsVer2 index whose histogram covers the encoded values [0, nonNullCount).
	const nonNullCount = 50
	statsTbl := mockStatsTable(tblInfo, nonNullCount)
	idxValues := make([]types.Datum, nonNullCount)
	for i := range idxValues {
		enc, err := codec.EncodeKey(time.UTC, nil, types.NewIntDatum(int64(i)))
		require.NoError(t, err)
		idxValues[i].SetBytes(enc)
	}
	idxHist := mockStatsHistogram(tblInfo.Indices[0].ID, idxValues, 1, types.NewFieldType(mysql.TypeBlob))
	statsTbl.SetIdx(tblInfo.Indices[0].ID, &statistics.Index{
		Histogram:         *idxHist,
		Info:              tblInfo.Indices[0],
		StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
		StatsVer:          2,
	})
	// Intentionally do NOT populate Idx2ColUniqueIDs: it stays empty, simulating a HistColl
	// where the index-to-column mapping was not built. Before the guard, the out-of-range
	// path indexed colIDs[0] on this empty slice and panicked.

	idxID := tblInfo.Indices[0].ID
	sctx := tk.Session().GetPlanCtx()

	// An interval range fully above the histogram max forces the StatsVer2 out-of-range
	// branch (a point range would short-circuit earlier). This must not panic and must
	// return a small, positive estimate from the index histogram fallback.
	require.NotPanics(t, func() {
		countResult, err := cardinality.GetRowCountByIndexRanges(sctx, &statsTbl.HistColl, idxID, getRange(1000, 2000), nil)
		require.NoError(t, err)
		require.Greater(t, countResult.Est, 0.0)
		require.Less(t, countResult.Est, float64(nonNullCount))
	})
}

func TestEstimationForUnknownValuesAfterModify(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int, key idx(a))")
	testKit.MustExec("set @@tidb_analyze_version=2")
	testKit.MustExec("set @@global.tidb_enable_auto_analyze='OFF'")
	for i := 1; i <= 10; i++ {
		testKit.MustExec(fmt.Sprintf("insert into t values (%d)", i))
		testKit.MustExec(fmt.Sprintf("insert into t values (%d)", i))
		testKit.MustExec(fmt.Sprintf("insert into t values (%d)", i))
		testKit.MustExec(fmt.Sprintf("insert into t values (%d)", i))
		testKit.MustExec(fmt.Sprintf("insert into t values (%d)", i))
		testKit.MustExec(fmt.Sprintf("insert into t select a from t where a = %d", i))
	}
	testKit.MustExec("analyze table t")
	h := dom.StatsHandle()

	table, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	statsTbl := h.GetPhysicalTableStats(table.Meta().ID, table.Meta())

	// Search for a found value == 10.0
	sctx := mock.NewContext()
	col := statsTbl.GetCol(table.Meta().Columns[0].ID)
	countEst, err := getColumnRowCount(sctx, col, getRange(5, 5), statsTbl.RealtimeCount, statsTbl.ModifyCount, false)
	count := countEst.Est
	require.NoError(t, err)
	require.Equal(t, 10.0, count)

	// Search for a not found value with zero modifyCount. Defaults to count == 1.0
	countEst, err = getColumnRowCount(sctx, col, getRange(11, 11), statsTbl.RealtimeCount, statsTbl.ModifyCount, false)
	count = countEst.Est
	require.NoError(t, err)
	require.Equal(t, 1.0, count)

	// Add another 200 rows to the table
	testKit.MustExec("insert into t select a+10 from t")
	testKit.MustExec("insert into t select a+10 from t where a <= 10")
	testKit.MustExec("flush stats_delta *.*")
	require.Nil(t, h.Cache().Update(context.Background(), dom.InfoSchema()))
	statsTblNew := h.GetPhysicalTableStats(table.Meta().ID, table.Meta())

	// Search for a not found value based upon post-analyze modifications. It
	// should be higher than the no-modification fallback, but lower than a value
	// already present in the analyzed histogram.
	countEst, err = getColumnRowCount(sctx, col, getRange(15, 15), statsTblNew.RealtimeCount, statsTblNew.ModifyCount, false)
	count = countEst.Est
	require.NoError(t, err)
	require.Greater(t, count, 1.0)
	require.Less(t, count, 10.0)
}

func TestNewIndexWithoutStats(t *testing.T) {
	// Test where there exists multple indexes - but (at least) one index does not have statistics
	// Test 1) Prioritizing an index with stats vs one without - when both have the same number of equal predicates,
	// Test 2) Prioritize the index with more equal predicates regardless
	store, _ := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int, b int, c int, index idxa(a), index idxca(c,a))")
	testKit.MustExec("set @@tidb_analyze_version=2")
	testKit.MustExec("set @@global.tidb_enable_auto_analyze='OFF'")     // Disable auto analyze to control when stats are collected
	testKit.MustExec("set @@tidb_opt_table_full_scan_cost_factor=1000") // Discourage full table scans - this is an index test
	testKit.MustExec("insert into t values (1, 1, 1)")
	testKit.MustExec("insert into t select mod(a,250), mod(a,10), mod(a,100) from (with recursive x as (select 1 as a union all select a + 1 AS a from x where a < 500) select a from x) as subquery")
	testKit.MustExec("analyze table t")
	testKit.MustExec("create index idxb on t(b)")
	// Create index after ANALYZE. SkyLine pruning should ensure that idxa is chosen because it has statistics
	testKit.MustQuery("explain format='brief' select * from t where a = 5 and b = 5").CheckContain("idxa(a)")
	testKit.MustExec("analyze table t")
	// idxa should still win after statistics
	testKit.MustQuery("explain format='brief' select * from t where a = 5 and b = 5").CheckContain("idxa(a)")
	testKit.MustExec("create index idxab on t(a, b)")
	// New index idxab should win due to having the most matching equal predicates - regardless of no statistics
	testKit.MustQuery("explain format='brief' select * from t where a = 5 and b = 5").CheckContain("idxab(a, b)")
	// New index idxab should win due to having the most predicates - regardless of no statistics
	testKit.MustQuery("explain format='brief' select * from t where a > 5 and b > 5").CheckContain("idxab(a, b)")
	testKit.MustQuery("explain format='brief' select * from t where a = 5 and b > 5 and c > 5").CheckContain("idxab(a, b)")
	// New index idxab should NOT win because idxca has the same number of equals and has statistics
	testKit.MustQuery("explain format='brief' select * from t where a = 5 and b > 5 and c = 5").CheckContain("idxca(c, a)")
	// The missing-statistics rules do not depend on tidb_opt_prefer_range_scan.
	testKit.MustExec("set @@tidb_opt_prefer_range_scan=0")
	testKit.MustQuery("explain format='brief' select * from t where a = 5 and b = 5").CheckContain("idxab(a, b)")
	testKit.MustQuery("explain format='brief' select * from t where a = 5 and b > 5 and c = 5").CheckContain("idxca(c, a)")
}

func TestIssue57948(t *testing.T) {
	// Similar to test (above) TestNewIndexWithoutStats
	// Test when only 1 index exists - prioritize that index if it is missing statistics
	store, _ := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int, b int, c int)")
	testKit.MustExec("set @@tidb_analyze_version=2")
	testKit.MustExec("set @@global.tidb_enable_auto_analyze='OFF'")
	testKit.MustExec("insert into t values (1, 1, 1)")
	testKit.MustExec("insert into t select mod(a,250), mod(a,10), mod(a,100) from (with recursive x as (select 1 as a union all select a + 1 AS a from x where a < 500) select a from x) as subquery")
	// Leave column b without statistics, so the new index has no statistics to estimate from.
	testKit.MustExec("analyze table t columns a, c")
	testKit.MustExec("create index idxb on t(b)")
	// Create index after ANALYZE. SkyLine pruning should ensure that idxb is chosen even though it is missing statistics
	testKit.MustQuery("explain format='brief' select * from t where b = 5").CheckContain("idxb(b)")
}

func TestMissingStatsIndexUsesColumnStats(t *testing.T) {
	// An index without statistics, whose access columns all have column statistics, is compared on its
	// estimates instead of by the missing-statistics heuristics. It should behave as if it was analyzed.
	store, _ := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int, b int, c int, d int)")
	testKit.MustExec("set @@tidb_analyze_version=2")
	testKit.MustExec("set @@global.tidb_enable_auto_analyze='OFF'")
	// a, b and c are fully correlated with 2 distinct values each. d is unique.
	testKit.MustExec("insert into t select mod(a,2), mod(a,2), mod(a,2), a from (with recursive x as (select 1 as a union all select a + 1 AS a from x where a < 1000) select a from x) as subquery")
	testKit.MustExec("analyze table t")
	testKit.MustExec("create index idx_abc on t(a, b, c)")
	testKit.MustExec("create index idx_d on t(d)")
	for _, preferRange := range []string{"0", "1"} {
		testKit.MustExec("set @@tidb_opt_prefer_range_scan=" + preferRange)
		// Half of the table matches. The extra equal predicates of idx_abc must not prune the full table scan.
		testKit.MustQuery("explain format='brief' select * from t where a = 1 and b = 1 and c = 1").CheckContain("TableFullScan")
		// A selective index is still chosen.
		testKit.MustQuery("explain format='brief' select * from t where d = 5").CheckContain("idx_d(d)")
	}
}

func TestVirtualColumnIndexEstimation(t *testing.T) {
	// A composite index whose last column is a virtual generated column. Virtual
	// columns have no column statistics, so the exponential backoff estimation
	// would skip the most selective column and heavily over-estimate the row
	// count. Verify that estimation falls back to the index statistics instead.
	// See https://github.com/pingcap/tidb/issues/69134.
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@global.tidb_enable_auto_analyze='OFF'")
	tk.MustExec("create table t(a int, b int, c int, d int as (c + 1) virtual, index iabd(a, b, d))")
	// a and b are low-selectivity columns (5 distinct values each), d is highly selective.
	tk.MustExec("insert into t(a, b, c) select mod(x.a, 5), mod(x.a, 5), x.a from (with recursive x as (select 1 as a union all select a + 1 from x where a < 500) select a from x) as x")
	// Use few buckets so the multi-column histogram upper bound cannot mask the
	// exponential backoff over-estimation. Pin analyze version 2 so the test
	// always exercises the stats-v2 estimation path.
	tk.MustExec("set @@session.tidb_analyze_version=2")
	tk.MustExec("analyze table t with 8 buckets, 0 topn")
	// Confirm index iabd statistics were actually built before relying on the
	// row-count comparisons below.
	require.NotEmpty(t, tk.MustQuery("show stats_histograms where db_name = 'test' and table_name = 't' and column_name = 'iabd' and is_index = 1").Rows())
	rows := tk.MustQuery("explain analyze format='brief' select * from t use index(iabd) where a = 1 and b = 1 and d > 447").Rows()
	estRows, err := strconv.ParseFloat(rows[0][1].(string), 64)
	require.NoError(t, err)
	actRows, err := strconv.ParseFloat(rows[0][2].(string), 64)
	require.NoError(t, err)
	require.Equal(t, float64(10), actRows)
	// Exponential backoff using only a and b would estimate ~45 rows.
	require.Less(t, estRows, 25.0)

	// Control case: identical data, but d is a real (non-virtual) column excluded
	// from analyze, so it has no column stats. The exp-backoff estimate from the
	// remaining columns (clamped by the index histogram upper bound to ~16 rows)
	// must be kept, not abandoned for the raw index-stats estimate (~2 rows).
	tk.MustExec("create table t2(a int, b int, c int, d int, index iabd(a, b, d))")
	tk.MustExec("insert into t2 select a, b, c, d from t")
	tk.MustExec("set @@session.tidb_analyze_version=2")
	tk.MustExec("analyze table t2 columns a, b with 8 buckets, 0 topn")
	// Confirm index iabd statistics were actually built before relying on the
	// row-count comparison below.
	require.NotEmpty(t, tk.MustQuery("show stats_histograms where db_name = 'test' and table_name = 't2' and column_name = 'iabd' and is_index = 1").Rows())
	rows = tk.MustQuery("explain analyze format='brief' select * from t2 use index(iabd) where a = 1 and b = 1 and d > 447").Rows()
	estRows, err = strconv.ParseFloat(rows[0][1].(string), 64)
	require.NoError(t, err)
	require.Greater(t, estRows, 10.0)

	// A virtual column at the beginning of a composite index is mapped back to
	// that index for single-column estimation. Verify that the recursive index
	// estimate is propagated into exponential backoff instead of being dropped.
	tk.MustExec(`create table t3(
		txn_seq varchar(30) primary key,
		status varchar(2),
		flag varchar(1),
		batch_num varchar(20),
		txn_suffix varchar(1) as (substr(txn_seq, 30, 1)) virtual,
		index idx_suffix_first(txn_suffix, status, flag, batch_num),
		index idx_suffix_second(txn_suffix, status, batch_num, flag)
	)`)
	tk.MustExec(`insert into t3(txn_seq, status, flag, batch_num)
		select concat(lpad(x.a, 29, '0'), mod(x.a, 10)),
			if(mod(x.a, 10) = 9, '00', '01'), '1', 'batch'
		from (with recursive x as (
			select 1 as a union all select a + 1 from x where a < 500
		) select a from x) as x`)
	tk.MustExec("analyze table t3 all columns with 10 topn")
	// Virtual columns have no column statistics, while both indexes have TopN.
	require.Empty(t, tk.MustQuery("show stats_histograms where db_name = 'test' and table_name = 't3' and column_name = 'txn_suffix' and is_index = 0").Rows())
	require.NotEmpty(t, tk.MustQuery("show stats_topn where db_name = 'test' and table_name = 't3' and column_name = 'idx_suffix_first' and is_index = 1").Rows())
	require.NotEmpty(t, tk.MustQuery("show stats_topn where db_name = 'test' and table_name = 't3' and column_name = 'idx_suffix_second' and is_index = 1").Rows())
	tk.MustQuery("select count(*) from t3 where txn_suffix = '9' and status = '00'").Check(testkit.Rows("50"))

	getIndexScanEstRows := func(sql string) float64 {
		rows := tk.MustQuery("explain format='brief' " + sql).Rows()
		for _, row := range rows {
			if strings.Contains(row[0].(string), "IndexRangeScan") {
				estRows, err := strconv.ParseFloat(row[1].(string), 64)
				require.NoError(t, err)
				return estRows
			}
		}
		t.Fatalf("no IndexRangeScan in plan for %q", sql)
		return 0
	}
	table, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t3"))
	require.NoError(t, err)
	firstCandidate := table.Meta().FindIndexByName("idx_suffix_first")
	fallbackCandidate := table.Meta().FindIndexByName("idx_suffix_second")
	require.NotNil(t, firstCandidate)
	require.NotNil(t, fallbackCandidate)
	require.Less(t, firstCandidate.ID, fallbackCandidate.ID)

	func() {
		var firstCandidateFailed, fallbackCandidateSucceeded bool
		fpName := "github.com/pingcap/tidb/pkg/planner/cardinality/afterRecursiveIndexEstimation"
		require.NoError(t, failpoint.EnableCall(fpName, func(idxID int64, countResult *statistics.RowEstimate, recursiveErr *error) {
			switch idxID {
			case firstCandidate.ID:
				firstCandidateFailed = true
				*countResult = statistics.RowEstimate{}
				*recursiveErr = fmt.Errorf("injected recursive estimation error for index %d", idxID)
			case fallbackCandidate.ID:
				fallbackCandidateSucceeded = firstCandidateFailed && *recursiveErr == nil
			}
		}))
		defer func() {
			require.NoError(t, failpoint.Disable(fpName))
		}()

		estRows = getIndexScanEstRows("select * from t3 use index(idx_suffix_second) where txn_suffix = '9' and status = '00'")
		require.True(t, firstCandidateFailed)
		require.True(t, fallbackCandidateSucceeded)
		require.InDelta(t, 50.0, estRows, 0.01)
	}()

	estRows = getIndexScanEstRows("select * from t3 use index(idx_suffix_first) where txn_suffix = '9' and status = '00'")
	require.InDelta(t, 50.0, estRows, 0.01)
}

func TestVirtualColumnEstimatedFromBaseColumn(t *testing.T) {
	// ANALYZE builds no statistics for a virtual generated column, so conditions
	// on lc = lower(c) used to get the pseudo estimate. They are now estimated by
	// evaluating them over the statistics of c.
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@global.tidb_enable_auto_analyze='OFF'")
	tk.MustExec("set @@session.tidb_analyze_version=2")
	tk.MustExec("set @@tidb_stats_load_sync_wait = 3000")
	tk.MustExec(`create table t(id int primary key, c varchar(32) collate utf8mb4_bin, k int,
		lc varchar(32) collate utf8mb4_bin as (lower(c)) virtual,
		uc varchar(32) collate utf8mb4_bin as (upper(c)) virtual,
		ck varchar(64) collate utf8mb4_bin as (concat(c, k)) virtual)`)
	// 1000 rows: 'Alpha' in three letter cases, 100 rows each; 'Beta' in three
	// letter cases, 30 rows each; 10 NULLs; 600 distinct 'Item-<n>' values.
	tk.MustExec(`insert into t(id, c, k)
		select x.a,
			case when x.a <= 300 then elt(1 + mod(x.a, 3), 'Alpha', 'ALPHA', 'alpha')
				when x.a <= 390 then elt(1 + mod(x.a, 3), 'Beta', 'BETA', 'beta')
				when x.a <= 400 then null
				else concat('Item-', x.a) end,
			mod(x.a, 10)
		from (with recursive x as (select 1 as a union all select a + 1 from x where a < 1000) select a from x) as x`)
	tk.MustExec("analyze table t all columns with 64 buckets, 100 topn")
	require.Empty(t, tk.MustQuery("show stats_histograms where db_name = 'test' and table_name = 't' and column_name = 'lc'").Rows())

	// Keep only the statistics metadata in the cache: the statistics of c must be
	// loaded because of the conditions on lc, which c doesn't appear in.
	h := dom.StatsHandle()
	h.ClearForTest()
	require.NoError(t, h.InitStatsLite(context.Background(), dom.InfoSchema()))

	for _, tc := range []struct {
		cond     string
		min, max float64
	}{
		{"lc = 'alpha'", 270, 330},
		{"lc in ('alpha', 'beta')", 350, 430},
		{"lc like '%lph%'", 270, 330},
		{"lc = 'alpha' and lc like 'al%'", 270, 330},
		// 'item-500' is a bucket bound: evaluating the bounds samples the
		// histogram, so a matching bound counts as a whole bucket (about 9 rows).
		{"lc = 'item-500'", 0.5, 15},
		{"lc is null", 5, 15},
		// lc is estimated from c and combined with k by independence: 300 * 10%.
		{"lc = 'alpha' and k = 1", 15, 60},
	} {
		estRows := getTableReaderEstRows(t, tk, "select * from t where "+tc.cond)
		require.GreaterOrEqual(t, estRows, tc.min, tc.cond)
		require.LessOrEqual(t, estRows, tc.max, tc.cond)
	}

	// Conditions on c and on the virtual columns over c are estimated together,
	// not multiplied as independent: 0.03 and 0.09 instead of 0.1 and 0.3.
	tblT, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	statsT := h.GetPhysicalTableStats(tblT.Meta().ID, tblT.Meta())
	require.InDelta(t, 0.1, selectivityOfWhere(t, tk, statsT, "select * from t where c = 'Alpha' and lc = 'alpha'"), 0.01)
	require.InDelta(t, 0.3, selectivityOfWhere(t, tk, statsT, "select * from t where lc = 'alpha' and uc = 'ALPHA'"), 0.01)
	// A condition on c other than a point condition keeps its own estimate:
	// 0.3 * 0.8 (the default for the other condition).
	require.InDelta(t, 0.24, selectivityOfWhere(t, tk, statsT, "select * from t where lc = 'alpha' and length(c) < rand() * 100"), 0.01)
	// Evaluating lc = 5 casts the statistics values to numbers; the truncation
	// warnings of that evaluation are not the statement's.
	tk.MustQuery("explain format = 'brief' select * from t where lc = 5")
	require.Empty(t, tk.MustQuery("show warnings").Rows())

	// A virtual column over more than one column keeps the default selectivity
	// (0.8 of 1000 rows), as do all the conditions above without this estimation.
	estRows := getTableReaderEstRows(t, tk, "select * from t where ck = 'Alpha1'")
	require.InDelta(t, 800.0, estRows, 0.01)

	// Many base values per virtual column value: g IN (0, 1) selects every row.
	// (c is hashed: evaluating the bucket bounds samples the histogram, and an
	// arithmetic sequence would put every lower bound on the same parity.) A
	// temporal base column's statistics values can't be evaluated, so y keeps
	// the default.
	tk.MustExec(`create table t2(id int primary key, c int, g bigint as (mod(c, 2)) virtual,
		d date, y int as (year(d)) virtual)`)
	tk.MustExec(`insert into t2(id, c, d)
		select x.a, mod(crc32(concat('c', x.a)), 1000000), date_add('2020-01-01', interval mod(x.a, 3) year)
		from (with recursive x as (select 1 as a union all select a + 1 from x where a < 1000) select a from x) as x`)
	tk.MustExec("analyze table t2 all columns with 64 buckets, 0 topn")
	for _, tc := range []struct {
		cond     string
		min, max float64
	}{
		{"g in (0, 1)", 900, 1000},
		{"g = 0", 400, 600},
		// The pseudo equality estimate, 1000 / 1000; about 333 rows match.
		{"y = 2021", 0.99, 1.01},
	} {
		estRows := getTableReaderEstRows(t, tk, "select * from t2 where "+tc.cond)
		require.GreaterOrEqual(t, estRows, tc.min, tc.cond)
		require.LessOrEqual(t, estRows, tc.max, tc.cond)
	}

	// A read converts a virtual column's value in ways a CAST doesn't: ti clamps
	// 200 to 127, and nn turns NULL into 0, so no row matches ti = 200 or
	// nn IS NULL. Evaluating CAST(c AS SIGNED) over c's statistics would
	// estimate about 500 rows for both; these columns keep the default estimate.
	// CHAR columns, which trim trailing spaces on read, are excluded as well.
	tk.MustExec(`create table t8(id int primary key, c int, s varchar(8) collate utf8mb4_bin,
		ti tinyint as (c) virtual, nn int not null as (c) virtual, bv bigint as (s) virtual,
		av varchar(8) charset ascii collate ascii_bin as (s) virtual)`)
	tk.MustExec(`insert ignore into t8(id, c, s)
		select x.a, if(x.a <= 500, 200, null), if(x.a <= 500, '1e3', 'café')
		from (with recursive x as (select 1 as a union all select a + 1 from x where a < 1000) select a from x) as x`)
	tk.MustExec("analyze table t8 all columns with 64 buckets, 10 topn")
	// Likewise, a read parses '1e3' as 1000 (CAST gives 1), and stores 'café' as
	// 'caf?' in ascii (4 bytes, CAST keeps 5 bytes).
	for _, cond := range []string{"ti = 200", "nn is null", "bv = 1"} {
		require.LessOrEqual(t, getTableReaderEstRows(t, tk, "select * from t8 where "+cond), 10.0, cond)
	}
	require.GreaterOrEqual(t, getTableReaderEstRows(t, tk, "select * from t8 where length(av) = 4"), 100.0)

	// Many case variants of one value: all 1024 letter-case variants of
	// 'abcdefghij' (one row each) and 1024 distinct other values. A point
	// condition on a case mapping can select many base values, so the estimate
	// must not be limited by the number of points (about 1 row instead of 1024),
	// also when the variants are all inside one bucket.
	tk.MustExec("set @@cte_max_recursion_depth = 2048")
	tk.MustExec(`create table t3(id int primary key, c varchar(16) collate utf8mb4_bin,
		lc varchar(16) collate utf8mb4_bin as (lower(c)) virtual)`)
	tk.MustExec(`insert into t3(id, c)
		select x.a, case when x.a < 1024 then concat(
				if(x.a & 1, 'A', 'a'), if(x.a & 2, 'B', 'b'), if(x.a & 4, 'C', 'c'), if(x.a & 8, 'D', 'd'), if(x.a & 16, 'E', 'e'),
				if(x.a & 32, 'F', 'f'), if(x.a & 64, 'G', 'g'), if(x.a & 128, 'H', 'h'), if(x.a & 256, 'I', 'i'), if(x.a & 512, 'J', 'j'))
			else concat('z-', x.a) end
		from (with recursive x as (select 0 as a union all select a + 1 from x where a < 2047) select a from x) as x`)
	tk.MustExec("analyze table t3 all columns with 64 buckets, 0 topn")
	estRows = getTableReaderEstRows(t, tk, "select * from t3 where lc = 'abcdefghij'")
	require.GreaterOrEqual(t, estRows, 700.0)
	require.LessOrEqual(t, estRows, 1400.0)
	// With one bucket, its matching lower bound stands for the whole bucket.
	tk.MustExec("analyze table t3 all columns with 1 buckets, 0 topn")
	estRows = getTableReaderEstRows(t, tk, "select * from t3 where lc = 'abcdefghij'")
	require.GreaterOrEqual(t, estRows, 700.0)
	require.LessOrEqual(t, estRows, 2048.0)

	// An index on c covers c >= 'A' and is preferred over any column node, so
	// lc = 'alpha' is still estimated from c on its own: 0.99 * 0.3, not
	// 0.99 * 0.8.
	tk.MustExec(`create table t9(id int primary key, c varchar(32) collate utf8mb4_bin,
		lc varchar(32) collate utf8mb4_bin as (lower(c)) virtual, index ic(c))`)
	tk.MustExec("insert into t9(id, c) select id, c from t")
	tk.MustExec("analyze table t9 all columns with 64 buckets, 100 topn")
	getTableReaderEstRows(t, tk, "select * from t9 where lc = 'alpha'")
	tbl9, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t9"))
	require.NoError(t, err)
	stats9 := h.GetPhysicalTableStats(tbl9.Meta().ID, tbl9.Meta())
	require.InDelta(t, 0.297, selectivityOfWhere(t, tk, stats9, "select * from t9 where c >= 'A' and lc = 'alpha'"), 0.02)

	// A range on c keeps the histogram estimate, which interpolates within a
	// bucket: about 0.1 for c between 100 and 199 in the one bucket [1, 1000].
	// Evaluating the range over the bucket bounds would estimate about 0.
	tk.MustExec("create table t10(id int primary key, c int, g bigint as (c * 2) virtual)")
	tk.MustExec(`insert into t10(id, c)
		select x.a, x.a from (with recursive x as (select 1 as a union all select a + 1 from x where a < 1000) select a from x) as x`)
	tk.MustExec("analyze table t10 all columns with 1 buckets, 0 topn")
	getTableReaderEstRows(t, tk, "select * from t10 where g > 0")
	tbl10, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t10"))
	require.NoError(t, err)
	stats10 := h.GetPhysicalTableStats(tbl10.Meta().ID, tbl10.Meta())
	require.InDelta(t, 0.1, selectivityOfWhere(t, tk, stats10, "select * from t10 where c between 100 and 199 and g > 0"), 0.02)
	// With point conditions on c, g > 2 is evaluated at the points, so c keeps
	// its estimate of 1 row per value: 0.001 and 0.002 * 1/2, not the whole
	// bucket that the matching lower bound stands for.
	require.InDelta(t, 0.001, selectivityOfWhere(t, tk, stats10, "select * from t10 where c = 1 and g > 0"), 0.0005)
	require.InDelta(t, 0.001, selectivityOfWhere(t, tk, stats10, "select * from t10 where c in (1, 2) and g > 2"), 0.0005)
	// Estimating a condition must not change session state.
	tk.MustQuery("select last_insert_id(123)").Check(testkit.Rows("123"))
	selectivityOfWhere(t, tk, stats10, "select * from t10 where last_insert_id(g) > 0")
	tk.MustQuery("select last_insert_id()").Check(testkit.Rows("123"))

	// Points are weighted by their frequency in c's statistics: c = 1 has 999
	// rows and c = 2 one, so c in (1, 2) and g = 4 is one row (0.001), not half
	// of the 1000 that c in (1, 2) estimates.
	tk.MustExec("create table t16(id int primary key, c int, g bigint as (c * 2) virtual)")
	tk.MustExec(`insert into t16(id, c)
		select x.a, if(x.a = 1000, 2, 1) from (with recursive x as (select 1 as a union all select a + 1 from x where a < 1000) select a from x) as x`)
	tk.MustExec("analyze table t16 all columns with 64 buckets, 100 topn")
	getTableReaderEstRows(t, tk, "select * from t16 where g > 0")
	tbl16, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t16"))
	require.NoError(t, err)
	stats16 := h.GetPhysicalTableStats(tbl16.Meta().ID, tbl16.Meta())
	require.InDelta(t, 0.001, selectivityOfWhere(t, tk, stats16, "select * from t16 where c in (1, 2) and g = 4"), 0.0005)
	require.InDelta(t, 0.999, selectivityOfWhere(t, tk, stats16, "select * from t16 where c in (1, 2) and g = 2"), 0.0005)
	// A long IN list is evaluated in one pass: points of c that don't occur
	// weigh next to nothing.
	inList := make([]string, 0, 2000)
	for i := 1; i <= 2000; i++ {
		inList = append(inList, strconv.Itoa(i))
	}
	require.InDelta(t, 0.001, selectivityOfWhere(t, tk, stats16,
		"select * from t16 where c in ("+strings.Join(inList, ",")+") and g = 4"), 0.0005)
	// The points that don't occur must not dilute the frequent one: the
	// points are estimated together, as c in (...) is on its own.
	require.InDelta(t, 0.999, selectivityOfWhere(t, tk, stats16,
		"select * from t16 where c in ("+strings.Join(inList, ",")+") and g = 2"), 0.01)
	// Also when most rows are outside the IN list, so that c in (...) is far
	// below the table's row count: 999 of 10,000 rows.
	tk.MustExec("set @@cte_max_recursion_depth = 10000")
	tk.MustExec("create table t19(id int primary key, c int, g bigint as (c * 2) virtual)")
	tk.MustExec(`insert into t19(id, c)
		select x.a, if(x.a <= 999, 1, 3000) from (with recursive x as (select 1 as a union all select a + 1 from x where a < 10000) select a from x) as x`)
	tk.MustExec("set @@cte_max_recursion_depth = default")
	tk.MustExec("analyze table t19 all columns with 64 buckets, 100 topn")
	getTableReaderEstRows(t, tk, "select * from t19 where g > 0")
	tbl19, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t19"))
	require.NoError(t, err)
	stats19 := h.GetPhysicalTableStats(tbl19.Meta().ID, tbl19.Meta())
	require.InDelta(t, 0.0999, selectivityOfWhere(t, tk, stats19,
		"select * from t19 where c in ("+strings.Join(inList, ",")+") and g = 2"), 0.001)
	// A value in several point conditions counts once.
	require.InDelta(t, 0.0999, selectivityOfWhere(t, tk, stats19,
		"select * from t19 where c in (1, 2, 3) and c in (1, 2, 4) and g = 2"), 0.001)

	// A string point stands for a single value only in c's own collation. With
	// c in utf8mb4_general_ci, c = 'A' matches 'A' and 'a', which g in
	// utf8mb4_bin tells apart, and the statistics of c hold collation keys, so
	// g isn't estimated from them. With c in utf8mb4_bin, c = 'A' COLLATE
	// utf8mb4_general_ci isn't a point either. Evaluating g = 'A' at 'A' alone
	// would keep all the rows of the condition on c: half of them match.
	for _, tc := range []struct{ collation, cond string }{
		{"utf8mb4_general_ci", "c = 'A'"},
		{"utf8mb4_bin", "c = 'A' collate utf8mb4_general_ci"},
	} {
		tk.MustExec("drop table if exists t17")
		tk.MustExec(`create table t17(id int primary key, c varchar(8) collate ` + tc.collation + `,
			g varchar(8) collate utf8mb4_bin as (c) virtual)`)
		tk.MustExec(`insert into t17(id, c)
			select x.a, if(mod(x.a, 2) = 0, 'A', 'a') from (with recursive x as (select 1 as a union all select a + 1 from x where a < 1000) select a from x) as x`)
		tk.MustExec("analyze table t17 all columns with 64 buckets, 100 topn")
		sql := "select * from t17 where " + tc.cond + " and g = 'A'"
		getTableReaderEstRows(t, tk, sql)
		tbl17, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t17"))
		require.NoError(t, err)
		stats17 := h.GetPhysicalTableStats(tbl17.Meta().ID, tbl17.Meta())
		require.Less(t, selectivityOfWhere(t, tk, stats17, sql), 0.9, tc.collation)
	}

	// With TopN estimation of string matches disabled, a LIKE on lc keeps the
	// configured default, as on any other column, and the other conditions are
	// still estimated from c: 0.5 * 0.3.
	tk.MustExec("set @@tidb_default_string_match_selectivity = 0.5")
	require.InDelta(t, 0.5, selectivityOfWhere(t, tk, statsT, "select * from t where lc like '%lph%'"), 0.01)
	require.InDelta(t, 0.15, selectivityOfWhere(t, tk, statsT, "select * from t where lc like '%lph%' and lc = 'alpha'"), 0.01)
	tk.MustExec("set @@tidb_default_string_match_selectivity = 0")

	// Estimating g must not change its value: casting a DECIMAL expression to
	// DOUBLE would change the type of the generation expression in place.
	tk.MustExec(`create table t11(id int primary key, c decimal(10,3),
		g double as (cast(c as decimal(10,2))) virtual)`)
	tk.MustExec("insert into t11(id, c) values (1, 1.235), (2, 2.5)")
	tk.MustExec("analyze table t11 all columns")
	tk.MustQuery("select g from t11 where g > 1 and g < 2").Check(testkit.Rows("1.24"))

	// The statistics values of c lose trailing spaces under utf8mb4_bin, a PAD
	// SPACE collation: g = LENGTH(c) keeps the default estimate, the same for
	// g = 1 and g = 2, instead of being estimated from 'a' (1000 and 1 rows)
	// for values that are all 'a '.
	tk.MustExec(`create table t13(id int primary key, c varchar(8) collate utf8mb4_bin,
		g bigint as (length(c)) virtual)`)
	tk.MustExec(`insert into t13(id, c)
		select x.a, 'a ' from (with recursive x as (select 1 as a union all select a + 1 from x where a < 1000) select a from x) as x`)
	tk.MustExec("analyze table t13 all columns with 64 buckets, 100 topn")
	estRows = getTableReaderEstRows(t, tk, "select * from t13 where g = 1")
	require.Less(t, estRows, 500.0)
	require.Equal(t, estRows, getTableReaderEstRows(t, tk, "select * from t13 where g = 2"))
	// Nor can a NO PAD comparison or a LIKE or REGEXP pattern that can tell
	// trailing spaces apart be estimated from 'a'. g = 'a' in a NO PAD
	// collation matches no row ('a ' differs), but every value of c's
	// statistics; the patterns match every row, but no value of them.
	tk.MustExec(`create table t18(id int primary key, c varchar(8) collate utf8mb4_bin,
		g varchar(8) collate utf8mb4_bin as (lower(c)) virtual)`)
	tk.MustExec(`insert into t18(id, c)
		select x.a, 'A ' from (with recursive x as (select 1 as a union all select a + 1 from x where a < 1000) select a from x) as x`)
	tk.MustExec("analyze table t18 all columns with 64 buckets, 100 topn")
	tk.MustQuery("select count(*) from t18 where g = 'a' collate utf8mb4_0900_bin").Check(testkit.Rows("0"))
	require.Less(t, getTableReaderEstRows(t, tk, "select * from t18 where g = 'a' collate utf8mb4_0900_bin"), 500.0)
	for _, cond := range []string{"g like '% '", "g like 'a_'", "g regexp ' $'"} {
		tk.MustQuery("select count(*) from t18 where " + cond).Check(testkit.Rows("1000"))
		require.Greater(t, getTableReaderEstRows(t, tk, "select * from t18 where "+cond), 1.0, cond)
	}
	// A pattern ending in % that has no space or _ is still estimated from c.
	require.InDelta(t, 1000.0, getTableReaderEstRows(t, tk, "select * from t18 where g like 'a%'"), 1)
	// Nor can a pattern with a character that the LIKE's collation doesn't tell
	// apart from a space: U+00A0 under utf8mb4_unicode_ci matches the trailing
	// space of every row, but no value of c's statistics.
	nbspLike := "g like '%\u00a0%' collate utf8mb4_unicode_ci"
	tk.MustQuery("select count(*) from t18 where " + nbspLike).Check(testkit.Rows("1000"))
	require.Greater(t, getTableReaderEstRows(t, tk, "select * from t18 where "+nbspLike), 1.0)

	// 'A' and 'A ' are the same point of c under a PAD SPACE collation, so its
	// 300 rows count once: of the 400 rows of 'A' and 'B', the 100 of 'B'
	// satisfy lc = 'b'.
	tk.MustExec(`create table t21(id int primary key, c varchar(8) collate utf8mb4_bin,
		lc varchar(8) collate utf8mb4_bin as (lower(c)) virtual)`)
	tk.MustExec(`insert into t21(id, c)
		select x.a, case when x.a <= 300 then 'A' when x.a <= 400 then 'B' else concat('I', x.a) end
		from (with recursive x as (select 1 as a union all select a + 1 from x where a < 1000) select a from x) as x`)
	tk.MustExec("analyze table t21 all columns with 64 buckets, 100 topn")
	tbl21, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t21"))
	require.NoError(t, err)
	stats21 := h.GetPhysicalTableStats(tbl21.Meta().ID, tbl21.Meta())
	require.InDelta(t, 0.1, selectivityOfWhere(t, tk, stats21,
		"select * from t21 where c in ('A', 'B') and c in ('A ', 'B') and lc = 'b'"), 0.005)

	// Converting a point to c's type can warn, here for the space that
	// VARCHAR(1) can't hold: the warning is not about the statement.
	tk.MustExec(`create table t22(id int primary key, c varchar(1) collate utf8mb4_bin,
		lc varchar(1) collate utf8mb4_bin as (lower(c)) virtual)`)
	tk.MustExec("insert into t22(id, c) select id, left(c, 1) from t21")
	tk.MustExec("analyze table t22 all columns with 64 buckets, 100 topn")
	tk.MustQuery("select count(*) from t22 where c = 'A ' and lc = 'a'").Check(testkit.Rows("300"))
	require.Empty(t, tk.MustQuery("show warnings").Rows())

	// The statistics of c are loaded for lc without the indexes on c or on the
	// other virtual columns over c, which the estimate doesn't use.
	tk.MustExec(`create table t14(id int primary key, c varchar(32) collate utf8mb4_bin,
		lc varchar(32) collate utf8mb4_bin as (lower(c)) virtual,
		uc varchar(32) collate utf8mb4_bin as (upper(c)) virtual, index ic(c), index iuc(uc))`)
	tk.MustExec("insert into t14(id, c) select id, c from t")
	tk.MustExec("analyze table t14 all columns with 64 buckets, 100 topn")
	tbl14, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t14"))
	require.NoError(t, err)
	h.ClearForTest()
	require.NoError(t, h.InitStatsLite(context.Background(), dom.InfoSchema()))
	tk.MustExec("set @@tidb_opt_index_prune_threshold = -1")
	require.InDelta(t, 300.0, getTableReaderEstRows(t, tk, "select * from t14 where lc = 'alpha'"), 30)
	tk.MustExec("set @@tidb_opt_index_prune_threshold = default")
	stats14 := h.GetPhysicalTableStats(tbl14.Meta().ID, tbl14.Meta())
	require.True(t, stats14.GetCol(tbl14.Meta().FindPublicColumnByName("c").ID).IsFullLoad())
	for _, idx := range []string{"ic", "iuc"} {
		idxStats := stats14.GetIdx(tbl14.Meta().FindIndexByName(idx).ID)
		require.True(t, idxStats == nil || !idxStats.IsFullLoad(), idx)
	}

	// Missing statistics of c are requested for asynchronous loading by c's ID
	// in the table, not by its UniqueID in the plan.
	tk.MustExec("create table t15(id int primary key, c int, g bigint as (c + 1) virtual)")
	tk.MustExec("insert into t15(id, c) select id, c from t10")
	tk.MustExec("analyze table t15 all columns")
	tbl15, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t15"))
	require.NoError(t, err)
	h.ClearForTest()
	require.NoError(t, h.InitStatsLite(context.Background(), dom.InfoSchema()))
	// Only the statistics of id are loaded.
	tk.MustQuery("explain select * from t15 where id > 5")
	tk.MustExec("set @@tidb_stats_load_sync_wait = 0")
	for _, item := range asyncload.AsyncLoadHistogramNeededItems.AllItems() {
		asyncload.AsyncLoadHistogramNeededItems.Delete(item.TableItemID)
	}
	// Columns of t come first in the plan, so the UniqueID of t15.c isn't
	// t15's column ID.
	tk.MustQuery("explain select * from t join t15 on t.id = t15.id where t15.g = 7")
	tk.MustExec("set @@tidb_stats_load_sync_wait = 3000")
	cID := tbl15.Meta().FindPublicColumnByName("c").ID
	queuedC := false
	for _, item := range asyncload.AsyncLoadHistogramNeededItems.AllItems() {
		if item.TableID == tbl15.Meta().ID && !item.IsIndex {
			require.NotNil(t, tbl15.Meta().GetColumnByID(item.ID), "queued column %d", item.ID)
			queuedC = queuedC || item.ID == cID
		}
	}
	require.True(t, queuedC, "t15.c is not queued for loading")

	// The index (k, g) covers k = 1 and g = 0, so the node for g and h together
	// partially overlaps it; h = 0 is still estimated from c on its own:
	// 0.05 * 0.01 instead of 0.05 * 0.8.
	tk.MustExec(`create table t12(id int primary key, k int, c int,
		g bigint as (mod(c, 2)) virtual, h bigint as (mod(c, 100)) virtual, index ikg(k, g))`)
	tk.MustExec(`insert into t12(id, k, c)
		select x.a, mod(x.a, 10), x.a div 10 from (with recursive x as (select 1 as a union all select a + 1 from x where a < 1000) select a from x) as x`)
	tk.MustExec("analyze table t12 all columns with 64 buckets, 200 topn")
	getTableReaderEstRows(t, tk, "select * from t12 where k = 1 and g = 0 and h = 0")
	tbl12, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t12"))
	require.NoError(t, err)
	stats12 := h.GetPhysicalTableStats(tbl12.Meta().ID, tbl12.Meta())
	require.Less(t, selectivityOfWhere(t, tk, stats12, "select * from t12 where k = 1 and g = 0 and h = 0"), 0.005)

	// Only index statistics on the base column: their histogram bounds are
	// encoded index keys, not values of c's type, so they must not be evaluated
	// (all of them would fail lower(c) = 'alpha'). lc keeps the default
	// selectivity. Selectivity is called directly because the table path drops
	// the unusable index ic before estimating.
	tk.MustExec(`create table t4(id int, c varchar(32) collate utf8mb4_bin,
		lc varchar(32) collate utf8mb4_bin as (lower(c)) virtual, index ic(c))`)
	tk.MustExec(`insert into t4(id, c)
		select x.a, if(x.a <= 300, 'Alpha', concat('Item-', x.a))
		from (with recursive x as (select 1 as a union all select a + 1 from x where a < 1000) select a from x) as x`)
	tk.MustExec("analyze table t4 index ic with 64 buckets, 0 topn")
	// ANALYZE also collects the column statistics of c; remove them.
	tbl4, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t4"))
	require.NoError(t, err)
	tid, cid := tbl4.Meta().ID, tbl4.Meta().FindPublicColumnByName("c").ID
	for _, sysTbl := range []string{"stats_histograms", "stats_buckets", "stats_top_n"} {
		tk.MustExec(fmt.Sprintf("delete from mysql.%s where table_id = %d and is_index = 0 and hist_id = %d", sysTbl, tid, cid))
	}
	h.ClearForTest()
	require.NoError(t, h.InitStatsLite(context.Background(), dom.InfoSchema()))
	// Load the index statistics.
	tk.MustQuery("select * from t4 use index(ic) where c = 'Alpha'")
	statsTbl := h.GetPhysicalTableStats(tid, tbl4.Meta())
	require.Nil(t, statsTbl.GetCol(cid))
	require.True(t, statsTbl.GetIdx(tbl4.Meta().FindIndexByName("ic").ID).IsFullLoad())

	require.InDelta(t, 0.8, selectivityOfWhere(t, tk, statsTbl, "select * from t4 where lc = 'alpha'"), 1e-9)
}

// selectivityOfWhere returns cardinality.Selectivity of the WHERE conditions of
// query, a single-table SELECT, all estimated together. A plan can estimate
// conditions separately instead: a condition on a virtual column stays in a
// root Selection above the conditions pushed to the coprocessor.
func selectivityOfWhere(t *testing.T, tk *testkit.TestKit, statsTbl *statistics.Table, query string) float64 {
	sctx := tk.Session().(sessionctx.Context)
	stmts, err := session.Parse(sctx, query)
	require.NoError(t, err)
	ret := &plannercore.PreprocessorReturn{}
	nodeW := resolve.NewNodeW(stmts[0])
	require.NoError(t, plannercore.Preprocess(context.Background(), sctx, nodeW, plannercore.WithPreprocessorReturn(ret)))
	p, err := plannercore.BuildLogicalPlanForTest(context.Background(), sctx, nodeW, ret.InfoSchema)
	require.NoError(t, err)
	sel := p.(base.LogicalPlan).Children()[0].(*logicalop.LogicalSelection)
	ds := sel.Children()[0].(*logicalop.DataSource)
	histColl := statsTbl.GenerateHistCollFromColumnInfo(ds.TableInfo, ds.Schema().Columns)
	ratio, err := cardinality.Selectivity(sctx.GetPlanCtx(), histColl, sel.Conditions, nil)
	require.NoError(t, err)
	return ratio
}

func TestExpBackoffHistogramLowerBound(t *testing.T) {
	// The exponential backoff estimation of an index range treats the index
	// columns as partly independent. One value of b is concentrated in one value
	// of a here, so the backoff estimates about half of the rows of the range,
	// although the index histogram has whole buckets inside the range that
	// already count more rows than that.
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@global.tidb_enable_auto_analyze='OFF'")
	tk.MustExec("create table t(a int, b varchar(20), c int, d int as (mod(c, 2)) stored, primary key(a, c), index iabc(a, b, c), index iabd(a, b, d))")
	// 300 small groups of 100 rows with 50 values of b each.
	tk.MustExec(`insert into t(a, b, c) select x.a, concat('v', mod(y.a, 50)), y.a
		from (with recursive x as (select 1 as a union all select a + 1 from x where a < 300) select a from x) as x,
			(with recursive y as (select 1 as a union all select a + 1 from y where a < 100) select a from y) as y`)
	// One group of 12000 rows: 4800 rows of 'big', 120 rows of 'mid' and unique values.
	tk.MustExec(`insert into t(a, b, c) select 999,
			case when mod(y.a, 5) < 2 then 'big' when mod(y.a, 100) = 2 then 'mid' else concat('u', y.a) end, y.a
		from (select (x.a - 1) * 100 + y.a as a
			from (with recursive x as (select 1 as a union all select a + 1 from x where a < 120) select a from x) as x,
				(with recursive y as (select 1 as a union all select a + 1 from y where a < 100) select a from y) as y) as y`)
	tk.MustExec("set @@session.tidb_analyze_version=2")
	tk.MustExec("analyze table t")
	require.NotEmpty(t, tk.MustQuery("show stats_histograms where db_name = 'test' and table_name = 't' and column_name = 'iabc' and is_index = 1").Rows())

	getIndexScanEstRows := func(sql string) float64 {
		// The first plan requests the statistics that the second one uses.
		tk.MustQuery("explain format='brief' " + sql)
		require.NoError(t, dom.StatsHandle().Storage().LoadNeededHistograms(dom.InfoSchema()))
		for _, row := range tk.MustQuery("explain format='brief' " + sql).Rows() {
			if strings.Contains(row[0].(string), "IndexRangeScan") {
				estRows, err := strconv.ParseFloat(row[1].(string), 64)
				require.NoError(t, err)
				return estRows
			}
		}
		t.Fatalf("no IndexRangeScan in plan for %q", sql)
		return 0
	}

	// The range of 'big' spans many histogram buckets of the index.
	tk.MustQuery("select count(*) from t where a = 999 and b = 'big'").Check(testkit.Rows("4800"))
	estRows := getIndexScanEstRows("select c from t use index(iabc) where a = 999 and b = 'big'")
	// The exponential backoff alone estimates about 2566 rows.
	require.Greater(t, estRows, 4000.0)
	require.LessOrEqual(t, estRows, 4800.0)
	// In iabd the 4800 rows of 'big' are two values of the index, which its TopN
	// counts exactly.
	require.NotEmpty(t, tk.MustQuery("show stats_topn where db_name = 'test' and table_name = 't' and column_name = 'iabd' and is_index = 1").Rows())
	estRows = getIndexScanEstRows("select d from t use index(iabd) where a = 999 and b = 'big'")
	require.InDelta(t, 4800.0, estRows, 1)
	// The range of 'mid' lies inside one bucket, so the histogram gives no lower
	// bound and the estimate of the exponential backoff is kept.
	tk.MustQuery("select count(*) from t where a = 999 and b = 'mid'").Check(testkit.Rows("120"))
	estRows = getIndexScanEstRows("select c from t use index(iabc) where a = 999 and b = 'mid'")
	require.Greater(t, estRows, 30.0)
	require.Less(t, estRows, 120.0)
	// Nor does a small group get more rows than the backoff estimates.
	tk.MustQuery("select count(*) from t where a = 7 and b = 'v7'").Check(testkit.Rows("2"))
	estRows = getIndexScanEstRows("select c from t use index(iabc) where a = 7 and b = 'v7'")
	require.Less(t, estRows, 20.0)

	// All six values of this index are in its TopN, so its histogram is empty,
	// and the TopN alone counts the 4800 rows of the range.
	tk.MustExec("create table t2(a int, b int, c int, index iabc(a, b, c))")
	tk.MustExec(`insert into t2 select case when y.a <= 4800 then 1 when y.a <= 8400 then 2 else 3 end,
			case when y.a <= 4800 then 1 when y.a <= 8400 then 2 else 3 end, mod(y.a, 2)
		from (select (x.a - 1) * 100 + y.a as a
			from (with recursive x as (select 1 as a union all select a + 1 from x where a < 120) select a from x) as x,
				(with recursive y as (select 1 as a union all select a + 1 from y where a < 100) select a from y) as y) as y`)
	tk.MustExec("analyze table t2")
	require.Empty(t, tk.MustQuery("show stats_buckets where db_name = 'test' and table_name = 't2' and column_name = 'iabc' and is_index = 1").Rows())
	tk.MustQuery("select count(*) from t2 where a = 1 and b = 1").Check(testkit.Rows("4800"))
	estRows = getIndexScanEstRows("select c from t2 use index(iabc) where a = 1 and b = 1")
	// The exponential backoff alone estimates about 3036 rows.
	require.InDelta(t, 4800.0, estRows, 1)
}

func TestNewIndexWithColumnStats(t *testing.T) {
	// Test two identical tables where one has no statistics at all, and the other only has column statistics but no index statistics
	// Test that we supplement index estimation with column stats if there are no index stats available
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("drop table if exists t2")
	testKit.MustExec("create table t(a int)")
	testKit.MustExec("create table t2(a int, index idxa(a))")
	testKit.MustExec("set @@global.tidb_enable_auto_analyze='OFF'")
	testKit.MustExec("insert into t select mod(a,250) from (with recursive x as (select 1 as a union all select a + 1 AS a from x where a < 500) select a from x) as subquery")
	testKit.MustExec("insert into t2 select mod(a,250) from (with recursive x as (select 1 as a union all select a + 1 AS a from x where a < 500) select a from x) as subquery")
	testKit.MustExec("analyze table t all columns")
	is := dom.InfoSchema()
	tblInfo, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	h := dom.StatsHandle()
	statsTbl := h.GetPhysicalTableStats(tblInfo.Meta().ID, tblInfo.Meta())
	colStats := statsTbl.GetCol(1)
	require.NotNil(t, colStats)
	require.True(t, colStats.IsAnalyzed())

	testKit.MustExec("create index idxa on t(a)")

	// Two row estimates should differ, even though both indexes have no statistics because t uses column statistics
	// Estimation from table t should be very close to true row count
	rows := testKit.MustQuery("explain analyze format = 'brief' select * from t use index(idxa) where a > 5 and a < 25").Rows()
	rows2 := testKit.MustQuery("explain format = 'brief' select * from t2 use index(idxa) where a > 5 and a < 25").Rows()
	rowCnt1, _ := strconv.ParseFloat(rows[0][1].(string), 64)
	trueRowCnt, _ := strconv.ParseFloat(rows[0][2].(string), 64)
	rowCnt2, _ := strconv.ParseFloat(rows2[0][1].(string), 64)
	require.InDelta(t, trueRowCnt, rowCnt1, 0.1)
	require.NotEqual(t, rowCnt1, rowCnt2)
}

func TestNewIndexWithLowNDVColumnStats(t *testing.T) {
	// An index without statistics, whose columns each have a low NDV, is estimated from column statistics.
	// The columns are fully correlated, so assuming independence would underestimate badly. Exponential
	// backoff must be used instead.
	store, _ := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int, b int, c int)")
	testKit.MustExec("set @@tidb_analyze_version=2")
	testKit.MustExec("set @@global.tidb_enable_auto_analyze='OFF'")
	testKit.MustExec("insert into t select mod(a,10), mod(a,10), mod(a,10) from (with recursive x as (select 1 as a union all select a + 1 AS a from x where a < 1000) select a from x) as subquery")
	testKit.MustExec("analyze table t")
	testKit.MustExec("create index idx_abc on t(a, b, c)")
	rows := testKit.MustQuery("explain format='brief' select * from t use index(idx_abc) where a = 1 and b = 1 and c = 1").Rows()
	var estRows float64
	for _, row := range rows {
		if strings.Contains(row[0].(string), "IndexRangeScan") {
			var err error
			estRows, err = strconv.ParseFloat(row[1].(string), 64)
			require.NoError(t, err)
		}
	}
	// Actual row count is 100. Independence would estimate 1000 * 0.1^3 = 1, while exponential
	// backoff estimates 1000 * 0.1 * 0.1^(1/2) * 0.1^(1/4) ~= 17.8.
	require.Greater(t, estRows, 10.0)
}

func TestMissingStatsIndexRangeMaxIncludesTopN(t *testing.T) {
	ctx := mock.NewContext()
	ctx.GetSessionVars().RiskRangeSkewRatio = 0
	field := types.NewFieldType(mysql.TypeLonglong)
	coll := statistics.NewHistColl(1, 1000, 0, 2, 0)
	coll.CanNotTriggerLoad = true
	topNEntry := func(value int64, count uint64) statistics.TopNMeta {
		encoded, err := codec.EncodeKey(ctx.GetSessionVars().StmtCtx.TimeZone(), nil, types.NewIntDatum(value))
		require.NoError(t, err)
		return statistics.TopNMeta{Encoded: encoded, Count: count}
	}
	setColumnStats := func(id, ndv, lower, upper, bucketCount, repeat int64, topN ...statistics.TopNMeta) {
		hist := statistics.NewHistogram(id, ndv, 0, 0, field, 1, 0)
		lo, hi := types.NewIntDatum(lower), types.NewIntDatum(upper)
		hist.AppendBucket(&lo, &hi, bucketCount, repeat)
		coll.SetCol(id, &statistics.Column{
			Histogram:         *hist,
			Info:              &model.ColumnInfo{ID: id},
			TopN:              &statistics.TopN{TopN: topN},
			StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
			StatsVer:          statistics.Version2,
		})
	}
	setColumnStats(1, 2, 2, 2, 100, 100, topNEntry(1, 900))
	setColumnStats(2, 101, 0, 100, 700, 10, topNEntry(15, 300))

	// Estimate a = 1 AND 10 <= b AND b < 20 on an unanalyzed index (a, b).
	// The range excludes the last histogram value but includes the TopN value 15.
	one, ten, twenty := types.NewIntDatum(1), types.NewIntDatum(10), types.NewIntDatum(20)
	binary := collate.GetBinaryCollator()
	columnRange := &ranger.Range{
		LowVal: []types.Datum{ten}, HighVal: []types.Datum{twenty},
		HighExclude: true, Collators: []collate.Collator{binary},
	}
	indexRange := &ranger.Range{
		LowVal: []types.Datum{one, ten}, HighVal: []types.Datum{one, twenty},
		HighExclude: true, Collators: []collate.Collator{binary, binary},
	}

	columnEstimate, err := cardinality.GetRowCountByColumnRanges(ctx, coll, 2, []*ranger.Range{columnRange}, false)
	require.NoError(t, err)
	require.InDelta(t, 369, columnEstimate.Est, 1e-9)
	require.InDelta(t, 69, columnEstimate.MinEst, 1e-9)
	indexCols := []*expression.Column{{ID: 1, UniqueID: 1, RetType: field}, {ID: 2, UniqueID: 2, RetType: field}}
	indexEstimate, err := cardinality.GetRowCountByIndexRanges(ctx, coll, 3, []*ranger.Range{indexRange}, indexCols)
	require.NoError(t, err)
	require.InDelta(t, 369*math.Sqrt(0.9), indexEstimate.Est, 1e-9)

	// b's worst case is 690 histogram rows plus 300 TopN rows, capped by
	// the 900 rows matching a when estimating the compound index range.
	require.Equal(t, 900.0, indexEstimate.MaxEst)
	require.Equal(t, 990.0, columnEstimate.MaxEst)

	// Two disjoint ranges in the same histogram bucket can each use the bucket's
	// skew bound. Their combined maximum still cannot exceed the table row count.
	setColumnStats(2, 103, 0, 100, 400, 10, topNEntry(15, 300), topNEntry(35, 300))
	otherRange := &ranger.Range{
		LowVal: []types.Datum{one, types.NewIntDatum(30)}, HighVal: []types.Datum{one, types.NewIntDatum(40)},
		HighExclude: true, Collators: []collate.Collator{binary, binary},
	}
	indexEstimate, err = cardinality.GetRowCountByIndexRanges(ctx, coll, 3, []*ranger.Range{indexRange, otherRange}, indexCols)
	require.NoError(t, err)
	require.InDelta(t, 2*339*math.Sqrt(0.9), indexEstimate.Est, 1e-9)
	require.Equal(t, 1000.0, indexEstimate.MaxEst)
}

func TestMissingStatsIndexWithVirtualColumn(t *testing.T) {
	// An index without statistics on a virtual column (which has no column statistics) and a column with
	// statistics must still account for the virtual column, and report its statistics as missing.
	store, _ := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(int_col int, string_col varchar(255))")
	testKit.MustExec("set @@global.tidb_enable_auto_analyze='OFF'")
	testKit.MustExec(`insert into t values (-1, "foo"), (1, "bar")`)
	testKit.MustExec("analyze table t")
	testKit.MustExec("create index combined_index on t((int_col + int_col), string_col)")
	testKit.MustQuery(`explain format='brief' select * from t where int_col + int_col = 2 and string_col = "bar"`).
		CheckContain("stats:partial[combined_index:missing, _v$_combined_index_0:missing]")
}

func TestIssue71999(t *testing.T) {
	// An index without statistics must not prune an index with statistics via the prefer-range
	// skyline rule unless its access columns cover the other index's access columns.
	store, _ := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(id int not null, a int not null, b int not null, c int not null, key idx_id(id))")
	testKit.MustExec("set @@tidb_analyze_version=2")
	testKit.MustExec("set @@global.tidb_enable_auto_analyze='OFF'")
	testKit.MustExec("set @@tidb_opt_prefer_range_scan=1")
	testKit.MustExec("insert into t select a, 1, 1, 1 from (with recursive x as (select 1 as a union all select a + 1 AS a from x where a < 1000) select a from x) as subquery")
	testKit.MustExec("analyze table t")
	testKit.MustExec("create index idx_abc on t(a, b, c)")
	// idx_abc has no statistics and its access columns (a, b, c) do not cover idx_id's (id),
	// so it must not prune idx_id, which has statistics and is far more selective.
	testKit.MustQuery("explain format='brief' select * from t where id = 1 and a = 1 and b = 1 and c = 1").CheckContain("idx_id(id)")
	testKit.MustExec("set @@tidb_opt_prefer_range_scan=0")
	testKit.MustQuery("explain format='brief' select * from t where id = 1 and a = 1 and b = 1 and c = 1").CheckContain("idx_id(id)")

	// Same, but without column statistics on a, b and c, so idx_abc has nothing to estimate from.
	testKit.MustExec("drop table t")
	testKit.MustExec("create table t(id int not null, a int not null, b int not null, c int not null, key idx_id(id))")
	testKit.MustExec("insert into t select a, 1, 1, 1 from (with recursive x as (select 1 as a union all select a + 1 AS a from x where a < 1000) select a from x) as subquery")
	testKit.MustExec("analyze table t columns id")
	testKit.MustExec("create index idx_abc on t(a, b, c)")
	for _, preferRange := range []string{"0", "1"} {
		testKit.MustExec("set @@tidb_opt_prefer_range_scan=" + preferRange)
		testKit.MustQuery("explain format='brief' select * from t where id = 1 and a = 1 and b = 1 and c = 1").CheckContain("idx_id(id)")
	}
}

func TestIssue72561(t *testing.T) {
	// A non-covering index without statistics, whose access column has no statistics either, must not
	// prune the full table scan when its own estimate reads most of the table.
	store, _ := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(id bigint primary key, a int, payload varchar(200))")
	testKit.MustExec("set @@tidb_analyze_version=2")
	testKit.MustExec("set @@global.tidb_enable_auto_analyze='OFF'")
	testKit.MustExec("insert into t select a, mod(a, 900), repeat('x', 200) from (with recursive x as (select 1 as a union all select a + 1 AS a from x where a < 900) select a from x) as subquery")
	testKit.MustExec("insert into t select id + 900, a, payload from t")
	testKit.MustExec("analyze table t columns id")
	testKit.MustExec("create index idx_a on t(a)")
	inList := make([]string, 0, 900)
	for i := range 900 {
		inList = append(inList, strconv.Itoa(i))
	}
	broad := "explain format='brief' select sum(length(payload)) from t where a in (" + strings.Join(inList, ",") + ")"
	for _, preferRange := range []string{"0", "1"} {
		testKit.MustExec("set @@tidb_opt_prefer_range_scan=" + preferRange)
		// Every row matches, and the estimate of idx_a is ~90% of the table.
		testKit.MustQuery(broad).CheckContain("TableFullScan")
		// A selective missing-statistics index is still chosen.
		testKit.MustQuery("explain format='brief' select sum(length(payload)) from t where a = 5").CheckContain("idx_a(a)")
	}
	// idx_a is estimated to read 30% of the table for this IN list, which is below the default
	// selectivity, so it is chosen. With more ranges than tidb_opt_range_max_count it is a broad lookup.
	narrower := "explain format='brief' select sum(length(payload)) from t where a in (" + strings.Join(inList[:300], ",") + ")"
	testKit.MustExec("set @@tidb_opt_prefer_range_scan=1")
	testKit.MustQuery(narrower).CheckContain("idx_a(a)")
	testKit.MustExec("set @@tidb_opt_range_max_count=100")
	testKit.MustQuery(narrower).CheckContain("TableFullScan")
	testKit.MustExec("set @@tidb_opt_range_max_count=default")

	// Same, but the missing-statistics index idx_ab wins against the analyzed idx_b instead of the table
	// path. That win must not remove the full table scan after pruning.
	testKit.MustExec("drop table t")
	testKit.MustExec("create table t(id bigint primary key, a int, b int, payload varchar(200), index idx_b(b))")
	testKit.MustExec("insert into t select a, mod(a, 900), 1, repeat('x', 200) from (with recursive x as (select 1 as a union all select a + 1 AS a from x where a < 900) select a from x) as subquery")
	testKit.MustExec("insert into t select id + 900, a, b, payload from t")
	testKit.MustExec("analyze table t columns id, b")
	testKit.MustExec("create index idx_ab on t(a, b)")
	broad = "explain format='brief' select sum(length(payload)) from t where b = 1 and a in (" + strings.Join(inList, ",") + ")"
	for _, preferRange := range []string{"0", "1"} {
		testKit.MustExec("set @@tidb_opt_prefer_range_scan=" + preferRange)
		testKit.MustQuery(broad).CheckContain("TableFullScan")
		testKit.MustQuery("explain format='brief' select sum(length(payload)) from t where b = 1 and a = 5").CheckContain("idx_ab(a, b)")
	}
}

func TestEstimationUniqueKeyEqualConds(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int, b int, c int, unique key(b))")
	testKit.MustExec("insert into t values (1,1,1),(2,2,2),(3,3,3),(4,4,4),(5,5,5),(6,6,6),(7,7,7)")
	testKit.MustExec("analyze table t all columns with 4 cmsketch width, 1 cmsketch depth;")
	table, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	statsTbl := dom.StatsHandle().GetPhysicalTableStats(table.Meta().ID, table.Meta())

	sctx := mock.NewContext()
	idxID := table.Meta().Indices[0].ID
	countResult, err := cardinality.GetRowCountByIndexRanges(sctx, &statsTbl.HistColl, idxID, getRange(7, 7), nil)
	require.NoError(t, err)
	require.Equal(t, 1.0, countResult.Est)

	countResult, err = cardinality.GetRowCountByIndexRanges(sctx, &statsTbl.HistColl, idxID, getRange(6, 6), nil)
	require.NoError(t, err)
	require.Equal(t, 1.0, countResult.Est)

	colID := table.Meta().Columns[0].ID
	countEst, err := cardinality.GetRowCountByColumnRanges(sctx, &statsTbl.HistColl, colID, getRange(7, 7), true)
	count := countEst.Est
	require.NoError(t, err)
	require.Equal(t, 1.0, count)

	countEst, err = cardinality.GetRowCountByColumnRanges(sctx, &statsTbl.HistColl, colID, getRange(6, 6), true)
	count = countEst.Est
	require.NoError(t, err)
	require.Equal(t, 1.0, count)
}

func TestColumnIndexNullEstimation(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int, b int, c int, index idx_b(b), index idx_c_a(c, a))")
	testKit.MustExec("insert into t values(1,null,1),(2,null,2),(3,3,3),(4,null,4),(null,null,null);")
	h := dom.StatsHandle()
	testKit.MustExec("flush stats_delta *.*")
	testKit.MustExec("analyze table t")
	var (
		input  []string
		output [][]string
	)
	statsSuiteData := cardinality.GetCardinalitySuiteData()
	statsSuiteData.LoadTestCases(t, &input, &output)
	for i := range 5 {
		testdata.OnRecord(func() {
			output[i] = testdata.ConvertRowsToStrings(testKit.MustQuery(input[i]).Rows())
		})
		testKit.MustQuery(input[i]).Check(testkit.Rows(output[i]...))
	}
	// Make sure column stats has been loaded.
	testKit.MustExec(`explain format = 'brief' select * from t where a is null`)
	require.Nil(t, h.Storage().LoadNeededHistograms(dom.InfoSchema()))
	for i := 5; i < len(input); i++ {
		testdata.OnRecord(func() {
			output[i] = testdata.ConvertRowsToStrings(testKit.MustQuery(input[i]).Rows())
		})
		testKit.MustQuery(input[i]).Check(testkit.Rows(output[i]...))
	}
}

func TestUniqCompEqualEst(t *testing.T) {
	store, _ := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.Session().GetSessionVars().EnableClusteredIndex = vardef.ClusteredIndexDefModeOn
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int, b int, primary key(a, b))")
	testKit.MustExec("insert into t values(1,1),(1,2),(1,3),(1,4),(1,5),(1,6),(1,7),(1,8),(1,9),(1,10)")
	testKit.MustExec("flush stats_delta *.*")
	testKit.MustExec("analyze table t")
	var (
		input  []string
		output [][]string
	)
	statsSuiteData := cardinality.GetCardinalitySuiteData()
	statsSuiteData.LoadTestCases(t, &input, &output)
	for i := range 1 {
		testdata.OnRecord(func() {
			output[i] = testdata.ConvertRowsToStrings(testKit.MustQuery(input[i]).Rows())
		})
		testKit.MustQuery(input[i]).Check(testkit.Rows(output[i]...))
	}
}

func TestSelectivity(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	statsTbl, err := prepareSelectivity(testKit, dom)
	require.NoError(t, err)
	testKit.MustExec("set @@session.tidb_opt_risk_range_skew_ratio = 0.3")
	longExpr := "0 < a and a = 1 "
	for i := 1; i < 64; i++ {
		longExpr += fmt.Sprintf(" and a > %d ", i)
	}
	tests := []struct {
		exprs                    string
		selectivity              float64
		selectivityAfterIncrease float64
	}{
		{
			exprs:                    "a > 0 and a < 2",
			selectivity:              0.01851851851,
			selectivityAfterIncrease: 0.01851851851,
		},
		{
			exprs:                    "a >= 1 and a < 2",
			selectivity:              0.01851851851,
			selectivityAfterIncrease: 0.01851851851,
		},
		{
			exprs:                    "a >= 1 and b > 1 and a < 2",
			selectivity:              0.018017832647462276,
			selectivityAfterIncrease: 0.018518518518518517,
		},
		{
			exprs:                    "a >= 1 and c > 1 and a < 2",
			selectivity:              0.006358024691358024,
			selectivityAfterIncrease: 0.011302469135802469,
		},
		{
			exprs:                    "a >= 1 and c >= 1 and a < 2",
			selectivity:              0.012530864197530862,
			selectivityAfterIncrease: 0.017475308641975308,
		},
		{
			exprs:                    "d = 0 and e = 1",
			selectivity:              0.11111111111,
			selectivityAfterIncrease: 0.11111111111,
		},
		{
			exprs:                    "b > 1",
			selectivity:              0.9729629629629629,
			selectivityAfterIncrease: 1,
		},
		{
			exprs:                    "a > 1 and b < 2 and c > 3 and d < 4 and e > 5",
			selectivity:              0.001851851851851852,
			selectivityAfterIncrease: 0.11122575925925926,
		},
		{
			exprs:                    longExpr,
			selectivity:              0.001,
			selectivityAfterIncrease: 0.001,
		},
	}

	ctx := context.Background()
	for _, tt := range tests {
		sql := "select * from t where " + tt.exprs
		sctx := testKit.Session().(sessionctx.Context)
		stmts, err := session.Parse(sctx, sql)
		require.NoErrorf(t, err, "for %s", tt.exprs)
		require.Len(t, stmts, 1)

		ret := &plannercore.PreprocessorReturn{}
		nodeW := resolve.NewNodeW(stmts[0])
		err = plannercore.Preprocess(context.Background(), sctx, nodeW, plannercore.WithPreprocessorReturn(ret))
		require.NoErrorf(t, err, "for expr %s", tt.exprs)
		p, err := plannercore.BuildLogicalPlanForTest(ctx, sctx, nodeW, ret.InfoSchema)
		require.NoErrorf(t, err, "for building plan, expr %s", err, tt.exprs)

		sel := p.(base.LogicalPlan).Children()[0].(*logicalop.LogicalSelection)
		ds := sel.Children()[0].(*logicalop.DataSource)

		histColl := statsTbl.GenerateHistCollFromColumnInfo(ds.TableInfo, ds.Schema().Columns)

		ratio, err := cardinality.Selectivity(sctx.GetPlanCtx(), histColl, sel.Conditions, nil)
		require.NoErrorf(t, err, "for %s", tt.exprs)
		require.Truef(t, math.Abs(ratio-tt.selectivity) < eps, "for %s, needed: %v, got: %v", tt.exprs, tt.selectivity, ratio)

		histColl.RealtimeCount *= 10
		histColl.ModifyCount = histColl.RealtimeCount * 9
		ratio, err = cardinality.Selectivity(sctx.GetPlanCtx(), histColl, sel.Conditions, nil)
		require.NoErrorf(t, err, "for %s", tt.exprs)
		require.Truef(t, math.Abs(ratio-tt.selectivityAfterIncrease) < eps, "for %s, needed: %v, got: %v", tt.exprs, tt.selectivityAfterIncrease, ratio)
	}
}

// TestDNFCondSelectivity tests selectivity calculation with DNF conditions covered by using independence assumption.
func TestDNFCondSelectivity(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)

	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int, b int, c int, d int, index idx(a, b, c, d))")
	testKit.MustExec("insert into t value(1,5,4,4),(3,4,1,8),(4,2,6,10),(6,7,2,5),(7,1,4,9),(8,9,8,3),(9,1,9,1),(10,6,6,2)")
	testKit.MustExec("alter table t add index (b)")
	testKit.MustExec("alter table t add index (d)")
	testKit.MustExec(`analyze table t`)

	ctx := context.Background()
	h := dom.StatsHandle()
	tb, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tb.Meta()
	statsTbl := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)

	var (
		input  []string
		output []struct {
			SQL         string
			Selectivity float64
		}
	)
	statsSuiteData := cardinality.GetCardinalitySuiteData()
	statsSuiteData.LoadTestCases(t, &input, &output)
	for i, tt := range input {
		sctx := testKit.Session().(sessionctx.Context)
		stmts, err := session.Parse(sctx, tt)
		require.NoErrorf(t, err, "error %v, for sql %s", err, tt)
		require.Len(t, stmts, 1)

		ret := &plannercore.PreprocessorReturn{}
		nodeW := resolve.NewNodeW(stmts[0])
		err = plannercore.Preprocess(context.Background(), sctx, nodeW, plannercore.WithPreprocessorReturn(ret))
		require.NoErrorf(t, err, "error %v, for sql %s", err, tt)
		p, err := plannercore.BuildLogicalPlanForTest(ctx, sctx, nodeW, ret.InfoSchema)
		require.NoErrorf(t, err, "error %v, for building plan, sql %s", err, tt)

		sel := p.(base.LogicalPlan).Children()[0].(*logicalop.LogicalSelection)
		ds := sel.Children()[0].(*logicalop.DataSource)

		histColl := statsTbl.GenerateHistCollFromColumnInfo(ds.TableInfo, ds.Schema().Columns)

		ratio, err := cardinality.Selectivity(sctx.GetPlanCtx(), histColl, sel.Conditions, nil)
		require.NoErrorf(t, err, "error %v, for expr %s", err, tt)
		testdata.OnRecord(func() {
			output[i].SQL = tt
			output[i].Selectivity = ratio
		})
		require.Truef(t, math.Abs(ratio-output[i].Selectivity) < eps, "for %s, needed: %v, got: %v", tt, output[i].Selectivity, ratio)
	}

	// Test issue 19981
	testKit.MustExec("select * from t where _tidb_rowid is null or _tidb_rowid > 7")

	// Test issue 22134
	// Information about column n will not be in stats immediately after this SQL executed.
	// If we don't have a check against this, DNF condition could lead to infinite recursion in  cardinality.Selectivity().
	testKit.MustExec("alter table t add column n timestamp;")
	testKit.MustExec("select * from t where n = '2000-01-01' or n = '2000-01-02';")

	// Test issue 27294
	testKit.MustExec("create table tt (COL1 blob DEFAULT NULL,COL2 decimal(37,4) DEFAULT NULL,COL3 timestamp NULL DEFAULT NULL,COL4 int(11) DEFAULT NULL,UNIQUE KEY U_M_COL4(COL1(10),COL2), UNIQUE KEY U_M_COL5(COL3,COL2));")
	testKit.MustExec("explain format = 'brief' select * from tt where col1 is not null or col2 not between 454623814170074.2771 and -975540642273402.9269 and col3 not between '2039-1-19 10:14:57' and '2002-3-27 14:40:23';")
}

func TestIndexEstimationCrossValidate(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, b int, key(a,b))")
	tk.MustExec("insert into t values(1, 1), (1, 2), (1, 3), (2, 2)")
	tk.MustExec("analyze table t")
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/statistics/table/mockQueryBytesMaxUint64", `return(100000)`))
	tk.MustQuery("explain format = 'brief' select * from t where a = 1 and b = 2").Check(testkit.Rows(
		"IndexReader 1.00 root  index:IndexRangeScan",
		"└─IndexRangeScan 1.00 cop[tikv] table:t, index:a(a, b) range:[1 2,1 2], keep order:false"))
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/statistics/table/mockQueryBytesMaxUint64"))

	// Test issue 22466
	tk.MustExec("drop table if exists t2")
	tk.MustExec("create table t2(a int, b int, key b(b))")
	tk.MustExec("insert into t2 values(1, 1), (2, 2), (3, 3), (4, 4), (5,5)")
	// This line of select will mark column b stats as needed, and an invalid(empty) stats for column b
	// will be loaded at the next analyze line, this will trigger the bug.
	tk.MustQuery("select * from t2 where b=2")
	tk.MustExec("analyze table t2 index b")
	tk.MustQuery("explain format = 'brief' select * from t2 where b=2").Check(testkit.Rows(
		"TableReader 1.00 root  data:Selection",
		"└─Selection 1.00 cop[tikv]  eq(test.t2.b, 2)",
		"  └─TableFullScan 5.00 cop[tikv] table:t2 keep order:false"))
}

func TestRangeStepOverflow(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (col datetime)")
	tk.MustExec("insert into t values('3580-05-26 07:16:48'),('4055-03-06 22:27:16'),('4862-01-26 07:16:54')")
	h := dom.StatsHandle()
	tk.MustExec("flush stats_delta *.*")
	tk.MustExec("analyze table t")
	// Trigger the loading of column stats.
	tk.MustQuery("select * from t where col between '8499-1-23 2:14:38' and '9961-7-23 18:35:26'").Check(testkit.Rows())
	require.Nil(t, h.Storage().LoadNeededHistograms(dom.InfoSchema()))
	// Must execute successfully after loading the column stats.
	tk.MustQuery("select * from t where col between '8499-1-23 2:14:38' and '9961-7-23 18:35:26'").Check(testkit.Rows())
}

func TestSmallRangeEstimation(t *testing.T) {
	// Create mock table info
	tblInfo := &model.TableInfo{
		ID:    1,
		Name:  ast.NewCIStr("t"),
		State: model.StatePublic,
		Columns: []*model.ColumnInfo{
			{
				ID:        1,
				Name:      ast.NewCIStr("a"),
				Offset:    0,
				FieldType: *types.NewFieldType(mysql.TypeLonglong),
				State:     model.StatePublic,
			},
		},
		Indices: []*model.IndexInfo{
			{
				ID:    1,
				Name:  ast.NewCIStr("idx"),
				Table: ast.NewCIStr("t"),
				Columns: []*model.IndexColumn{
					{
						Name:   ast.NewCIStr("a"),
						Offset: 0,
						Length: -1,
					},
				},
				State: model.StatePublic,
			},
		},
	}

	// Create mock statistics table with 1200 rows (400 values * 3 each)
	statsTbl := mockStatsTable(tblInfo, 1200)

	// Generate mock histogram data for column 'a' with values [0, 400)
	// Each value appears 3 times (1200/400 = 3)
	colValues, err := generateIntDatum(1, 400) // 400 values from 0 to 399
	require.NoError(t, err)

	// Create column statistics with uniform distribution
	col := &statistics.Column{
		Histogram:         *mockStatsHistogram(1, colValues, 3, types.NewFieldType(mysql.TypeLonglong)),
		Info:              tblInfo.Columns[0],
		StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
		StatsVer:          2,
	}
	statsTbl.SetCol(1, col)

	sctx := mock.NewContext()

	var input []struct {
		Start int64
		End   int64
	}
	var output []struct {
		Start int64
		End   int64
		Count float64
	}
	statsSuiteData := cardinality.GetCardinalitySuiteData()
	statsSuiteData.LoadTestCases(t, &input, &output)
	for i, ran := range input {
		countEst, err := getColumnRowCount(sctx, col, getRange(ran.Start, ran.End), statsTbl.RealtimeCount, statsTbl.ModifyCount, false)
		count := countEst.Est
		require.NoError(t, err)
		testdata.OnRecord(func() {
			output[i].Start = ran.Start
			output[i].End = ran.End
			output[i].Count = math.Round(count) // Round to nearest whole number
		})
		require.Truef(t, math.Abs(count-output[i].Count) < eps, "for [%v, %v], needed: around %v, got: %v", ran.Start, ran.End, output[i].Count, count)
	}
}

const eps = 1e-9

// generateIntDatum will generate a datum slice, every dimension is begin from 0, end with num - 1.
// If dimension is x, num is y, the total number of datum is y^x. And This slice is sorted.
func generateIntDatum(dimension, num int) ([]types.Datum, error) {
	length := int(math.Pow(float64(num), float64(dimension)))
	ret := make([]types.Datum, length)
	if dimension == 1 {
		for i := range num {
			ret[i] = types.NewIntDatum(int64(i))
		}
	} else {
		sc := stmtctx.NewStmtCtxWithTimeZone(time.Local)
		// In this way, we can guarantee the datum is in order.
		for i := range length {
			data := make([]types.Datum, dimension)
			j := i
			for k := range dimension {
				data[dimension-k-1].SetInt64(int64(j % num))
				j = j / num
			}
			bytes, err := codec.EncodeKey(sc.TimeZone(), nil, data...)
			if err != nil {
				return nil, err
			}
			ret[i].SetBytes(bytes)
		}
	}
	return ret, nil
}

// mockStatsHistogram will create a statistics.Histogram, of which the data is uniform distribution.
func mockStatsHistogram(id int64, values []types.Datum, repeat int64, tp *types.FieldType) *statistics.Histogram {
	ndv := len(values)
	histogram := statistics.NewHistogram(id, int64(ndv), 0, 0, tp, ndv, 0)
	for i := range ndv {
		histogram.AppendBucket(&values[i], &values[i], repeat*int64(i+1), repeat)
	}
	return histogram
}

func mockStatsTable(tbl *model.TableInfo, rowCount int64) *statistics.Table {
	histColl := *statistics.NewHistColl(tbl.ID, rowCount, 0, 0, 0)
	statsTbl := &statistics.Table{
		HistColl: histColl,
	}
	return statsTbl
}

func prepareSelectivity(testKit *testkit.TestKit, dom *domain.Domain) (*statistics.Table, error) {
	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int primary key, b int, c int, d int, e int, index idx_cd(c, d), index idx_de(d, e))")

	is := dom.InfoSchema()
	tb, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	if err != nil {
		return nil, err
	}
	tbl := tb.Meta()

	// mock the statistic table
	statsTbl := mockStatsTable(tbl, 540)

	// Set the value of columns' histogram.
	colValues, err := generateIntDatum(1, 54)
	if err != nil {
		return nil, err
	}
	for i := 1; i <= 5; i++ {
		statsTbl.SetCol(int64(i), &statistics.Column{
			Histogram:         *mockStatsHistogram(int64(i), colValues, 10, types.NewFieldType(mysql.TypeLonglong)),
			Info:              tbl.Columns[i-1],
			StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
		})
	}

	// Set the value of two indices' histograms.
	idxValues, err := generateIntDatum(2, 3)
	if err != nil {
		return nil, err
	}
	tp := types.NewFieldType(mysql.TypeBlob)
	statsTbl.SetIdx(1, &statistics.Index{Histogram: *mockStatsHistogram(1, idxValues, 60, tp), Info: tbl.Indices[0]})
	statsTbl.SetIdx(2, &statistics.Index{Histogram: *mockStatsHistogram(2, idxValues, 60, tp), Info: tbl.Indices[1]})
	return statsTbl, nil
}

func getRange(start, end int64) ranger.Ranges {
	ran := &ranger.Range{
		LowVal:    []types.Datum{types.NewIntDatum(start)},
		HighVal:   []types.Datum{types.NewIntDatum(end)},
		Collators: collate.GetBinaryCollatorSlice(1),
	}
	return []*ranger.Range{ran}
}

func getRanges(start, end []int64) (res ranger.Ranges) {
	if len(start) != len(end) {
		return nil
	}
	for i := range start {
		ran := &ranger.Range{
			LowVal:    []types.Datum{types.NewIntDatum(start[i])},
			HighVal:   []types.Datum{types.NewIntDatum(end[i])},
			Collators: collate.GetBinaryCollatorSlice(1),
		}
		res = append(res, ran)
	}
	return
}

func TestSelectivityGreedyAlgo(t *testing.T) {
	nodes := make([]*cardinality.StatsNode, 3)
	nodes[0] = cardinality.MockStatsNode(1, 3, 2)
	nodes[1] = cardinality.MockStatsNode(2, 5, 2)
	nodes[2] = cardinality.MockStatsNode(3, 9, 2)

	// Sets should not overlap on mask, so only nodes[0] is chosen.
	usedSets := cardinality.GetUsableSetsByGreedy(nodes)
	require.Equal(t, 1, len(usedSets))
	require.Equal(t, int64(1), usedSets[0].ID)

	nodes[0], nodes[1] = nodes[1], nodes[0]
	// Sets chosen should be stable, so the returned node is still the one with ID 1.
	usedSets = cardinality.GetUsableSetsByGreedy(nodes)
	require.Equal(t, 1, len(usedSets))
	require.Equal(t, int64(1), usedSets[0].ID)
}

func TestTopNAssistedEstimationWithoutNewCollation(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	collate.SetNewCollationEnabledForTest(false)
	var (
		input  []string
		output []outputType
	)
	statsSuiteData := cardinality.GetCardinalitySuiteData()
	statsSuiteData.LoadTestCases(t, &input, &output)
	testTopNAssistedEstimationInner(t, input, output, store, dom)
}

func TestTopNAssistedEstimationWithNewCollation(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	collate.SetNewCollationEnabledForTest(true)
	var (
		input  []string
		output []outputType
	)
	statsSuiteData := cardinality.GetCardinalitySuiteData()
	statsSuiteData.LoadTestCases(t, &input, &output)
	testTopNAssistedEstimationInner(t, input, output, store, dom)
}

func TestLikeEstimationOnSortKeysForGeneralCI(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	collate.SetNewCollationEnabledForTest(true)
	defer collate.SetNewCollationEnabledForTest(false)
	tk := testkit.NewTestKit(t, store)
	h := dom.StatsHandle()
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a varchar(64) collate utf8mb4_general_ci, b varchar(64) collate utf8mb4_unicode_ci)")
	for range 5 {
		tk.MustExec(`insert into t values ("Needle Target", "Needle Target")`)
	}
	for range 95 {
		tk.MustExec(`insert into t values ("other value", "other value")`)
	}
	tk.MustExec("flush stats_delta *.*")
	tk.MustExec("analyze table t all columns with 2 topn")
	require.NoError(t, h.Cache().Update(context.Background(), dom.InfoSchema()))
	tk.MustExec("set @@tidb_default_string_match_selectivity = 0")

	// The stats of a general_ci column hold sort keys; LIKE is matched against them.
	require.Equal(t, 5.0, getTableReaderEstRows(t, tk, "select * from t where a like '%needle%'"))
	require.Equal(t, 95.0, getTableReaderEstRows(t, tk, "select * from t where a not like '%NEEDLE%'"))
	require.Equal(t, 5.0, getTableReaderEstRows(t, tk, "select * from t where a like 'needle targe_'"))
	require.Equal(t, 1.0, getTableReaderEstRows(t, tk, "select * from t where a like '%absent%'"))
	// A comparison under another collation is not matched on the column's sort keys,
	// and neither is a collation without one fixed-width weight per character.
	// Both fall back to the guess from the pattern: 0.8 * 0.3^2 = 0.072.
	require.Equal(t, 7.2, getTableReaderEstRows(t, tk, "select * from t where a like '%nee%' collate utf8mb4_bin"))
	require.Equal(t, 7.2, getTableReaderEstRows(t, tk, "select * from t where b like '%nee%'"))
	// ILIKE compares lower-cased ASCII under the binary collation, which the sort keys
	// cannot tell: 'é' has the weight of 'e'. It gets the guess from the pattern.
	require.Equal(t, 7.2, getTableReaderEstRows(t, tk, "select * from t where a ilike '%nee%'"))

	// With only the statistics of a single-column index, the histogram bounds are encoded
	// index keys and are decoded before matching. Without TopN, every value is a bound.
	tk.MustExec("create table t1(a varchar(64) collate utf8mb4_general_ci, index ia(a))")
	tk.MustExec(`insert into t1 select if(x.n <= 30, concat('Needle ', x.n), concat('other ', x.n))
		from (with recursive x as (select 1 as n union all select n + 1 from x where n < 100) select n from x) as x`)
	tk.MustExec("flush stats_delta *.*")
	tk.MustExec("analyze table t1 index ia with 100 buckets, 0 topn")
	tbl1, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t1"))
	require.NoError(t, err)
	tid, cid := tbl1.Meta().ID, tbl1.Meta().Columns[0].ID
	// ANALYZE also collects the column statistics of a; remove them.
	for _, sysTbl := range []string{"stats_histograms", "stats_buckets", "stats_top_n"} {
		tk.MustExec(fmt.Sprintf("delete from mysql.%s where table_id = %d and is_index = 0 and hist_id = %d", sysTbl, tid, cid))
	}
	h.ClearForTest()
	require.NoError(t, h.InitStatsLite(context.Background(), dom.InfoSchema()))
	// Load the index statistics, waiting long enough for the load to finish.
	tk.MustExec("set @@tidb_stats_load_sync_wait = 60000")
	tk.MustQuery("select * from t1 use index(ia) where a = 'Needle 1'")
	statsTbl := h.GetPhysicalTableStats(tid, tbl1.Meta())
	require.Nil(t, statsTbl.GetCol(cid))
	require.True(t, statsTbl.GetIdx(tbl1.Meta().Indices[0].ID).IsFullLoad())
	require.Equal(t, 30.0, getTableReaderEstRows(t, tk, "select * from t1 ignore index(ia) where a like '%needle%'"))
	require.Equal(t, 70.0, getTableReaderEstRows(t, tk, "select * from t1 ignore index(ia) where a not like '%needle%'"))
}

func TestLikeEstimationFromPatternLength(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	collate.SetNewCollationEnabledForTest(true)
	defer collate.SetNewCollationEnabledForTest(false)
	tk := testkit.NewTestKit(t, store)
	h := dom.StatsHandle()
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	// The stats of a unicode_ci column cannot be used to evaluate a LIKE.
	tk.MustExec("create table t(a varchar(64) collate utf8mb4_unicode_ci)")
	for range 100 {
		tk.MustExec(`insert into t values ("some value")`)
	}
	tk.MustExec("flush stats_delta *.*")
	tk.MustExec("analyze table t all columns")
	require.NoError(t, h.Cache().Update(context.Background(), dom.InfoSchema()))

	est := func(cond string) float64 {
		return getTableReaderEstRows(t, tk, "select * from t where "+cond)
	}
	tk.MustExec("set @@tidb_default_string_match_selectivity = 0")
	// A pattern without a literal character matches everything, apart from 0.9 for each '_'.
	require.Equal(t, 100.0, est("a like '%'"))
	require.Equal(t, 1.0, est("a not like '%'"))
	require.Equal(t, 90.0, est("a like '%_%'"))
	// One literal character gets the general default of 0.8, each further one multiplies
	// by 0.3 and each '_' by 0.9. The '%' wildcards do not change the guess.
	require.Equal(t, 80.0, est("a like '%e%'"))
	require.Equal(t, 20.0, est("a not like '%e%'"))
	require.Equal(t, 24.0, est("a like '%ab%'"))
	require.Equal(t, 7.2, est("a like '%abc%'"))
	require.Equal(t, 7.2, est("a ilike '%abc%'"))
	require.Equal(t, 24.0, est("a like '%a%b%'"))
	require.Equal(t, 21.6, est("a like '%a_b%'"))
	require.Equal(t, 7.2, est("a like '%a|%b%' escape '|'"))
	require.Equal(t, 92.8, est("a not like '%abc%'"))
	// The estimate never goes below one row.
	require.Equal(t, 1.0, est("a like '%abcdefgh%'"))
	require.Equal(t, 99.98, est("a not like '%abcdefgh%'"))
	// Several unestimated conditions still share one default: the smallest.
	require.Equal(t, 7.2, est("a like '%abc%' and a like '%e%'"))
	// Patterns that are not LIKE keep the flat default.
	require.Equal(t, 10.0, est("a regexp 'abc'"))
	require.Equal(t, 90.0, est("a not regexp 'abc'"))

	// Any other value of the variable is still used as is.
	tk.MustExec("set @@tidb_default_string_match_selectivity = 0.8")
	require.Equal(t, 80.0, est("a like '%abc%'"))
	tk.MustExec("set @@tidb_default_string_match_selectivity = 0.3")
	require.Equal(t, 30.0, est("a like '%abc%'"))
	require.Equal(t, 70.0, est("a not like '%abc%'"))
}

func TestDefaultStringMatchSelectivityZeroImprovesLikeEstimation(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	h := dom.StatsHandle()
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a varchar(64))")
	for range 5 {
		tk.MustExec(`insert into t values ("needle target")`)
	}
	for range 95 {
		tk.MustExec(`insert into t values ("other value")`)
	}
	tk.MustExec("flush stats_delta *.*")
	tk.MustExec("analyze table t all columns with 2 topn")
	require.NoError(t, h.Cache().Update(context.Background(), dom.InfoSchema()))

	query := "select * from t where a like '%needle%'"
	actualRows, err := strconv.ParseFloat(tk.MustQuery("select count(*) from t where a like '%needle%'").Rows()[0][0].(string), 64)
	require.NoError(t, err)

	tk.MustExec("set @@tidb_default_string_match_selectivity = 0.8")
	defaultEstimate := getTableReaderEstRows(t, tk, query)
	tk.MustExec("set @@tidb_default_string_match_selectivity = 0")
	topNAssistedEstimate := getTableReaderEstRows(t, tk, query)

	// The default estimate is 0.8 * 100 = 80, while the topN assisted estimate should be around 5, which is much closer to the actual row count.
	require.Less(t, math.Abs(topNAssistedEstimate-actualRows), math.Abs(defaultEstimate-actualRows))

	t.Run("NonExhaustiveZeroMatches", func(t *testing.T) {
		oldCollation := collate.NewCollationEnabled()
		collate.SetNewCollationEnabledForTest(true)
		defer collate.SetNewCollationEnabledForTest(oldCollation)
		for _, collation := range []string{"utf8mb4_bin", "utf8mb4_general_ci"} {
			t.Run(collation, func(t *testing.T) {
				testNonExhaustiveLikeZeroMatches(t, collation)
				t.Run("IndexAndInvalidStats", func(t *testing.T) {
					testLikeFilterStatsValidation(t, collation)
				})
			})
		}
	})
}

func testNonExhaustiveLikeZeroMatches(t *testing.T, collation string) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().DefaultStrMatchSelectivity = 0
	tp := types.NewFieldType(mysql.TypeVarchar)
	tp.SetCharset("utf8mb4")
	tp.SetCollate(collation)
	appendBucket := func(hist *statistics.Histogram, lower, upper string, count, repeat int64) {
		// A non-binary collation stores sort keys in the histogram.
		lo := types.NewBytesDatum(collate.GetCollator(collation).Key(lower))
		hi := types.NewBytesDatum(collate.GetCollator(collation).Key(upper))
		hist.AppendBucket(&lo, &hi, count, repeat)
	}

	// Each bucket represents 1000 distinct values ending in "a", "m000"
	// through "m996", "xy", and "z". Only "xy" matches the suffix, and
	// neither of the two sampled bounds matches it.
	const histCount, topNCount = 32000, 2000
	hist := statistics.NewHistogram(1, histCount+1, 0, 0, tp, 32, 0)
	for i := range 32 {
		appendBucket(hist, fmt.Sprintf("%04d-a", i), fmt.Sprintf("%04d-z", i), int64((i+1)*1000), 1)
	}
	encoded, err := codec.EncodeKey(time.UTC, nil, types.NewCollationStringDatum("common", collation))
	require.NoError(t, err)
	colStats := &statistics.Column{
		Info:              &model.ColumnInfo{ID: 1, Name: ast.NewCIStr("a"), FieldType: *tp},
		Histogram:         *hist,
		TopN:              &statistics.TopN{TopN: []statistics.TopNMeta{{Encoded: encoded, Count: topNCount}}},
		StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
		StatsVer:          statistics.Version2,
	}
	coll := statistics.NewHistColl(1, histCount+topNCount, 0, 1, 0)
	coll.SetCol(1, colStats)
	col := &expression.Column{ID: 1, UniqueID: 1, RetType: tp}
	likeWithEscape := func(pattern string, escape byte) expression.Expression {
		filter, err := expression.NewFunction(sctx, ast.Like, types.NewFieldType(mysql.TypeLonglong), col,
			&expression.Constant{Value: types.NewCollationStringDatum(pattern, collation), RetType: tp},
			&expression.Constant{Value: types.NewIntDatum(int64(escape)), RetType: types.NewFieldType(mysql.TypeLonglong)})
		require.NoError(t, err)
		return filter
	}
	like := func(pattern string) expression.Expression { return likeWithEscape(pattern, '\\') }
	checkSample := func(filter expression.Expression, wantOK bool, wantSel float64) {
		ok, sel, err := cardinality.GetSelectivityByFilter(sctx, coll, filter)
		require.NoError(t, err)
		require.Equal(t, wantOK, ok)
		require.InDelta(t, wantSel, sel, 1e-12)
	}
	filter := like("%xy")
	ok, sampled, err := cardinality.GetSelectivityByFilter(sctx, coll, filter)
	require.NoError(t, err)
	selectivity, err := cardinality.Selectivity(sctx, coll, []expression.Expression{filter}, nil)
	require.NoError(t, err)
	t.Logf("estimate accepted=%t, selectivity=%g, estimated rows=%g", ok, sampled, selectivity*float64(coll.RealtimeCount))
	// The one-row floor would underestimate even a single matching interior
	// value per bucket by a factor of 32. Zero sampled matches must fall back.
	require.True(t, ok)
	require.InEpsilon(t, 0.24, sampled, 1e-12)
	require.InEpsilon(t, 0.24, selectivity, 1e-12)

	// A match on either a histogram bound or a TopN item keeps the existing
	// weighted estimate. A prefix pattern is still estimated as before.
	checkSample(like("%z"), true, 32.0/(histCount+topNCount))
	checkSample(like("%common"), true, float64(topNCount)/(histCount+topNCount))
	checkSample(like("xy%"), true, 0)
	checkSample(like(`\%xy`), true, 0)
	negated, err := expression.NewFunction(sctx, ast.UnaryNot, types.NewFieldType(mysql.TypeLonglong), filter)
	require.NoError(t, err)
	checkSample(negated, true, 1)
	ilike, err := expression.NewFunction(sctx, ast.Ilike, types.NewFieldType(mysql.TypeLonglong), col,
		&expression.Constant{Value: types.NewCollationStringDatum("%xy", collation), RetType: tp},
		&expression.Constant{Value: types.NewIntDatum(int64('\\')), RetType: types.NewFieldType(mysql.TypeLonglong)})
	require.NoError(t, err)
	checkSample(ilike, collation == "utf8mb4_bin", 0)
	if collation == "utf8mb4_bin" {
		regexp, err := expression.NewFunction(sctx, ast.Regexp, types.NewFieldType(mysql.TypeLonglong), col,
			&expression.Constant{Value: types.NewCollationStringDatum("xy$", collation), RetType: tp})
		require.NoError(t, err)
		checkSample(regexp, true, 0)
		equal, err := expression.NewFunction(sctx, ast.EQ, types.NewFieldType(mysql.TypeLonglong), col,
			&expression.Constant{Value: types.NewCollationStringDatum("xy", collation), RetType: tp})
		require.NoError(t, err)
		checkSample(equal, true, 0)
		combined, err := expression.NewFunction(sctx, ast.LogicAnd, types.NewFieldType(mysql.TypeLonglong), filter, like("%z"))
		require.NoError(t, err)
		checkSample(combined, true, 0)
	}
	for _, explicit := range []float64{0.3, 0.8} {
		sctx.GetSessionVars().DefaultStrMatchSelectivity = explicit
		checkSample(filter, true, 0)
		sel, err := cardinality.Selectivity(sctx, coll, []expression.Expression{filter}, nil)
		require.NoError(t, err)
		require.InDelta(t, explicit, sel, 1e-12)
	}
	sctx.GetSessionVars().DefaultStrMatchSelectivity = 0

	// A histogram without any TopN entries also has unobserved interior values.
	topN := colStats.TopN
	colStats.TopN = nil
	colStats.NDV = histCount
	coll.RealtimeCount = histCount
	checkSample(filter, true, 0.24)
	colStats.TopN = topN

	// A singleton bucket's lower and upper bounds are the same distinct value.
	// With one TopN item and three distinct bounds, NDV=4 is exhaustive but
	// NDV=5 is not, even though there are four stored histogram bounds.
	hist = statistics.NewHistogram(1, 4, 0, 0, tp, 2, 0)
	appendBucket(hist, "alpha", "alpha", 3, 3)
	appendBucket(hist, "beta", "gamma", 10, 4)
	colStats.Histogram = *hist
	coll.RealtimeCount = topNCount + 10
	checkSample(filter, true, 0)
	colStats.NDV = 5
	checkSample(filter, true, 3.0/(topNCount+10))

	// A TopN covering the entire NDV is also exhaustive.
	colStats.Histogram = *statistics.NewHistogram(1, 1, 0, 0, tp, 0, 0)
	coll.RealtimeCount = topNCount
	checkSample(filter, true, 0)
	colStats.NDV = 2
	checkSample(filter, true, 0)

	// Known non-matching values cannot contribute to the fallback estimate.
	for _, tc := range []struct {
		name      string
		topNCount uint64
		nullCount int64
		histCount int64
		repeat    int64
		ndv       int64
		want      float64
	}{
		{name: "high-topn", topNCount: 9900, histCount: 100, repeat: 20, ndv: 4, want: 0.008},
		{name: "high-null", nullCount: 9900, histCount: 100, repeat: 20, ndv: 3, want: 0.008},
		{name: "topn-only", topNCount: 10000, ndv: 4},
		{name: "topn-and-null-only", topNCount: 500, nullCount: 9500, ndv: 4},
		{name: "all-repeats", nullCount: 9900, histCount: 100, repeat: 100, ndv: 3},
		{name: "unknown-ndv", histCount: 10000, repeat: 20, want: 0.24},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hist := statistics.NewHistogram(1, tc.ndv, tc.nullCount, 0, tp, 1, 0)
			if tc.histCount > 0 {
				appendBucket(hist, "a", "z", tc.histCount, tc.repeat)
			}
			colStats.Histogram = *hist
			colStats.TopN = nil
			if tc.topNCount > 0 {
				colStats.TopN = &statistics.TopN{TopN: []statistics.TopNMeta{{Encoded: encoded, Count: tc.topNCount}}}
			}
			coll.RealtimeCount = 10000
			ok, estimate, err := cardinality.GetSelectivityByFilter(sctx, coll, filter)
			require.NoError(t, err)
			selectivity, err := cardinality.Selectivity(sctx, coll, []expression.Expression{filter}, nil)
			require.NoError(t, err)
			t.Logf("sample accepted=%t, selectivity=%g, estimated rows=%g, residual upper bound=%d", ok, estimate, selectivity*10000, tc.histCount-tc.repeat)
			require.True(t, ok)
			require.InDelta(t, tc.want, estimate, 1e-12)
			require.InDelta(t, max(tc.want, 1.0/10000), selectivity, 1e-12)
		})
	}

	// A global histogram may retain a TopN key as a bound even though its
	// rows belong to TopN. Under PAD SPACE, " " and "" have the same key.
	// The two sets enumerate only the empty key and the key for z.
	for _, isIndex := range []bool{false, true} {
		t.Run(fmt.Sprintf("overlapping-bounds-index-%t", isIndex), func(t *testing.T) {
			encode := func(value string) []byte {
				key, err := codec.EncodeKey(time.UTC, nil, types.NewCollationStringDatum(value, collation))
				require.NoError(t, err)
				return key
			}
			require.Equal(t, encode(""), encode(" "))
			topN := &statistics.TopN{TopN: []statistics.TopNMeta{{Encoded: encode(" "), Count: 100}}}
			hist := statistics.NewHistogram(1, 3, 0, 0, tp, 1, 0)
			overlapColl := statistics.NewHistColl(1, 200, 0, 1, 1)
			if isIndex {
				hist = statistics.NewHistogram(1, 3, 0, 0, types.NewFieldType(mysql.TypeBlob), 1, 0)
				lo, hi := types.NewBytesDatum(encode("")), types.NewBytesDatum(encode("z"))
				hist.AppendBucket(&lo, &hi, 100, 20)
				overlapColl.SetIdx(1, &statistics.Index{
					Info:      &model.IndexInfo{ID: 1, Columns: []*model.IndexColumn{{Length: types.UnspecifiedLength}}},
					Histogram: *hist, TopN: topN, StatsVer: statistics.Version2,
					StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
				})
				overlapColl.Idx2ColUniqueIDs[1] = []int64{1}
			} else {
				appendBucket(hist, "", "z", 100, 20)
				overlapColl.SetCol(1, &statistics.Column{
					Info: colStats.Info, Histogram: *hist, TopN: topN, StatsVer: statistics.Version2,
					StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
				})
			}
			// All bounds must be considered even if a concurrent evaluation
			// has temporarily narrowed the shared chunk's selection vector.
			hist.Bounds.SetSel([]int{0})
			ok, sel, err := cardinality.GetSelectivityByFilter(sctx, overlapColl, filter)
			require.NoError(t, err)
			t.Logf("sample accepted=%t, selectivity=%g", ok, sel)
			require.True(t, ok)
			require.InDelta(t, 0.24, sel, 1e-12)
			require.Equal(t, []int{0}, hist.Bounds.Sel())

			// When NDV is two, the same union really does enumerate the
			// distinct values according to the statistics.
			if isIndex {
				overlapColl.GetIdx(1).NDV = 2
			} else {
				overlapColl.GetCol(1).NDV = 2
			}
			ok, sel, err = cardinality.GetSelectivityByFilter(sctx, overlapColl, filter)
			require.NoError(t, err)
			require.True(t, ok)
			require.Zero(t, sel)
			require.Equal(t, []int{0}, hist.Bounds.Sel())
		})
	}

	// Exercise escaped literals and wildcard-only patterns on a histogram
	// with unobserved interior values, but no matching bounds for "%a".
	hist = statistics.NewHistogram(1, 100, 0, 0, tp, 1, 0)
	appendBucket(hist, "bb", "zz", 100, 1)
	colStats.Histogram = *hist
	colStats.TopN = nil
	coll.RealtimeCount = 100
	checkSample(likeWithEscape("%a", '!'), true, 0.8)
	checkSample(likeWithEscape("!%abc", '!'), true, 0)
	checkSample(like("_%a"), true, 0.72)
	checkSample(like("_"), true, 0)
	checkSample(like("%_"), true, 1)
	checkSample(like("%"), true, 1)

	// NULL-only statistics prove that the predicate cannot match; an empty
	// table stays empty regardless of the selectivity returned by Selectivity.
	colStats.Histogram = *statistics.NewHistogram(1, 0, 100, 0, tp, 0, 0)
	colStats.TopN = nil
	coll.RealtimeCount = 100
	checkSample(filter, true, 0)
	colStats.NullCount = 0
	coll.RealtimeCount = 0
	sel, err := cardinality.Selectivity(sctx, coll, []expression.Expression{filter}, nil)
	require.NoError(t, err)
	require.Equal(t, 0.0, sel*float64(coll.RealtimeCount))
}

func testLikeFilterStatsValidation(t *testing.T, collation string) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().DefaultStrMatchSelectivity = 0
	tp := types.NewFieldType(mysql.TypeVarchar)
	tp.SetCharset("utf8mb4")
	tp.SetCollate(collation)
	col := &expression.Column{ID: 1, UniqueID: 1, RetType: tp}
	colInfo := &model.ColumnInfo{ID: col.ID, Name: ast.NewCIStr("a"), FieldType: *tp}
	filter, err := expression.NewFunction(sctx, ast.Like, types.NewFieldType(mysql.TypeLonglong), col,
		&expression.Constant{Value: types.NewCollationStringDatum("%z", collation), RetType: tp},
		&expression.Constant{Value: types.NewIntDatum('\\'), RetType: types.NewFieldType(mysql.TypeLonglong)})
	require.NoError(t, err)
	check := func(t *testing.T, coll *statistics.HistColl, wantOK bool, wantSel float64) {
		var ok bool
		var sel float64
		var err error
		require.NotPanics(t, func() { ok, sel, err = cardinality.GetSelectivityByFilter(sctx, coll, filter) })
		require.NoError(t, err)
		require.Equal(t, wantOK, ok)
		require.InDelta(t, wantSel, sel, 1e-12)
	}
	encode := func(value string, suffix ...types.Datum) types.Datum {
		values := append([]types.Datum{types.NewCollationStringDatum(value, collation)}, suffix...)
		key, err := codec.EncodeKey(time.UTC, nil, values...)
		require.NoError(t, err)
		return types.NewBytesDatum(key)
	}
	indexInfo := &model.IndexInfo{ID: 1, Columns: []*model.IndexColumn{{Name: colInfo.Name, Length: types.UnspecifiedLength}}}
	indexStats := func(lower, upper types.Datum, info *model.IndexInfo) (*statistics.HistColl, *statistics.Histogram) {
		hist := statistics.NewHistogram(1, 91, 0, 0, types.NewFieldType(mysql.TypeBlob), 1, 0)
		hist.AppendBucket(&lower, &upper, 100, 10)
		coll := statistics.NewHistColl(1, 100, 0, 0, 1)
		coll.SetIdx(1, &statistics.Index{Info: info, Histogram: *hist, StatsVer: statistics.Version2,
			StatsLoadedStatus: statistics.NewStatsFullLoadStatus()})
		coll.Idx2ColUniqueIDs[1] = []int64{col.UniqueID}
		return coll, hist
	}
	for _, tc := range []struct {
		name, lower, upper string
		wantSample         float64
		wantDefault        float64
	}{
		{"upper-match", "aa", "zz", 0.1, 0.1},
		{"lower-match", "az", "xx", 0.9, 0.9},
		{"zero-match", "aa", "xx", 0, 0.8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer func() { sctx.GetSessionVars().DefaultStrMatchSelectivity = 0 }()
			coll, hist := indexStats(encode(tc.lower), encode(tc.upper), indexInfo)
			hist.Bounds.SetSel([]int{0})
			check(t, coll, true, tc.wantDefault)
			for _, explicit := range []float64{0.3, 0.8} {
				sctx.GetSessionVars().DefaultStrMatchSelectivity = explicit
				check(t, coll, true, tc.wantSample)
				sel, err := cardinality.Selectivity(sctx, coll, []expression.Expression{filter}, nil)
				require.NoError(t, err)
				require.InDelta(t, explicit, sel, 1e-12)
			}
			require.Equal(t, []int{0}, hist.Bounds.Sel())
		})
	}
	colInfo2 := &model.ColumnInfo{ID: 2, Name: ast.NewCIStr("b"), Offset: 1, FieldType: *types.NewFieldType(mysql.TypeLonglong)}
	col2 := &expression.Column{ID: colInfo2.ID, UniqueID: 2, RetType: &colInfo2.FieldType}
	compositeInfo := &model.IndexInfo{ID: 1, Columns: []*model.IndexColumn{
		{Name: colInfo.Name, Length: types.UnspecifiedLength},
		{Name: colInfo2.Name, Offset: 1, Length: types.UnspecifiedLength},
	}}
	tableInfo := &model.TableInfo{Columns: []*model.ColumnInfo{colInfo, colInfo2}, Indices: []*model.IndexInfo{compositeInfo}}
	for _, tc := range []struct {
		name string
		cols []*expression.Column
		ids  []int64
	}{
		{"composite-partial-map", []*expression.Column{col}, []int64{1}},
		{"composite-full-map", []*expression.Column{col, col2}, []int64{1, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			coll, _ := indexStats(encode("xx", types.NewIntDatum(1)), encode("xx", types.NewIntDatum(100)), compositeInfo)
			mapped := coll.GenerateHistCollFromColumnInfo(tableInfo, tc.cols)
			require.Equal(t, tc.ids, mapped.Idx2ColUniqueIDs[1])
			check(t, mapped, false, 0)
		})
	}
	t.Run("prefix-index", func(t *testing.T) {
		coll, _ := indexStats(encode("a"), encode("x"), &model.IndexInfo{ID: 1, Columns: []*model.IndexColumn{{Length: 1}}})
		check(t, coll, false, 0)
	})
	t.Run("missing-index-info", func(t *testing.T) {
		coll, _ := indexStats(encode("aa"), encode("xx"), nil)
		check(t, coll, false, 0)
	})
	t.Run("invalid-index-keys", func(t *testing.T) {
		coll, _ := indexStats(encode("aa"), encode("xx", types.NewIntDatum(1)), indexInfo)
		check(t, coll, false, 0)
		key, err := codec.EncodeKey(time.UTC, nil, types.NewIntDatum(1))
		require.NoError(t, err)
		coll, _ = indexStats(encode("aa"), types.NewBytesDatum(key), indexInfo)
		check(t, coll, false, 0)
		coll, _ = indexStats(encode("aa"), encode("xx"), indexInfo)
		invalidTopNKey := encode("xx", types.NewIntDatum(1))
		coll.GetIdx(1).TopN = &statistics.TopN{TopN: []statistics.TopNMeta{{Encoded: invalidTopNKey.GetBytes(), Count: 10}}}
		check(t, coll, false, 0)
		coll, _ = indexStats(encode("aa"), types.NewBytesDatum([]byte{0xff}), indexInfo)
		ok, sel, err := cardinality.GetSelectivityByFilter(sctx, coll, filter)
		require.Error(t, err)
		require.False(t, ok)
		require.Zero(t, sel)
	})
	columnStats := func(hist *statistics.Histogram) *statistics.HistColl {
		coll := statistics.NewHistColl(1, 100, 0, 1, 0)
		coll.SetCol(col.UniqueID, &statistics.Column{Info: colInfo, Histogram: *hist, StatsVer: statistics.Version2,
			StatsLoadedStatus: statistics.NewStatsFullLoadStatus()})
		return coll
	}
	for _, tc := range []struct{ name, value string }{
		{"overflowing-topn-match", "az"},
		{"overflowing-topn-no-match", "aa"},
	} {
		for _, isIndex := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s-index-%t", tc.name, isIndex), func(t *testing.T) {
				large, small := encode(tc.value), encode("bb")
				topn := &statistics.TopN{TopN: []statistics.TopNMeta{
					{Encoded: large.GetBytes(), Count: math.MaxUint64 - 4},
					{Encoded: small.GetBytes(), Count: 10},
				}}
				var coll *statistics.HistColl
				if isIndex {
					coll, _ = indexStats(encode("cc"), encode("xx"), indexInfo)
					coll.GetIdx(1).TopN = topn
				} else {
					hist := statistics.NewHistogram(1, 100, 0, 0, tp, 1, 0)
					lo := types.NewBytesDatum(collate.GetCollator(collation).Key("cc"))
					hi := types.NewBytesDatum(collate.GetCollator(collation).Key("xx"))
					hist.AppendBucket(&lo, &hi, 100, 10)
					coll = columnStats(hist)
					coll.GetCol(col.UniqueID).TopN = topn
				}
				check(t, coll, false, 0)
				sel, err := cardinality.Selectivity(sctx, coll, []expression.Expression{filter}, nil)
				require.NoError(t, err)
				require.InDelta(t, 0.8, sel, 1e-12)
			})
		}
	}
	for _, tc := range []struct {
		name            string
		ndv, nullCount  int64
		counts, repeats []int64
		wantOK          bool
		wantSel         float64
	}{
		{"negative-total", 100, -200, []int64{100}, []int64{1}, false, 0},
		{"zero-total", 100, -100, []int64{100}, []int64{1}, false, 0},
		{"residual-exceeds-total", 100, -50, []int64{100}, []int64{1}, false, 0},
		{"repeat-equals-count", 100, 0, []int64{100}, []int64{100}, true, 0},
		{"repeat-exceeds-count", 100, 0, []int64{100}, []int64{101}, false, 0},
		{"overflowing-repeats", 100, 0, []int64{50, 100}, []int64{math.MaxInt64, math.MaxInt64}, false, 0},
		{"negative-repeat", 100, 0, []int64{100}, []int64{-1}, false, 0},
		{"negative-ndv", -1, 0, []int64{100}, []int64{1}, true, 0},
		{"nonmonotonic-count", 100, 0, []int64{120, 100}, []int64{1, 1}, false, 0},
		{"negative-intermediate-count", 100, 0, []int64{-10, 100}, []int64{1, 1}, false, 0},
		{"repeat-exceeds-local-count", 100, 0, []int64{1, 100}, []int64{90, 1}, false, 0},
		{"zero-count-positive-repeat", 100, 100, []int64{0}, []int64{1}, false, 0},
		{"zero-count-negative-intermediate", 100, 100, []int64{-10, 0}, []int64{0, 0}, false, 0},
		{"zero-count-zero-repeat", 100, 100, []int64{0}, []int64{0}, true, 0},
		{"empty-bucket", 100, 0, []int64{0, 100}, []int64{0, 1}, true, 0.8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hist := statistics.NewHistogram(1, tc.ndv, tc.nullCount, 0, tp, len(tc.repeats), 0)
			for i, repeat := range tc.repeats {
				lo := types.NewBytesDatum(collate.GetCollator(collation).Key(fmt.Sprintf("%da", i)))
				hi := types.NewBytesDatum(collate.GetCollator(collation).Key(fmt.Sprintf("%dx", i)))
				hist.AppendBucket(&lo, &hi, tc.counts[i], repeat)
			}
			check(t, columnStats(hist), tc.wantOK, tc.wantSel)
		})
	}
	t.Run("repeat-sum-at-int64-limit", func(t *testing.T) {
		hist := statistics.NewHistogram(1, 0, 0, 0, tp, 2, 0)
		lo := types.NewBytesDatum(collate.GetCollator(collation).Key("aa"))
		hi := types.NewBytesDatum(collate.GetCollator(collation).Key("xx"))
		hist.AppendBucket(&lo, &hi, math.MaxInt64-1, math.MaxInt64-2)
		hist.AppendBucket(&hi, &hi, math.MaxInt64, 3)
		check(t, columnStats(hist), false, 0)
		// With a valid sum, preserve the one residual row even at this scale.
		hist.Buckets[1].Repeat = 1
		ok, sel, err := cardinality.GetSelectivityByFilter(sctx, columnStats(hist), filter)
		require.NoError(t, err)
		require.True(t, ok)
		require.InEpsilon(t, 1.0/float64(math.MaxInt64), sel, 1e-12)
	})
	for _, rows := range []int{0, 1} {
		t.Run(fmt.Sprintf("incomplete-bounds-%d", rows), func(t *testing.T) {
			hist := statistics.NewHistogram(1, 100, 0, 0, tp, 1, 0)
			lo := types.NewBytesDatum(collate.GetCollator(collation).Key("aa"))
			hi := types.NewBytesDatum(collate.GetCollator(collation).Key("xx"))
			hist.AppendBucket(&lo, &hi, 100, 1)
			hist.Bounds.TruncateTo(rows)
			check(t, columnStats(hist), false, 0)
		})
	}
}

func TestStringMatchSelectivityDoesNotRestoreTransientHistogramBoundsSelection(t *testing.T) {
	collate.SetNewCollationEnabledForTest(true)
	defer collate.SetNewCollationEnabledForTest(false)
	// utf8mb4_bin evaluates the filter on the bounds; utf8mb4_general_ci matches
	// the pattern on their sort keys. Both must sample every bound.
	for _, collation := range []string{"utf8mb4_bin", "utf8mb4_general_ci"} {
		sctx := mock.NewContext()
		sctx.GetSessionVars().EnableVectorizedExpression = true

		tp := types.NewFieldType(mysql.TypeVarchar)
		tp.SetCharset("utf8mb4")
		tp.SetCollate(collation)
		hist := statistics.NewHistogram(1, 6, 0, 0, tp, 3, 0)
		appendBucket := func(value string, count, repeat int64) {
			// The statistics of a non-binary collation hold sort keys.
			datum := types.NewBytesDatum(collate.GetCollator(collation).Key(value))
			if collation == "utf8mb4_bin" {
				datum = types.NewStringDatum(value)
			}
			hist.AppendBucket(&datum, &datum, count, repeat)
		}
		appendBucket("BRASS", 2, 1)
		appendBucket("IRON", 4, 1)
		appendBucket("STEEL", 6, 1)

		colStats := &statistics.Column{
			Info: &model.ColumnInfo{
				ID:        1,
				Name:      ast.NewCIStr("a"),
				FieldType: *tp,
			},
			Histogram:         *hist,
			TopN:              &statistics.TopN{},
			StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
			StatsVer:          statistics.Version2,
		}
		coll := statistics.NewHistColl(1, 6, 0, 1, 0)
		coll.SetCol(1, colStats)

		filter, err := expression.NewFunction(
			sctx,
			ast.Like,
			types.NewFieldType(mysql.TypeLonglong),
			&expression.Column{UniqueID: 1, RetType: tp},
			&expression.Constant{Value: types.NewCollationStringDatum("%R%", collation), RetType: tp},
			&expression.Constant{Value: types.NewIntDatum('\\'), RetType: types.NewFieldType(mysql.TypeLonglong)},
		)
		require.NoError(t, err)

		// Simulate a concurrent VecEvalBool call that temporarily narrowed the
		// shared cached histogram bounds chunk to unrelated rows.
		transientSel := []int{4, 5}
		colStats.Bounds.SetSel(transientSel)

		ok, selectivity, err := cardinality.GetSelectivityByFilter(sctx, coll, filter)
		require.NoError(t, err, collation)
		require.True(t, ok, collation)
		require.InEpsilon(t, 2.0/3.0, selectivity, 1e-12, collation)
		require.Equal(t, transientSel, colStats.Bounds.Sel(), collation)
	}
}

func getTableReaderEstRows(t *testing.T, tk *testkit.TestKit, query string) float64 {
	rows := tk.MustQuery("explain format = 'brief' " + query).Rows()
	estRows, err := strconv.ParseFloat(rows[0][1].(string), 64)
	require.NoError(t, err)
	return estRows
}

func testTopNAssistedEstimationInner(t *testing.T, input []string, output []outputType, store kv.Storage, dom *domain.Domain) {
	h := dom.StatsHandle()
	h.ClearForTest()
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("set @@tidb_default_string_match_selectivity = 0")
	tk.MustExec("set @@tidb_stats_load_sync_wait = 3000")
	tk.MustExec("create table t(" +
		"a varchar(100) charset utf8mb4 collate utf8mb4_bin," +
		"b varchar(100) charset utf8mb4 collate utf8mb4_general_ci," +
		"c varchar(100) charset utf8mb4 collate utf8mb4_general_ci," +
		"d varchar(100) charset gbk collate gbk_bin," +
		"e varchar(100) charset gbk collate gbk_chinese_ci," +
		"f varbinary(100))")
	// data distribution:
	// "111abc111", "111cba111", "111234111": 10 rows for each value
	// null: 3 rows
	// "tttttt", "uuuuuu", "vvvvvv", "wwwwww", "xxxxxx", "yyyyyy", "zzzzzz": 1 rows for each value
	// total: 40 rows
	for range 10 {
		tk.MustExec(`insert into t value("111abc111", "111abc111", "111abc111", "111abc111", "111abc111", "111abc111")`)
		tk.MustExec(`insert into t value("111cba111", "111cba111", "111cba111", "111cba111", "111cba111", "111cba111")`)
		tk.MustExec(`insert into t value("111234111", "111234111", "111234111", "111234111", "111234111", "111234111")`)
	}
	for range 3 {
		tk.MustExec(`insert into t value(null, null, null, null, null, null)`)
	}
	tk.MustExec(`insert into t value("tttttt", "tttttt", "tttttt", "tttttt", "tttttt", "tttttt")`)
	tk.MustExec(`insert into t value("uuuuuu", "uuuuuu", "uuuuuu", "uuuuuu", "uuuuuu", "uuuuuu")`)
	tk.MustExec(`insert into t value("vvvvvv", "vvvvvv", "vvvvvv", "vvvvvv", "vvvvvv", "vvvvvv")`)
	tk.MustExec(`insert into t value("wwwwww", "wwwwww", "wwwwww", "wwwwww", "wwwwww", "wwwwww")`)
	tk.MustExec(`insert into t value("xxxxxx", "xxxxxx", "xxxxxx", "xxxxxx", "xxxxxx", "xxxxxx")`)
	tk.MustExec(`insert into t value("yyyyyy", "yyyyyy", "yyyyyy", "yyyyyy", "yyyyyy", "yyyyyy")`)
	tk.MustExec(`insert into t value("zzzzzz", "zzzzzz", "zzzzzz", "zzzzzz", "zzzzzz", "zzzzzz")`)
	tk.MustExec("flush stats_delta *.*")
	tk.MustExec(`analyze table t all columns with 3 topn`)

	for i, tt := range input {
		testdata.OnRecord(func() {
			output[i].SQL = tt
			output[i].Result = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
		})
		tk.MustQuery(tt).Check(testkit.Rows(output[i].Result...))
	}
}

type outputType struct {
	SQL    string
	Result []string
}

func TestGlobalStatsOutOfRangeEstimationAfterDelete(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	h := dom.StatsHandle()
	testKit.MustExec("use test")
	testKit.MustExec("set @@tidb_partition_prune_mode='dynamic'")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int unsigned) " +
		"partition by range (a) " +
		"(partition p0 values less than (400), " +
		"partition p1 values less than (600), " +
		"partition p2 values less than (800)," +
		"partition p3 values less than (1000)," +
		"partition p4 values less than (1200))")
	err := statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	for i := range 3000 {
		testKit.MustExec(fmt.Sprintf("insert into t values (%v)", i/5+300)) // [300, 900)
	}
	testKit.MustExec("flush stats_delta *.*")
	testKit.MustExec("analyze table t all columns with 1 samplerate, 0 topn")
	testKit.MustExec("delete from t where a < 500")
	testKit.MustExec("flush stats_delta *.*")
	require.Nil(t, h.Cache().Update(context.Background(), dom.InfoSchema()))
	var (
		input  []string
		output []struct {
			SQL    string
			Result []string
		}
	)
	statsSuiteData := cardinality.GetCardinalitySuiteData()
	statsSuiteData.LoadTestCases(t, &input, &output)
	for i := range input {
		testdata.OnRecord(func() {
			output[i].SQL = input[i]
			output[i].Result = testdata.ConvertRowsToStrings(testKit.MustQuery(input[i]).Rows())
		})
		testKit.MustQuery(input[i]).Check(testkit.Rows(output[i].Result...))
	}
	testKit.MustExec("analyze table t partition p4 all columns with 1 samplerate, 0 topn")
	require.Nil(t, h.Cache().Update(context.Background(), dom.InfoSchema()))
	for i := range input {
		testKit.MustQuery(input[i]).Check(testkit.Rows(output[i].Result...))
	}
}

func generateMapsForMockStatsTbl(statsTbl *statistics.Table) {
	idx2Columns := make(map[int64][]int64)
	colID2IdxIDs := make(map[int64][]int64)
	statsTbl.ForEachIndexImmutable(func(_ int64, idxHist *statistics.Index) bool {
		ids := make([]int64, 0, len(idxHist.Info.Columns))
		for _, idxCol := range idxHist.Info.Columns {
			ids = append(ids, int64(idxCol.Offset))
		}
		colID2IdxIDs[ids[0]] = append(colID2IdxIDs[ids[0]], idxHist.ID)
		idx2Columns[idxHist.ID] = ids
		return false
	})
	for _, idxIDs := range colID2IdxIDs {
		slices.Sort(idxIDs)
	}
	statsTbl.Idx2ColUniqueIDs = idx2Columns
	statsTbl.ColUniqueID2IdxIDs = colID2IdxIDs
}

func TestIssue39593(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)

	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int, b int, index idx(a, b))")
	is := dom.InfoSchema()
	tb, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tb.Meta()

	// mock the statistics.Table
	statsTbl := mockStatsTable(tblInfo, 540)
	colValues, err := generateIntDatum(1, 54)
	require.NoError(t, err)
	for i := 1; i <= 2; i++ {
		statsTbl.SetCol(int64(i), &statistics.Column{
			Histogram:         *mockStatsHistogram(int64(i), colValues, 10, types.NewFieldType(mysql.TypeLonglong)),
			Info:              tblInfo.Columns[i-1],
			StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
			StatsVer:          2,
		})
	}
	idxValues, err := generateIntDatum(2, 3)
	require.NoError(t, err)
	tp := types.NewFieldType(mysql.TypeBlob)
	statsTbl.SetIdx(1, &statistics.Index{
		Histogram: *mockStatsHistogram(1, idxValues, 60, tp),
		Info:      tblInfo.Indices[0],
		StatsVer:  2,
	})
	generateMapsForMockStatsTbl(statsTbl)

	sctx := testKit.Session()
	idxID := tblInfo.Indices[0].ID
	vals := []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20}
	countResult, err := cardinality.GetRowCountByIndexRanges(sctx.GetPlanCtx(), &statsTbl.HistColl, idxID, getRanges(vals, vals), nil)
	require.NoError(t, err)
	// estimated row count without any changes, use range to reduce test flakiness
	require.InDelta(t, float64(462.6), countResult.Est, float64(1))
	statsTbl.RealtimeCount *= 10
	countResult, err = cardinality.GetRowCountByIndexRanges(sctx.GetPlanCtx(), &statsTbl.HistColl, idxID, getRanges(vals, vals), nil)
	require.NoError(t, err)
	// estimated row count after mock modify on the table, use range to reduce test flakiness
	require.InDelta(t, float64(5400), countResult.Est, float64(1))
}

func TestIndexRangeEstimationWithAppendedHandleColumn(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	h := dom.StatsHandle()

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(id int primary key, a int, b int, c int, index idx_ab(a, b))")
	is := dom.InfoSchema()
	tb, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tb.Meta()

	// Mock only column stats and keep index stats missing, so estimation goes through partial column stats path.
	statsTbl := mockStatsTable(tblInfo, 1000)
	statsTbl.PhysicalID = tblInfo.ID
	statsTbl.Version = 2
	statsTbl.ColAndIdxExistenceMap = statistics.NewColAndIndexExistenceMap(len(tblInfo.Columns), len(tblInfo.Indices))
	colValues, err := generateIntDatum(1, 100)
	require.NoError(t, err)
	for i := range 3 {
		colInfo := tblInfo.Columns[i]
		statsTbl.SetCol(colInfo.ID, &statistics.Column{
			Histogram:         *mockStatsHistogram(colInfo.ID, colValues, 10, types.NewFieldType(mysql.TypeLonglong)),
			Info:              colInfo,
			StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
			StatsVer:          2,
		})
	}
	h.Cache().UpdateStatsCache(statstypes.CacheUpdate{
		Updated: []*statistics.Table{statsTbl},
	})

	// `idx_ab` is non-unique, planner may append handle column to execution ranges.
	// The estimation path should still use ranges aligned with index columns.
	require.NotPanics(t, func() {
		tk.MustQuery("explain format='brief' select * from t use index(idx_ab) where a = 1 and b = 2 and id = 3").
			Check(testkit.Rows(
				`IndexLookUp 1.00 root  `,
				`├─IndexRangeScan(Build) 1.00 cop[tikv] table:t, index:idx_ab(a, b) range:[1 2 3,1 2 3], keep order:false, stats:partial[idx_ab:missing]`,
				`└─TableRowIDScan(Probe) 1.00 cop[tikv] table:t keep order:false, stats:partial[idx_ab:missing]`))
	})
}

// TestIndexRangeEstimationWithTruncatedHandleRange verifies that estimation ranges pruned
// back to the declared index columns keep valid bounds. Truncating the appended handle
// dimensions widens a bound to the whole prefix, so an exclusive bound from a dropped
// dimension must become inclusive (otherwise (5 10, 5 +inf] collapses to the empty (5, 5]
// and estimates ~0 rows), and ranges collapsing to the same prefix must be merged instead
// of each contributing the full prefix row count.
func TestIndexRangeEstimationWithTruncatedHandleRange(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id bigint primary key clustered, a int, key ia(a))")
	vals := make([]string, 0, 100)
	for i := 1; i <= 100; i++ {
		vals = append(vals, fmt.Sprintf("(%d, %d)", i, i%10))
	}
	tk.MustExec("insert into t values " + strings.Join(vals, ","))
	tk.MustExec("analyze table t all columns")

	// Returns the estRows and operator info of the IndexRangeScan in the plan.
	indexScanRow := func(sql string) (estRows, operatorInfo string) {
		rows := tk.MustQuery("explain format='brief' " + sql).Rows()
		for _, row := range rows {
			if strings.Contains(row[0].(string), "IndexRangeScan") {
				return row[1].(string), row[4].(string)
			}
		}
		t.Fatalf("no IndexRangeScan in plan for %q", sql)
		return "", ""
	}

	// Each distinct value of a has 10 rows. The estimate starts from the 10 rows of the
	// a = 5 prefix (index statistics only cover the declared column), is damped by the
	// handle column's selectivity with exponential backoff, and is then aligned upward to
	// stats.RowCount (the Selectivity() result over all predicates) for consistency —
	// without the SelectionFactor penalty that adjustCountAfterAccess would otherwise add.

	// Handle range with an exclusive low bound. Before the exclusion-flag fix the pruned
	// range collapsed to the empty (5, 5] and the consistency penalty produced 12.50.
	// Non-point handle predicates receive no net credit yet: Selectivity() floors the
	// backoff result at 1/NDV of the declared index columns, so the aligned estimate
	// stays at the prefix row count.
	estRows, opInfo := indexScanRow("select * from t use index(ia) where a = 5 and id > 10")
	require.Contains(t, opInfo, "range:(5 10,5 +inf]", "execution range must keep the handle dimension")
	require.Equal(t, "10.00", estRows)

	// Handle range with an exclusive high bound: same shape as above.
	estRows, opInfo = indexScanRow("select * from t use index(ia) where a = 5 and id < 10")
	require.Contains(t, opInfo, "range:[5 -inf,5 10)", "execution range must keep the handle dimension")
	require.Equal(t, "10.00", estRows)

	// Point-bound handle predicates get real credit. The damped estimate
	// 10 * sqrt(sel(id in (11, 22))) = 1.41 aligns to the Selectivity() result of 2.00,
	// instead of the uncredited 10.00 (or 12.50 with the consistency penalty).
	estRows, opInfo = indexScanRow("select * from t use index(ia) where a = 5 and id in (11, 22)")
	require.Contains(t, opInfo, "range:[5 11,5 11], [5 22,5 22]", "execution range must keep the handle dimension")
	require.Equal(t, "2.00", estRows)

	// A point over the index column plus the full handle matches at most one row, because
	// the physical key of a non-unique index ends with the complete handle.
	estRows, opInfo = indexScanRow("select * from t use index(ia) where a = 5 and id = 7")
	require.Contains(t, opInfo, "range:[5 7,5 7]", "execution range must keep the handle dimension")
	require.Equal(t, "1.00", estRows)

	// An unsigned int handle is stored in the index key suffix in signed-encoded order,
	// which wraps at the int64 boundary: values in [MaxInt64+1, MaxUint64] sort before
	// [0, MaxInt64]. fillIndexPath therefore never appends an unsigned handle to the
	// index columns, so unsigned handle predicates must stay out of the index ranges and
	// receive no appended-handle credit: the estimate remains the prefix row count.
	tk.MustExec("create table tu(id bigint unsigned primary key clustered, a int, key ia(a))")
	tk.MustExec("insert into tu values " + strings.Join(vals, ","))
	tk.MustExec("analyze table tu all columns")
	estRows, opInfo = indexScanRow("select * from tu use index(ia) where a = 5 and id in (11, 22)")
	require.Contains(t, opInfo, "range:[5,5]", "unsigned handle must not extend the execution range")
	require.NotContains(t, opInfo, "5 11", "unsigned handle must not extend the execution range")
	require.Equal(t, "10.00", estRows)
	estRows, opInfo = indexScanRow("select * from tu use index(ia) where a = 5 and id > 10")
	require.Contains(t, opInfo, "range:[5,5]", "unsigned handle must not extend the execution range")
	require.Equal(t, "10.00", estRows)
}

// TestIndexRangeEstimationWithPrefixedCommonHandle covers a clustered handle whose leading
// column is a prefixed index column. The handle appended to a non-unique secondary index
// stores that column truncated, so the execution ranges must keep prefix semantics and
// re-check the predicate as a filter. Estimation follows a different route: a tuple
// comparison spanning the index column and the whole handle reaches Selectivity() without
// a filled access path (through the index merge OR path estimation), where the ranges are
// built from the length slice assembled in Selectivity() itself. That slice must hold one
// entry per column of the extended index key; see issue #70532, where the appended handle
// counted as a single column and range building read past the end of the slice.
func TestIndexRangeEstimationWithPrefixedCommonHandle(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(p1 varchar(64), p2 int, c int, primary key(p1(2), p2) clustered, key ic(c))")
	vals := make([]string, 0, 100)
	for i := 1; i <= 100; i++ {
		// Every p1 shares the same 2-character prefix, so the prefix stored in the index
		// key carries no information beyond "some row of this table".
		vals = append(vals, fmt.Sprintf("('pp_%03d', %d, %d)", i, i, i%10))
	}
	tk.MustExec("insert into t values " + strings.Join(vals, ","))
	tk.MustExec("analyze table t all columns")

	// Returns the estRows and operator info of the named operator in the plan.
	planRow := func(sql, operator string) (estRows, operatorInfo string) {
		rows := tk.MustQuery("explain format='brief' " + sql).Rows()
		for _, row := range rows {
			if strings.Contains(row[0].(string), operator) {
				return row[1].(string), row[4].(string)
			}
		}
		t.Fatalf("no %s in plan for %q", operator, sql)
		return "", ""
	}

	// Equality on the prefixed handle column ranges over the stored prefix only, and the
	// full predicate stays as a filter on the table side, where the untruncated value is
	// available.
	sql := "select * from t use index(ic) where c = 5 and p1 = 'pp_055'"
	_, opInfo := planRow(sql, "IndexRangeScan")
	require.Contains(t, opInfo, `range:[5 "pp",5 "pp"]`, "the handle range must use the stored prefix")
	_, opInfo = planRow(sql, "Selection")
	require.Contains(t, opInfo, `eq(test.t.p1, "pp_055")`, "the prefixed predicate must be re-checked")
	tk.MustQuery(sql).Check(testkit.Rows("pp_055 55 5"))

	// The column after the prefixed one is still ranged over: the prefix only widens its
	// own dimension of the key.
	sql = "select * from t use index(ic) where c = 5 and p1 = 'pp_055' and p2 = 55"
	_, opInfo = planRow(sql, "IndexRangeScan")
	require.Contains(t, opInfo, `range:[5 "pp" 55,5 "pp" 55]`, "the handle range must keep the p2 dimension")
	tk.MustQuery(sql).Check(testkit.Rows("pp_055 55 5"))

	// A tuple comparison spanning the index column and the whole handle. Planning this
	// panicked before the length slice was extended per appended column. The estimate is
	// the Selectivity() result over the tuple predicate: the appended dimensions are
	// estimated from the handle columns' own statistics, which hold untruncated values,
	// so the bounds handed to estimation stay untruncated as well.
	sql = "select * from t where (c, p1, p2) > (5, 'pp_055', 55)"
	estRows, _ := planRow(sql, "Selection")
	require.Equal(t, "40.00", estRows)
	require.Len(t, tk.MustQuery(sql).Rows(), 44)

	sql = "select * from t use index(ic) where (c, p1, p2) > (5, 'pp_055', 55)"
	estRows, opInfo = planRow(sql, "IndexRangeScan")
	require.Contains(t, opInfo, `range:[5 "pp",5 +inf], (5,+inf]`, "the handle range must use the stored prefix")
	require.Equal(t, "50.00", estRows)
	require.Len(t, tk.MustQuery(sql).Rows(), 44)
}

func TestDeriveTablePathStatsNoAccessConds(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)

	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int primary key, b int)")
	is := dom.InfoSchema()
	tb, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tb.Meta()

	// Mock the statistics table with a specific RealtimeCount
	expectedRowCount := int64(1000)
	statsTbl := mockStatsTable(tblInfo, expectedRowCount)
	// Set required fields for the stats table
	statsTbl.PhysicalID = tblInfo.ID
	statsTbl.Version = 2
	statsTbl.ColAndIdxExistenceMap = statistics.NewColAndIndexExistenceMap(len(tblInfo.Columns), len(tblInfo.Indices))

	// Set the mock statistics in the stats handle
	h := dom.StatsHandle()
	h.Cache().UpdateStatsCache(statstypes.CacheUpdate{
		Updated: []*statistics.Table{statsTbl},
	})

	// Create a DataSource by building a logical plan for a query with no WHERE conditions
	ctx := context.Background()
	p := parser.New()
	stmt, err := p.ParseOneStmt("select * from t", "", "")
	require.NoError(t, err)

	sctx := testKit.Session()
	ret := &plannercore.PreprocessorReturn{}
	nodeW := resolve.NewNodeW(stmt)
	err = plannercore.Preprocess(ctx, sctx, nodeW, plannercore.WithPreprocessorReturn(ret))
	require.NoError(t, err)

	sctx.GetSessionVars().PlanColumnID.Store(0)
	builder, _ := plannercore.NewPlanBuilder().Init(sctx.GetPlanCtx(), ret.InfoSchema, hint.NewQBHintHandler(nil))
	plan, err := builder.Build(ctx, nodeW)
	require.NoError(t, err)

	// Logical optimize to get the DataSource
	plan, err = plannercore.LogicalOptimizeTest(ctx, rule.FlagCollectPredicateColumnsPoint, plan.(base.LogicalPlan))
	require.NoError(t, err)

	// Find the DataSource in the plan
	var ds *logicalop.DataSource
	stack := []base.LogicalPlan{plan.(base.LogicalPlan)}
	for len(stack) > 0 {
		curr := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if dataSource, ok := curr.(*logicalop.DataSource); ok {
			ds = dataSource
			break
		}
		stack = append(stack, curr.Children()...)
	}
	require.NotNil(t, ds, "DataSource should be found in the plan")

	// Derive stats - this will call deriveTablePathStats internally
	_, _, err = plannercore.RecursiveDeriveStats4Test(ds)
	require.NoError(t, err)

	// Find the table path
	var tablePath *util.AccessPath
	for _, path := range ds.AllPossibleAccessPaths {
		if path.IsTablePath() {
			tablePath = path
			break
		}
	}
	require.NotNil(t, tablePath, "Table path should exist")

	// Verify that CountAfterAccess equals RealtimeCount when there are no access conditions
	// Since the query has no WHERE clause, there are no access conditions, so the optimization
	// should set CountAfterAccess = RealtimeCount
	require.Equal(t, float64(expectedRowCount), tablePath.CountAfterAccess,
		"CountAfterAccess should equal RealtimeCount when there are no access conditions and table is not partitioned")
}

func TestIndexJoinInnerRowCountUpperBound(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	h := dom.StatsHandle()

	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int, b int, index idx(b))")
	err := statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	is := dom.InfoSchema()
	tb, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tb.Meta()

	// Mock the stats:
	// The two columns are the same.
	// From 0 to 499, each value has 1000 rows. Therefore, NDV is 500 and total row count is 500000.
	mockStatsTbl := mockStatsTable(tblInfo, 500000)
	colValues, err := generateIntDatum(1, 500)
	require.NoError(t, err)
	for i := 1; i <= 2; i++ {
		mockStatsTbl.SetCol(int64(i), &statistics.Column{
			Histogram:         *mockStatsHistogram(int64(i), colValues, 1000, types.NewFieldType(mysql.TypeLonglong)),
			Info:              tblInfo.Columns[i-1],
			StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
			StatsVer:          2,
		})
	}
	idxValues := make([]types.Datum, 0, len(colValues))
	sc := stmtctx.NewStmtCtxWithTimeZone(time.UTC)
	for _, colV := range colValues {
		b, err := codec.EncodeKey(sc.TimeZone(), nil, colV)
		require.NoError(t, err)
		idxValues = append(idxValues, types.NewBytesDatum(b))
	}
	mockStatsTbl.SetIdx(1, &statistics.Index{
		Histogram:         *mockStatsHistogram(1, idxValues, 1000, types.NewFieldType(mysql.TypeBlob)),
		Info:              tblInfo.Indices[0],
		StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
		StatsVer:          2,
	})
	generateMapsForMockStatsTbl(mockStatsTbl)
	stat := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	stat.HistColl = mockStatsTbl.HistColl

	var (
		input  []string
		output []struct {
			Query  string
			Result []string
		}
	)

	suiteData := cardinality.GetCardinalitySuiteData()
	suiteData.LoadTestCases(t, &input, &output)
	for i := range input {
		testdata.OnRecord(func() {
			output[i].Query = input[i]
		})
		if !strings.HasPrefix(input[i], "explain") {
			testKit.MustExec(input[i])
			continue
		}
		testdata.OnRecord(func() {
			output[i].Result = testdata.ConvertRowsToStrings(testKit.MustQuery(input[i]).Rows())
		})
		testKit.MustQuery(input[i]).Check(testkit.Rows(output[i].Result...))
	}
}

func TestOrderingIdxSelectivityThreshold(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	h := dom.StatsHandle()
	sc := stmtctx.NewStmtCtxWithTimeZone(time.UTC)

	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int primary key , b int, c int, d int, index ib(b), index ic(c))")
	err := statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	is := dom.InfoSchema()
	tb, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tb.Meta()

	// Mock the stats:
	// total row count 100000
	// column a: PK, from 0 to 100000, NDV 100000
	// column b, c, d: from 0 to 10000, each value has 10 rows, NDV 10000
	// indexes are created on (b), (c) respectively
	mockStatsTbl := mockStatsTable(tblInfo, 100000)
	pkColValues, err := generateIntDatum(1, 100000)
	require.NoError(t, err)
	mockStatsTbl.SetCol(1, &statistics.Column{
		Histogram:         *mockStatsHistogram(1, pkColValues, 1, types.NewFieldType(mysql.TypeLonglong)),
		Info:              tblInfo.Columns[0],
		StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
		StatsVer:          2,
	})
	colValues, err := generateIntDatum(1, 10000)
	require.NoError(t, err)
	idxValues := make([]types.Datum, 0)
	for _, val := range colValues {
		b, err := codec.EncodeKey(sc.TimeZone(), nil, val)
		require.NoError(t, err)
		idxValues = append(idxValues, types.NewBytesDatum(b))
	}

	for i := 2; i <= 4; i++ {
		mockStatsTbl.SetCol(int64(i), &statistics.Column{
			Histogram:         *mockStatsHistogram(int64(i), colValues, 10, types.NewFieldType(mysql.TypeLonglong)),
			Info:              tblInfo.Columns[i-1],
			StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
			StatsVer:          2,
		})
	}
	for i := 1; i <= 2; i++ {
		mockStatsTbl.SetIdx(int64(i), &statistics.Index{
			Histogram:         *mockStatsHistogram(int64(i), idxValues, 10, types.NewFieldType(mysql.TypeBlob)),
			Info:              tblInfo.Indices[i-1],
			StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
			StatsVer:          2,
		})
	}
	generateMapsForMockStatsTbl(mockStatsTbl)
	stat := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	stat.HistColl = mockStatsTbl.HistColl

	var (
		input  []string
		output []struct {
			Query  string
			Result []string
		}
	)

	integrationSuiteData := cardinality.GetCardinalitySuiteData()
	integrationSuiteData.LoadTestCases(t, &input, &output)
	for i := range input {
		testdata.OnRecord(func() {
			output[i].Query = input[i]
		})
		if !strings.HasPrefix(input[i], "explain") {
			testKit.MustExec(input[i])
			continue
		}
		testdata.OnRecord(func() {
			output[i].Result = testdata.ConvertRowsToStrings(testKit.MustQuery(input[i]).Rows())
		})
		testKit.MustQuery(input[i]).Check(testkit.Rows(output[i].Result...))
	}
}

func TestOrderingIdxSelectivityRatio(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	h := dom.StatsHandle()
	sc := stmtctx.NewStmtCtxWithTimeZone(time.UTC)

	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int primary key, b int, c int, index ib(b), index ic(c))")
	err := statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	is := dom.InfoSchema()
	tb, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tb.Meta()

	// Mock the stats:
	// total row count 1000
	// column b, c: from 1 to 1000, NDV 1000
	// indexes are created on (b), (c) respectively
	mockStatsTbl := mockStatsTable(tblInfo, 1000)
	pkColValues, err := generateIntDatum(1, 1000)
	require.NoError(t, err)
	mockStatsTbl.SetCol(1, &statistics.Column{
		Histogram:         *mockStatsHistogram(1, pkColValues, 1, types.NewFieldType(mysql.TypeLonglong)),
		Info:              tblInfo.Columns[0],
		StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
		StatsVer:          2,
	})
	colValues, err := generateIntDatum(1, 1000)
	require.NoError(t, err)
	idxValues := make([]types.Datum, 0)
	for _, val := range colValues {
		b, err := codec.EncodeKey(sc.TimeZone(), nil, val)
		require.NoError(t, err)
		idxValues = append(idxValues, types.NewBytesDatum(b))
	}

	for i := 2; i <= 3; i++ {
		mockStatsTbl.SetCol(int64(i), &statistics.Column{
			Histogram:         *mockStatsHistogram(int64(i), colValues, 1, types.NewFieldType(mysql.TypeLonglong)),
			Info:              tblInfo.Columns[i-1],
			StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
			StatsVer:          2,
		})
	}
	for i := 1; i <= 2; i++ {
		mockStatsTbl.SetIdx(int64(i), &statistics.Index{
			Histogram:         *mockStatsHistogram(int64(i), idxValues, 1, types.NewFieldType(mysql.TypeBlob)),
			Info:              tblInfo.Indices[i-1],
			StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
			StatsVer:          2,
		})
	}
	generateMapsForMockStatsTbl(mockStatsTbl)
	stat := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	stat.HistColl = mockStatsTbl.HistColl

	var (
		input  []string
		output []struct {
			Query  string
			Result []string
		}
	)

	integrationSuiteData := cardinality.GetCardinalitySuiteData()
	integrationSuiteData.LoadTestCases(t, &input, &output)
	for i := range input {
		testdata.OnRecord(func() {
			output[i].Query = input[i]
		})
		if !strings.HasPrefix(input[i], "explain") {
			testKit.MustExec(input[i])
			continue
		}
		testdata.OnRecord(func() {
			output[i].Result = testdata.ConvertRowsToStrings(testKit.MustQuery(input[i]).Rows())
		})
		testKit.MustQuery(input[i]).Check(testkit.Rows(output[i].Result...))
	}
}

func TestOrderingIdxSelectivityRatioForJoin(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)

	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int, b int, c int, index ibc(b, c))")
	testKit.MustExec("insert into t values (1,1,1), (2,2,2), (3,3,3), (4,4,4), (5,5,5), (6,6,6), (7,7,7), (8,8,8), (9,9,9), (10,10,10)")
	testKit.MustExec("insert into t select a,b,c from t")
	testKit.MustExec("analyze table t")
	// Ensure stats are fully loaded into cache to avoid nondeterminism from stale cache.
	require.NoError(t, dom.StatsHandle().Cache().Update(context.Background(), dom.InfoSchema()))

	// Discourage merge join and hash join to encourage index join, and discourage topn to encourage limit.
	testKit.MustExec("set @@session.tidb_opt_merge_join_cost_factor = 1000")
	testKit.MustExec("set @@session.tidb_opt_hash_join_cost_factor = 1000")
	testKit.MustExec("set @@session.tidb_opt_topn_cost_factor = 1000")
	// Disable idx_selectivity_ratio using -1 and 0 - both should have no effect.
	testKit.MustExec("set @@session.tidb_opt_ordering_index_selectivity_ratio = -1")
	rs := testKit.MustQuery("explain format=verbose select t1.* from t t1 use index (ibc) join t t2 on t1.b=t2.b where t2.c=5 order by t1.b limit 2").Rows()
	planCost1, err1 := strconv.ParseFloat(rs[0][2].(string), 64)
	require.Nil(t, err1)
	testKit.MustExec("set @@session.tidb_opt_ordering_index_selectivity_ratio = 0")
	rs = testKit.MustQuery("explain format=verbose select t1.* from t t1 use index (ibc) join t t2 on t1.b=t2.b where t2.c=5 order by t1.b limit 2").Rows()
	planCost2, err2 := strconv.ParseFloat(rs[0][2].(string), 64)
	require.Nil(t, err2)
	require.Equal(t, planCost1, planCost2)
	// Increasing the ratio should increase the cost of index join, so the plan cost should increase.
	testKit.MustExec("set @@session.tidb_opt_ordering_index_selectivity_ratio = 0.5")
	rs = testKit.MustQuery("explain format=verbose select t1.* from t t1 use index (ibc) join t t2 on t1.b=t2.b where t2.c=5 order by t1.b limit 2").Rows()
	planCost3, err3 := strconv.ParseFloat(rs[0][2].(string), 64)
	require.Nil(t, err3)
	require.Less(t, planCost2, planCost3)
	testKit.MustExec("set @@session.tidb_opt_ordering_index_selectivity_ratio = 1")
	rs = testKit.MustQuery("explain format=verbose select t1.* from t t1 use index (ibc) join t t2 on t1.b=t2.b where t2.c=5 order by t1.b limit 2").Rows()
	planCost4, err4 := strconv.ParseFloat(rs[0][2].(string), 64)
	require.Nil(t, err4)
	require.Less(t, planCost3, planCost4)
}

func TestOrderingIdxSelectivityRatioForMergeJoin(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)

	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t1, t2")
	// Use larger tables so that the ExpectedCnt difference from the ordering
	// penalty produces a measurable child-cost change.
	testKit.MustExec("create table t1(a int, b int, c int, index ib(b))")
	testKit.MustExec("create table t2(a int, b int, c int, index ib(b))")
	testKit.MustExec("insert into t1 values (1,1,1), (2,2,2), (3,3,3), (4,4,4), (5,5,5), (6,6,6), (7,7,7), (8,8,8), (9,9,9), (10,10,10)")
	testKit.MustExec("insert into t2 values (1,1,1), (2,2,2), (3,3,3), (4,4,4), (5,5,5), (6,6,6), (7,7,7), (8,8,8), (9,9,9), (10,10,10)")
	// Double the data several times to reach ~320 rows per table.
	for i := 0; i < 5; i++ {
		testKit.MustExec("insert into t1 select a,b,c from t1")
		testKit.MustExec("insert into t2 select a,b,c from t2")
	}
	testKit.MustExec("analyze table t1")
	testKit.MustExec("analyze table t2")
	require.NoError(t, dom.StatsHandle().Cache().Update(context.Background(), dom.InfoSchema()))

	// Force merge join via hint with use-index hints so the plan shape stays
	// stable across ratio values. The ordering index ib(b) matches the
	// ORDER BY, so the cross-estimation path inflates the IndexScan row
	// count when the ratio is positive, increasing the merge-join cost.
	query := "explain format=verbose select /*+ merge_join(t1, t2) */ t1.* from t1 use index(ib) join t2 use index(ib) on t1.b=t2.b where t1.c < t2.c order by t1.b limit 2"

	hasMergeJoin := func(rows [][]any) bool {
		for _, row := range rows {
			if strings.Contains(row[0].(string), "MergeJoin") {
				return true
			}
		}
		return false
	}

	// Disable ordering ratio: -1 and 0 should have the same cost.
	testKit.MustExec("set @@session.tidb_opt_ordering_index_selectivity_ratio = -1")
	rs := testKit.MustQuery(query).Rows()
	require.True(t, hasMergeJoin(rs), "expected MergeJoin with ratio=-1")
	planCost1, err1 := strconv.ParseFloat(rs[0][2].(string), 64)
	require.Nil(t, err1)
	testKit.MustExec("set @@session.tidb_opt_ordering_index_selectivity_ratio = 0")
	rs = testKit.MustQuery(query).Rows()
	require.True(t, hasMergeJoin(rs), "expected MergeJoin with ratio=0")
	planCost2, err2 := strconv.ParseFloat(rs[0][2].(string), 64)
	require.Nil(t, err2)
	require.Equal(t, planCost1, planCost2)

	// Increasing the ratio should increase the cost of merge join.
	testKit.MustExec("set @@session.tidb_opt_ordering_index_selectivity_ratio = 0.5")
	rs = testKit.MustQuery(query).Rows()
	require.True(t, hasMergeJoin(rs), "expected MergeJoin with ratio=0.5")
	planCost3, err3 := strconv.ParseFloat(rs[0][2].(string), 64)
	require.Nil(t, err3)
	require.Less(t, planCost2, planCost3)
	testKit.MustExec("set @@session.tidb_opt_ordering_index_selectivity_ratio = 1")
	rs = testKit.MustQuery(query).Rows()
	require.True(t, hasMergeJoin(rs), "expected MergeJoin with ratio=1")
	planCost4, err4 := strconv.ParseFloat(rs[0][2].(string), 64)
	require.Nil(t, err4)
	require.Less(t, planCost3, planCost4)
}

func TestOrderingIdxSelectivityRatioForApply(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	h := dom.StatsHandle()

	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t1, t2")
	testKit.MustExec("create table t1(a int, b int, c int, index ibc(b, c))")
	testKit.MustExec("create table t2(a int, b int, c int)")
	err := statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	err = statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)

	is := dom.InfoSchema()
	tb1, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t1"))
	require.NoError(t, err)
	tbl1 := tb1.Meta()
	tb2, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t2"))
	require.NoError(t, err)
	tbl2 := tb2.Meta()

	sc := stmtctx.NewStmtCtxWithTimeZone(time.UTC)

	// Mock stats for t1: 1000 rows, 1000 NDV.
	mockStatsTbl1 := mockStatsTable(tbl1, 1000)
	colValues1, err := generateIntDatum(1, 1000)
	require.NoError(t, err)
	idxValues1 := make([]types.Datum, 0, len(colValues1))
	for _, val := range colValues1 {
		b, err := codec.EncodeKey(sc.TimeZone(), nil, val)
		require.NoError(t, err)
		idxValues1 = append(idxValues1, types.NewBytesDatum(b))
	}
	for i, col := range tbl1.Columns {
		mockStatsTbl1.SetCol(col.ID, &statistics.Column{
			Histogram:         *mockStatsHistogram(col.ID, colValues1, 1, types.NewFieldType(mysql.TypeLonglong)),
			Info:              tbl1.Columns[i],
			StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
			StatsVer:          2,
		})
	}
	mockStatsTbl1.SetIdx(tbl1.Indices[0].ID, &statistics.Index{
		Histogram:         *mockStatsHistogram(tbl1.Indices[0].ID, idxValues1, 1, types.NewFieldType(mysql.TypeBlob)),
		Info:              tbl1.Indices[0],
		StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
		StatsVer:          2,
	})
	generateMapsForMockStatsTbl(mockStatsTbl1)
	stat1 := h.GetPhysicalTableStats(tbl1.ID, tbl1)
	stat1.HistColl = mockStatsTbl1.HistColl

	// Mock stats for t2: 1000 rows, 1000 NDV.
	mockStatsTbl2 := mockStatsTable(tbl2, 1000)
	colValues2, err := generateIntDatum(1, 1000)
	require.NoError(t, err)
	for i, col := range tbl2.Columns {
		mockStatsTbl2.SetCol(col.ID, &statistics.Column{
			Histogram:         *mockStatsHistogram(col.ID, colValues2, 1, types.NewFieldType(mysql.TypeLonglong)),
			Info:              tbl2.Columns[i],
			StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
			StatsVer:          2,
		})
	}
	generateMapsForMockStatsTbl(mockStatsTbl2)
	stat2 := h.GetPhysicalTableStats(tbl2.ID, tbl2)
	stat2.HistColl = mockStatsTbl2.HistColl

	// Discourage merge join, hash join, and topn to steer the plan toward Apply + Limit.
	testKit.MustExec("set @@session.tidb_opt_merge_join_cost_factor = 1000")
	testKit.MustExec("set @@session.tidb_opt_hash_join_cost_factor = 1000")
	testKit.MustExec("set @@session.tidb_opt_topn_cost_factor = 1000")

	// Correlated subquery with ORDER BY + LIMIT triggers the Apply plan
	// with the ordering index selectivity ratio affecting cost.
	query := "select * from t1 where exists (select /*+ no_decorrelate() */ 1 from t2 where t2.b = t1.b and t2.c > 1) order by t1.b limit 2"

	// hasApply checks that at least one operator in the plan is an Apply.
	hasApply := func(rows [][]any) bool {
		for _, row := range rows {
			if strings.Contains(row[0].(string), "Apply") {
				return true
			}
		}
		return false
	}

	// Disable idx_selectivity_ratio using -1 and 0 - both should have no effect.
	testKit.MustExec("set @@session.tidb_opt_ordering_index_selectivity_ratio = -1")
	rs := testKit.MustQuery("explain format=verbose " + query).Rows()
	require.True(t, hasApply(rs), "expected Apply in plan")
	planCost1, err1 := strconv.ParseFloat(rs[0][2].(string), 64)
	require.Nil(t, err1)

	testKit.MustExec("set @@session.tidb_opt_ordering_index_selectivity_ratio = 0")
	rs = testKit.MustQuery("explain format=verbose " + query).Rows()
	require.True(t, hasApply(rs), "expected Apply in plan")
	planCost2, err2 := strconv.ParseFloat(rs[0][2].(string), 64)
	require.Nil(t, err2)
	require.Equal(t, planCost1, planCost2)

	// Increasing the ratio should increase the cost of Apply, so the plan cost should increase.
	testKit.MustExec("set @@session.tidb_opt_ordering_index_selectivity_ratio = 0.5")
	rs = testKit.MustQuery("explain format=verbose " + query).Rows()
	require.True(t, hasApply(rs), "expected Apply in plan")
	planCost3, err3 := strconv.ParseFloat(rs[0][2].(string), 64)
	require.Nil(t, err3)
	require.Less(t, planCost2, planCost3)

	testKit.MustExec("set @@session.tidb_opt_ordering_index_selectivity_ratio = 1")
	rs = testKit.MustQuery("explain format=verbose " + query).Rows()
	require.True(t, hasApply(rs), "expected Apply in plan")
	planCost4, err4 := strconv.ParseFloat(rs[0][2].(string), 64)
	require.Nil(t, err4)
	require.Less(t, planCost3, planCost4)
}

func TestCrossValidationSelectivity(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	h := dom.StatsHandle()
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("set @@tidb_analyze_version = 2")
	tk.MustExec("create table t (a int, b int, c int, primary key (a, b) clustered)")
	err := statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	tk.MustExec("insert into t values (1,2,3), (1,4,5)")
	tk.MustExec("flush stats_delta *.*")
	tk.MustExec("analyze table t")
	// Ensure stats are fully loaded into cache to avoid nondeterminism from stale cache.
	require.NoError(t, h.Cache().Update(context.Background(), dom.InfoSchema()))
	tk.MustQuery("explain format = 'brief' select * from t where a = 1 and b > 0 and b < 1000 and c > 1000").Check(testkit.Rows(
		"TableReader 1.00 root  data:Selection",
		"└─Selection 1.00 cop[tikv]  gt(test.t.c, 1000)",
		"  └─TableRangeScan 2.00 cop[tikv] table:t range:(1 0,1 1000), keep order:false"))
}

func TestIgnoreRealtimeStats(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int, b int)")
	h := dom.StatsHandle()
	err := statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)

	// 1. Insert 11 rows of data without ANALYZE.
	testKit.MustExec("insert into t values(1,1),(1,2),(1,3),(1,4),(1,5),(2,1),(2,2),(2,3),(2,4),(2,5),(3,1)")
	testKit.MustExec("flush stats_delta *.*")
	require.Nil(t, h.Cache().Update(context.Background(), dom.InfoSchema()))

	// 1-1. use real-time stats.
	// From the real-time stats, we are able to know the total count is 11.
	testKit.MustExec("set @@tidb_opt_objective = 'moderate'")
	testKit.MustQuery("explain format = 'brief' select * from t where a = 1 and b > 2").Check(testkit.Rows(
		"TableReader 1.00 root  data:Selection",
		"└─Selection 1.00 cop[tikv]  eq(test.t.a, 1), gt(test.t.b, 2)",
		"  └─TableFullScan 11.00 cop[tikv] table:t keep order:false, stats:pseudo",
	))

	// 1-2. ignore real-time stats.
	// Use pseudo stats table. The total row count is 10000.
	testKit.MustExec("set @@tidb_opt_objective = 'determinate'")
	testKit.MustQuery("explain format = 'brief' select * from t where a = 1 and b > 2").Check(testkit.Rows(
		"TableReader 3.33 root  data:Selection",
		"└─Selection 3.33 cop[tikv]  eq(test.t.a, 1), gt(test.t.b, 2)",
		"  └─TableFullScan 10000.00 cop[tikv] table:t keep order:false, stats:pseudo",
	))

	// 2. After ANALYZE.
	testKit.MustExec("analyze table t all columns with 1 samplerate")
	require.Nil(t, h.Cache().Update(context.Background(), dom.InfoSchema()))

	// The execution plans are the same no matter we ignore the real-time stats or not.
	analyzedPlan := []string{
		"TableReader 2.73 root  data:Selection",
		"└─Selection 2.73 cop[tikv]  eq(test.t.a, 1), gt(test.t.b, 2)",
		"  └─TableFullScan 11.00 cop[tikv] table:t keep order:false",
	}
	testKit.MustExec("set @@tidb_opt_objective = 'moderate'")
	testKit.MustQuery("explain format = 'brief' select * from t where a = 1 and b > 2").Check(testkit.Rows(analyzedPlan...))
	testKit.MustExec("set @@tidb_opt_objective = 'determinate'")
	testKit.MustQuery("explain format = 'brief' select * from t where a = 1 and b > 2").Check(testkit.Rows(analyzedPlan...))

	// 3. Insert another 4 rows of data.
	testKit.MustExec("insert into t values(3,2),(3,3),(3,4),(3,5)")
	testKit.MustExec("flush stats_delta *.*")
	require.Nil(t, h.Cache().Update(context.Background(), dom.InfoSchema()))

	// 3-1. use real-time stats.
	// From the real-time stats, we are able to know the total count is 15.
	// Selectivity is not changed: 15 * (2.73 / 11) = 3.72
	testKit.MustExec("set @@tidb_opt_objective = 'moderate'")
	testKit.MustQuery("explain format = 'brief' select * from t where a = 1 and b > 2").Check(testkit.Rows(
		"TableReader 3.72 root  data:Selection",
		"└─Selection 3.72 cop[tikv]  eq(test.t.a, 1), gt(test.t.b, 2)",
		"  └─TableFullScan 15.00 cop[tikv] table:t keep order:false",
	))

	// 3-2. ignore real-time stats.
	// The execution plan is the same as case 2.
	testKit.MustExec("set @@tidb_opt_objective = 'determinate'")
	testKit.MustQuery("explain format = 'brief' select * from t where a = 1 and b > 2").Check(testkit.Rows(analyzedPlan...))
}

func TestSubsetIdxCardinality(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)

	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int, b int, c int, index iabc(a, b, c))")
	// Insert enough rows with differing cardinalities to test subset vs full index cardinality estimate.
	// Result of a 2 column match should produce more rows than 3 column match.
	testKit.MustExec("insert into t values (1, 1, 1), (1, 1, 1), (2, 1, 1), (2, 1, 1), (3, 1, 1), (3, 1, 1), (4, 1, 1), (4, 1, 1), (5, 1, 1), (5, 1, 1)")
	testKit.MustExec("insert into t select a + 5, a, a from t")
	for i := 1; i < 3; i++ {
		testKit.MustExec(fmt.Sprintf("insert into t select a + 10 + %v, b + 1, c from t", i))
	}
	for range 3 {
		testKit.MustExec("insert into t select a, b, c from t")
	}
	testKit.MustExec("insert into t select a, b + 10, c from t")
	testKit.MustExec("flush stats_delta *.*")
	testKit.MustExec(`analyze table t`)
	h := dom.StatsHandle()

	var (
		input  []string
		output []struct {
			Query  string
			Result []string
		}
	)
	integrationSuiteData := cardinality.GetCardinalitySuiteData()
	integrationSuiteData.LoadTestCases(t, &input, &output)
	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	hasAsyncLoadForTable := func() bool {
		for _, item := range asyncload.AsyncLoadHistogramNeededItems.AllItems() {
			if item.TableItemID.TableID == tblInfo.ID {
				return true
			}
		}
		return false
	}
	// Use a predicate query that queues async stats loads for this table before checking recorded plans.
	testKit.MustExec("set @@session.tidb_stats_load_sync_wait = 0")
	testKit.MustExec("explain format = 'brief' select a, b from t where a = 1 and b = 1 and c = 1")
	require.True(t, hasAsyncLoadForTable())
	require.NoError(t, h.Storage().LoadNeededHistograms(dom.InfoSchema()))
	stat := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	require.True(t, stat.GetCol(tblInfo.Columns[0].ID).IsFullLoad())
	require.True(t, stat.GetCol(tblInfo.Columns[1].ID).IsFullLoad())
	require.True(t, stat.GetCol(tblInfo.Columns[2].ID).IsFullLoad())
	require.True(t, stat.GetIdx(tblInfo.Indices[0].ID).IsFullLoad())
	require.False(t, hasAsyncLoadForTable())
	for i := range input {
		testdata.OnRecord(func() {
			output[i].Query = input[i]
		})
		if !strings.HasPrefix(input[i], "explain") {
			testKit.MustExec(input[i])
			continue
		}
		testdata.OnRecord(func() {
			output[i].Result = testdata.ConvertRowsToStrings(testKit.MustQuery(input[i]).Rows())
		})
		testKit.MustQuery(input[i]).Check(testkit.Rows(output[i].Result...))
	}
}

func TestBuiltinInEstWithoutStats(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	h := dom.StatsHandle()

	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b int)")
	err := statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	tk.MustExec("insert into t values(1,1), (2,2), (3,3), (4,4), (5,5), (6,6), (7,7), (8,8), (9,9), (10,10)")
	tk.MustExec("flush stats_delta *.*")
	is := dom.InfoSchema()
	require.NoError(t, h.Cache().Update(context.Background(), is))
	expectedA := testkit.Rows(
		"TableReader 1.00 root  data:Selection",
		"└─Selection 1.00 cop[tikv]  in(test.t.a, 1, 2, 3, 4, 5, 6, 7, 8)",
		"  └─TableFullScan 10.00 cop[tikv] table:t keep order:false, stats:pseudo",
	)
	expectedB := testkit.Rows(
		"TableReader 1.00 root  data:Selection",
		"└─Selection 1.00 cop[tikv]  in(test.t.b, 1, 2, 3, 4, 5, 6, 7, 8)",
		"  └─TableFullScan 10.00 cop[tikv] table:t keep order:false, stats:pseudo",
	)
	tk.MustQuery("explain format='brief' select * from t where a in (1, 2, 3, 4, 5, 6, 7, 8)").Check(expectedA)
	// try again with other column
	tk.MustQuery("explain format='brief' select * from t where b in (1, 2, 3, 4, 5, 6, 7, 8)").Check(expectedB)

	h.ClearForTest()
	require.NoError(t, h.InitStatsLite(context.Background(), is))
	tk.MustQuery("explain format='brief' select * from t where a in (1, 2, 3, 4, 5, 6, 7, 8)").Check(expectedA)
	tk.MustQuery("explain format='brief' select * from t where b in (1, 2, 3, 4, 5, 6, 7, 8)").Check(expectedB)

	h.ClearForTest()
	require.NoError(t, h.InitStats(context.Background(), is))
	tk.MustQuery("explain format='brief' select * from t where a in (1, 2, 3, 4, 5, 6, 7, 8)").Check(expectedA)
	tk.MustQuery("explain format='brief' select * from t where b in (1, 2, 3, 4, 5, 6, 7, 8)").Check(expectedB)
	require.NoError(t, h.Cache().Update(context.Background(), is))
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	statsTbl, found := h.Cache().Get(tbl.Meta().ID)
	require.True(t, found)
	require.False(t, statsTbl.ColAndIdxExistenceMap.IsEmpty())
	for _, col := range tbl.Cols() {
		require.False(t, statsTbl.ColAndIdxExistenceMap.HasAnalyzed(col.ID, false))
	}
}

func TestRiskEqSkewRatio(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)

	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int, index idx(a))")
	is := dom.InfoSchema()
	tb, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tb.Meta()

	// Insert enough rows to produce a single skewed value.
	testKit.MustExec("insert into t values (1), (1), (1), (1), (2), (2), (3), (4), (5)")
	// Do not collect topn to ensure that test will not find value in topn.
	testKit.MustExec(`analyze table t with 0 topn`)
	h := dom.StatsHandle()
	testKit.MustExec("flush stats_delta *.*")

	sctx := testKit.Session()
	idxID := tblInfo.Indices[0].ID
	statsTbl := h.GetPhysicalTableStats(tb.Meta().ID, tb.Meta())
	// Search for the value "6" which will not be found in the histogram buckets, and since
	// there are NO topN values - the value will be considered skewed based upon skew ratio.
	testKit.MustExec("set @@session.tidb_opt_risk_eq_skew_ratio = 0")
	countResult, err := cardinality.GetRowCountByIndexRanges(sctx.GetPlanCtx(), &statsTbl.HistColl, idxID, getRange(6, 6), nil)
	require.NoError(t, err)
	testKit.MustExec("set @@session.tidb_opt_risk_eq_skew_ratio = 0.5")
	countResult2, err2 := cardinality.GetRowCountByIndexRanges(sctx.GetPlanCtx(), &statsTbl.HistColl, idxID, getRange(6, 6), nil)
	require.NoError(t, err2)
	// Result of count2 should be larger than count because the risk ratio is higher
	require.Less(t, countResult.Est, countResult2.Est)
	testKit.MustExec("set @@session.tidb_opt_risk_eq_skew_ratio = 1")
	countResult3, err3 := cardinality.GetRowCountByIndexRanges(sctx.GetPlanCtx(), &statsTbl.HistColl, idxID, getRange(6, 6), nil)
	require.NoError(t, err3)
	// Result of count3 should be larger because the risk ratio is higher
	require.Less(t, countResult2.Est, countResult3.Est)
	// reset skew ratio to 0
	testKit.MustExec("set @@session.tidb_opt_risk_eq_skew_ratio = 0")
	// Collect 1 topn to ensure that test will not find value in topn.
	// With 1 value in topN - value 6 will only be considered skewed within the remaining values.
	testKit.MustExec(`analyze table t with 1 topn`)
	testKit.MustExec("flush stats_delta *.*")
	// Rerun tests with 1 value in the TopN
	statsTbl = h.GetPhysicalTableStats(tb.Meta().ID, tb.Meta())
	countResult, err = cardinality.GetRowCountByIndexRanges(sctx.GetPlanCtx(), &statsTbl.HistColl, idxID, getRange(6, 6), nil)
	require.NoError(t, err)
	testKit.MustExec("set @@session.tidb_opt_risk_eq_skew_ratio = 0.5")
	countResult2, err2 = cardinality.GetRowCountByIndexRanges(sctx.GetPlanCtx(), &statsTbl.HistColl, idxID, getRange(6, 6), nil)
	require.NoError(t, err2)
	// Result of count2 should be larger than count because the risk ratio is higher
	require.Less(t, countResult.Est, countResult2.Est)
	testKit.MustExec("set @@session.tidb_opt_risk_eq_skew_ratio = 1")
	countResult3, err3 = cardinality.GetRowCountByIndexRanges(sctx.GetPlanCtx(), &statsTbl.HistColl, idxID, getRange(6, 6), nil)
	require.NoError(t, err3)
	// Result of count3 should be larger than count because the risk ratio is higher
	require.Less(t, countResult2.Est, countResult3.Est)
	// Repeat the prior test by setting the global variable instead of the session variable. This should have no effect.
	testKit.MustExec("set @@global.tidb_opt_risk_eq_skew_ratio = 0.5")
	countResult4, err4 := cardinality.GetRowCountByIndexRanges(sctx.GetPlanCtx(), &statsTbl.HistColl, idxID, getRange(6, 6), nil)
	require.NoError(t, err4)
	require.Less(t, countResult2.Est, countResult4.Est)
	// Repeat the prior test by setting the session variable to the default. Count4 should inherit the global
	// variable and be less than count3.
	testKit.MustExec("set @@session.tidb_opt_risk_eq_skew_ratio = default")
	countResult4, err4 = cardinality.GetRowCountByIndexRanges(sctx.GetPlanCtx(), &statsTbl.HistColl, idxID, getRange(6, 6), nil)
	require.NoError(t, err4)
	require.Less(t, countResult4.Est, countResult3.Est)
	// Reset global variable to default.
	testKit.MustExec("set @@global.tidb_opt_risk_eq_skew_ratio = default")
}

func TestRiskRangeSkewRatioWithinBucket(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)

	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int, index idx(a))")
	is := dom.InfoSchema()
	tb, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tb.Meta()

	// Insert enough rows to produce skewed distribution.
	testKit.MustExec("insert into t values (1), (1), (1), (1), (2), (2), (3), (4), (5), (5)")
	// Do not collect topn and only collect 1 bucket to ensure later queries will be within a bucket.
	testKit.MustExec(`analyze table t with 0 topn, 1 buckets`)
	h := dom.StatsHandle()
	testKit.MustExec("flush stats_delta *.*")

	sctx := testKit.Session()
	idxID := tblInfo.Indices[0].ID
	statsTbl := h.GetPhysicalTableStats(tb.Meta().ID, tb.Meta())
	// Search for the range from 2 to 3, since there is only one bucket it will be a query within
	// a bucket.
	testKit.MustExec("set @@session.tidb_opt_risk_range_skew_ratio = 0")
	countResult, err := cardinality.GetRowCountByIndexRanges(sctx.GetPlanCtx(), &statsTbl.HistColl, idxID, getRange(2, 3), nil)
	require.NoError(t, err)
	testKit.MustExec("set @@session.tidb_opt_risk_range_skew_ratio = 0.5")
	countResult2, err2 := cardinality.GetRowCountByIndexRanges(sctx.GetPlanCtx(), &statsTbl.HistColl, idxID, getRange(2, 3), nil)
	require.NoError(t, err2)
	// Result of count2 should be larger than count because the risk ratio is higher
	require.Less(t, countResult.Est, countResult2.Est)
	testKit.MustExec("set @@session.tidb_opt_risk_range_skew_ratio = 1")
	countResult3, err3 := cardinality.GetRowCountByIndexRanges(sctx.GetPlanCtx(), &statsTbl.HistColl, idxID, getRange(2, 3), nil)
	require.NoError(t, err3)
	// Result of count3 should be larger because the risk ratio is higher
	require.Less(t, countResult2.Est, countResult3.Est)
	// Repeat the prior test by setting the global variable instead of the session variable. This should have no effect.
	testKit.MustExec("set @@global.tidb_opt_risk_range_skew_ratio = 0.5")
	countResult4, err4 := cardinality.GetRowCountByIndexRanges(sctx.GetPlanCtx(), &statsTbl.HistColl, idxID, getRange(2, 3), nil)
	require.NoError(t, err4)
	require.Less(t, countResult2.Est, countResult4.Est)
	// Repeat the prior test by setting the session variable to the default. Count4 should inherit the global
	// variable and be less than count3.
	testKit.MustExec("set @@session.tidb_opt_risk_range_skew_ratio = default")
	countResult4, err4 = cardinality.GetRowCountByIndexRanges(sctx.GetPlanCtx(), &statsTbl.HistColl, idxID, getRange(2, 3), nil)
	require.NoError(t, err4)
	require.Less(t, countResult4.Est, countResult3.Est)
	// Reset global variable to default.
	testKit.MustExec("set @@global.tidb_opt_risk_range_skew_ratio = default")
}

func TestRiskRangeSkewRatioOutOfRange(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int, key idx(a))")
	testKit.MustExec("set @@tidb_analyze_version=2")
	testKit.MustExec("set @@global.tidb_enable_auto_analyze='OFF'")
	for i := 1; i <= 10; i++ {
		testKit.MustExec(fmt.Sprintf("insert into t values (%d)", i))
		testKit.MustExec(fmt.Sprintf("insert into t values (%d)", i))
		testKit.MustExec(fmt.Sprintf("insert into t values (%d)", i))
		testKit.MustExec(fmt.Sprintf("insert into t values (%d)", i))
		testKit.MustExec(fmt.Sprintf("insert into t values (%d)", i))
		testKit.MustExec(fmt.Sprintf("insert into t select a from t where a = %d", i))
	}
	// Ensure that there are values in the histogram buckets
	testKit.MustExec("analyze table t with 0 topn")
	h := dom.StatsHandle()
	testKit.MustExec("flush stats_delta *.*")

	table, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	statsTbl := h.GetPhysicalTableStats(table.Meta().ID, table.Meta())
	sctx := testKit.Session()
	col := statsTbl.GetCol(table.Meta().Columns[0].ID)

	// Increase RealTimeCount and ModifyCount to simulate changes to dataset
	RealTimeCount := statsTbl.RealtimeCount * 10
	ModifyCount := RealTimeCount * 2

	// Search for range outside of histogram buckets
	testEst, _ := getColumnRowCount(sctx.GetPlanCtx(), col, getRange(12, 15), int64(0), int64(0), false)
	test := testEst.Est
	testKit.MustExec("set @@session.tidb_opt_risk_range_skew_ratio = 0")
	countEst, err := getColumnRowCount(sctx.GetPlanCtx(), col, getRange(12, 15), RealTimeCount, ModifyCount, false)
	count := countEst.Est
	require.NoError(t, err)
	require.Less(t, test, count)
	testKit.MustExec("set @@session.tidb_opt_risk_range_skew_ratio = 0.5")
	countEst2, err2 := getColumnRowCount(sctx.GetPlanCtx(), col, getRange(12, 15), RealTimeCount, ModifyCount, false)
	count2 := countEst2.Est
	require.NoError(t, err2)
	// Result of count2 should be larger than count because the risk ratio is higher
	require.Less(t, count, count2)
	testKit.MustExec("set @@session.tidb_opt_risk_range_skew_ratio = 1")
	countEst3, err3 := getColumnRowCount(sctx.GetPlanCtx(), col, getRange(12, 15), RealTimeCount, ModifyCount, false)
	count3 := countEst3.Est
	require.NoError(t, err3)
	// Result of count3 should be larger because the risk ratio is higher
	require.Less(t, count2, count3)
}

// TestOutOfRangeGeVsBetween tests two out-of-range queries: col >= 100 and col BETWEEN 100 AND 102.
// Histogram has values 1-100 so the right uncertainty band (histR, boundR) is (100, 199).
// [100, 102] overlaps that band (bounded gets a fraction); [100, MaxInt64] is unbounded and gets the full band.
// Uses mock statistics only (no store/table/analyze). We verify:
// 1. MaxEst for "col >= 100" is strictly larger than MaxEst for "col BETWEEN 100 AND 102".
// 2. For every skewRatio, Est for "col >= 100" is strictly larger than Est for "col BETWEEN 100 AND 102".
func TestOutOfRangeGeVsBetween(t *testing.T) {
	tblInfo := &model.TableInfo{
		ID:    1,
		Name:  ast.NewCIStr("t"),
		State: model.StatePublic,
		Columns: []*model.ColumnInfo{
			{
				ID:        1,
				Name:      ast.NewCIStr("a"),
				Offset:    0,
				FieldType: *types.NewFieldType(mysql.TypeLonglong),
				State:     model.StatePublic,
			},
		},
		Indices: []*model.IndexInfo{
			{
				ID:    1,
				Name:  ast.NewCIStr("idx"),
				Table: ast.NewCIStr("t"),
				Columns: []*model.IndexColumn{
					{Name: ast.NewCIStr("a"), Offset: 0, Length: -1},
				},
				State: model.StatePublic,
			},
		},
	}

	// Histogram 1-100 so boundR = 199; [100, 102] overlaps (100, 199), unbounded [100, MaxInt64] gets full band.
	rowCount := int64(100)
	statsTbl := mockStatsTable(tblInfo, rowCount)

	colValues, err := generateIntDatum(1, 100)
	require.NoError(t, err)
	for i := range colValues {
		colValues[i].SetInt64(int64(i) + 1)
	}
	col := &statistics.Column{
		Histogram:         *mockStatsHistogram(1, colValues, 1, types.NewFieldType(mysql.TypeLonglong)),
		Info:              tblInfo.Columns[0],
		StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
		StatsVer:          2,
	}
	statsTbl.SetCol(1, col)

	sctx := mock.NewContext()
	realtimeCount := rowCount * 10
	modifyCount := realtimeCount * 2

	rangeGe100 := getRange(100, math.MaxInt64)
	rangeBetween100102 := getRange(100, 102)

	sctx.GetSessionVars().RiskRangeSkewRatio = 0.5
	est1, err := getColumnRowCount(sctx, col, rangeGe100, realtimeCount, modifyCount, false)
	require.NoError(t, err)
	est2, err := getColumnRowCount(sctx, col, rangeBetween100102, realtimeCount, modifyCount, false)
	require.NoError(t, err)

	t.Logf("col >= 100 (unbounded): Est=%.2f MinEst=%.2f MaxEst=%.2f", est1.Est, est1.MinEst, est1.MaxEst)
	t.Logf("col BETWEEN 100 AND 102 (bounded): Est=%.2f MinEst=%.2f MaxEst=%.2f", est2.Est, est2.MinEst, est2.MaxEst)

	for _, ratio := range []float64{0, 0.3, 0.5, 0.7, 1} {
		sctx.GetSessionVars().RiskRangeSkewRatio = ratio
		e1, err := getColumnRowCount(sctx, col, rangeGe100, realtimeCount, modifyCount, false)
		require.NoError(t, err)
		e2, err := getColumnRowCount(sctx, col, rangeBetween100102, realtimeCount, modifyCount, false)
		require.NoError(t, err)
		t.Logf("skew_ratio=%.1f: col >= 100 Est=%.2f MinEst=%.2f MaxEst=%.2f | BETWEEN 100 AND 102 Est=%.2f MinEst=%.2f MaxEst=%.2f",
			ratio, e1.Est, e1.MinEst, e1.MaxEst, e2.Est, e2.MinEst, e2.MaxEst)
		require.Greaterf(t, e1.Est, e2.Est,
			"skew_ratio=%v: Est for col >= 100 (%v) must be larger than Est for col BETWEEN 100 AND 102 (%v)",
			ratio, e1.Est, e2.Est)
	}
	require.Greaterf(t, est1.MaxEst, est2.MaxEst,
		"MaxEst for col >= 100 (%v) must be larger than MaxEst for col BETWEEN 100 AND 102 (%v)",
		est1.MaxEst, est2.MaxEst)
}

func TestLastBucketEndValueHeuristic(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a int, index idx(a))")
	testKit.MustExec("set @@tidb_analyze_version=2")
	testKit.MustExec("set @@global.tidb_enable_auto_analyze='OFF'")

	// Insert initial data with a clear distribution
	// Values 1-10 each appear 100 times (1000 rows)
	// Value 11 appears only once (to be in last bucket with low count)
	for i := 1; i <= 10; i++ {
		for j := 0; j < 100; j++ {
			testKit.MustExec(fmt.Sprintf("insert into t values (%d)", i))
		}
	}
	testKit.MustExec("insert into t values (11)")

	// Flush any pending deltas before ANALYZE
	h := dom.StatsHandle()
	testKit.MustExec("flush stats_delta *.*")
	require.NoError(t, h.Cache().Update(context.Background(), dom.InfoSchema()))

	testKit.MustExec("analyze table t with 5 buckets, 0 topn")

	table, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	statsTbl := h.GetPhysicalTableStats(table.Meta().ID, table.Meta())
	sctx := testKit.Session()
	col := statsTbl.GetCol(table.Meta().Columns[0].ID)

	// Get baseline estimation for value 11 which should be 1
	baselineCountEst, err := getColumnRowCount(sctx.GetPlanCtx(), col, getRange(11, 11), statsTbl.RealtimeCount, statsTbl.ModifyCount, false)
	baselineCount := baselineCountEst.Est
	require.NoError(t, err)
	require.Equal(t, baselineCount, float64(1))

	// Test Case 1: Insufficient new rows (should NOT trigger heuristic)
	// avgBucketSize = 1001/10 = 100.1, threshold = 100.1 * 0.5 = 50.05
	// So 10 new rows should be insufficient
	for i := 0; i < 10; i++ {
		testKit.MustExec("insert into t values (11)")
	}

	testKit.MustExec("flush stats_delta *.*")
	require.NoError(t, h.Cache().Update(context.Background(), dom.InfoSchema()))

	statsTbl = h.GetPhysicalTableStats(table.Meta().ID, table.Meta())
	col = statsTbl.GetCol(table.Meta().Columns[0].ID)

	insufficientCountEst, err := getColumnRowCount(sctx.GetPlanCtx(), col, getRange(11, 11), statsTbl.RealtimeCount, statsTbl.ModifyCount, false)
	insufficientCount := insufficientCountEst.Est
	require.NoError(t, err)

	// Should be close to baseline since heuristic didn't trigger
	require.InDelta(t, baselineCount, insufficientCount, baselineCount*0.5,
		"Count should be similar when insufficient new rows are added")

	// Test Case 2: Sufficient new rows (should trigger heuristic)
	// Insert more rows to reach threshold (need 50+ total new rows)
	for i := 0; i < 90; i++ { // 10 + 90 = 100 total
		testKit.MustExec("insert into t values (11)")
	}

	testKit.MustExec("flush stats_delta *.*")
	require.NoError(t, h.Cache().Update(context.Background(), dom.InfoSchema()))

	statsTbl = h.GetPhysicalTableStats(table.Meta().ID, table.Meta())
	col = statsTbl.GetCol(table.Meta().Columns[0].ID)

	enhancedCountEst, err := getColumnRowCount(sctx.GetPlanCtx(), col, getRange(11, 11), statsTbl.RealtimeCount, statsTbl.ModifyCount, false)
	enhancedCount := enhancedCountEst.Est
	require.NoError(t, err)

	// Should be much higher due to heuristic
	require.InDelta(t, 100.09, enhancedCount, 0.1, "Enhanced count should be approximately 100.09")

	// Verify other end values don't trigger heuristic
	otherCountEst, err := getColumnRowCount(sctx.GetPlanCtx(), col, getRange(3, 3), statsTbl.RealtimeCount, statsTbl.ModifyCount, false)
	otherCount := otherCountEst.Est
	require.NoError(t, err)
	require.InDelta(t, 109.99, otherCount, 0.1, "Other value count should be approximately 109.99")

	// Test index estimation as well
	idx := statsTbl.GetIdx(table.Meta().Indices[0].ID)
	if idx != nil {
		idxEnhancedCount, err := cardinality.GetRowCountByIndexRanges(sctx.GetPlanCtx(), &statsTbl.HistColl, table.Meta().Indices[0].ID, getRange(11, 11), nil)
		require.NoError(t, err)
		require.InDelta(t, 100.09, idxEnhancedCount.Est, 0.1, "Index enhanced count should be approximately 100.09")

		idxOtherCount, err := cardinality.GetRowCountByIndexRanges(sctx.GetPlanCtx(), &statsTbl.HistColl, table.Meta().Indices[0].ID, getRange(3, 3), nil)
		require.NoError(t, err)
		require.InDelta(t, 109.99, idxOtherCount.Est, 0.1, "Index other count should be approximately 109.99")
	}
}

func TestIssue64137(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	h := dom.StatsHandle()
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`use test`)
	tk.MustExec(`create table t (a int, key(a))`)
	tk.MustExec(`set @@cte_max_recursion_depth=10000`)
	tk.MustExec(`insert into t select * from (with recursive cte as (
        select 1 as a, 1 as num union all
        select 1 as a, num+1 as num from cte where num < 10000
    ) select a from cte) tt;`) // insert 10000 rows with a=1
	tk.MustExec("flush stats_delta *.*")
	tk.MustQuery(`select count(1) from t`).Check(testkit.Rows("10000"))
	tk.MustExec(`analyze table t`)
	tk.MustQuery(`show stats_topn where is_index=1`).Check(testkit.Rows("test t  a 1 1 10000")) // 1 topN value with count 10000
	tk.MustExec(`insert into t select * from t limit 2000`)                                     // insert 2000 rows with a=1
	tk.MustExec("flush stats_delta *.*")
	h.Cache().Update(context.Background(), dom.InfoSchema())
	statsMeta := tk.MustQuery(`show stats_meta`).Rows()[0]
	require.Equal(t, statsMeta[4], "2000")  // modify_count = 2000
	require.Equal(t, statsMeta[5], "12000") // row_count = 10000+2000

	tk.MustQuery(`explain format = 'brief' select * from t where a=99999999`).Check(testkit.Rows(
		`IndexReader 24.00 root  index:IndexRangeScan`, // out-of-range est for small NDV, result should close to zero
		`└─IndexRangeScan 24.00 cop[tikv] table:t, index:a(a) range:[99999999,99999999], keep order:false`))
	tk.MustQuery(`explain format = 'brief' select * from t where a=1`).Check(testkit.Rows(
		`IndexReader 12000.00 root  index:IndexRangeScan`, // in-range est for small NDV
		`└─IndexRangeScan 12000.00 cop[tikv] table:t, index:a(a) range:[1,1], keep order:false`))
}

func TestUninitializedStats(t *testing.T) {
	store, _ := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_auto_analyze = 'OFF';")

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("set names utf8mb4;")
	tk.MustExec("create table t1(id int, c1 int, c2 varchar(100), primary key(id), key idx_expr ((cast(json_unquote(json_extract(`c2`, _utf8mb4'$.location_id')) as char(255)) collate utf8mb4_bin)));")
	tk.MustExec(`insert into t1 values(1, 1, '{"foo": "bar"}'), (2, 1, '{"foo": "bar"}');`)
	tk.MustExec("analyze table t1;")
	// Trigger load stats of idx_expr.
	tk.MustQuery("explain analyze format = 'brief' select /*+ use_index(t1, idx_expr) */ * from t1 where (cast(json_unquote(json_extract(`c2`, _utf8mb4'$.location_id')) as char(255)) collate utf8mb4_bin) > '100'  and c2 > 'abc';")
	tk.MustQuery("show stats_histograms").CheckNotContain("allEvicted")
	tk.MustQuery("explain analyze format = 'brief' select /*+ use_index(t1, idx_expr) */ * from t1 where (cast(json_unquote(json_extract(`c2`, _utf8mb4'$.location_id')) as char(255)) collate utf8mb4_bin) > '100'  and c2 > 'abc';").CheckNotContain("unInitialized")
}

// TestEqualEstimateOnZeroRepeatBucketUpper covers equality estimation on a
// bucket upper that carries no point frequency. Merged global histograms
// produce such buckets when an upper falls on a merge cut, and the sampled
// builder produces them when the estimated NDV exceeds the histogram's row
// count. A bucket upper is a value observed in the data, so a zero Repeat
// means "not recorded" rather than "no rows", and the estimate must fall
// back to the uniform average instead of reporting an exact zero.
func TestEqualEstimateOnZeroRepeatBucketUpper(t *testing.T) {
	tp := types.NewFieldType(mysql.TypeLonglong)
	colInfo := &model.ColumnInfo{ID: 1, FieldType: *tp}
	// 200 rows over an NDV of 100, so the uniform average is 2 per value.
	hg := statistics.NewHistogram(colInfo.ID, 100, 0, 0, tp, 2, 0)
	lo1, up1 := types.NewIntDatum(1), types.NewIntDatum(50)
	lo2, up2 := types.NewIntDatum(51), types.NewIntDatum(100)
	hg.AppendBucket(&lo1, &up1, 100, 0) // no frequency recorded for 50
	hg.AppendBucket(&lo2, &up2, 200, 5) // 100 was observed 5 times
	col := &statistics.Column{
		Histogram:         *hg,
		Info:              colInfo,
		StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
		StatsVer:          2,
	}
	sctx := mock.NewContext()

	est, err := getColumnRowCount(sctx, col, getRange(50, 50), 200, 0, false)
	require.NoError(t, err)
	require.Equal(t, 2.0, est.Est,
		"a zero Repeat must fall back to the uniform average, not report zero rows")

	est, err = getColumnRowCount(sctx, col, getRange(100, 100), 200, 0, false)
	require.NoError(t, err)
	require.Equal(t, 5.0, est.Est, "an observed Repeat must still be used as is")
}

// TestOutOfRangeNullOnlyRange covers the [NULL, MinNotNull) range that cross
// estimation builds for the rows that precede an `IS NOT NULL` range when a
// Limit is over a table scan. The range holds only NULLs, so it has no
// out-of-range part. NULL converts to scalar 0 and MinNotNull to -MaxFloat64,
// so the range used to reach the "Right bound should not be less than left
// bound" assertion in OutOfRangeShape.
func TestOutOfRangeNullOnlyRange(t *testing.T) {
	colValues, err := generateIntDatum(1, 100)
	require.NoError(t, err)
	hist := mockStatsHistogram(1, colValues, 1, types.NewFieldType(mysql.TypeLonglong))
	minNotNull := types.MinNotNullDatum()
	shape := hist.OutOfRangeShape(&types.Datum{}, &minNotNull, 100)
	require.True(t, shape.Impossible)
	require.Zero(t, hist.ScaleOutOfRangeShape(mock.NewContext(), shape, 200, 100).Est)

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, k int, pad varchar(20), unique key uk(k))")
	tk.MustExec("create table s (id int primary key, pad varchar(20))")
	// k equals the handle, so it is fully correlated with the table scan order.
	values := make([]string, 0, 300)
	for i := 1; i <= 300; i++ {
		values = append(values, fmt.Sprintf("(%d, %d, 'p%d')", i, i, i))
	}
	tk.MustExec("insert into t values " + strings.Join(values, ","))
	tk.MustExec("insert into s select id, pad from t")
	tk.MustExec("analyze table t, s")
	require.Len(t, tk.MustQuery("select pad from t where k is not null limit 10").Rows(), 10)
	// An inner join adds `not(isnull(t.k))` to t, which takes the same path.
	require.Len(t, tk.MustQuery("select s.pad, t.pad from s join t on s.id = t.k limit 10").Rows(), 10)
}

// prepareAntiJoinLimitTables builds the shape from issue #73342: the outer
// filter on t keeps only the newest ids, while every s.t_id is below them, so a
// merge anti-semi join must read all of s before the first t row survives.
func prepareAntiJoinLimitTables(t *testing.T, tk *testkit.TestKit, dom *domain.Domain) {
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t, s")
	tk.MustExec("create table t (id bigint primary key, state varchar(20) not null, key idx_state (state))")
	tk.MustExec("create table s (id bigint auto_increment primary key, t_id bigint not null, unique key uk_t_id (t_id))")
	tk.MustExec("set @@session.cte_max_recursion_depth = 20000")
	tk.MustExec(`insert into t with recursive c(x) as (select 1 union all select x + 1 from c where x < 20000)
		select x, case when x > 19800 then 'pending' when x % 5 = 0 then 'cancelled' else 'done' end from c`)
	tk.MustExec("insert into s (t_id) select id from t where state = 'cancelled'")
	tk.MustExec("analyze table t, s")
	require.NoError(t, dom.StatsHandle().Cache().Update(context.Background(), dom.InfoSchema()))
}

func TestOrderingIdxSelectivityRatioForSemiMergeJoin(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	prepareAntiJoinLimitTables(t, tk, dom)

	planCost := func(query, ratio string) float64 {
		tk.MustExec("set @@session.tidb_opt_ordering_index_selectivity_ratio = " + ratio)
		rows := tk.MustQuery(query).Rows()
		hasMergeJoin := false
		for _, row := range rows {
			if strings.Contains(row[0].(string), "MergeJoin") {
				hasMergeJoin = true
			}
		}
		require.True(t, hasMergeJoin, "expected MergeJoin with ratio=%s for %s", ratio, query)
		cost, err := strconv.ParseFloat(rows[0][2].(string), 64)
		require.NoError(t, err)
		return cost
	}
	requireRatioRaisesCost := func(query string) {
		costDisabled := planCost(query, "-1")
		require.Equal(t, costDisabled, planCost(query, "0"))
		costHalf := planCost(query, "0.5")
		require.Less(t, costDisabled, costHalf)
		require.Less(t, costHalf, planCost(query, "1"))
	}

	// No ORDER BY: the parent LIMIT requires no order, but the merge join
	// itself reads both children in order, so the ratio must still apply.
	// Anti semi join: no pending t row has a match in s.
	requireRatioRaisesCost("explain format=verbose select /*+ merge_join(t, s@sel_2) */ 1 from t where t.state = 'pending' and not exists (select 1 from s where s.t_id = t.id) limit 1")
	// Semi join: every cancelled t row has a match in s.
	semiQuery := "select /*+ merge_join(t, s@sel_2) */ t.id from t where t.state = 'cancelled' and exists (select 1 from s where s.t_id = t.id) order by t.id limit 1"
	requireRatioRaisesCost("explain format=verbose select /*+ merge_join(t, s@sel_2) */ 1 from t where t.state = 'cancelled' and exists (select 1 from s where s.t_id = t.id) limit 1")
	tk.MustExec("set @@session.tidb_opt_ordering_index_selectivity_ratio = 0.5")
	tk.MustQuery(semiQuery).Check(testkit.Rows("5"))

	// Once the ratio is large enough for this table size, the anti-semi merge
	// join is no longer the cheapest plan; the index join probing uk_t_id wins.
	// The penalty grows with the size of s, so with the issue's data
	// (198K rows in s) the default ratio is already enough.
	tk.MustExec("set @@session.tidb_opt_ordering_index_selectivity_ratio = 0.1")
	tk.MustHavePlan("select 1 from t where t.state = 'pending' and not exists (select 1 from s where s.t_id = t.id) limit 1", "IndexJoin")
}

// TestClusteredPrimaryKeyStatsInTableEstimate checks that the row estimate of a
// table uses the statistics of its clustered primary key. The columns a and b
// are correlated, so their column statistics alone overestimate a prefix range
// of the primary key many times over.
func TestClusteredPrimaryKeyStatsInTableEstimate(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a varbinary(255), b int, c varchar(10), primary key (a, b, c) clustered)")
	insert := func(a, rows, bValues int) {
		var sb strings.Builder
		sb.WriteString("insert into t values ")
		for r := range rows {
			if r > 0 {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d,%d,%d)", a, r%bValues, r)
		}
		tk.MustExec(sb.String())
	}
	// b = 3 covers 20 of the 4000 rows with a = 1, and a quarter of every other a.
	insert(1, 4000, 200)
	insert(2, 4000, 4)
	for a := 3; a <= 22; a++ {
		insert(a, 100, 4)
	}
	tk.MustExec("analyze table t")

	estimateOf := func(scan, sql string) float64 {
		// The first run asks for the statistics; the second one has them.
		tk.MustQuery("explain format = 'brief' " + sql)
		for _, row := range tk.MustQuery("explain format = 'brief' " + sql).Rows() {
			if strings.Contains(row[0].(string), scan) {
				est, err := strconv.ParseFloat(row[1].(string), 64)
				require.NoError(t, err)
				return est
			}
		}
		require.Fail(t, "no "+scan, sql)
		return 0
	}
	estimate := func(sql string) float64 { return estimateOf("TableRangeScan", sql) }
	// Column statistics alone give 4000 * 1520 / 10000 = 608 rows.
	abEstimate := estimate("select * from t where a = '1' and b = 3")
	require.InDelta(t, 20, abEstimate, 100)
	require.InDelta(t, 1000, estimate("select * from t where a = '2' and b = 3"), 200)
	require.InDelta(t, 25, estimate("select * from t where a = '7' and b = 3"), 100)

	// A trailing prefix column does not truncate the bounds on (a, b).
	tk.MustExec("create table t_suffix (a varbinary(255), b int, c varchar(10), primary key (a, b, c(5)) clustered)")
	tk.MustExec("insert into t_suffix select * from t")
	// All c values fit in five characters, so both tables have identical
	// index keys. Reuse the analyzed histogram to isolate range estimation.
	is := dom.InfoSchema()
	source, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	storage := dom.StatsHandle().Storage()
	stats, err := storage.DumpStatsToJSON("test", source.Meta(), nil, false)
	require.NoError(t, err)
	stats.TableName = "t_suffix"
	require.NoError(t, storage.LoadStatsFromJSON(context.Background(), is, stats, 0))
	require.Equal(t, abEstimate, estimate("select * from t_suffix where a = '1' and b = 3"))

	// A 255-byte prefix stores every possible TINYBLOB value in full.
	tk.MustExec("create table t_full (a tinyblob, b int, c varchar(10), primary key (a(255), b, c) clustered)")
	tk.MustExec("insert into t_full select * from t")
	stats.TableName = "t_full"
	require.NoError(t, storage.LoadStatsFromJSON(context.Background(), dom.InfoSchema(), stats, 0))
	require.Equal(t, abEstimate, estimate("select * from t_full where a = '1' and b = 3"))

	// With column statistics but no primary-key histogram, estimate a and b
	// separately. Check Selectivity directly: the scan has its own estimate.
	sctx := tk.Session().(sessionctx.Context)
	ctx := context.Background()
	stmts, err := session.Parse(sctx, "select * from t where a = '1' and b = 3")
	require.NoError(t, err)
	node := resolve.NewNodeW(stmts[0])
	require.NoError(t, plannercore.Preprocess(ctx, sctx, node))
	plan, err := plannercore.BuildLogicalPlanForTest(ctx, sctx, node, is)
	require.NoError(t, err)
	sel := plan.(base.LogicalPlan).Children()[0].(*logicalop.LogicalSelection)
	ds := sel.Children()[0].(*logicalop.DataSource)
	tableStats := dom.StatsHandle().GetPhysicalTableStats(ds.TableInfo.ID, ds.TableInfo)
	histColl := tableStats.GenerateHistCollFromColumnInfo(ds.TableInfo, ds.Schema().Columns)
	pk := ds.TableInfo.Indices[0]
	histColl.SetIdx(pk.ID, &statistics.Index{Info: pk, Histogram: statistics.Histogram{ID: pk.ID}})
	selectivity, err := cardinality.Selectivity(sctx.GetPlanCtx(), histColl, sel.Conditions, ds.AllPossibleAccessPaths)
	require.NoError(t, err)
	require.InDelta(t, 608, selectivity*float64(histColl.RealtimeCount), 0.01)

	// Without statistics, a prefix of the primary key is not unique and must not
	// be estimated like the whole key: it gets the same estimate as the same
	// prefix of a secondary index. Only the whole key is at most one row.
	tk.MustExec("create table p (a int, b int, c int, d int, primary key (a, b, c) clustered, key k (a, b, c))")
	prefixByPrimaryKey := estimate("select * from p use index (primary) where a = 1")
	require.Greater(t, prefixByPrimaryKey, 1.0)
	require.Equal(t, estimateOf("IndexRangeScan", "select * from p use index (k) where a = 1"), prefixByPrimaryKey)
	require.Greater(t, estimate("select * from p use index (primary) where a = 1 and b = 3"), 1.0)
	tk.MustQuery("explain format = 'brief' select * from p where a = 1 and b = 3 and c = 5").CheckContain("Point_Get")

	// The range of a prefix column holds a truncated value, which is not the
	// value the condition compares with. Such a primary key keeps the estimate
	// from the statistics of the full column.
	tk.MustExec("create table s (p varchar(20), id int, primary key (p(2), id) clustered)")
	var sb strings.Builder
	sb.WriteString("insert into s values ")
	for i := range 2000 {
		if i > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, "('%s',%d)", []string{"aaaaa", "aabbb", "aaaaa", "bbbbb"}[i%4], i)
	}
	tk.MustExec(sb.String())
	tk.MustExec("analyze table s all columns")
	estimateOfRows := func(sql string) float64 { return estimateOf("TableReader", sql) }
	require.InDelta(t, 1000, estimateOfRows("select * from s where p = 'aaaaa'"), 100)
	require.InDelta(t, 500, estimateOfRows("select * from s where p = 'bbbbb'"), 100)
}
