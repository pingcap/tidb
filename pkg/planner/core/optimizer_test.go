// Copyright 2019 PingCAP, Inc.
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

package core

import (
	"context"
	"math"
	"math/bits"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/executor/join/joinversion"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/planner/core/rule"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util/coretestsdk"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/store/copr"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/hint"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/stretchr/testify/require"
)

// LogicalOptimize exports the `logicalOptimize` function for test packages and
// doesn't affect the normal package and access control of Golang (tricky ^_^)
var LogicalOptimize = logicalOptimize

func TestFTSOptRuleListFlagAlignment(t *testing.T) {
	require.Len(t, optRuleFlags, len(optRuleList))
	for _, testCase := range []struct {
		flag uint64
		rule base.LogicalOptRule
	}{
		{rule.FlagFullTextIndexResolveTopN, &FullTextIndexResolverTopN{}},
		{rule.FlagFullTextIndexResolveProjection, &FullTextIndexResolverProjection{}},
		{rule.FlagFullTextIndexResolveReject, &FullTextIndexResolverRejectRemaining{}},
	} {
		ruleIndex := slices.Index(optRuleFlags, testCase.flag)
		require.GreaterOrEqual(t, ruleIndex, 0)
		require.IsType(t, testCase.rule, optRuleList[ruleIndex])
	}
}

func testDecimalConvert(t *testing.T, lDec, lLen, rDec, rLen int, lConvert, rConvert bool, cDec, cLen int) {
	lType := types.NewFieldType(mysql.TypeNewDecimal)
	lType.SetDecimal(lDec)
	lType.SetFlen(lLen)

	rType := types.NewFieldType(mysql.TypeNewDecimal)
	rType.SetDecimal(rDec)
	rType.SetFlen(rLen)

	cType, lCon, rCon := negotiateCommonType(lType, rType)
	require.Equal(t, mysql.TypeNewDecimal, cType.GetType())
	require.Equal(t, cDec, cType.GetDecimal())
	require.Equal(t, cLen, cType.GetFlen())
	require.Equal(t, lConvert, lCon)
	require.Equal(t, rConvert, rCon)
}

func TestMPPDecimalConvert(t *testing.T) {
	testDecimalConvert(t, 5, 9, 5, 8, false, false, 5, 9)
	testDecimalConvert(t, 5, 8, 5, 9, false, false, 5, 9)
	testDecimalConvert(t, 0, 8, 0, 11, true, false, 0, 11)
	testDecimalConvert(t, 0, 16, 0, 11, false, false, 0, 16)
	testDecimalConvert(t, 5, 9, 4, 9, true, true, 5, 10)
	testDecimalConvert(t, 5, 8, 4, 9, true, true, 5, 10)
	testDecimalConvert(t, 5, 9, 4, 8, false, true, 5, 9)
	testDecimalConvert(t, 10, 16, 0, 11, true, true, 10, 21)
	testDecimalConvert(t, 5, 19, 0, 20, false, true, 5, 25)
	testDecimalConvert(t, 20, 20, 0, 60, true, true, 20, 65)
	testDecimalConvert(t, 20, 40, 0, 60, false, true, 20, 65)
	testDecimalConvert(t, 0, 40, 0, 60, false, false, 0, 60)
}

func testJoinKeyTypeConvert(t *testing.T, leftType, rightType, retType *types.FieldType, lConvert, rConvert bool) {
	cType, lCon, rCon := negotiateCommonType(leftType, rightType)
	require.Equal(t, retType.GetType(), cType.GetType())
	require.Equal(t, retType.GetFlen(), cType.GetFlen())
	require.Equal(t, retType.GetDecimal(), cType.GetDecimal())
	require.Equal(t, retType.GetFlag(), cType.GetFlag())
	require.Equal(t, lConvert, lCon)
	require.Equal(t, rConvert, rCon)
}

func TestMPPJoinKeyTypeConvert(t *testing.T) {
	tinyIntType := types.NewFieldTypeBuilder().SetType(mysql.TypeTiny).BuildP()
	flen, decimal := mysql.GetDefaultFieldLengthAndDecimal(mysql.TypeTiny)
	tinyIntType.SetFlen(flen)
	tinyIntType.SetDecimal(decimal)

	unsignedTinyIntType := types.NewFieldTypeBuilder().SetType(mysql.TypeTiny).BuildP()
	unsignedTinyIntType.SetFlen(flen)
	unsignedTinyIntType.SetDecimal(decimal)
	unsignedTinyIntType.SetFlag(mysql.UnsignedFlag)

	bigIntType := types.NewFieldTypeBuilder().SetType(mysql.TypeLonglong).BuildP()
	flen, decimal = mysql.GetDefaultFieldLengthAndDecimal(mysql.TypeLonglong)
	bigIntType.SetFlen(flen)
	bigIntType.SetDecimal(decimal)

	unsignedBigIntType := types.NewFieldTypeBuilder().SetType(mysql.TypeLonglong).BuildP()
	unsignedBigIntType.SetFlen(flen)
	unsignedBigIntType.SetDecimal(decimal)
	unsignedBigIntType.SetFlag(mysql.UnsignedFlag)

	decimalType := types.NewFieldTypeBuilder().SetType(mysql.TypeNewDecimal).SetFlen(20).SetDecimal(0).BuildP()

	testJoinKeyTypeConvert(t, tinyIntType, tinyIntType, tinyIntType, false, false)
	testJoinKeyTypeConvert(t, tinyIntType, unsignedTinyIntType, bigIntType, true, true)
	testJoinKeyTypeConvert(t, tinyIntType, bigIntType, bigIntType, true, false)
	testJoinKeyTypeConvert(t, bigIntType, tinyIntType, bigIntType, false, true)
	testJoinKeyTypeConvert(t, unsignedBigIntType, tinyIntType, decimalType, true, true)
	testJoinKeyTypeConvert(t, tinyIntType, unsignedBigIntType, decimalType, true, true)
	testJoinKeyTypeConvert(t, bigIntType, bigIntType, bigIntType, false, false)
	testJoinKeyTypeConvert(t, unsignedBigIntType, bigIntType, decimalType, true, true)
	testJoinKeyTypeConvert(t, bigIntType, unsignedBigIntType, decimalType, true, true)

	t.Run("overlong type chunk reuse uses reusable chunk size", func(t *testing.T) {
		sctx := coretestsdk.MockContext()
		defer func() {
			domain.GetDomain(sctx).StatsHandle().Close()
		}()

		originMaxMemoryLimitForOverlongType := MaxMemoryLimitForOverlongType
		originMaxChunkSize := sctx.GetSessionVars().MaxChunkSize
		defer func() {
			MaxMemoryLimitForOverlongType = originMaxMemoryLimitForOverlongType
			sctx.GetSessionVars().MaxChunkSize = originMaxChunkSize
		}()

		// Keep enough bounded overlong columns so that the same row count flips once MaxChunkSize grows.
		columns := make([]*expression.Column, 0, 80)
		for i := range 80 {
			colType := types.NewFieldType(mysql.TypeVarchar)
			colType.SetFlen(1001)
			columns = append(columns, &expression.Column{RetType: colType, UniqueID: int64(i + 1)})
		}
		readerSchema := expression.NewSchema(columns...)
		reader := physicalop.PhysicalTableReader{}.Init(sctx.GetPlanCtx(), 0)
		reader.PhysicalSchemaProducer.SetSchema(readerSchema)
		buildTrustedHistColl := func(cols []*expression.Column, rowCount int64, avgColSize int64) *statistics.HistColl {
			histColl := statistics.NewHistColl(1, rowCount, 0, len(cols), 0)
			for _, col := range cols {
				histColl.SetCol(col.UniqueID, &statistics.Column{
					Histogram: *statistics.NewHistogram(col.UniqueID, rowCount, 0, 0, col.RetType, 0, avgColSize*rowCount),
				})
			}
			return histColl
		}

		MaxMemoryLimitForOverlongType = math.MaxInt64
		reader.SetStats(&property.StatsInfo{
			RowCount: 2048,
			HistColl: &statistics.HistColl{},
		})
		require.True(t, shouldSkipReuseChunkForPhysicalPlan(reader))

		MaxMemoryLimitForOverlongType = 0
		reader.SetStats(&property.StatsInfo{
			RowCount: 2048,
		})
		require.True(t, shouldSkipReuseChunkForPhysicalPlan(reader))

		reader.SetStats(&property.StatsInfo{
			RowCount: 2048,
			HistColl: &statistics.HistColl{Pseudo: true},
		})
		require.True(t, shouldSkipReuseChunkForPhysicalPlan(reader))

		wideColumns := make([]*expression.Column, 0, 40)
		for i := range 40 {
			colType := types.NewFieldType(mysql.TypeVarchar)
			colType.SetFlen(1000001)
			wideColumns = append(wideColumns, &expression.Column{RetType: colType, UniqueID: int64(1000 + i + 1)})
		}
		reader.PhysicalSchemaProducer.SetSchema(expression.NewSchema(wideColumns...))
		reader.SetStats(&property.StatsInfo{
			RowCount: 2048,
		})
		require.True(t, shouldSkipReuseChunkForPhysicalPlan(reader))

		reader.PhysicalSchemaProducer.SetSchema(readerSchema)
		reader.SCtx().GetSessionVars().MaxChunkSize = 1024
		reader.SetStats(&property.StatsInfo{
			RowCount: 2048,
			HistColl: &statistics.HistColl{},
		})
		require.True(t, shouldSkipReuseChunkForPhysicalPlan(reader))

		reader.SetStats(&property.StatsInfo{
			RowCount: 2048,
			HistColl: buildTrustedHistColl(columns, 2048, 500),
		})
		reader.SCtx().GetSessionVars().MaxChunkSize = 32
		require.False(t, shouldSkipReuseChunkForPhysicalPlan(reader))

		reader.SCtx().GetSessionVars().MaxChunkSize = 1024
		require.True(t, shouldSkipReuseChunkForPhysicalPlan(reader))
	})

	t.Run("point get uses exact row bound for overlong type estimation", func(t *testing.T) {
		sctx := coretestsdk.MockContext()
		defer func() {
			domain.GetDomain(sctx).StatsHandle().Close()
		}()

		pointGet := newPointGetPlan(
			sctx.GetPlanCtx(),
			"test",
			expression.NewSchema(),
			&model.TableInfo{Name: ast.NewCIStr("t")},
			nil,
		)

		estimatedRows, hasTrustedStats := estimateReusableChunkRowsForOverlongType(pointGet)
		require.Equal(t, float64(1), estimatedRows)
		require.True(t, hasTrustedStats)
	})

	t.Run("batch point get participates in overlong type chunk reuse gating", func(t *testing.T) {
		sctx := coretestsdk.MockContext()
		defer func() {
			domain.GetDomain(sctx).StatsHandle().Close()
		}()

		originMaxMemoryLimitForOverlongType := MaxMemoryLimitForOverlongType
		originMaxChunkSize := sctx.GetSessionVars().MaxChunkSize
		defer func() {
			MaxMemoryLimitForOverlongType = originMaxMemoryLimitForOverlongType
			sctx.GetSessionVars().MaxChunkSize = originMaxChunkSize
		}()

		MaxMemoryLimitForOverlongType = 0

		columns := make([]*expression.Column, 0, 80)
		for i := range 80 {
			colType := types.NewFieldType(mysql.TypeVarchar)
			colType.SetFlen(1001)
			columns = append(columns, &expression.Column{RetType: colType, UniqueID: int64(2000 + i + 1)})
		}
		batchPointGet := (&physicalop.BatchPointGetPlan{TblInfo: &model.TableInfo{}}).Init(
			sctx.GetPlanCtx(),
			&property.StatsInfo{RowCount: 2048},
			expression.NewSchema(columns...),
			nil,
			0,
		)

		sctx.GetSessionVars().MaxChunkSize = 32
		require.False(t, shouldSkipReuseChunkForPhysicalPlan(batchPointGet))

		sctx.GetSessionVars().MaxChunkSize = 1024
		require.True(t, shouldSkipReuseChunkForPhysicalPlan(batchPointGet))

		jsonBatchPointGet := (&physicalop.BatchPointGetPlan{TblInfo: &model.TableInfo{}}).Init(
			sctx.GetPlanCtx(),
			&property.StatsInfo{RowCount: 1},
			expression.NewSchema(&expression.Column{
				RetType:  types.NewFieldType(mysql.TypeJSON),
				UniqueID: int64(3001),
			}),
			nil,
			0,
		)
		skipReuseChunk, continueIterating := checkSkipReuseChunkForOverlongType(sctx.GetPlanCtx(), jsonBatchPointGet)
		require.True(t, skipReuseChunk)
		require.False(t, continueIterating)
	})
}

// Test for core.handleFineGrainedShuffle()
func TestHandleFineGrainedShuffle(t *testing.T) {
	t.Run("refresh cached logical cores when tiflash restarts", func(t *testing.T) {
		const staleAddr = "127.0.0.1:3933"
		const validAddr = "127.0.0.2:3933"
		copr.GlobalMPPServerInfoManager.Delete(staleAddr)
		copr.GlobalMPPServerInfoManager.Delete(validAddr)
		t.Cleanup(func() {
			copr.GlobalMPPServerInfoManager.Delete(staleAddr)
			copr.GlobalMPPServerInfoManager.Delete(validAddr)
		})

		copr.GlobalMPPServerInfoManager.Add(&copr.MPPServerInfo{
			Address:         staleAddr,
			LogicalCPUCount: 8,
			StartTimestamp:  100,
		})
		copr.GlobalMPPServerInfoManager.Add(&copr.MPPServerInfo{
			Address:         validAddr,
			LogicalCPUCount: 16,
			StartTimestamp:  200,
		})

		serversNeedingRefresh, minLogicalCores := splitTiFlashLogicalCoreCache([]infoschema.ServerInfo{
			{Address: staleAddr, StartTimestamp: 101},
			{Address: validAddr, StartTimestamp: 200},
		})

		require.Equal(t, uint64(16), minLogicalCores)
		require.Len(t, serversNeedingRefresh, 1)
		require.Equal(t, staleAddr, serversNeedingRefresh[0].Address)
		require.Equal(t, int64(101), serversNeedingRefresh[0].StartTimestamp)
	})

	sortItem := property.SortItem{
		Col:  nil,
		Desc: true,
	}
	var plans []*physicalop.BasePhysicalPlan
	tableReader := &physicalop.PhysicalTableReader{}
	partWindow := &physicalop.PhysicalWindow{
		// Meaningless sort item, just for test.
		PartitionBy: []property.SortItem{sortItem},
	}
	partialSort := &physicalop.PhysicalSort{
		IsPartialSort: true,
	}
	sort := &physicalop.PhysicalSort{}
	recv := &physicalop.PhysicalExchangeReceiver{}
	passSender := &physicalop.PhysicalExchangeSender{
		ExchangeType: tipb.ExchangeType_PassThrough,
	}
	hashSender := &physicalop.PhysicalExchangeSender{
		ExchangeType: tipb.ExchangeType_Hash,
	}
	tableScan := &physicalop.PhysicalTableScan{}
	plans = append(plans, &partWindow.BasePhysicalPlan)
	plans = append(plans, &partialSort.BasePhysicalPlan)
	plans = append(plans, &sort.BasePhysicalPlan)
	plans = append(plans, &recv.BasePhysicalPlan)
	plans = append(plans, &hashSender.BasePhysicalPlan)
	clearFunc := func(plans []*physicalop.BasePhysicalPlan) {
		for _, p := range plans {
			p.SetChildren(nil)
			p.TiFlashFineGrainedShuffleStreamCount = 0
		}
	}
	var check func(p base.PhysicalPlan, expStreamCount int64, expChildCount int, curChildCount int)
	check = func(p base.PhysicalPlan, expStreamCount int64, expChildCount int, curChildCount int) {
		if len(p.Children()) == 0 {
			require.Equal(t, expChildCount, curChildCount)
			_, isTableScan := p.(*physicalop.PhysicalTableScan)
			require.True(t, isTableScan)
			return
		}
		val := reflect.ValueOf(p)
		actStreamCount := reflect.Indirect(val).FieldByName("TiFlashFineGrainedShuffleStreamCount").Interface().(uint64)
		require.Equal(t, uint64(expStreamCount), actStreamCount)
		for _, child := range p.Children() {
			check(child, expStreamCount, expChildCount, curChildCount+1)
		}
	}

	const expStreamCount int64 = 8
	sctx := coretestsdk.MockContext()
	sctx.GetSessionVars().TiFlashFineGrainedShuffleStreamCount = expStreamCount
	sctx.GetSessionVars().TiFlashHashJoinVersion = joinversion.HashJoinVersionLegacy
	defer func() {
		domain.GetDomain(sctx).StatsHandle().Close()
	}()
	start := func(p base.PhysicalPlan, expStreamCount int64, expChildCount int, curChildCount int) {
		handleFineGrainedShuffle(nil, sctx.GetPlanCtx(), tableReader)
		check(p, expStreamCount, expChildCount, curChildCount)
		clearFunc(plans)
	}

	// Window <- Sort <- ExchangeReceiver <- ExchangeSender
	tableReader.TablePlan = passSender
	passSender.SetChildren([]base.PhysicalPlan{partWindow}...)
	partWindow.SetChildren([]base.PhysicalPlan{partialSort}...)
	partialSort.SetChildren([]base.PhysicalPlan{recv}...)
	recv.SetChildren([]base.PhysicalPlan{hashSender}...)
	hashSender.SetChildren([]base.PhysicalPlan{tableScan}...)
	start(partWindow, expStreamCount, 4, 0)

	// Window <- ExchangeReceiver <- ExchangeSender
	tableReader.TablePlan = passSender
	passSender.SetChildren([]base.PhysicalPlan{partWindow}...)
	partWindow.SetChildren([]base.PhysicalPlan{recv}...)
	recv.SetChildren([]base.PhysicalPlan{hashSender}...)
	hashSender.SetChildren([]base.PhysicalPlan{tableScan}...)
	start(partWindow, expStreamCount, 3, 0)

	// Window <- Sort(x) <- ExchangeReceiver <- ExchangeSender
	// Fine-grained shuffle is disabled because sort is not partial.
	tableReader.TablePlan = passSender
	passSender.SetChildren([]base.PhysicalPlan{partWindow}...)
	partWindow.SetChildren([]base.PhysicalPlan{sort}...)
	sort.SetChildren([]base.PhysicalPlan{recv}...)
	recv.SetChildren([]base.PhysicalPlan{hashSender}...)
	hashSender.SetChildren([]base.PhysicalPlan{tableScan}...)
	start(partWindow, 0, 4, 0)

	// Window <- Sort <- Window <- Sort <- ExchangeReceiver <- ExchangeSender
	partWindow1 := &physicalop.PhysicalWindow{
		// Meaningless sort item, just for test.
		PartitionBy: []property.SortItem{sortItem},
	}
	partialSort1 := &physicalop.PhysicalSort{
		IsPartialSort: true,
	}
	tableReader.TablePlan = passSender
	passSender.SetChildren([]base.PhysicalPlan{partWindow}...)
	partWindow.SetChildren([]base.PhysicalPlan{partialSort}...)
	partialSort.SetChildren([]base.PhysicalPlan{partWindow1}...)
	partWindow1.SetChildren([]base.PhysicalPlan{partialSort1}...)
	partialSort1.SetChildren([]base.PhysicalPlan{recv}...)
	recv.SetChildren([]base.PhysicalPlan{hashSender}...)
	hashSender.SetChildren([]base.PhysicalPlan{tableScan}...)
	start(partWindow, expStreamCount, 6, 0)

	// Window <- Sort <- Window(x) <- Sort <- ExchangeReceiver <- ExchangeSender(x)
	// Fine-grained shuffle is disabled because Window is not hash partition.
	nonPartWindow := &physicalop.PhysicalWindow{}
	partialSort1 = &physicalop.PhysicalSort{
		IsPartialSort: true,
	}
	tableReader.TablePlan = passSender
	passSender.SetChildren([]base.PhysicalPlan{partWindow}...)
	partWindow.SetChildren([]base.PhysicalPlan{partialSort}...)
	partialSort.SetChildren([]base.PhysicalPlan{nonPartWindow}...)
	nonPartWindow.SetChildren([]base.PhysicalPlan{partialSort1}...)
	partialSort1.SetChildren([]base.PhysicalPlan{recv}...)
	recv.SetChildren([]base.PhysicalPlan{passSender}...)
	passSender.SetChildren([]base.PhysicalPlan{tableScan}...)
	start(partWindow, 0, 6, 0)

	// HashAgg <- Window <- ExchangeReceiver <- ExchangeSender
	hashAgg := &physicalop.PhysicalHashAgg{}
	tableReader.TablePlan = passSender
	passSender.SetChildren([]base.PhysicalPlan{hashAgg}...)
	hashAgg.SetChildren([]base.PhysicalPlan{partWindow}...)
	partWindow.SetChildren([]base.PhysicalPlan{recv}...)
	recv.SetChildren([]base.PhysicalPlan{hashSender}...)
	hashSender.SetChildren([]base.PhysicalPlan{tableScan}...)
	require.Equal(t, uint64(0), hashAgg.TiFlashFineGrainedShuffleStreamCount)
	start(partWindow, expStreamCount, 3, 0)

	// Window <- HashAgg(x) <- ExchangeReceiver <- ExchangeSender
	tableReader.TablePlan = passSender
	passSender.SetChildren([]base.PhysicalPlan{partWindow}...)
	hashAgg = &physicalop.PhysicalHashAgg{}
	partWindow.SetChildren([]base.PhysicalPlan{hashAgg}...)
	hashAgg.SetChildren([]base.PhysicalPlan{recv}...)
	recv.SetChildren([]base.PhysicalPlan{hashSender}...)
	hashSender.SetChildren([]base.PhysicalPlan{tableScan}...)
	start(partWindow, 0, 4, 0)

	// Window <- Join(x) <- ExchangeReceiver <- ExchangeSender
	//                   <- ExchangeReceiver <- ExchangeSender
	tableReader.TablePlan = passSender
	passSender.SetChildren([]base.PhysicalPlan{partWindow}...)
	hashJoin := &physicalop.PhysicalHashJoin{}
	recv1 := &physicalop.PhysicalExchangeReceiver{}
	tableScan1 := &physicalop.PhysicalTableScan{}
	partWindow.SetChildren([]base.PhysicalPlan{hashJoin}...)
	hashSender1 := &physicalop.PhysicalExchangeSender{
		ExchangeType: tipb.ExchangeType_Hash,
	}
	hashJoin.SetChildren([]base.PhysicalPlan{recv, recv1}...)
	recv.SetChildren([]base.PhysicalPlan{hashSender}...)
	recv1.SetChildren([]base.PhysicalPlan{hashSender1}...)
	hashSender.SetChildren([]base.PhysicalPlan{tableScan}...)
	hashSender1.SetChildren([]base.PhysicalPlan{tableScan1}...)
	start(partWindow, 0, 4, 0)

	// Join <- ExchangeReceiver <- ExchangeSender <- Window <- ExchangeReceiver(2) <- ExchangeSender(2)
	//      <- ExchangeReceiver(1) <- ExchangeSender(1)
	tableReader.TablePlan = passSender
	passSender.SetChildren([]base.PhysicalPlan{partWindow}...)
	hashJoin = &physicalop.PhysicalHashJoin{}
	recv1 = &physicalop.PhysicalExchangeReceiver{}
	hashJoin.SetChildren([]base.PhysicalPlan{recv, recv1}...)
	recv.SetChildren([]base.PhysicalPlan{hashSender}...)
	hashSender.SetChildren([]base.PhysicalPlan{partWindow}...)
	recv2 := &physicalop.PhysicalExchangeReceiver{}
	hashSender2 := &physicalop.PhysicalExchangeSender{
		ExchangeType: tipb.ExchangeType_Hash,
	}
	tableScan2 := &physicalop.PhysicalTableScan{}
	partWindow.SetChildren([]base.PhysicalPlan{recv2}...)
	recv2.SetChildren([]base.PhysicalPlan{hashSender2}...)
	hashSender2.SetChildren([]base.PhysicalPlan{tableScan2}...)
	recv1.SetChildren([]base.PhysicalPlan{hashSender1}...)
	tableScan1 = &physicalop.PhysicalTableScan{}
	hashSender1.SetChildren([]base.PhysicalPlan{tableScan1}...)
	start(partWindow, expStreamCount, 3, 0)

	instances := []string{
		"tiflash,127.0.0.1:3933,127.0.0.1:7777,,",
		"tikv,127.0.0.1:11080,127.0.0.1:10080,,",
	}
	fpName := "github.com/pingcap/tidb/pkg/infoschema/mockStoreServerInfo"
	fpExpr := `return("` + strings.Join(instances, ";") + `")`
	require.NoError(t, failpoint.Enable(fpName, fpExpr))
	defer func() { require.NoError(t, failpoint.Disable(fpName)) }()
	fpName2 := "github.com/pingcap/tidb/pkg/planner/core/mockTiFlashStreamCountUsingMinLogicalCores"
	require.NoError(t, failpoint.Enable(fpName2, `return("16")`))
	sctx.GetSessionVars().TiFlashFineGrainedShuffleStreamCount = 0

	col0 := &expression.Column{
		UniqueID: sctx.GetSessionVars().AllocPlanColumnID(),
		RetType:  types.NewFieldType(mysql.TypeLonglong),
	}
	cond, err := expression.NewFunction(sctx, ast.EQ, types.NewFieldType(mysql.TypeTiny), col0, col0)
	require.True(t, err == nil)
	sf, isSF := cond.(*expression.ScalarFunction)
	require.True(t, isSF)
	var partitionCols = make([]*property.MPPPartitionColumn, 0, 1)
	partitionCols = append(partitionCols, &property.MPPPartitionColumn{
		Col:       col0,
		CollateID: property.GetCollateIDByNameForPartition(col0.GetType(sctx).GetCollate()),
	})

	// HashAgg(x) <- ExchangeReceiver <- ExchangeSender
	tableReader.TablePlan = passSender
	hashAgg = &physicalop.PhysicalHashAgg{}
	passSender.SetChildren([]base.PhysicalPlan{hashAgg}...)
	hashAgg.SetChildren([]base.PhysicalPlan{recv}...)
	recv.SetChildren([]base.PhysicalPlan{hashSender}...)
	hashSender.SetChildren([]base.PhysicalPlan{tableScan}...)
	tableScan.Schema().Columns = append(tableScan.Schema().Columns, col0)
	start(hashAgg, 16, 3, 0)

	// Join(x) <- ExchangeReceiver <- ExchangeSender
	//                   <- ExchangeReceiver <- ExchangeSender
	tableReader.TablePlan = passSender
	hashJoin = &physicalop.PhysicalHashJoin{}
	hashJoin.EqualConditions = append(hashJoin.EqualConditions, sf)
	hashJoin.RightJoinKeys = append(hashJoin.RightJoinKeys, col0)
	hashJoin.InnerChildIdx = 1
	passSender.SetChildren([]base.PhysicalPlan{hashJoin}...)
	recv = &physicalop.PhysicalExchangeReceiver{}
	recv1 = &physicalop.PhysicalExchangeReceiver{}
	tableScan = &physicalop.PhysicalTableScan{}
	tableScan1 = &physicalop.PhysicalTableScan{}
	hashSender = &physicalop.PhysicalExchangeSender{
		ExchangeType: tipb.ExchangeType_Hash,
	}
	hashSender1 = &physicalop.PhysicalExchangeSender{
		ExchangeType: tipb.ExchangeType_Hash,
	}
	hashJoin.SetChildren([]base.PhysicalPlan{recv, recv1}...)
	recv.SetChildren([]base.PhysicalPlan{hashSender}...)
	recv1.SetChildren([]base.PhysicalPlan{hashSender1}...)
	hashSender.SetChildren([]base.PhysicalPlan{tableScan}...)
	hashSender1.SetChildren([]base.PhysicalPlan{tableScan1}...)
	hashSender1.HashCols = partitionCols
	tableScan1.Schema().Columns = append(tableScan1.Schema().Columns, col0)
	handleFineGrainedShuffle(nil, sctx.GetPlanCtx(), tableReader)
	require.Equal(t, uint64(16), hashJoin.TiFlashFineGrainedShuffleStreamCount)
	require.Equal(t, uint64(16), recv1.TiFlashFineGrainedShuffleStreamCount)
	require.Equal(t, uint64(16), hashSender1.TiFlashFineGrainedShuffleStreamCount)
	require.Equal(t, uint64(0), recv.TiFlashFineGrainedShuffleStreamCount)
	require.Equal(t, uint64(0), hashSender.TiFlashFineGrainedShuffleStreamCount)
	clearFunc(plans)

	require.NoError(t, failpoint.Disable(fpName2))
	require.NoError(t, failpoint.Enable(fpName2, `return("8000")`))
	// HashAgg(x) <- ExchangeReceiver <- ExchangeSender， exceed splitLimit
	tableReader.TablePlan = passSender
	hashAgg = &physicalop.PhysicalHashAgg{}
	passSender.SetChildren([]base.PhysicalPlan{hashAgg}...)
	hashAgg.SetChildren([]base.PhysicalPlan{recv}...)
	recv.SetChildren([]base.PhysicalPlan{hashSender}...)
	hashSender.SetChildren([]base.PhysicalPlan{tableScan}...)
	tableScan.Schema().Columns = append(tableScan.Schema().Columns, col0)
	start(hashAgg, 0, 3, 0)

	// exceed splitLimit
	// Join(x) <- ExchangeReceiver <- ExchangeSender
	//                   <- ExchangeReceiver <- ExchangeSender
	tableReader.TablePlan = passSender
	hashJoin = &physicalop.PhysicalHashJoin{}
	hashJoin.EqualConditions = append(hashJoin.EqualConditions, sf)
	hashJoin.LeftJoinKeys = append(hashJoin.LeftJoinKeys, col0)
	hashJoin.InnerChildIdx = 1
	passSender.SetChildren([]base.PhysicalPlan{hashJoin}...)
	recv1 = &physicalop.PhysicalExchangeReceiver{}
	tableScan1 = &physicalop.PhysicalTableScan{}
	hashSender1 = &physicalop.PhysicalExchangeSender{
		ExchangeType: tipb.ExchangeType_Hash,
	}
	hashJoin.SetChildren([]base.PhysicalPlan{recv, recv1}...)
	recv.SetChildren([]base.PhysicalPlan{hashSender}...)
	recv1.SetChildren([]base.PhysicalPlan{hashSender1}...)
	hashSender.SetChildren([]base.PhysicalPlan{tableScan}...)
	hashSender1.SetChildren([]base.PhysicalPlan{tableScan1}...)
	hashSender1.HashCols = partitionCols
	tableScan1.Schema().Columns = append(tableScan1.Schema().Columns, col0)
	start(hashJoin, 0, 3, 0)
	require.NoError(t, failpoint.Disable(fpName2))
}

func TestCanTiFlashUseHashJoinV2(t *testing.T) {
	sctx := coretestsdk.MockContext()
	defer func() {
		domain.GetDomain(sctx).StatsHandle().Close()
	}()
	col0 := &expression.Column{
		UniqueID: sctx.GetSessionVars().AllocPlanColumnID(),
		RetType:  types.NewFieldType(mysql.TypeLonglong),
	}
	cond, err := expression.NewFunction(sctx, ast.EQ, types.NewFieldType(mysql.TypeTiny), col0, col0)
	require.True(t, err == nil)
	sf, isSF := cond.(*expression.ScalarFunction)
	require.True(t, isSF)
	hashJoin := &physicalop.PhysicalHashJoin{}
	hashJoin.EqualConditions = append(hashJoin.EqualConditions, sf)
	hashJoin.LeftJoinKeys = append(hashJoin.LeftJoinKeys, col0)

	sctx.GetSessionVars().TiFlashHashJoinVersion = joinversion.HashJoinVersionLegacy
	sctx.GetSessionVars().TiFlashMaxBytesBeforeExternalJoin = 0
	sctx.GetSessionVars().TiFlashMaxQueryMemoryPerNode = 0
	sctx.GetSessionVars().TiFlashQuerySpillRatio = 0
	require.False(t, hashJoin.CanTiFlashUseHashJoinV2(sctx))
	// can use hash join v2
	sctx.GetSessionVars().TiFlashHashJoinVersion = joinversion.HashJoinVersionOptimized
	require.True(t, hashJoin.CanTiFlashUseHashJoinV2(sctx))
	// can not use hash join v2 due to enabling join spill
	sctx.GetSessionVars().TiFlashMaxBytesBeforeExternalJoin = 1
	require.False(t, hashJoin.CanTiFlashUseHashJoinV2(sctx))
	// can use hash join v2 due to TiFlashMaxQueryMemoryPerNode * TiFlashQuerySpillRatio = 0
	sctx.GetSessionVars().TiFlashMaxBytesBeforeExternalJoin = 0
	sctx.GetSessionVars().TiFlashMaxQueryMemoryPerNode = 1
	require.True(t, hashJoin.CanTiFlashUseHashJoinV2(sctx))
	// can not use hash join v2 due to enabling join spill
	sctx.GetSessionVars().TiFlashQuerySpillRatio = 0.7
	require.False(t, hashJoin.CanTiFlashUseHashJoinV2(sctx))

	sctx.GetSessionVars().TiFlashMaxQueryMemoryPerNode = 0
	sctx.GetSessionVars().TiFlashQuerySpillRatio = 0
	hashJoin = &physicalop.PhysicalHashJoin{}
	// can not use hash join v2 due to cross join
	require.False(t, hashJoin.CanTiFlashUseHashJoinV2(sctx))

	hashJoin = &physicalop.PhysicalHashJoin{}
	hashJoin.EqualConditions = append(hashJoin.EqualConditions, sf)
	hashJoin.LeftJoinKeys = append(hashJoin.LeftJoinKeys, col0)
	hashJoin.IsNullEQ = append(hashJoin.IsNullEQ, true)
	// can not use hash join v2 due to null eq
	require.False(t, hashJoin.CanTiFlashUseHashJoinV2(sctx))
}

func TestOptRuleListFlagAlignment(t *testing.T) {
	// Each position in optRuleList is gated by the corresponding entry in
	// optRuleFlags. Flag values are stable bitmasks, so a rule can be inserted
	// into the execution order without changing existing flag values.
	require.Equalf(t, len(optRuleList), len(optRuleFlags),
		"optRuleList length (%d) does not match optRuleFlags length (%d); "+
			"did you add a rule without a flag or vice versa?",
		len(optRuleList), len(optRuleFlags))

	seenFlags := make(map[uint64]struct{}, len(optRuleFlags))
	for i, flag := range optRuleFlags {
		require.NotZerof(t, flag, "optRuleFlags[%d] must not be zero", i)
		require.Zerof(t, flag&(flag-1), "optRuleFlags[%d] must contain exactly one bit", i)
		_, ok := seenFlags[flag]
		require.Falsef(t, ok, "optRuleFlags[%d] duplicates flag %d", i, flag)
		seenFlags[flag] = struct{}{}
	}

	numFlags := bits.Len64(rule.FlagFullTextIndexResolveReject)
	require.Equalf(t, numFlags, len(seenFlags),
		"unique optRuleFlags count (%d) does not match Flag* count (%d); "+
			"did you add a flag without mapping it to a rule or vice versa?",
		len(seenFlags), numFlags)
}

func TestInternalSQLScanUserTableCollectsPredicateColumns(t *testing.T) {
	sql := "select * from t where a > 2"
	s := coretestsdk.CreatePlannerSuiteElems()
	defer s.Close()
	ctx := context.Background()
	stmt, err := s.GetParser().ParseOneStmt(sql, "", "")
	require.NoError(t, err)
	nodeW := resolve.NewNodeW(stmt)
	err = Preprocess(ctx, s.GetSCtx(), nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.GetIS()}))
	require.NoError(t, err)
	builder, _ := NewPlanBuilder().Init(s.GetCtx(), s.GetIS(), hint.NewQBHintHandler(nil))
	p, err := builder.Build(ctx, nodeW)
	require.NoError(t, err)
	lp, ok := p.(base.LogicalPlan)
	require.True(t, ok)
	baseFlags := builder.GetOptFlag() &^ (rule.FlagCollectPredicateColumnsPoint | rule.FlagSyncWaitStatsLoadPoint)

	sessVars := s.GetSCtx().GetSessionVars()
	origRestricted := sessVars.InRestrictedSQL
	origInternalScan := sessVars.InternalSQLScanUserTable
	origMVMaintenance := sessVars.InMViewMaintenance
	defer func() {
		sessVars.InRestrictedSQL = origRestricted
		sessVars.InternalSQLScanUserTable = origInternalScan
		sessVars.InMViewMaintenance = origMVMaintenance
	}()

	sessVars.InRestrictedSQL = true
	sessVars.InternalSQLScanUserTable = false
	sessVars.InMViewMaintenance = false
	flags := adjustOptimizationFlags(baseFlags, lp)
	require.Zero(t, flags&rule.FlagCollectPredicateColumnsPoint)
	require.Zero(t, flags&rule.FlagSyncWaitStatsLoadPoint)

	sessVars.InMViewMaintenance = true
	flags = adjustOptimizationFlags(baseFlags, lp)
	require.Zero(t, flags&rule.FlagCollectPredicateColumnsPoint)
	require.Zero(t, flags&rule.FlagSyncWaitStatsLoadPoint)

	sessVars.InternalSQLScanUserTable = true
	flags = adjustOptimizationFlags(baseFlags, lp)
	require.NotZero(t, flags&rule.FlagCollectPredicateColumnsPoint)
	require.NotZero(t, flags&rule.FlagSyncWaitStatsLoadPoint)
	_, err = logicalOptimize(ctx, flags, lp)
	require.NoError(t, err)
}

func TestVisitInfo4PrivCheckNoTempTableFastPath(t *testing.T) {
	ctx := context.Background()
	db := &model.DBInfo{ID: 1, Name: ast.NewCIStr("test"), State: model.StatePublic}
	db.Deprecated.Tables = []*model.TableInfo{{
		ID: 42, DBID: db.ID, Name: ast.NewCIStr("t1"), State: model.StatePublic,
	}}
	b := infoschema.NewBuilder(nil, 64<<20, nil, infoschema.NewData(), true)
	require.NoError(t, b.InitWithDBInfos([]*model.DBInfo{db}, nil, nil, nil, 1))
	baseIS := b.Build(1)

	vs := []visitInfo{
		{privilege: mysql.SelectPriv, db: "test", table: "t1"},
		{privilege: mysql.SelectPriv, db: "test", table: "tmp"},
	}

	// Without temporary tables, VisitInfo4PrivCheck returns vs directly with zero allocations.
	for _, node := range []ast.Node{&ast.SelectStmt{}, &ast.DropTableStmt{}} {
		got := VisitInfo4PrivCheck(ctx, baseIS, node, vs)
		require.Same(t, &vs[0], &got[0])
		require.Equal(t, 0.0, testing.AllocsPerRun(50, func() {
			_ = VisitInfo4PrivCheck(ctx, baseIS, node, vs)
		}))
	}

	// With a local temporary table present, it must still be filtered out.
	tempIS := &infoschema.SessionExtendedInfoSchema{
		InfoSchema:           baseIS,
		LocalTemporaryTables: infoschema.NewSessionTables(),
	}
	require.NoError(t, tempIS.LocalTemporaryTables.AddTable(db, table.MockTableFromMeta(&model.TableInfo{
		ID: 99, DBID: db.ID, Name: ast.NewCIStr("tmp"), State: model.StatePublic, TempTableType: model.TempTableLocal,
	})))
	for _, node := range []ast.Node{&ast.SelectStmt{}, &ast.DropTableStmt{}} {
		got := VisitInfo4PrivCheck(ctx, tempIS, node, vs)
		require.Equal(t, vs[:1], got)
	}
}
