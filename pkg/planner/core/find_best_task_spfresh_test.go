package core

import (
	"math"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/planner/util/optimizetrace"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestVectorPropMatchDoesNotRequireSortItems(t *testing.T) {
	ctx := mock.NewContext()
	vecColInfo := &model.ColumnInfo{
		ID:        1,
		Name:      pmodel.NewCIStr("vec"),
		FieldType: *types.NewFieldType(mysql.TypeTiDBVectorFloat32),
	}
	vecCol := &expression.Column{
		UniqueID: 1,
		ID:       vecColInfo.ID,
		RetType:  types.NewFieldType(mysql.TypeTiDBVectorFloat32),
	}
	stats := &property.StatsInfo{
		RowCount: 100,
		ColNDVs:  map[int64]float64{},
	}
	ds := logicalop.DataSource{}.Init(ctx, 0)
	ds.TableInfo = &model.TableInfo{
		ID:      100,
		Name:    pmodel.NewCIStr("t"),
		Columns: []*model.ColumnInfo{vecColInfo},
	}
	ds.Columns = []*model.ColumnInfo{vecColInfo}
	ds.DBName = pmodel.NewCIStr("test")
	ds.PhysicalTableID = ds.TableInfo.ID
	ds.TableStats = stats
	ds.SetSchema(expression.NewSchema(vecCol))
	ds.SetStats(stats)

	prop := &property.PhysicalProperty{
		TaskTp:      property.MppTaskType,
		ExpectedCnt: math.MaxFloat64,
	}
	prop.VectorProp.VectorHelper = &expression.VectorHelper{}
	prop.VectorProp.Column = vecCol

	idx := &model.IndexInfo{
		ID:   1,
		Name: pmodel.NewCIStr("idx_vec"),
		VectorInfo: &model.VectorIndexInfo{
			Kind:           model.VectorIndexKindHNSW,
			Dimension:      3,
			DistanceMetric: model.DistanceMetricCosine,
		},
		Columns: []*model.IndexColumn{{
			Name:   pmodel.NewCIStr("vec"),
			Offset: 0,
		}},
	}
	path := &util.AccessPath{
		Index:            idx,
		IdxCols:          []*expression.Column{vecCol},
		FullIdxCols:      []*expression.Column{vecCol},
		IdxColLens:       []int{types.UnspecifiedLength},
		FullIdxColLens:   []int{types.UnspecifiedLength},
		StoreType:        kv.TiFlash,
		CountAfterAccess: stats.RowCount,
		IsSingleScan:     true,
	}

	require.False(t, isMatchSortProp(prop, true))
	require.False(t, isMatchSortPropDesc(prop, true))

	simplePath := &util.AccessPath{
		StoreType:        kv.TiFlash,
		CountAfterAccess: stats.RowCount,
	}
	task, err := convertToTableScan(ds, prop, &candidatePath{path: simplePath}, nil)
	require.NoError(t, err)
	require.Same(t, base.InvalidTask, task)

	ts, rowCount := getOriginalPhysicalTableScan(ds, prop, path, true)
	require.Equal(t, stats.RowCount, rowCount)
	require.False(t, ts.KeepOrder)
	require.False(t, ts.Desc)

	is := getOriginalPhysicalIndexScan(ds, prop, path, true, true)
	require.False(t, is.KeepOrder)
	require.False(t, is.Desc)
}

func TestConvertToIndexScanBlocksSPFreshIndexPath(t *testing.T) {
	vecColInfo := &model.ColumnInfo{
		ID:   1,
		Name: pmodel.NewCIStr("vec"),
	}
	buildDataSource := func(ctx *mock.Context) *logicalop.DataSource {
		ds := logicalop.DataSource{}.Init(ctx, 0)
		ds.TableInfo = &model.TableInfo{
			ID:      100,
			Name:    pmodel.NewCIStr("t"),
			Columns: []*model.ColumnInfo{vecColInfo},
		}
		ds.Columns = []*model.ColumnInfo{vecColInfo}
		ds.DBName = pmodel.NewCIStr("test")
		ds.PhysicalTableID = ds.TableInfo.ID
		ds.PushedDownConds = nil
		ds.SetSchema(expression.NewSchema(&expression.Column{
			UniqueID: 1,
			ID:       1,
			RetType:  types.NewFieldType(mysql.TypeTiDBVectorFloat32),
		}))
		ds.SetStats(&property.StatsInfo{RowCount: 100, ColNDVs: map[int64]float64{}})
		return ds
	}

	idx := &model.IndexInfo{
		ID:   1,
		Name: pmodel.NewCIStr("idx_vec"),
		Tp:   pmodel.IndexTypeSPFresh,
		VectorInfo: &model.VectorIndexInfo{
			Kind:           model.VectorIndexKindSPFresh,
			Dimension:      3,
			DistanceMetric: model.DistanceMetricCosine,
		},
		Columns: []*model.IndexColumn{{
			Name:   pmodel.NewCIStr("vec"),
			Offset: 0,
		}},
	}

	vec, err := types.ParseVectorFloat32(`[1,2,3]`)
	require.NoError(t, err)

	cases := []struct {
		name         string
		prop         func() *property.PhysicalProperty
		isMatchProp  bool
		enableRemote bool
		setup        func(*mock.Context)

		expectInvalid bool
		expectScan    bool
		expectNilErr  bool
		expectWarning string
	}{
		{
			name: "non_vector_query",
			prop: func() *property.PhysicalProperty {
				return &property.PhysicalProperty{
					TaskTp:      property.RootTaskType,
					ExpectedCnt: math.MaxFloat64,
				}
			},
			isMatchProp:   false,
			enableRemote:  true,
			expectInvalid: true,
			expectNilErr:  true,
		},
		{
			name: "vector_query_mismatch",
			prop: func() *property.PhysicalProperty {
				prop := &property.PhysicalProperty{
					TaskTp:      property.RootTaskType,
					ExpectedCnt: math.MaxFloat64,
				}
				prop.VectorProp.VectorHelper = &expression.VectorHelper{}
				prop.VectorProp.TopK = 10
				prop.VectorProp.Vec = vec
				return prop
			},
			isMatchProp:   false,
			enableRemote:  true,
			expectInvalid: true,
			expectNilErr:  true,
		},
		{
			name: "vector_query_non_root_task",
			prop: func() *property.PhysicalProperty {
				prop := &property.PhysicalProperty{
					TaskTp:      property.CopSingleReadTaskType,
					ExpectedCnt: math.MaxFloat64,
				}
				prop.VectorProp.VectorHelper = &expression.VectorHelper{}
				prop.VectorProp.TopK = 10
				prop.VectorProp.Vec = vec
				return prop
			},
			isMatchProp:   true,
			enableRemote:  true,
			expectInvalid: true,
			expectNilErr:  true,
		},
		{
			name: "vector_query_root_task_match_remote_disabled",
			prop: func() *property.PhysicalProperty {
				prop := &property.PhysicalProperty{
					TaskTp:      property.RootTaskType,
					ExpectedCnt: math.MaxFloat64,
				}
				prop.VectorProp.VectorHelper = &expression.VectorHelper{}
				prop.VectorProp.TopK = 10
				prop.VectorProp.Vec = vec
				return prop
			},
			isMatchProp:   true,
			enableRemote:  false,
			expectInvalid: true,
			expectNilErr:  true,
		},
		{
			name: "vector_query_root_task_match_remote_enabled",
			prop: func() *property.PhysicalProperty {
				prop := &property.PhysicalProperty{
					TaskTp:      property.RootTaskType,
					ExpectedCnt: math.MaxFloat64,
				}
				prop.VectorProp.VectorHelper = &expression.VectorHelper{}
				prop.VectorProp.TopK = 10
				prop.VectorProp.Vec = vec
				return prop
			},
			isMatchProp:  true,
			enableRemote: true,
			expectScan:   true,
			expectNilErr: true,
		},
		{
			name: "vector_query_root_task_match_stale_read",
			prop: func() *property.PhysicalProperty {
				prop := &property.PhysicalProperty{
					TaskTp:      property.RootTaskType,
					ExpectedCnt: math.MaxFloat64,
				}
				prop.VectorProp.VectorHelper = &expression.VectorHelper{}
				prop.VectorProp.TopK = 10
				prop.VectorProp.Vec = vec
				return prop
			},
			isMatchProp:  true,
			enableRemote: true,
			setup: func(ctx *mock.Context) {
				ctx.GetSessionVars().StmtCtx.IsStaleness = true
			},
			expectScan:    true,
			expectNilErr:  true,
			expectWarning: spfreshVectorIndexStaleReadWarning,
		},
		{
			name: "vector_query_root_task_match_explicit_transaction",
			prop: func() *property.PhysicalProperty {
				prop := &property.PhysicalProperty{
					TaskTp:      property.RootTaskType,
					ExpectedCnt: math.MaxFloat64,
				}
				prop.VectorProp.VectorHelper = &expression.VectorHelper{}
				prop.VectorProp.TopK = 10
				prop.VectorProp.Vec = vec
				return prop
			},
			isMatchProp:  true,
			enableRemote: true,
			setup: func(ctx *mock.Context) {
				ctx.GetSessionVars().SetInTxn(true)
			},
			expectScan:    true,
			expectNilErr:  true,
			expectWarning: spfreshVectorIndexExplicitTxnWarning,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := mock.NewContext()
			ds := buildDataSource(ctx)
			restore := config.RestoreFunc()
			t.Cleanup(restore)
			config.UpdateGlobal(func(conf *config.Config) {
				if tc.enableRemote {
					conf.TiKVAPIServiceAddrs = []string{"http://127.0.0.1:1234"}
				} else {
					conf.TiKVAPIServiceAddrs = nil
				}
			})
			if tc.setup != nil {
				tc.setup(ctx)
			}

			candidate := &candidatePath{
				path: &util.AccessPath{
					Index:        idx,
					IsSingleScan: true,
				},
				isMatchProp: tc.isMatchProp,
			}
			task, err := convertToIndexScan(ds, tc.prop(), candidate, nil)
			if tc.expectNilErr {
				require.NoError(t, err)
			}
			if tc.expectInvalid {
				require.Same(t, base.InvalidTask, task)
			}
			if tc.expectScan {
				require.False(t, task.Invalid())
				scan, ok := task.Plan().(*PhysicalSPFreshVectorScan)
				require.True(t, ok)
				require.Equal(t, uint64(10), scan.TopK)
				require.Equal(t, vec.Len(), scan.QueryVec.Len())
				_, ok = scan.CloneForPlanCache(ctx)
				require.False(t, ok)
			}
			warnings := ctx.GetSessionVars().StmtCtx.GetWarnings()
			if tc.expectWarning == "" {
				require.Empty(t, warnings)
			} else {
				require.Len(t, warnings, 1)
				require.Equal(t, tc.expectWarning, warnings[0].Err.Error())
			}
		})
	}
}

func TestPhysicalSPFreshVectorScanPlanCacheableRejectsPlan(t *testing.T) {
	ctx := mock.NewContext()
	scan := PhysicalSPFreshVectorScan{}.Init(ctx, &property.StatsInfo{RowCount: 1, ColNDVs: map[int64]float64{}}, 0)

	cacheable, reason := isPhysicalPlanCacheable(ctx, scan, 0, 0, false)

	require.False(t, cacheable)
	require.Equal(t, "PhysicalSPFreshVectorScan plan is un-cacheable", reason)
}

func TestPhysicalSPFreshVectorScanCostModelV1(t *testing.T) {
	ctx := mock.NewContext()
	tableInfo := &model.TableInfo{ID: 1, Name: pmodel.NewCIStr("t")}
	scan := PhysicalSPFreshVectorScan{
		Table: tableInfo,
		TopK:  7,
	}.Init(ctx, &property.StatsInfo{RowCount: 7, ColNDVs: map[int64]float64{}}, 0)

	cost, err := scan.GetPlanCostVer1(property.RootTaskType, optimizetrace.NewDefaultPlanCostOption())
	require.NoError(t, err)

	expected := ctx.GetSessionVars().GetNetworkFactor(tableInfo) +
		float64(scan.TopK)*(ctx.GetSessionVars().GetNetworkFactor(tableInfo)+ctx.GetSessionVars().GetCPUFactor())
	require.Equal(t, expected, cost)
}
