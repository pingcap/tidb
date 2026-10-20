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

package logicalop

import (
	"testing"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestDataSourceEqualsChecksHashedFields(t *testing.T) {
	tableInfo := &model.TableInfo{ID: 1}
	tableName := pmodel.NewCIStr("t")
	left := &DataSource{
		TableInfo:   tableInfo,
		TableAsName: &tableName,
		AllConds: []expression.Expression{
			&expression.Constant{Value: types.NewIntDatum(1), RetType: types.NewFieldType(mysql.TypeLonglong)},
		},
	}
	right := &DataSource{
		TableInfo:   tableInfo,
		TableAsName: &tableName,
		AllConds: []expression.Expression{
			&expression.Constant{Value: types.NewIntDatum(2), RetType: types.NewFieldType(mysql.TypeLonglong)},
		},
	}

	require.False(t, left.Equals(right))
	right.AllConds = left.AllConds
	require.True(t, left.Equals(right))

	left.Columns = []*model.ColumnInfo{{ID: 1}}
	right.Columns = []*model.ColumnInfo{{ID: 2}}
	require.False(t, left.Equals(right))
	right.Columns = left.Columns
	require.True(t, left.Equals(right))

	left.TableInfo = nil
	require.False(t, left.Equals(right))
	right.TableInfo = nil
	require.True(t, left.Equals(right))

	left.TableAsName = nil
	require.False(t, left.Equals(right))
	right.TableAsName = nil
	require.True(t, left.Equals(right))
}

func TestConvert2GathersExcludesSPFreshIndex(t *testing.T) {
	ctx := mock.NewContext()
	ds := DataSource{
		PossibleAccessPaths: []*util.AccessPath{
			{IsIntHandlePath: true},
			{
				Index: &model.IndexInfo{
					Tp: pmodel.IndexTypeSPFresh,
					VectorInfo: &model.VectorIndexInfo{
						Kind: model.VectorIndexKindSPFresh,
					},
				},
			},
		},
	}.Init(ctx, 0)
	ds.SetSchema(expression.NewSchema())

	gathers := ds.Convert2Gathers()
	require.Len(t, gathers, 1)
	require.False(t, gathers[0].(*TiKVSingleGather).IsIndexGather)
}
