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

package logicalop

import (
	"testing"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/aggregation"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/cascades/base"
	plannerbase "github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/stretchr/testify/require"
)

func TestLogicalTopNHash64Equals(t *testing.T) {
	col1 := &expression.Column{
		ID:      1,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	col2 := &expression.Column{
		ID:      2,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	ctx := mock.NewContext()
	p1 := logicalop.LogicalTopN{}.Init(ctx, 1)
	p1.ByItems = []*util.ByItems{{Expr: col1, Desc: true}}
	p1.PartitionBy = []property.SortItem{{Col: col1, Desc: true}}
	p2 := logicalop.LogicalTopN{}.Init(ctx, 1)
	p2.ByItems = []*util.ByItems{{Expr: col1, Desc: true}}
	p2.PartitionBy = []property.SortItem{{Col: col1, Desc: true}}
	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	p1.Hash64(hasher1)
	p2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, p1.Equals(p2))

	p2.ByItems = []*util.ByItems{{Expr: col2, Desc: true}}
	hasher2.Reset()
	p2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, p1.Equals(p2))

	p2.ByItems = []*util.ByItems{{Expr: col1, Desc: false}}
	hasher2.Reset()
	p2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, p1.Equals(p2))

	p2.ByItems = []*util.ByItems{{Expr: col1, Desc: true}}
	p2.PartitionBy = []property.SortItem{{Col: col1, Desc: false}}
	hasher2.Reset()
	p2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, p1.Equals(p2))

	p2.PartitionBy = []property.SortItem{{Col: col2, Desc: true}}
	hasher2.Reset()
	p2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, p1.Equals(p2))

	p2.PartitionBy = []property.SortItem{{Col: col1, Desc: true}}
	p2.Offset = 2
	hasher2.Reset()
	p2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, p1.Equals(p2))

	p2.Offset = 0
	p2.Count = 1
	hasher2.Reset()
	p2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, p1.Equals(p2))

	p2.Count = 0
	p2.PreferLimitToCop = true
	hasher2.Reset()
	p2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, p1.Equals(p2))

	p2.PreferLimitToCop = false
	hasher2.Reset()
	p2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, p1.Equals(p2))
}

func TestLogicalTableDualHash64Equals(t *testing.T) {
	col1 := &expression.Column{
		ID:      1,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	col2 := &expression.Column{
		ID:      2,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	ctx := mock.NewContext()
	p1 := logicalop.LogicalTableDual{}.Init(ctx, 1)
	p1.LogicalSchemaProducer.SetSchema(&expression.Schema{Columns: []*expression.Column{col1}})
	p2 := logicalop.LogicalTableDual{}.Init(ctx, 1)
	p2.LogicalSchemaProducer.SetSchema(&expression.Schema{Columns: []*expression.Column{col1}})
	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	p1.Hash64(hasher1)
	p2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, p1.Equals(p2))

	p2.LogicalSchemaProducer.SetSchema(&expression.Schema{Columns: []*expression.Column{col2}})
	hasher2.Reset()
	p2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, p1.Equals(p2))

	p2.LogicalSchemaProducer.SetSchema(&expression.Schema{Columns: []*expression.Column{col1}})
	p2.RowCount = 2
	hasher2.Reset()
	p2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, p1.Equals(p2))

	p2.LogicalSchemaProducer.SetSchema(&expression.Schema{Columns: []*expression.Column{col1}})
	p2.RowCount = 0
	hasher2.Reset()
	p2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, p1.Equals(p2))
}

func TestLogicalSortHash64Equals(t *testing.T) {
	col1 := &expression.Column{
		ID:      1,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	ctx := mock.NewContext()
	s1 := logicalop.LogicalSort{}.Init(ctx, 1)
	s2 := logicalop.LogicalSort{}.Init(ctx, 1)
	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	s1.Hash64(hasher1)
	s2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, s1.Equals(s2))

	s2.ByItems = []*util.ByItems{}
	hasher2.Reset()
	s2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, s1.Equals(s2))

	s2.ByItems = []*util.ByItems{{Expr: col1, Desc: true}}
	hasher2.Reset()
	s2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, s1.Equals(s2))

	s1.ByItems = []*util.ByItems{{Expr: col1, Desc: false}}
	hasher1.Reset()
	s1.Hash64(hasher1)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, s1.Equals(s2))

	s1.ByItems = []*util.ByItems{{Expr: col1, Desc: true}}
	hasher1.Reset()
	s1.Hash64(hasher1)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, s1.Equals(s2))
}

func TestLogicalShowDDLJobs(t *testing.T) {
	col1 := &expression.Column{
		ID:      1,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	ctx := mock.NewContext()
	s1 := logicalop.LogicalShowDDLJobs{}.Init(ctx)
	s2 := logicalop.LogicalShowDDLJobs{}.Init(ctx)
	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	s1.Hash64(hasher1)
	s2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, s1.Equals(s2))

	s2.LogicalSchemaProducer.SetSchema(expression.NewSchema(col1))
	hasher2.Reset()
	s2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, s1.Equals(s2))
}

func TestLogicalShowHash64Equals(t *testing.T) {
	col1 := &expression.Column{
		ID:      1,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}

	ctx := mock.NewContext()
	s1 := logicalop.LogicalShow{}.Init(ctx)
	s2 := logicalop.LogicalShow{}.Init(ctx)
	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	s1.Hash64(hasher1)
	s2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, s1.Equals(s2))

	s2.LogicalSchemaProducer.SetSchema(expression.NewSchema(col1))
	hasher2.Reset()
	s2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, s1.Equals(s2))
}

func TestLogicalSequence(t *testing.T) {
	ctx := mock.NewContext()
	m1 := logicalop.LogicalSequence{}.Init(ctx, 1)
	m2 := logicalop.LogicalSequence{}.Init(ctx, 1)
	// since logical max one row doesn't have any elements, they are always indicate
	// that they are equal.
	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	m1.Hash64(hasher1)
	m2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, m1.Equals(m2))

	m2.SetID(m1.ID())
	hasher2.Reset()
	m2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, m1.Equals(m2))
}

func TestLogicalSelectionHash64Equals(t *testing.T) {
	col1 := &expression.Column{
		ID:      1,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	col2 := &expression.Column{
		ID:      2,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	// test schema producer.
	ctx := mock.NewContext()
	p1 := logicalop.LogicalSelection{Conditions: []expression.Expression{col1}}.Init(ctx, 1)
	p2 := logicalop.LogicalSelection{Conditions: []expression.Expression{col1}}.Init(ctx, 1)
	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	p1.Hash64(hasher1)
	p2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, p1.Equals(p2))

	// change conditions
	p2.Conditions = []expression.Expression{}
	hasher2.Reset()
	p2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, p1.Equals(p2))

	p2.Conditions = nil
	hasher2.Reset()
	p2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, p1.Equals(p2))

	p2.Conditions = []expression.Expression{col2}
	hasher2.Reset()
	p2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, p1.Equals(p2))
}

func TestLogicalProjectionHash64Equals(t *testing.T) {
	col1 := &expression.Column{
		ID:      1,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	col2 := &expression.Column{
		ID:      2,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	// test schema producer.
	ctx := mock.NewContext()
	p1 := logicalop.LogicalProjection{Exprs: []expression.Expression{col2}}.Init(ctx, 1)
	p1.LogicalSchemaProducer.SetSchema(&expression.Schema{Columns: []*expression.Column{col1}})
	p2 := logicalop.LogicalProjection{Exprs: []expression.Expression{col2}}.Init(ctx, 1)
	p2.LogicalSchemaProducer.SetSchema(&expression.Schema{Columns: []*expression.Column{col1}})
	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	p1.Hash64(hasher1)
	p2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, p1.Equals(p2))

	// change Exprs
	p2.Exprs = []expression.Expression{}
	hasher2.Reset()
	p2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, p1.Equals(p2))

	p2.Exprs = nil
	hasher2.Reset()
	p2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, p1.Equals(p2))

	// change CalculateNoDelay
	p2.Exprs = []expression.Expression{col2}
	p2.CalculateNoDelay = true
	hasher2.Reset()
	p2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, p1.Equals(p2))

	// change Proj4Expand
	p2.CalculateNoDelay = false
	p2.Proj4Expand = true
	hasher2.Reset()
	p2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, p1.Equals(p2))

	p2.Proj4Expand = false
	hasher2.Reset()
	p2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, p1.Equals(p2))
}

func TestLogicalUnionAllHash64Equals(t *testing.T) {
	col1 := &expression.Column{
		ID:      1,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	col2 := &expression.Column{
		ID:      2,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	// test schema producer.
	ctx := mock.NewContext()
	u1 := logicalop.LogicalUnionAll{}.Init(ctx, 1)
	u1.LogicalSchemaProducer.SetSchema(&expression.Schema{Columns: []*expression.Column{col1}})
	u2 := logicalop.LogicalUnionAll{}.Init(ctx, 1)
	u2.LogicalSchemaProducer.SetSchema(&expression.Schema{Columns: []*expression.Column{col1}})
	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	u1.Hash64(hasher1)
	u2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, u1.Equals(u2))

	u2.LogicalSchemaProducer.SetSchema(&expression.Schema{Columns: []*expression.Column{col2}})
	hasher2.Reset()
	u2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, u1.Equals(u2))

	pu1 := logicalop.LogicalPartitionUnionAll{}.Init(ctx, 1)
	pu1.LogicalSchemaProducer.SetSchema(&expression.Schema{Columns: []*expression.Column{col1}})
	pu2 := logicalop.LogicalPartitionUnionAll{}.Init(ctx, 1)
	pu2.LogicalSchemaProducer.SetSchema(&expression.Schema{Columns: []*expression.Column{col1}})
	hasher1.Reset()
	hasher2.Reset()
	pu1.Hash64(hasher1)
	pu2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, pu1.Equals(pu2))

	pu2.LogicalSchemaProducer.SetSchema(&expression.Schema{Columns: []*expression.Column{col2}})
	hasher2.Reset()
	pu2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, pu1.Equals(pu2))
}

func TestLogicalMemTableHash64Equals(t *testing.T) {
	col1 := &expression.Column{
		ID:      1,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	col2 := &expression.Column{
		ID:      2,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	// test schema producer.
	ctx := mock.NewContext()
	m1 := logicalop.LogicalMemTable{}.Init(ctx, 1)
	m1.LogicalSchemaProducer.SetSchema(&expression.Schema{Columns: []*expression.Column{col1}})
	m2 := logicalop.LogicalMemTable{}.Init(ctx, 1)
	m2.LogicalSchemaProducer.SetSchema(&expression.Schema{Columns: []*expression.Column{col1}})
	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	m1.Hash64(hasher1)
	m2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, m1.Equals(m2))

	m2.LogicalSchemaProducer.SetSchema(&expression.Schema{Columns: []*expression.Column{col2}})
	hasher2.Reset()
	m2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, m1.Equals(m2))

	m2.LogicalSchemaProducer.SetSchema(&expression.Schema{Columns: []*expression.Column{col1}})
	m2.DBName = ast.NewCIStr("d1")
	hasher2.Reset()
	m2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, m1.Equals(m2))

	m2.DBName = ast.NewCIStr("")
	m2.TableInfo = &model.TableInfo{ID: 1}
	hasher2.Reset()
	m2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, m1.Equals(m2))

	m2.TableInfo = &model.TableInfo{}
	hasher2.Reset()
	m2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, m1.Equals(m2))

	m2.TableInfo = nil
	hasher2.Reset()
	m2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, m1.Equals(m2))

	m1.TableInfo = &model.TableInfo{ID: 1}
	hasher1.Reset()
	m1.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, m1.Equals(m2))
}

func TestLogicalSchemaProducerHash64Equals(t *testing.T) {
	col1 := &expression.Column{
		ID:      1,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	col2 := &expression.Column{
		ID:      2,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	ctx := mock.NewContext()
	d1 := logicalop.DataSource{}.Init(ctx, 1)
	d1.LogicalSchemaProducer.SetSchema(&expression.Schema{Columns: []*expression.Column{col1}})
	d2 := logicalop.DataSource{}.Init(ctx, 1)
	d2.LogicalSchemaProducer.SetSchema(&expression.Schema{Columns: []*expression.Column{col1}})

	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	d1.Hash64(hasher1)
	d2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, d1.Equals(d2))

	d2.LogicalSchemaProducer.SetSchema(&expression.Schema{Columns: []*expression.Column{col2}})
	hasher2.Reset()
	d2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, d1.Equals(d2))

	d1.DBName = ast.NewCIStr("test")
	d1.TableInfo = &model.TableInfo{Name: ast.NewCIStr("t")}
	commitTSCol := d1.NewExtraCommitTSSchemaCol()
	require.Equal(t, mysql.TypeLonglong, commitTSCol.RetType.GetType())
	require.True(t, mysql.HasUnsignedFlag(commitTSCol.RetType.GetFlag()))
}

func TestLogicalMaxOneRowHash64Equals(t *testing.T) {
	ctx := mock.NewContext()
	m1 := logicalop.LogicalMaxOneRow{}.Init(ctx, 1)
	m2 := logicalop.LogicalMaxOneRow{}.Init(ctx, 1)
	// since logical max one row doesn't have any elements, they are always indicate
	// that they are equal.
	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	m1.Hash64(hasher1)
	m2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, m1.Equals(m2))

	m2.SetID(m1.ID())
	hasher2.Reset()
	m2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, m1.Equals(m2))
}

func TestLogicalLimitHash64Equals(t *testing.T) {
	col1 := &expression.Column{
		ID:      1,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	col2 := &expression.Column{
		ID:      2,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	limit1 := &logicalop.LogicalLimit{
		PartitionBy: []property.SortItem{{Col: col1, Desc: true}},
		Offset:      1,
		Count:       1,
	}
	limit2 := &logicalop.LogicalLimit{
		PartitionBy: []property.SortItem{{Col: col1, Desc: true}},
		Offset:      1,
		Count:       1,
	}
	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	limit1.Hash64(hasher1)
	limit2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, limit1.Equals(limit2))

	limit2.PartitionBy = []property.SortItem{{Col: col2, Desc: true}}
	hasher2.Reset()
	limit2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, limit1.Equals(limit2))

	limit2.PartitionBy = []property.SortItem{{Col: col1, Desc: true}}
	limit2.Offset = 2
	hasher2.Reset()
	limit2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, limit1.Equals(limit2))

	limit2.Offset = 1
	limit2.Count = 2
	hasher2.Reset()
	limit2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, limit1.Equals(limit2))

	limit2.Count = 1
	hasher2.Reset()
	limit2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, limit1.Equals(limit2))
}

func TestLogicalExpandHash64Equals(t *testing.T) {
	col1 := &expression.Column{
		ID:      1,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	col2 := &expression.Column{
		ID:      2,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	expand1 := &logicalop.LogicalExpand{
		DistinctGroupByCol: []*expression.Column{col1},
		DistinctGbyExprs:   []expression.Expression{col1},
		DistinctSize:       1,
		RollupGroupingSets: nil,
		LevelExprs:         nil,
		GID:                col1,
		GPos:               col1,
	}
	expand2 := &logicalop.LogicalExpand{
		DistinctGroupByCol: []*expression.Column{col1},
		DistinctGbyExprs:   []expression.Expression{col1},
		DistinctSize:       1,
		RollupGroupingSets: nil,
		LevelExprs:         nil,
		GID:                col1,
		GPos:               col1,
	}
	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	expand1.Hash64(hasher1)
	expand2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, expand1.Equals(expand2))

	expand2.DistinctGroupByCol = []*expression.Column{col2}
	hasher2.Reset()
	expand2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, expand1.Equals(expand2))

	expand2.DistinctGroupByCol = []*expression.Column{col1}
	expand2.DistinctGbyExprs = []expression.Expression{col2}
	hasher2.Reset()
	expand2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, expand1.Equals(expand2))

	expand2.DistinctGbyExprs = []expression.Expression{col1}
	expand2.DistinctSize = 2
	hasher2.Reset()
	expand2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, expand1.Equals(expand2))

	expand2.DistinctSize = 1
	expand2.RollupGroupingSets = expression.GroupingSets{expression.GroupingSet{expression.GroupingExprs{col1}}}
	hasher2.Reset()
	expand2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, expand1.Equals(expand2))

	expand2.RollupGroupingSets = nil
	expand2.LevelExprs = [][]expression.Expression{{col1}}
	hasher2.Reset()
	expand2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, expand1.Equals(expand2))

	expand2.LevelExprs = nil
	expand2.GID = col2
	hasher2.Reset()
	expand2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, expand1.Equals(expand2))

	expand2.GID = col1
	expand2.GPos = col2
	hasher2.Reset()
	expand2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, expand1.Equals(expand2))

	expand2.GPos = col1
	hasher2.Reset()
	expand2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, expand1.Equals(expand2))
}

func TestDataSourceHash64EqualsIncludesFTSQuery(t *testing.T) {
	newDataSource := func(query string) *logicalop.DataSource {
		alias := ast.NewCIStr("t")
		queryInfo := &tipb.FTSQueryInfo{
			QueryType: tipb.FTSQueryType_FTSQueryTypeWithScore,
			IndexId:   3,
			QueryFunc: tipb.ScalarFuncSig_FTSMatchWord,
			MatchExpr: []tipb.Expr{{Tp: tipb.ExprType_ScalarFunc, Sig: tipb.ScalarFuncSig_FTSMatchWord, Val: []byte(query)}},
		}
		return &logicalop.DataSource{
			TableInfo: &model.TableInfo{ID: 1}, TableAsName: &alias, Columns: []*model.ColumnInfo{{ID: 2}},
			PossibleAccessPaths: []*util.AccessPath{{Index: &model.IndexInfo{ID: 3}, FTSQueryInfo: queryInfo}},
		}
	}

	left := newDataSource("foo")
	right := newDataSource("foo")
	leftHasher := base.NewHashEqualer()
	rightHasher := base.NewHashEqualer()
	left.Hash64(leftHasher)
	right.Hash64(rightHasher)
	require.True(t, left.Equals(right))
	require.Equal(t, leftHasher.Sum64(), rightHasher.Sum64())

	right.FTSQueryInfo().MatchExpr[0].Val = []byte("bar")
	rightHasher.Reset()
	right.Hash64(rightHasher)
	require.False(t, left.Equals(right))
	require.NotEqual(t, leftHasher.Sum64(), rightHasher.Sum64())
}

func TestLogicalApplyHash64Equals(t *testing.T) {
	col1 := &expression.Column{
		ID:      1,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	col2 := &expression.Column{
		ID:      2,
		Index:   1,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	col3 := &expression.Column{
		ID:      3,
		Index:   2,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	ctx := mock.NewContext()
	eq, err := expression.NewFunction(ctx, ast.EQ, types.NewFieldType(mysql.TypeLonglong), col1, col2)
	require.Nil(t, err)
	join := &logicalop.LogicalJoin{
		JoinType:        plannerbase.InnerJoin,
		EqualConditions: []*expression.ScalarFunction{eq.(*expression.ScalarFunction)},
	}
	la1 := &logicalop.LogicalApply{
		LogicalJoin: *join,
		CorCols:     []*expression.CorrelatedColumn{{Column: *col3}},
	}
	la2 := &logicalop.LogicalApply{
		LogicalJoin: *join,
		CorCols:     []*expression.CorrelatedColumn{{Column: *col3}},
	}
	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	la1.Hash64(hasher1)
	la2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, la1.Equals(la2))

	la2.CorCols = []*expression.CorrelatedColumn{{Column: *col2}}
	hasher2.Reset()
	la2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, la1.Equals(la2))

	la2.CorCols = []*expression.CorrelatedColumn{{Column: *col3}}
	la2.NoDecorrelate = true
	hasher2.Reset()
	la2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, la1.Equals(la2))

	la2.NoDecorrelate = false
	hasher2.Reset()
	la2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, la1.Equals(la2))
}

func TestLogicalJoinHash64Equals(t *testing.T) {
	col1 := &expression.Column{
		ID:      1,
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	col2 := &expression.Column{
		ID:      2,
		Index:   1,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	ctx := mock.NewContext()
	eq, err := expression.NewFunction(ctx, ast.EQ, types.NewFieldType(mysql.TypeLonglong), col1, col2)
	require.Nil(t, err)
	la1 := &logicalop.LogicalJoin{
		JoinType:        plannerbase.InnerJoin,
		EqualConditions: []*expression.ScalarFunction{eq.(*expression.ScalarFunction)},
	}
	la2 := &logicalop.LogicalJoin{
		JoinType:        plannerbase.InnerJoin,
		EqualConditions: []*expression.ScalarFunction{eq.(*expression.ScalarFunction)},
	}
	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	la1.Hash64(hasher1)
	la2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, la1.Equals(la2))

	la2.JoinType = plannerbase.AntiSemiJoin
	hasher2.Reset()
	la2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, la1.Equals(la2))

	la2.JoinType = plannerbase.InnerJoin
	eq2, err2 := expression.NewFunction(ctx, ast.EQ, types.NewFieldType(mysql.TypeLonglong), col2, col1)
	require.Nil(t, err2)
	la2.EqualConditions = []*expression.ScalarFunction{eq2.(*expression.ScalarFunction)}
	hasher2.Reset()
	la2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, la1.Equals(la2))

	la2.EqualConditions = nil
	gt, err3 := expression.NewFunction(ctx, ast.EQ, types.NewFieldType(mysql.TypeLonglong), col1, col2)
	require.Nil(t, err3)
	la2.OtherConditions = []expression.Expression{gt}
	hasher2.Reset()
	la2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, la1.Equals(la2))

	la1.EqualConditions = []*expression.ScalarFunction{}
	la2.OtherConditions = nil
	la2.EqualConditions = nil
	hasher1.Reset()
	hasher2.Reset()
	la1.Hash64(hasher1)
	la2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, la1.Equals(la2))

	la2.EqualConditions = []*expression.ScalarFunction{}
	hasher2.Reset()
	la2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, la1.Equals(la2))
}

func TestLogicalAggregationHash64Equals(t *testing.T) {
	col := &expression.Column{
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	ctx := mock.NewContext()
	desc, err := aggregation.NewAggFuncDesc(ctx, ast.AggFuncAvg, []expression.Expression{col}, true)
	require.Nil(t, err)
	la1 := &logicalop.LogicalAggregation{
		AggFuncs:     []*aggregation.AggFuncDesc{desc},
		GroupByItems: []expression.Expression{col},
		PossibleProperties: plannerbase.PossiblePropertiesInfo{
			Orders: [][]*expression.Column{{col}},
		},
	}
	la2 := &logicalop.LogicalAggregation{
		AggFuncs:     []*aggregation.AggFuncDesc{desc},
		GroupByItems: []expression.Expression{col},
		PossibleProperties: plannerbase.PossiblePropertiesInfo{
			Orders: [][]*expression.Column{{col}},
		},
	}
	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	la1.Hash64(hasher1)
	la2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, la1.Equals(la2))

	la2.GroupByItems = []expression.Expression{}
	hasher2.Reset()
	la2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, la1.Equals(la2))

	la2.GroupByItems = []expression.Expression{col}
	la2.PossibleProperties = plannerbase.PossiblePropertiesInfo{
		Orders: [][]*expression.Column{{}},
	}
	hasher2.Reset()
	la2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, la1.Equals(la2))

	la2.PossibleProperties = plannerbase.PossiblePropertiesInfo{
		Orders:     [][]*expression.Column{{col}},
		HasTiFlash: true,
	}
	hasher2.Reset()
	la2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, la1.Equals(la2))
}

func MockFunc(sctx expression.EvalContext, lhsArg, rhsArg expression.Expression, lhsRow, rhsRow chunk.Row) (int64, bool, error) {
	return 0, false, nil
}
func MockFunc2(sctx expression.EvalContext, lhsArg, rhsArg expression.Expression, lhsRow, rhsRow chunk.Row) (int64, bool, error) {
	return 0, false, nil
}

func TestFrameBoundHash64Equals(t *testing.T) {
	col := &expression.Column{
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	col2 := &expression.Column{
		Index:    1,
		UniqueID: 1,
		RetType:  types.NewFieldType(mysql.TypeLonglong),
	}
	fb1 := &logicalop.FrameBound{
		Type:            ast.Preceding,
		UnBounded:       true,
		Num:             1,
		CalcFuncs:       []expression.Expression{col},
		CompareCols:     []expression.Expression{col},
		CmpFuncs:        []expression.CompareFunc{MockFunc},
		CmpDataType:     1,
		IsExplicitRange: false,
	}
	fb2 := &logicalop.FrameBound{
		Type:            ast.Preceding,
		UnBounded:       true,
		Num:             1,
		CalcFuncs:       []expression.Expression{col},
		CompareCols:     []expression.Expression{col},
		CmpFuncs:        []expression.CompareFunc{MockFunc},
		CmpDataType:     1,
		IsExplicitRange: false,
	}
	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	fb1.Hash64(hasher1)
	fb2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, fb1.Equals(fb2))

	fb2.Type = ast.CurrentRow
	hasher2.Reset()
	fb2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, fb1.Equals(fb2))

	fb2.Type = ast.Preceding
	fb2.UnBounded = false
	hasher2.Reset()
	fb2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, fb1.Equals(fb2))

	fb2.UnBounded = true
	fb2.Num = 2
	hasher2.Reset()
	fb2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, fb1.Equals(fb2))

	fb2.Num = 1
	fb2.CalcFuncs = []expression.Expression{col2}
	hasher2.Reset()
	fb2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, fb1.Equals(fb2))

	fb2.CalcFuncs = []expression.Expression{col}
	fb2.CompareCols = []expression.Expression{col2}
	hasher2.Reset()
	fb2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, fb1.Equals(fb2))

	fb2.CompareCols = []expression.Expression{col}
	fb2.CmpFuncs = []expression.CompareFunc{MockFunc2}
	hasher2.Reset()
	fb2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, fb1.Equals(fb2))

	fb2.CmpFuncs = []expression.CompareFunc{MockFunc}
	hasher2.Reset()
	fb2.Hash64(hasher2)
	require.True(t, fb1.Equals(fb2))
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())

	fb2.CmpDataType = 2
	hasher2.Reset()
	fb2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, fb1.Equals(fb2))

	fb2.CmpDataType = 1
	fb2.IsExplicitRange = true
	hasher2.Reset()
	fb2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, fb1.Equals(fb2))
}

func TestFrameBoundClonePreservesNilSlicesForHashEquals(t *testing.T) {
	original := &logicalop.FrameBound{
		Type:            ast.Preceding,
		UnBounded:       true,
		Num:             1,
		CmpFuncs:        []expression.CompareFunc{MockFunc},
		CmpDataType:     1,
		IsExplicitRange: false,
	}
	cloned := original.Clone()

	require.Nil(t, cloned.CalcFuncs)
	require.Nil(t, cloned.CompareCols)

	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	original.Hash64(hasher1)
	cloned.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, original.Equals(cloned))
}

func TestWindowFrameHash64Equals(t *testing.T) {
	col := &expression.Column{
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	start := &logicalop.FrameBound{
		Type:            ast.Preceding,
		UnBounded:       true,
		Num:             1,
		CalcFuncs:       []expression.Expression{col},
		CompareCols:     []expression.Expression{col},
		CmpFuncs:        []expression.CompareFunc{MockFunc},
		CmpDataType:     1,
		IsExplicitRange: false,
	}
	end := start
	wf1 := &logicalop.WindowFrame{
		Type:  1,
		Start: start,
		End:   end,
	}
	wf2 := &logicalop.WindowFrame{
		Type:  1,
		Start: start,
		End:   end,
	}
	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	wf1.Hash64(hasher1)
	wf2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, wf1.Equals(wf2))

	wf2.Type = 2
	hasher2.Reset()
	wf2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, wf1.Equals(wf2))
}

func TestHandleColsHash64Equals(t *testing.T) {
	col1 := &expression.Column{
		UniqueID: 1,
		RetType:  types.NewFieldType(mysql.TypeLonglong),
	}
	col2 := &expression.Column{
		UniqueID: 2,
		RetType:  types.NewFieldType(mysql.TypeLonglong),
	}
	handles1 := util.NewCommonHandlesColsWithoutColsAlign(&model.TableInfo{ID: 1}, &model.IndexInfo{ID: 1}, []*expression.Column{col1, col2})
	handles2 := util.NewCommonHandlesColsWithoutColsAlign(&model.TableInfo{ID: 1}, &model.IndexInfo{ID: 1}, []*expression.Column{col1, col2})

	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	handles1.Hash64(hasher1)
	handles2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, handles1.Equals(handles2))

	handles2 = util.NewCommonHandlesColsWithoutColsAlign(&model.TableInfo{ID: 2}, &model.IndexInfo{ID: 1}, []*expression.Column{col1, col2})
	hasher2.Reset()
	handles2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, handles1.Equals(handles2))

	handles2 = util.NewCommonHandlesColsWithoutColsAlign(&model.TableInfo{ID: 1}, &model.IndexInfo{ID: 2}, []*expression.Column{col1, col2})
	hasher2.Reset()
	handles2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, handles1.Equals(handles2))

	handles2 = util.NewCommonHandlesColsWithoutColsAlign(&model.TableInfo{ID: 1}, &model.IndexInfo{ID: 1}, []*expression.Column{col2, col2})
	hasher2.Reset()
	handles2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, handles1.Equals(handles2))

	handles2 = util.NewCommonHandlesColsWithoutColsAlign(&model.TableInfo{ID: 1}, &model.IndexInfo{ID: 1}, []*expression.Column{col2, col1})
	hasher2.Reset()
	handles2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, handles1.Equals(handles2))

	handles2 = util.NewCommonHandlesColsWithoutColsAlign(&model.TableInfo{ID: 1}, &model.IndexInfo{ID: 1}, []*expression.Column{col1, col2})
	hasher2.Reset()
	handles2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, handles1.Equals(handles2))

	intH1 := util.NewIntHandleCols(col1)
	intH2 := util.NewIntHandleCols(col1)
	hasher1.Reset()
	hasher2.Reset()
	intH1.Hash64(hasher1)
	intH2.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, handles1.Equals(handles2))

	intH2 = util.NewIntHandleCols(col2)
	hasher2.Reset()
	intH2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, intH1.Equals(intH2))
}
