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

package tables

import (
	"testing"

	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/types"
	"github.com/stretchr/testify/require"
)

func TestSingleHashPartitionColumn(t *testing.T) {
	cols := []*model.ColumnInfo{
		{ID: 1, Name: ast.NewCIStr("id"), Offset: 0, FieldType: *types.NewFieldType(mysql.TypeLonglong), State: model.StatePublic},
		{ID: 2, Name: ast.NewCIStr("k"), Offset: 1, FieldType: *types.NewFieldType(mysql.TypeLonglong), State: model.StatePublic},
	}
	defs := []model.PartitionDefinition{
		{ID: 1001, Name: ast.NewCIStr("p0")},
		{ID: 1002, Name: ast.NewCIStr("p1")},
		{ID: 1003, Name: ast.NewCIStr("p2")},
		{ID: 1004, Name: ast.NewCIStr("p3")},
	}
	makeTbl := func(pi *model.PartitionInfo) *partitionedTable {
		tblInfo := &model.TableInfo{
			ID:        100,
			Name:      ast.NewCIStr("t_hash"),
			Columns:   cols,
			State:     model.StatePublic,
			Partition: pi,
		}
		tbl, err := TableFromMeta(autoid.Allocators{}, tblInfo)
		require.NoError(t, err)
		return tbl.(*partitionedTable)
	}

	// Normal single-column HASH(k) enables fast path.
	pt := makeTbl(&model.PartitionInfo{
		Type:        ast.PartitionTypeHash,
		Expr:        "`k`",
		Num:         4,
		Enable:      true,
		Definitions: defs,
	})
	colOff, numParts, ok := pt.SingleHashPartitionColumn()
	require.True(t, ok)
	require.Equal(t, 1, colOff)
	require.Equal(t, uint64(4), numParts)

	// Complex expression HASH(k + 1) disables fast path.
	ptExpr := makeTbl(&model.PartitionInfo{
		Type:        ast.PartitionTypeHash,
		Expr:        "`k` + 1",
		Num:         4,
		Enable:      true,
		Definitions: defs,
	})
	_, _, ok = ptExpr.SingleHashPartitionColumn()
	require.False(t, ok)

	// Active partition DDL (even when DDLState == StatePublic) disables fast path.
	ptDDL := makeTbl(&model.PartitionInfo{
		Type:                ast.PartitionTypeHash,
		Expr:                "`k`",
		Num:                 4,
		Enable:              true,
		Definitions:         defs,
		DDLState:            model.StatePublic,
		DDLAction:           model.ActionReorganizePartition,
		AddingDefinitions:   []model.PartitionDefinition{{ID: 2001, Name: ast.NewCIStr("p_new")}},
		DroppingDefinitions: []model.PartitionDefinition{{ID: 1001, Name: ast.NewCIStr("p0")}},
	})
	_, _, ok = ptDDL.SingleHashPartitionColumn()
	require.False(t, ok)
}
