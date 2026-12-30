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

package notifier

import (
	"testing"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/stretchr/testify/require"
)

func TestEventString(t *testing.T) {
	// Create an Event object
	e := &SchemaChangeEvent{
		inner: &jsonSchemaChangeEvent{
			Tp: model.ActionAddColumn,
			TableInfo: &model.TableInfo{
				ID:   1,
				Name: ast.NewCIStr("Table1"),
			},
			AddedPartInfo: &model.PartitionInfo{
				Definitions: []model.PartitionDefinition{
					{ID: 2},
					{ID: 3},
				},
			},
			OldTableInfo: &model.TableInfo{
				ID:   4,
				Name: ast.NewCIStr("Table2"),
			},
			DroppedPartInfo: &model.PartitionInfo{
				Definitions: []model.PartitionDefinition{
					{ID: 5},
					{ID: 6},
				},
			},
			Columns: []*model.ColumnInfo{
				{ID: 7, Name: ast.NewCIStr("Column1")},
				{ID: 8, Name: ast.NewCIStr("Column2")},
			},
			Indexes: []*model.IndexInfo{
				{ID: 9, Name: ast.NewCIStr("Index1")},
				{ID: 10, Name: ast.NewCIStr("Index2")},
			},
		},
	}

	// Call the String method
	result := e.String()

	// Check the result
	expected := "(Event Type: add column, Table ID: 1, Table Name: Table1, Old Table ID: 4, Old Table Name: Table2," +
		" Partition ID: 2, Partition ID: 3, Dropped Partition ID: 5, Dropped Partition ID: 6, " +
		"Column ID: 7, Column Name: Column1, Column ID: 8, Column Name: Column2, " +
		"Index ID: 9, Index Name: Index1, Index ID: 10, Index Name: Index2)"
	require.Equal(t, expected, result)
}

func TestMVAlterEventConstructors(t *testing.T) {
	mvTbl := &model.TableInfo{
		ID:   101,
		Name: ast.NewCIStr("mv"),
	}
	oldMVTbl := mvTbl.Clone()
	mlogTbl := &model.TableInfo{
		ID:   102,
		Name: ast.NewCIStr("$mlog$t"),
	}
	oldMLogTbl := mlogTbl.Clone()

	alterMVRefresh := NewAlterMaterializedViewRefreshEvent(mvTbl, oldMVTbl)
	require.Equal(t, model.ActionAlterMaterializedViewRefresh, alterMVRefresh.GetType())
	require.Same(t, mvTbl, alterMVRefresh.GetAlterMaterializedViewRefreshInfo())
	require.Same(t, oldMVTbl, alterMVRefresh.inner.OldTableInfo)
	alterMVRefresh.SetMViewScheduleVersion(42, 101)
	data, err := alterMVRefresh.MarshalJSON()
	require.NoError(t, err)
	var event SchemaChangeEvent
	require.NoError(t, event.UnmarshalJSON(data))
	jobID, ver := event.GetMViewScheduleVersion()
	require.Equal(t, int64(42), jobID)
	require.Equal(t, int64(101), ver)

	alterMVAttrs := NewAlterMaterializedViewAttributesEvent(mvTbl, oldMVTbl)
	require.Equal(t, model.ActionAlterMaterializedViewAttributes, alterMVAttrs.GetType())
	require.Same(t, mvTbl, alterMVAttrs.GetAlterMaterializedViewAttributesInfo())
	require.Same(t, oldMVTbl, alterMVAttrs.inner.OldTableInfo)

	alterMLogPurge := NewAlterMaterializedViewLogPurgeEvent(mlogTbl, oldMLogTbl)
	require.Equal(t, model.ActionAlterMaterializedViewLogPurge, alterMLogPurge.GetType())
	require.Same(t, mlogTbl, alterMLogPurge.GetAlterMaterializedViewLogPurgeInfo())
	require.Same(t, oldMLogTbl, alterMLogPurge.inner.OldTableInfo)

	cutover := NewMViewRefreshOutOfPlaceCutoverEvent(mvTbl, oldMVTbl, mlogTbl, oldMLogTbl)
	require.Equal(t, model.ActionMViewRefreshOutOfPlaceCutover, cutover.GetType())
	newTableInfo, oldTableInfo := cutover.GetMViewRefreshOutOfPlaceCutoverInfo()
	require.Same(t, mvTbl, newTableInfo)
	require.Same(t, oldMVTbl, oldTableInfo)
	newMLogInfo, oldMLogInfo := cutover.GetMViewRefreshOutOfPlaceCutoverMLogInfo()
	require.Same(t, mlogTbl, newMLogInfo)
	require.Same(t, oldMLogTbl, oldMLogInfo)
	encoded, err := cutover.MarshalJSON()
	require.NoError(t, err)
	var decoded SchemaChangeEvent
	require.NoError(t, decoded.UnmarshalJSON(encoded))
	newMLogInfo, oldMLogInfo = decoded.GetMViewRefreshOutOfPlaceCutoverMLogInfo()
	require.Equal(t, mlogTbl, newMLogInfo)
	require.Equal(t, oldMLogTbl, oldMLogInfo)
	withoutLog := NewMViewRefreshOutOfPlaceCutoverEvent(mvTbl, oldMVTbl, nil, nil)
	newMLogInfo, oldMLogInfo = withoutLog.GetMViewRefreshOutOfPlaceCutoverMLogInfo()
	require.Nil(t, newMLogInfo)
	require.Nil(t, oldMLogInfo)
}

func TestDropSchemaEventMiniTableInfo(t *testing.T) {
	table := &model.TableInfo{
		ID:   101,
		Name: ast.NewCIStr("partitioned"),
		Partition: &model.PartitionInfo{
			Definitions: []model.PartitionDefinition{
				{ID: 201, Name: ast.NewCIStr("p0")},
				{ID: 202, Name: ast.NewCIStr("p1")},
			},
		},
	}

	miniTable := NewMiniTableInfoForSchemaEvent(table)
	require.Equal(t, &MiniTableInfoForSchemaEvent{
		ID:   101,
		Name: ast.NewCIStr("partitioned"),
		Partitions: []*MiniPartitionInfoForSchemaEvent{
			{ID: 201, Name: ast.NewCIStr("p0")},
			{ID: 202, Name: ast.NewCIStr("p1")},
		},
	}, miniTable)

	tables := []*MiniTableInfoForSchemaEvent{
		miniTable,
		NewMiniTableInfoForSchemaEvent(&model.TableInfo{ID: 102, MaterializedView: &model.MaterializedViewInfo{}}),
		NewMiniTableInfoForSchemaEvent(&model.TableInfo{ID: 103, MaterializedViewLog: &model.MaterializedViewLogInfo{}}),
	}
	event := NewDropSchemaEvent(&model.DBInfo{ID: 1, Name: ast.NewCIStr("test")}, tables)
	data, err := event.MarshalJSON()
	require.NoError(t, err)
	var decoded SchemaChangeEvent
	require.NoError(t, decoded.UnmarshalJSON(data))
	miniDBInfo := decoded.GetDropSchemaInfo()
	require.Equal(t, int64(1), miniDBInfo.ID)
	require.Equal(t, ast.NewCIStr("test"), miniDBInfo.Name)
	require.Equal(t, tables, miniDBInfo.Tables)
	require.False(t, miniDBInfo.Tables[0].IsMVOrMLog)
	require.True(t, miniDBInfo.Tables[1].IsMVOrMLog)
	require.True(t, miniDBInfo.Tables[2].IsMVOrMLog)
}
