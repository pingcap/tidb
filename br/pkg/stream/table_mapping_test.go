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

package stream

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	backuppb "github.com/pingcap/kvproto/pkg/brpb"
	"github.com/pingcap/tidb/br/pkg/metautil"
	restoreutils "github.com/pingcap/tidb/br/pkg/restore/utils"
	"github.com/pingcap/tidb/br/pkg/utils"
	"github.com/pingcap/tidb/br/pkg/utils/consts"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/stretchr/testify/require"
)

// MockMetaInfoCollector implements the MetaInfoCollector interface for testing
type MockMetaInfoCollector struct {
	dbInfos         map[int64]*model.DBInfo
	dbTimestamps    map[int64]uint64
	tableInfos      map[int64]map[int64]*model.TableInfo
	tableTimestamps map[int64]map[int64]uint64
}

func NewMockMetaInfoCollector() *MockMetaInfoCollector {
	return &MockMetaInfoCollector{
		dbInfos:         make(map[int64]*model.DBInfo),
		dbTimestamps:    make(map[int64]uint64),
		tableInfos:      make(map[int64]map[int64]*model.TableInfo),
		tableTimestamps: make(map[int64]map[int64]uint64),
	}
}

func (m *MockMetaInfoCollector) OnDatabaseInfo(dbId int64, dbName string, commitTs uint64) {
	// only update if this is a newer timestamp
	if existingTs, exists := m.dbTimestamps[dbId]; !exists || commitTs > existingTs {
		dbInfo := &model.DBInfo{
			ID:   dbId,
			Name: pmodel.NewCIStr(dbName),
		}
		m.dbInfos[dbInfo.ID] = dbInfo
		m.dbTimestamps[dbId] = commitTs
	}
}

func (m *MockMetaInfoCollector) OnTableInfo(dbID, tableId int64, tableSimpleInfo *tableSimpleInfo, commitTs uint64) {
	if _, ok := m.tableInfos[dbID]; !ok {
		m.tableInfos[dbID] = make(map[int64]*model.TableInfo)
	}
	if _, ok := m.tableTimestamps[dbID]; !ok {
		m.tableTimestamps[dbID] = make(map[int64]uint64)
	}

	// only update if this is a newer timestamp
	if existingTs, exists := m.tableTimestamps[dbID][tableId]; !exists || commitTs > existingTs {
		tableInfo := &model.TableInfo{
			ID:   tableId,
			Name: pmodel.NewCIStr(tableSimpleInfo.Name),
		}
		m.tableInfos[dbID][tableInfo.ID] = tableInfo
		m.tableTimestamps[dbID][tableId] = commitTs
	}
}

func TestToProto(t *testing.T) {
	t.Run("persist the source schema independently of its target", func(t *testing.T) {
		input := []*backuppb.PitrDBMap{{
			Name: "target", SourceName: "source", SchemaRouted: true,
			IdMap: &backuppb.IDMap{UpstreamId: 1, DownstreamId: 900},
		}}
		tm := NewTableMappingManager()
		require.NoError(t, tm.FromDBReplaceMap(FromDBMapProto(input)))
		require.Equal(t, "source", tm.ToProto()[0].SourceName)
		require.Equal(t, "target", tm.ToProto()[0].Name)
	})

	var (
		dbName, tblName            string       = "db1", "t1"
		oldDBID                    UpstreamID   = 100
		newDBID                    DownstreamID = 200
		oldTblID, oldPID1, oldPID2 UpstreamID   = 101, 102, 103
		newTblID, newPID1, newPID2 DownstreamID = 201, 202, 203
	)

	// create table Replace
	tr := NewTableReplace(tblName, newTblID)
	tr.TargetDBName = "db2"
	tr.TargetDBID = 300
	tr.HasForeignKeys = true
	tr.ForeignKeyReferences = []ForeignKeyReference{{Schema: "db1", Table: "parent"}}
	tr.IsView = true
	tr.PartitionMap[oldPID1] = newPID1
	tr.PartitionMap[oldPID2] = newPID2
	tr.FilteredOut = true

	dr := NewDBReplace(dbName, newDBID)
	dr.TableMap[oldTblID] = tr
	dr.FilteredOut = true
	dr.Reused = true
	dr.SchemaRouted = true

	drs := make(map[UpstreamID]*DBReplace)
	drs[oldDBID] = dr

	// create schemas replace and test ToProto().
	tm := NewTableMappingManager()
	err := tm.FromDBReplaceMap(drs)
	require.NoError(t, err)

	dbMap := tm.ToProto()
	require.Equal(t, len(dbMap), 1)
	require.Equal(t, dbMap[0].Name, dbName)
	require.Equal(t, dbMap[0].IdMap.UpstreamId, oldDBID)
	require.Equal(t, dbMap[0].IdMap.DownstreamId, newDBID)
	require.Equal(t, dbMap[0].FilteredOut, true)
	require.Equal(t, dbMap[0].Reused, true)
	require.Equal(t, dbMap[0].SchemaRouted, true)

	tableMap := dbMap[0].Tables
	require.Equal(t, len(tableMap), 1)
	require.Equal(t, tableMap[0].Name, tblName)
	require.Equal(t, tableMap[0].IdMap.UpstreamId, oldTblID)
	require.Equal(t, tableMap[0].IdMap.DownstreamId, newTblID)
	require.Equal(t, tableMap[0].DownstreamDbName, tr.TargetDBName)
	require.Equal(t, tableMap[0].DownstreamDbId, tr.TargetDBID)
	require.Equal(t, tableMap[0].HasForeignKeys, tr.HasForeignKeys)
	require.Equal(t, []*backuppb.PitrForeignKeyReference{{Schema: "db1", Table: "parent"}}, tableMap[0].ForeignKeyReferences)
	require.Equal(t, tableMap[0].IsView, tr.IsView)
	require.Equal(t, tableMap[0].FilteredOut, true)

	partitionMap := tableMap[0].Partitions
	require.Equal(t, len(partitionMap), 2)

	if partitionMap[0].UpstreamId == oldPID1 {
		require.Equal(t, partitionMap[0].DownstreamId, newPID1)
		require.Equal(t, partitionMap[1].UpstreamId, oldPID2)
		require.Equal(t, partitionMap[1].DownstreamId, newPID2)
	} else {
		require.Equal(t, partitionMap[0].DownstreamId, newPID2)
		require.Equal(t, partitionMap[1].UpstreamId, oldPID1)
		require.Equal(t, partitionMap[1].DownstreamId, newPID1)
	}

	// test FromDBMapProto()
	drs2 := FromDBMapProto(dbMap)
	require.Equal(t, drs2, drs)

	// Old ID maps don't have table-level database fields and fall back to the
	// containing database mapping.
	tableMap[0].DownstreamDbName = ""
	tableMap[0].DownstreamDbId = 0
	drs2 = FromDBMapProto(dbMap)
	require.Equal(t, dbName, drs2[oldDBID].TableMap[oldTblID].EffectiveDBName(drs2[oldDBID]))
	require.Equal(t, newDBID, drs2[oldDBID].TableMap[oldTblID].EffectiveDBID(drs2[oldDBID]))
}

func TestMergeBaseDBReplace(t *testing.T) {
	tests := []struct {
		name     string
		existing map[UpstreamID]*DBReplace
		base     map[UpstreamID]*DBReplace
		expected map[UpstreamID]*DBReplace
	}{
		{
			name: "identity route preserves latest log names",
			existing: map[UpstreamID]*DBReplace{
				2: {
					Name: "latest_db",
					DbID: -2,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: -10, Name: "latest_table"},
					},
				},
			},
			base: map[UpstreamID]*DBReplace{
				1: {
					Name: "snapshot_db",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: 1010, Name: "snapshot_table"},
					},
				},
			},
			expected: map[UpstreamID]*DBReplace{
				1: {
					Name: "snapshot_db",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: 1010, Name: "snapshot_table"},
					},
				},
				2: {
					Name: "latest_db",
					DbID: -2,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: 1010, Name: "latest_table"},
					},
				},
			},
		},
		{
			name: "propagate table route across upstream database rename",
			existing: map[UpstreamID]*DBReplace{
				2: {
					Name: "db2",
					DbID: -2,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID:      -10,
							Name:         "target_table",
							TargetDBName: "target_db",
						},
					},
				},
			},
			base: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID:      1010,
							Name:         "target_table",
							TargetDBName: "target_db",
							TargetDBID:   3000,
						},
					},
				},
			},
			expected: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID:      1010,
							Name:         "target_table",
							TargetDBName: "target_db",
							TargetDBID:   3000,
						},
					},
				},
				2: {
					Name: "db2",
					DbID: -2,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID:      1010,
							Name:         "target_table",
							TargetDBName: "target_db",
							TargetDBID:   3000,
						},
					},
				},
			},
		},
		{
			name:     "merge into empty existing map",
			existing: map[UpstreamID]*DBReplace{},
			base: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: 1010, Name: "table1"},
					},
				},
			},
			expected: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: 1010, Name: "table1"},
					},
				},
			},
		},
		{
			name: "merge empty base map",
			existing: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: -1,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: -10, Name: "table1"},
					},
				},
			},
			base: map[UpstreamID]*DBReplace{},
			expected: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: -1,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: -10, Name: "table1"},
					},
				},
			},
		},
		{
			name: "merge new database with partitions",
			existing: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: -1,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID: -10,
							Name:    "table1",
							PartitionMap: map[UpstreamID]DownstreamID{
								100: -100,
							},
						},
					},
				},
			},
			base: map[UpstreamID]*DBReplace{
				2: {
					Name: "db2",
					DbID: 2000,
					TableMap: map[UpstreamID]*TableReplace{
						20: {
							TableID: 2020,
							Name:    "table2",
							PartitionMap: map[UpstreamID]DownstreamID{
								200: 2200,
							},
						},
					},
				},
			},
			expected: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: -1,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID: -10,
							Name:    "table1",
							PartitionMap: map[UpstreamID]DownstreamID{
								100: -100,
							},
						},
					},
				},
				2: {
					Name: "db2",
					DbID: 2000,
					TableMap: map[UpstreamID]*TableReplace{
						20: {
							TableID: 2020,
							Name:    "table2",
							PartitionMap: map[UpstreamID]DownstreamID{
								200: 2200,
							},
						},
					},
				},
			},
		},
		{
			name: "merge existing database with multiple tables",
			existing: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: -1,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: -10, Name: "table1"},
						11: {TableID: -11, Name: "table2"},
					},
				},
			},
			base: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: 1010, Name: "table1"},
						11: {TableID: 1011, Name: "table2"},
					},
				},
			},
			expected: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: 1010, Name: "table1"},
						11: {TableID: 1011, Name: "table2"},
					},
				},
			},
		},
		{
			name: "merge with complex partition updates",
			existing: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: -1,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID: -10,
							Name:    "table1",
							PartitionMap: map[UpstreamID]DownstreamID{
								100: -100,
								101: -101,
							},
						},
					},
				},
			},
			base: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID: 1010,
							Name:    "table1",
							PartitionMap: map[UpstreamID]DownstreamID{
								100: 1100,
								101: 1101,
								102: 1102, // new partition
							},
						},
					},
				},
			},
			expected: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID: 1010,
							Name:    "table1",
							PartitionMap: map[UpstreamID]DownstreamID{
								100: 1100,
								101: 1101,
								102: 1102,
							},
						},
					},
				},
			},
		},
		{
			name: "merge multiple databases with mixed states",
			existing: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: -1,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: -10, Name: "table1"},
					},
				},
				2: {
					Name: "db2",
					DbID: 2000,
					TableMap: map[UpstreamID]*TableReplace{
						20: {TableID: 2020, Name: "table2"},
					},
				},
			},
			base: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: 1010, Name: "table1"},
					},
				},
				3: {
					Name: "db3",
					DbID: 3000,
					TableMap: map[UpstreamID]*TableReplace{
						30: {TableID: 3030, Name: "table3"},
					},
				},
			},
			expected: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: 1010, Name: "table1"},
					},
				},
				2: {
					Name: "db2",
					DbID: 2000,
					TableMap: map[UpstreamID]*TableReplace{
						20: {TableID: 2020, Name: "table2"},
					},
				},
				3: {
					Name: "db3",
					DbID: 3000,
					TableMap: map[UpstreamID]*TableReplace{
						30: {TableID: 3030, Name: "table3"},
					},
				},
			},
		},
		{
			name: "merge with filtered fields",
			existing: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: -1,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID: -10,
							Name:    "table1",
							PartitionMap: map[UpstreamID]DownstreamID{
								100: -100,
							},
							FilteredOut: true,
						},
					},
					FilteredOut: true,
				},
			},
			base: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID: 1010,
							Name:    "table1",
							PartitionMap: map[UpstreamID]DownstreamID{
								100: 1100,
							},
							FilteredOut: true,
						},
					},
					FilteredOut: true,
				},
			},
			expected: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID: 1010,
							Name:    "table1",
							PartitionMap: map[UpstreamID]DownstreamID{
								100: 1100,
							},
							FilteredOut: true,
						},
					},
					FilteredOut: true,
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tm := NewTableMappingManager()
			tm.DBReplaceMap = tt.existing
			tm.MergeBaseDBReplace(tt.base)
			require.Equal(t, tt.expected, tm.DBReplaceMap)

			// Additional verification for deep equality of nested structures
			for dbID, dbReplace := range tt.expected {
				require.Contains(t, tm.DBReplaceMap, dbID)
				require.Equal(t, dbReplace.Name, tm.DBReplaceMap[dbID].Name)
				require.Equal(t, dbReplace.DbID, tm.DBReplaceMap[dbID].DbID)

				for tblID, tblReplace := range dbReplace.TableMap {
					require.Contains(t, tm.DBReplaceMap[dbID].TableMap, tblID)
					require.Equal(t, tblReplace.Name, tm.DBReplaceMap[dbID].TableMap[tblID].Name)
					require.Equal(t, tblReplace.TableID, tm.DBReplaceMap[dbID].TableMap[tblID].TableID)
					require.Equal(t, tblReplace.PartitionMap, tm.DBReplaceMap[dbID].TableMap[tblID].PartitionMap)
				}
			}
		})
	}

	t.Run("share one ID for a log-only target database", func(t *testing.T) {
		tm := NewTableMappingManager()
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {
				Name: "source_1",
				DbID: 101,
				TableMap: map[UpstreamID]*TableReplace{
					11: {Name: "target_1", TableID: 111, TargetDBName: "target_db"},
				},
			},
			2: {
				Name: "source_2",
				DbID: 102,
				TableMap: map[UpstreamID]*TableReplace{
					12: {Name: "target_2", TableID: 112, TargetDBName: "TARGET_DB"},
				},
			},
		}
		var requested int
		err := tm.ReplaceTemporaryIDs(context.Background(), func(_ context.Context, n int) ([]int64, error) {
			requested = n
			return []int64{900}, nil
		})
		require.NoError(t, err)
		require.Equal(t, 1, requested)
		require.Equal(t, int64(900), tm.DBReplaceMap[1].TableMap[11].TargetDBID)
		require.Equal(t, int64(900), tm.DBReplaceMap[2].TableMap[12].TargetDBID)

		targets, err := tm.TableRouteTargetDatabases()
		require.NoError(t, err)
		require.Len(t, targets, 1)
		require.Equal(t, int64(900), targets[0].ID)

		require.NoError(t, tm.RebindTableRouteTargetDatabaseID("TARGET_DB", 900, 901))
		require.Equal(t, int64(901), tm.DBReplaceMap[1].TableMap[11].TargetDBID)
		require.Equal(t, int64(901), tm.DBReplaceMap[2].TableMap[12].TargetDBID)
	})

	t.Run("share one temporary ID for the same upstream table across history buckets", func(t *testing.T) {
		// An upstream RENAME TABLE/EXCHANGE PARTITION can leave the same table ID
		// under two DBReplace buckets; they intentionally share one downstream ID.
		tm := NewTableMappingManager()
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {
				Name: "old_db",
				DbID: 101,
				TableMap: map[UpstreamID]*TableReplace{
					100: {Name: "t", TableID: -3},
				},
			},
			2: {
				Name: "new_db",
				DbID: 102,
				TableMap: map[UpstreamID]*TableReplace{
					100: {Name: "t", TableID: -3},
				},
			},
		}
		var requested int
		err := tm.ReplaceTemporaryIDs(context.Background(), func(_ context.Context, n int) ([]int64, error) {
			requested = n
			return []int64{900}, nil
		})
		require.NoError(t, err)
		require.Equal(t, 1, requested)
		require.Equal(t, int64(900), tm.DBReplaceMap[1].TableMap[100].TableID)
		require.Equal(t, int64(900), tm.DBReplaceMap[2].TableMap[100].TableID)
	})

	t.Run("schema-only route shares recreated database IDs", func(t *testing.T) {
		tm := NewTableMappingManager()
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {Name: "x", SourceName: "b", DbID: -1, SchemaRouted: true,
<<<<<<< HEAD
				SourceDBInfo: &model.DBInfo{ID: 1, Name: pmodel.NewCIStr("b"), Charset: "utf8mb4", Collate: "utf8mb4_bin"}},
			2: {Name: "x", SourceName: "b", DbID: -2, SchemaRouted: true,
				SourceDBInfo: &model.DBInfo{ID: 2, Name: pmodel.NewCIStr("b"), Charset: "latin1", Collate: "latin1_bin"}},
=======
				SourceDBInfo: &model.DBInfo{ID: 1, Name: ast.NewCIStr("b"), Charset: "utf8mb4", Collate: "utf8mb4_bin"}},
			2: {Name: "x", SourceName: "b", DbID: -2, SchemaRouted: true,
				SourceDBInfo: &model.DBInfo{ID: 2, Name: ast.NewCIStr("b"), Charset: "latin1", Collate: "latin1_bin"}},
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
		}
		tm.recordDatabaseEvent(1, 10, true)
		tm.recordDatabaseEvent(2, 20, false)
		var requested int
		err := tm.ReplaceTemporaryIDs(context.Background(), func(_ context.Context, n int) ([]int64, error) {
			requested = n
			ids := make([]int64, n)
			for i := range ids {
				ids[i] = int64(900 + i)
			}
			return ids, nil
		})
		require.NoError(t, err)
		require.Equal(t, 1, requested)
		require.Equal(t, int64(900), tm.DBReplaceMap[1].DbID)
		require.Equal(t, tm.DBReplaceMap[1].DbID, tm.DBReplaceMap[2].DbID)
		targets, err := tm.TableRouteTargetDatabases()
		require.NoError(t, err)
		require.Len(t, targets, 1)
		require.Equal(t, "latin1", targets[0].SourceDBInfo.Charset)
		require.Equal(t, int64(2), targets[0].SourceDBInfo.ID)
		tm.DBReplaceMap[2].DbID = 901
		err = tm.ReplaceTemporaryIDs(context.Background(), func(context.Context, int) ([]int64, error) {
			t.Fatal("conflicting allocated IDs must fail before allocation")
			return nil, nil
		})
		require.ErrorContains(t, err, "conflicting downstream IDs")
	})

	t.Run("schema route recreated source uses live owner settings", func(t *testing.T) {
		tm := NewTableMappingManager()
<<<<<<< HEAD
		oldInfo := &model.DBInfo{ID: 1, Name: pmodel.NewCIStr("b"), Charset: "utf8mb4", Collate: "utf8mb4_bin"}
		liveInfo := &model.DBInfo{ID: 2, Name: pmodel.NewCIStr("b"), Charset: "latin1", Collate: "latin1_bin"}
=======
		oldInfo := &model.DBInfo{ID: 1, Name: ast.NewCIStr("b"), Charset: "utf8mb4", Collate: "utf8mb4_bin"}
		liveInfo := &model.DBInfo{ID: 2, Name: ast.NewCIStr("b"), Charset: "latin1", Collate: "latin1_bin"}
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {Name: "x", SourceName: "b", DbID: 900, SchemaRouted: true, SourceDBInfo: oldInfo},
			2: {Name: "X", SourceName: "B", DbID: 900, SchemaRouted: true, SourceDBInfo: liveInfo},
		}
		tm.recordDatabaseEvent(1, 10, true)
		tm.recordDatabaseEvent(2, 20, false)
		targets, err := tm.TableRouteTargetDatabases()
		require.NoError(t, err)
		require.Len(t, targets, 1)
		require.Equal(t, int64(900), targets[0].ID)
		require.Same(t, liveInfo, targets[0].SourceDBInfo)
		require.Same(t, oldInfo, tm.DBReplaceMap[1].SourceDBInfo)
		require.Len(t, tm.DBReplaceMap, 2)

		// Historical aliases still participate in downstream ID validation.
		tm.DBReplaceMap[1].DbID = 901
		_, err = tm.TableRouteTargetDatabases()
		require.ErrorContains(t, err, "conflicting downstream IDs")
		tm.DBReplaceMap[1].DbID = 900

		// Unknown live settings cannot be repaired with obsolete settings.
		tm.DBReplaceMap[2].SourceDBInfo = nil
		targets, err = tm.TableRouteTargetDatabases()
		require.NoError(t, err)
		require.Nil(t, targets[0].SourceDBInfo)
		tm.DBReplaceMap[2].SourceDBInfo = liveInfo

		// Without a committed deletion, both owners must remain compatible.
		delete(tm.databaseEvents, 1)
		_, err = tm.TableRouteTargetDatabases()
		require.ErrorContains(t, err, "incompatible charset, collation, or placement policy")
		tm.recordDatabaseEvent(1, 10, true)

		// A deleted unrelated source or an unknown identity is not a predecessor.
		for _, sourceName := range []string{"other", ""} {
			tm.DBReplaceMap[1].SourceName = sourceName
			_, err = tm.TableRouteTargetDatabases()
			require.ErrorContains(t, err, "incompatible charset, collation, or placement policy")
		}
		tm.DBReplaceMap[1].SourceName = "b"

		// A deleted schema with no live successor keeps its existing behavior.
		delete(tm.DBReplaceMap, 2)
		targets, err = tm.TableRouteTargetDatabases()
		require.NoError(t, err)
		require.Same(t, oldInfo, targets[0].SourceDBInfo)
	})

	t.Run("historical aliases use the latest parent settings", func(t *testing.T) {
		tm := NewTableMappingManager()
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {
				Name: "a", DbID: 101,
<<<<<<< HEAD
				SourceDBInfo: &model.DBInfo{ID: 1, Name: pmodel.NewCIStr("a"), Charset: "utf8mb4", Collate: "utf8mb4_bin"},
=======
				SourceDBInfo: &model.DBInfo{ID: 1, Name: ast.NewCIStr("a"), Charset: "utf8mb4", Collate: "utf8mb4_bin"},
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
				TableMap:     map[UpstreamID]*TableReplace{11: {Name: "copy", TableID: 111, TargetDBName: "x", TargetDBID: 900}},
			},
			2: {
				Name: "b", DbID: 102,
<<<<<<< HEAD
				SourceDBInfo: &model.DBInfo{ID: 2, Name: pmodel.NewCIStr("b"), Charset: "latin1", Collate: "latin1_bin"},
=======
				SourceDBInfo: &model.DBInfo{ID: 2, Name: ast.NewCIStr("b"), Charset: "latin1", Collate: "latin1_bin"},
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
				TableMap:     map[UpstreamID]*TableReplace{11: {Name: "copy", TableID: 111, TargetDBName: "x", TargetDBID: 900}},
			},
		}
		tm.latestTableSources = map[UpstreamID]sourceTableLocation{11: {dbID: 2, name: "t", ts: 10}}
		tm.recordTableEvent(1, 11, 10, true)
		tm.recordTableEvent(2, 11, 10, false)
		tm.recordDatabaseEvent(1, 20, true)
		targets, err := tm.TableRouteTargetDatabases()
		require.NoError(t, err)
		require.Len(t, targets, 1)
		require.Equal(t, "latin1", targets[0].SourceDBInfo.Charset)
		require.Equal(t, int64(2), targets[0].SourceDBInfo.ID)
		require.Len(t, tm.DBReplaceMap[1].TableMap, 1)
		// A missing latest DBInfo cannot be repaired with the historical
		// parent's different settings; B3 must still reject target creation.
		tm.DBReplaceMap[2].SourceDBInfo = nil
		targets, err = tm.TableRouteTargetDatabases()
		require.NoError(t, err)
		require.Nil(t, targets[0].SourceDBInfo)
	})

	t.Run("carry source metadata into a table-route target database", func(t *testing.T) {
		tm := NewTableMappingManager()
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {
				Name:         "source_1",
				DbID:         101,
<<<<<<< HEAD
				SourceDBInfo: &model.DBInfo{ID: 1, Name: pmodel.NewCIStr("source_1"), Charset: "utf8mb4", Collate: "utf8mb4_bin"},
=======
				SourceDBInfo: &model.DBInfo{ID: 1, Name: ast.NewCIStr("source_1"), Charset: "utf8mb4", Collate: "utf8mb4_bin"},
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
				TableMap: map[UpstreamID]*TableReplace{
					11: {Name: "t1", TableID: 111, TargetDBName: "target_db", TargetDBID: 900},
				},
			},
		}
		targets, err := tm.TableRouteTargetDatabases()
		require.NoError(t, err)
		require.Len(t, targets, 1)
		require.Equal(t, "target_db", targets[0].Name)
		require.NotNil(t, targets[0].SourceDBInfo)
		require.Equal(t, "source_1", targets[0].SourceDBInfo.Name.O)
		require.Equal(t, "utf8mb4", targets[0].SourceDBInfo.Charset)
	})

	t.Run("pick a deterministic source metadata winner", func(t *testing.T) {
		tm := NewTableMappingManager()
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {
				Name:         "b_source",
				DbID:         101,
<<<<<<< HEAD
				SourceDBInfo: &model.DBInfo{ID: 1, Name: pmodel.NewCIStr("b_source"), Charset: "utf8mb4", Collate: "utf8mb4_bin"},
=======
				SourceDBInfo: &model.DBInfo{ID: 1, Name: ast.NewCIStr("b_source"), Charset: "utf8mb4", Collate: "utf8mb4_bin"},
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
				TableMap: map[UpstreamID]*TableReplace{
					11: {Name: "t1", TableID: 111, TargetDBName: "target_db", TargetDBID: 900},
				},
			},
			2: {
				Name:         "a_source",
				DbID:         102,
<<<<<<< HEAD
				SourceDBInfo: &model.DBInfo{ID: 2, Name: pmodel.NewCIStr("a_source"), Charset: "utf8mb4", Collate: "utf8mb4_bin"},
=======
				SourceDBInfo: &model.DBInfo{ID: 2, Name: ast.NewCIStr("a_source"), Charset: "utf8mb4", Collate: "utf8mb4_bin"},
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
				TableMap: map[UpstreamID]*TableReplace{
					12: {Name: "t2", TableID: 112, TargetDBName: "target_db", TargetDBID: 900},
				},
			},
		}
		targets, err := tm.TableRouteTargetDatabases()
		require.NoError(t, err)
		require.Len(t, targets, 1)
		require.NotNil(t, targets[0].SourceDBInfo)
		require.Equal(t, "a_source", targets[0].SourceDBInfo.Name.O)
	})

	t.Run("reject incompatible source metadata for one target database", func(t *testing.T) {
		tm := NewTableMappingManager()
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {
				Name:         "source_1",
				DbID:         101,
<<<<<<< HEAD
				SourceDBInfo: &model.DBInfo{ID: 1, Name: pmodel.NewCIStr("source_1"), Charset: "utf8mb4", Collate: "utf8mb4_bin"},
=======
				SourceDBInfo: &model.DBInfo{ID: 1, Name: ast.NewCIStr("source_1"), Charset: "utf8mb4", Collate: "utf8mb4_bin"},
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
				TableMap: map[UpstreamID]*TableReplace{
					11: {Name: "t1", TableID: 111, TargetDBName: "target_db", TargetDBID: 900},
				},
			},
			2: {
				Name:         "source_2",
				DbID:         102,
<<<<<<< HEAD
				SourceDBInfo: &model.DBInfo{ID: 2, Name: pmodel.NewCIStr("source_2"), Charset: "latin1", Collate: "latin1_bin"},
=======
				SourceDBInfo: &model.DBInfo{ID: 2, Name: ast.NewCIStr("source_2"), Charset: "latin1", Collate: "latin1_bin"},
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
				TableMap: map[UpstreamID]*TableReplace{
					12: {Name: "t2", TableID: 112, TargetDBName: "target_db", TargetDBID: 900},
				},
			},
		}
		_, err := tm.TableRouteTargetDatabases()
		require.ErrorContains(t, err, "incompatible charset, collation, or placement policy")
	})

	t.Run("schema route restores metadata and its target schema", func(t *testing.T) {
		tm := NewTableMappingManager()
		dbReplace := &DBReplace{
			Name:         "target_db",
			DbID:         900,
			SchemaRouted: true,
<<<<<<< HEAD
			SourceDBInfo: &model.DBInfo{ID: 1, Name: pmodel.NewCIStr("source_db"), Charset: "latin1", Collate: "latin1_bin"},
=======
			SourceDBInfo: &model.DBInfo{ID: 1, Name: ast.NewCIStr("source_db"), Charset: "latin1", Collate: "latin1_bin"},
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
			TableMap: map[UpstreamID]*TableReplace{
				11: {Name: "t1", TableID: 111, TargetDBName: "other_db", TargetDBID: 901},
			},
		}
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{1: dbReplace}

		// A schema rule restores the schema itself even when all of its tables are
		// overridden to another target schema.
		require.True(t, dbReplace.RestoresDatabaseMetadata())

		targets, err := tm.TableRouteTargetDatabases()
		require.NoError(t, err)
		require.Len(t, targets, 2)
		byName := make(map[string]TargetDatabase, len(targets))
		for _, target := range targets {
			byName[target.Name] = target
		}
		require.Equal(t, int64(900), byName["target_db"].ID)
		require.NotNil(t, byName["target_db"].SourceDBInfo)
		require.Equal(t, int64(901), byName["other_db"].ID)

		// The flag must survive a persisted PiTR ID map round-trip, otherwise a
		// resume would stop replaying the target schema's DBInfo.
		restored := FromDBMapProto(tm.ToProto())
		require.True(t, restored[1].SchemaRouted)
		require.True(t, restored[1].RestoresDatabaseMetadata())
	})

	t.Run("share and rebind a filtered database alias", func(t *testing.T) {
		tm := NewTableMappingManager()
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {
				Name: "source",
				DbID: 101,
				TableMap: map[UpstreamID]*TableReplace{
					11: {Name: "copy", TableID: 111, TargetDBName: "target_db", TargetDBID: -2},
				},
			},
			2: {
				Name:        "TARGET_DB",
				DbID:        -2,
				TableMap:    map[UpstreamID]*TableReplace{},
				FilteredOut: true,
			},
		}
		var requested int
		err := tm.ReplaceTemporaryIDs(context.Background(), func(_ context.Context, n int) ([]int64, error) {
			requested = n
			return []int64{900}, nil
		})
		require.NoError(t, err)
		require.Equal(t, 1, requested)
		require.Equal(t, int64(900), tm.DBReplaceMap[1].TableMap[11].TargetDBID)
		require.Equal(t, int64(900), tm.DBReplaceMap[2].DbID)

		require.NoError(t, tm.RebindTableRouteTargetDatabaseID("target_db", 900, 901))
		require.Equal(t, int64(901), tm.DBReplaceMap[1].TableMap[11].TargetDBID)
		require.Equal(t, int64(901), tm.DBReplaceMap[2].DbID)
		require.Equal(t, int64(901), tm.globalIdMap[2])

		tm.DBReplaceMap[2].DbID = 902
		err = tm.RebindTableRouteTargetDatabaseID("target_db", 901, 903)
		require.ErrorContains(t, err, "expected provisional ID 901 or actual ID 903")
		require.Equal(t, int64(901), tm.DBReplaceMap[1].TableMap[11].TargetDBID)
	})

	t.Run("choose temporary database alias deterministically", func(t *testing.T) {
		tm := NewTableMappingManager()
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {
				Name: "source",
				DbID: 101,
				TableMap: map[UpstreamID]*TableReplace{
					11: {Name: "copy", TableID: 111, TargetDBName: "target_db"},
				},
			},
			2: {Name: "target_db", DbID: -3, TableMap: map[UpstreamID]*TableReplace{}, FilteredOut: true},
			3: {Name: "TARGET_DB", DbID: -2, TableMap: map[UpstreamID]*TableReplace{}, FilteredOut: true},
		}
		require.NoError(t, tm.assignSharedTargetDatabaseIDs())
		require.Equal(t, int64(-2), tm.DBReplaceMap[1].TableMap[11].TargetDBID)
		require.Equal(t, int64(-2), tm.DBReplaceMap[2].DbID)
		require.Equal(t, int64(-2), tm.DBReplaceMap[3].DbID)
	})

	t.Run("reject conflicting IDs for one target database", func(t *testing.T) {
		tm := NewTableMappingManager()
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {
				Name: "source",
				DbID: 101,
				TableMap: map[UpstreamID]*TableReplace{
					11: {Name: "target_1", TableID: 111, TargetDBName: "target_db", TargetDBID: 900},
				},
			},
			2: {Name: "TARGET_DB", DbID: 901, TableMap: map[UpstreamID]*TableReplace{}, FilteredOut: true},
		}
		err := tm.ReplaceTemporaryIDs(context.Background(), func(_ context.Context, _ int) ([]int64, error) {
			return nil, nil
		})
		require.ErrorContains(t, err, "conflicting downstream IDs")
	})

	t.Run("reject routed dependency objects", func(t *testing.T) {
		tm := NewTableMappingManager()
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {
				Name: "source",
				DbID: 101,
				TableMap: map[UpstreamID]*TableReplace{
					11: {
						Name:         "target_table",
						TableID:      111,
						TargetDBName: "target",
						TargetDBID:   201,
					},
					12: {Name: "identity_view", TableID: 112, IsView: true, HasForeignKeys: true},
				},
			},
		}
		require.ErrorContains(t, tm.ValidateRoutedDependencies(), "routed view")

		tm.DBReplaceMap[1].TableMap[12].IsView = false
		require.ErrorContains(t, tm.ValidateRoutedDependencies(), "foreign keys")

		tm.DBReplaceMap[1].TableMap[12].HasForeignKeys = false
		require.NoError(t, tm.ValidateRoutedDependencies())

		tm.DBReplaceMap[1].TableMap[12].IsView = true
		tm.DBReplaceMap[1].TableMap[11].TargetDBName = ""
		require.NoError(t, tm.ValidateRoutedDependencies())
	})

	t.Run("allow routed child when foreign key target is unchanged", func(t *testing.T) {
		tm := NewTableMappingManager()
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {
				Name: "source",
				TableMap: map[UpstreamID]*TableReplace{
					11: {
						Name: "target_child", TargetDBName: "target", HasForeignKeys: true,
						ForeignKeyReferences: []ForeignKeyReference{{Schema: "source", Table: "parent"}},
					},
				},
			},
		}
		route := func(schema, table string) (string, string, bool) {
			if schema == "source" && table == "child" {
				return "target", "target_child", true
			}
			return schema, table, false
		}
		require.NoError(t, tm.ValidateRoutedDependenciesWithRoute(route))

		tm.DBReplaceMap[1].TableMap[11].ForeignKeyReferences[0].Table = "target_parent"
		require.ErrorContains(t, tm.ValidateRoutedDependenciesWithRoute(func(schema, table string) (string, string, bool) {
			if schema == "source" && table == "target_parent" {
				return "target", "renamed_parent", true
			}
			return schema, table, false
		}), "foreign key reference")
	})

	t.Run("update one exact table route without remapping its source database", func(t *testing.T) {
		dom := domain.NewMockDomain()
		dom.MockInfoCacheAndLoadInfoSchema(createMockInfoSchemaWithDBs(map[string]int64{"target": 900}))

<<<<<<< HEAD
		sourceDB := &model.DBInfo{ID: 1, Name: pmodel.NewCIStr("source")}
		oldTable := &metautil.Table{
			DB:   sourceDB,
			Info: &model.TableInfo{ID: 11, Name: pmodel.NewCIStr("old_table")},
=======
		sourceDB := &model.DBInfo{ID: 1, Name: ast.NewCIStr("source")}
		oldTable := &metautil.Table{
			DB:   sourceDB,
			Info: &model.TableInfo{ID: 11, Name: ast.NewCIStr("old_table")},
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
		}
		tm := NewTableMappingManager()
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {
				Name: "source",
				DbID: 101,
				TableMap: map[UpstreamID]*TableReplace{
					11: {Name: "new_table", TableID: -11, TargetDBName: "target", TargetDBID: -1},
				},
			},
		}

		err := tm.UpdateDownstreamIds(
			[]*restoreutils.DatabaseRestorePlan{{
				Source: &metautil.Database{Info: sourceDB},
<<<<<<< HEAD
				Target: &model.DBInfo{Name: pmodel.NewCIStr("target")},
			}},
			[]*restoreutils.CreatedTable{{
				OldTable: oldTable,
				Table:    &model.TableInfo{ID: 911, Name: pmodel.NewCIStr("new_table")},
				TargetDB: pmodel.NewCIStr("target"),
=======
				Target: &model.DBInfo{Name: ast.NewCIStr("target")},
			}},
			[]*restoreutils.CreatedTable{{
				OldTable: oldTable,
				Table:    &model.TableInfo{ID: 911, Name: ast.NewCIStr("new_table")},
				TargetDB: ast.NewCIStr("target"),
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
			}},
			dom,
		)
		require.NoError(t, err)
		require.Equal(t, "source", tm.DBReplaceMap[1].Name)
		require.Equal(t, int64(101), tm.DBReplaceMap[1].DbID)
		require.Equal(t, int64(911), tm.DBReplaceMap[1].TableMap[11].TableID)
		require.Equal(t, int64(900), tm.DBReplaceMap[1].TableMap[11].TargetDBID)
	})

	t.Run("update identity route parent database ID", func(t *testing.T) {
		dom := domain.NewMockDomain()
		dom.MockInfoCacheAndLoadInfoSchema(createMockInfoSchemaWithDBs(map[string]int64{"source": 900}))

<<<<<<< HEAD
		sourceDB := &model.DBInfo{ID: 1, Name: pmodel.NewCIStr("source")}
=======
		sourceDB := &model.DBInfo{ID: 1, Name: ast.NewCIStr("source")}
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
		tm := NewTableMappingManager()
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {
				Name: "source",
				DbID: -1,
				TableMap: map[UpstreamID]*TableReplace{
					11: {Name: "table", TableID: -11},
				},
			},
		}

		err := tm.UpdateDownstreamIds(
			[]*restoreutils.DatabaseRestorePlan{{
				Source: &metautil.Database{Info: sourceDB},
				Target: sourceDB.Clone(),
			}},
			[]*restoreutils.CreatedTable{{
<<<<<<< HEAD
				OldTable: &metautil.Table{DB: sourceDB, Info: &model.TableInfo{ID: 11, Name: pmodel.NewCIStr("table")}},
				Table:    &model.TableInfo{ID: 911, Name: pmodel.NewCIStr("table")},
=======
				OldTable: &metautil.Table{DB: sourceDB, Info: &model.TableInfo{ID: 11, Name: ast.NewCIStr("table")}},
				Table:    &model.TableInfo{ID: 911, Name: ast.NewCIStr("table")},
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
			}},
			dom,
		)
		require.NoError(t, err)
		require.Equal(t, "source", tm.DBReplaceMap[1].Name)
		require.Equal(t, int64(900), tm.DBReplaceMap[1].DbID)
		require.Equal(t, int64(911), tm.DBReplaceMap[1].TableMap[11].TableID)
		require.Empty(t, tm.DBReplaceMap[1].TableMap[11].TargetDBName)
	})

	t.Run("fill schema name missing from the log scan", func(t *testing.T) {
		dom := domain.NewMockDomain()
		dom.MockInfoCacheAndLoadInfoSchema(createMockInfoSchemaWithDBs(map[string]int64{"test": 900}))

		// The log scan observed only a table DDL, so the source schema has no name.
		// The snapshot restore creates `test`, and its identity must be propagated
		// so the log phase can refresh the schema metadata and reset table modes.
<<<<<<< HEAD
		sourceDB := &model.DBInfo{ID: 1, Name: pmodel.NewCIStr("test")}
=======
		sourceDB := &model.DBInfo{ID: 1, Name: ast.NewCIStr("test")}
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
		tm := NewTableMappingManager()
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {
				Name: "",
				DbID: -1,
				TableMap: map[UpstreamID]*TableReplace{
					11: {Name: "snapshot_table1", TableID: -2},
				},
			},
		}

		err := tm.UpdateDownstreamIds(
			[]*restoreutils.DatabaseRestorePlan{{
				Source: &metautil.Database{Info: sourceDB},
				Target: sourceDB.Clone(),
			}},
			[]*restoreutils.CreatedTable{{
<<<<<<< HEAD
				OldTable: &metautil.Table{DB: sourceDB, Info: &model.TableInfo{ID: 11, Name: pmodel.NewCIStr("snapshot_table1")}},
				Table:    &model.TableInfo{ID: 911, Name: pmodel.NewCIStr("snapshot_table1")},
=======
				OldTable: &metautil.Table{DB: sourceDB, Info: &model.TableInfo{ID: 11, Name: ast.NewCIStr("snapshot_table1")}},
				Table:    &model.TableInfo{ID: 911, Name: ast.NewCIStr("snapshot_table1")},
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
			}},
			dom,
		)
		require.NoError(t, err)
		require.Equal(t, "test", tm.DBReplaceMap[1].Name)
		require.Equal(t, int64(900), tm.DBReplaceMap[1].DbID)
		require.Equal(t, int64(911), tm.DBReplaceMap[1].TableMap[11].TableID)
	})

	t.Run("update tables from multiple source databases routed to one target", func(t *testing.T) {
		dom := domain.NewMockDomain()
		dom.MockInfoCacheAndLoadInfoSchema(createMockInfoSchemaWithDBs(map[string]int64{"target": 900}))

<<<<<<< HEAD
		sourceDB1 := &model.DBInfo{ID: 1, Name: pmodel.NewCIStr("source_1")}
		sourceDB2 := &model.DBInfo{ID: 2, Name: pmodel.NewCIStr("source_2")}
=======
		sourceDB1 := &model.DBInfo{ID: 1, Name: ast.NewCIStr("source_1")}
		sourceDB2 := &model.DBInfo{ID: 2, Name: ast.NewCIStr("source_2")}
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
		tm := NewTableMappingManager()
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {
				Name: "source_1",
				DbID: 101,
				TableMap: map[UpstreamID]*TableReplace{
					11: {Name: "target_1", TableID: -11, TargetDBName: "target", TargetDBID: -1},
				},
			},
			2: {
				Name:   "source_2",
				DbID:   102,
				Reused: true,
				TableMap: map[UpstreamID]*TableReplace{
					12: {Name: "target_2", TableID: -12, TargetDBName: "target", TargetDBID: -1},
				},
			},
		}

		err := tm.UpdateDownstreamIds(
			[]*restoreutils.DatabaseRestorePlan{{
				Source: &metautil.Database{Info: sourceDB1},
<<<<<<< HEAD
				Target: &model.DBInfo{Name: pmodel.NewCIStr("target")},
			}},
			[]*restoreutils.CreatedTable{
				{
					OldTable: &metautil.Table{DB: sourceDB1, Info: &model.TableInfo{ID: 11, Name: pmodel.NewCIStr("old_1")}},
					Table:    &model.TableInfo{ID: 911, Name: pmodel.NewCIStr("target_1")},
					TargetDB: pmodel.NewCIStr("target"),
				},
				{
					OldTable: &metautil.Table{DB: sourceDB2, Info: &model.TableInfo{ID: 12, Name: pmodel.NewCIStr("old_2")}},
					Table:    &model.TableInfo{ID: 912, Name: pmodel.NewCIStr("target_2")},
					TargetDB: pmodel.NewCIStr("target"),
=======
				Target: &model.DBInfo{Name: ast.NewCIStr("target")},
			}},
			[]*restoreutils.CreatedTable{
				{
					OldTable: &metautil.Table{DB: sourceDB1, Info: &model.TableInfo{ID: 11, Name: ast.NewCIStr("old_1")}},
					Table:    &model.TableInfo{ID: 911, Name: ast.NewCIStr("target_1")},
					TargetDB: ast.NewCIStr("target"),
				},
				{
					OldTable: &metautil.Table{DB: sourceDB2, Info: &model.TableInfo{ID: 12, Name: ast.NewCIStr("old_2")}},
					Table:    &model.TableInfo{ID: 912, Name: ast.NewCIStr("target_2")},
					TargetDB: ast.NewCIStr("target"),
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
				},
			},
			dom,
		)
		require.NoError(t, err)
		require.Equal(t, "source_1", tm.DBReplaceMap[1].Name)
		require.Equal(t, int64(101), tm.DBReplaceMap[1].DbID)
		require.Equal(t, "source_2", tm.DBReplaceMap[2].Name)
		require.Equal(t, int64(102), tm.DBReplaceMap[2].DbID)
		require.True(t, tm.DBReplaceMap[2].Reused)
		require.Equal(t, int64(900), tm.DBReplaceMap[1].TableMap[11].TargetDBID)
		require.Equal(t, int64(900), tm.DBReplaceMap[2].TableMap[12].TargetDBID)
	})

	t.Run("update parent IDs for multiple schema routes merged into one target", func(t *testing.T) {
		dom := domain.NewMockDomain()
		dom.MockInfoCacheAndLoadInfoSchema(createMockInfoSchemaWithDBs(map[string]int64{"target": 900}))

<<<<<<< HEAD
		sourceDB1 := &model.DBInfo{ID: 1, Name: pmodel.NewCIStr("source_1")}
=======
		sourceDB1 := &model.DBInfo{ID: 1, Name: ast.NewCIStr("source_1")}
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
		tm := NewTableMappingManager()
		// Schema routing has already bound both source parents to the target
		// name before the snapshot create plan is merged.
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {
				Name: "target",
				DbID: -1,
				TableMap: map[UpstreamID]*TableReplace{
					11: {Name: "log_only_1", TableID: -11, TargetDBName: "target", TargetDBID: -1},
				},
			},
			2: {
				Name: "TARGET",
				DbID: -2,
				TableMap: map[UpstreamID]*TableReplace{
					22: {Name: "log_only_2", TableID: -22, TargetDBName: "TARGET", TargetDBID: -2},
				},
			},
		}

		err := tm.UpdateDownstreamIds(
			[]*restoreutils.DatabaseRestorePlan{{
				Source: &metautil.Database{Info: sourceDB1},
<<<<<<< HEAD
				Target: &model.DBInfo{Name: pmodel.NewCIStr("target")},
=======
				Target: &model.DBInfo{Name: ast.NewCIStr("target")},
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
			}},
			nil,
			dom,
		)
		require.NoError(t, err)
		require.Equal(t, "target", tm.DBReplaceMap[1].Name)
		require.Equal(t, int64(900), tm.DBReplaceMap[1].DbID)
		require.Equal(t, "target", tm.DBReplaceMap[2].Name)
		require.Equal(t, int64(900), tm.DBReplaceMap[2].DbID)
		require.Equal(t, int64(900), tm.DBReplaceMap[1].TableMap[11].TargetDBID)
		require.Equal(t, int64(900), tm.DBReplaceMap[2].TableMap[22].TargetDBID)
	})

	t.Run("target reuse does not leak across target schemas of one source database", func(t *testing.T) {
		dom := domain.NewMockDomain()
		dom.MockInfoCacheAndLoadInfoSchema(createMockInfoSchemaWithDBs(map[string]int64{"source": 800, "target": 900}))
<<<<<<< HEAD
		source := &metautil.Database{Info: &model.DBInfo{ID: 1, Name: pmodel.NewCIStr("source")}}
=======
		source := &metautil.Database{Info: &model.DBInfo{ID: 1, Name: ast.NewCIStr("source")}}
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))

		newManager := func() *TableMappingManager {
			tm := NewTableMappingManager()
			tm.DBReplaceMap = map[UpstreamID]*DBReplace{
				1: {
					Name: "source",
					DbID: -1,
					TableMap: map[UpstreamID]*TableReplace{
						11: {Name: "identity", TableID: -11},
						12: {Name: "routed", TableID: -12, TargetDBName: "target", TargetDBID: -2},
					},
				},
			}
			return tm
		}

		// The sibling target schema is reused, but the source schema's own target
		// is not, so its DBInfo must still be replayed during log restore.
		tm := newManager()
		err := tm.UpdateDownstreamIds(
			[]*restoreutils.DatabaseRestorePlan{
<<<<<<< HEAD
				{Source: source, Target: &model.DBInfo{Name: pmodel.NewCIStr("source")}},
				{Source: source, Target: &model.DBInfo{Name: pmodel.NewCIStr("target")}, Reused: true},
=======
				{Source: source, Target: &model.DBInfo{Name: ast.NewCIStr("source")}},
				{Source: source, Target: &model.DBInfo{Name: ast.NewCIStr("target")}, Reused: true},
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
			},
			nil,
			dom,
		)
		require.NoError(t, err)
		require.False(t, tm.DBReplaceMap[1].Reused)

		// The source schema's own target is reused, so replaying its DBInfo must be
		// skipped regardless of the sibling target.
		tm = newManager()
		err = tm.UpdateDownstreamIds(
			[]*restoreutils.DatabaseRestorePlan{
<<<<<<< HEAD
				{Source: source, Target: &model.DBInfo{Name: pmodel.NewCIStr("source")}, Reused: true},
				{Source: source, Target: &model.DBInfo{Name: pmodel.NewCIStr("target")}},
=======
				{Source: source, Target: &model.DBInfo{Name: ast.NewCIStr("source")}, Reused: true},
				{Source: source, Target: &model.DBInfo{Name: ast.NewCIStr("target")}},
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
			},
			nil,
			dom,
		)
		require.NoError(t, err)
		require.True(t, tm.DBReplaceMap[1].Reused)
	})

	t.Run("restore persisted route when the log scan cannot name the schema", func(t *testing.T) {
		tm := NewTableMappingManager()
		// The log scan saw a table DDL but no database DDL, so it could not
		// resolve the source schema name and silently dropped the route.
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {
				Name: "",
				DbID: -1,
				TableMap: map[UpstreamID]*TableReplace{
					11: {Name: "t", TableID: -2},
				},
			},
		}
		tm.MergeBaseDBReplace(map[UpstreamID]*DBReplace{
			1: {
				Name: "target",
				DbID: 900,
				TableMap: map[UpstreamID]*TableReplace{
					11: {Name: "copy", TableID: 901, TargetDBName: "target", TargetDBID: 900},
				},
			},
		})
		got := tm.DBReplaceMap[1].TableMap[11]
		require.Equal(t, "copy", got.Name)
		require.Equal(t, "target", got.TargetDBName)
		require.Equal(t, int64(900), got.TargetDBID)
	})

	t.Run("parent identity is independent of table route plan order", func(t *testing.T) {
		for _, targetFirst := range []bool{true, false} {
			for _, unnamedParent := range []bool{false, true} {
				dom := domain.NewMockDomain()
				dom.MockInfoCacheAndLoadInfoSchema(createMockInfoSchemaWithDBs(map[string]int64{"source": 800, "target": 900}))
<<<<<<< HEAD
				sourceDB := &model.DBInfo{ID: 1, Name: pmodel.NewCIStr("source")}
				source := &metautil.Database{Info: sourceDB}
				plans := []*restoreutils.DatabaseRestorePlan{
					{Source: source, Target: &model.DBInfo{Name: pmodel.NewCIStr("source")}},
					{Source: source, Target: &model.DBInfo{Name: pmodel.NewCIStr("target")}, Reused: true},
=======
				sourceDB := &model.DBInfo{ID: 1, Name: ast.NewCIStr("source")}
				source := &metautil.Database{Info: sourceDB}
				plans := []*restoreutils.DatabaseRestorePlan{
					{Source: source, Target: &model.DBInfo{Name: ast.NewCIStr("source")}},
					{Source: source, Target: &model.DBInfo{Name: ast.NewCIStr("target")}, Reused: true},
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
				}
				if targetFirst {
					plans[0], plans[1] = plans[1], plans[0]
				}
				tm := NewTableMappingManager()
				if unnamedParent {
					tm.DBReplaceMap[1] = NewDBReplace("", -1)
				}
				err := tm.UpdateDownstreamIds(plans, []*restoreutils.CreatedTable{
					{
<<<<<<< HEAD
						OldTable: &metautil.Table{DB: sourceDB, Info: &model.TableInfo{ID: 11, Name: pmodel.NewCIStr("t")}},
						Table:    &model.TableInfo{ID: 911, Name: pmodel.NewCIStr("copy")}, TargetDB: pmodel.NewCIStr("target"),
					},
					{
						OldTable: &metautil.Table{DB: sourceDB, Info: &model.TableInfo{ID: 12, Name: pmodel.NewCIStr("identity")}},
						Table:    &model.TableInfo{ID: 812, Name: pmodel.NewCIStr("identity")}, TargetDB: pmodel.NewCIStr("source"),
=======
						OldTable: &metautil.Table{DB: sourceDB, Info: &model.TableInfo{ID: 11, Name: ast.NewCIStr("t")}},
						Table:    &model.TableInfo{ID: 911, Name: ast.NewCIStr("copy")}, TargetDB: ast.NewCIStr("target"),
					},
					{
						OldTable: &metautil.Table{DB: sourceDB, Info: &model.TableInfo{ID: 12, Name: ast.NewCIStr("identity")}},
						Table:    &model.TableInfo{ID: 812, Name: ast.NewCIStr("identity")}, TargetDB: ast.NewCIStr("source"),
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
					},
				}, dom)
				require.NoError(t, err)
				parent := tm.DBReplaceMap[1]
				require.Equal(t, "source", parent.Name, "targetFirst=%v unnamedParent=%v", targetFirst, unnamedParent)
				require.Equal(t, int64(800), parent.DbID)
				require.False(t, parent.Reused)
				require.Equal(t, "source", parent.TableMap[12].EffectiveDBName(parent))
				require.Equal(t, int64(800), parent.TableMap[12].EffectiveDBID(parent))
				require.Equal(t, "target", parent.TableMap[11].EffectiveDBName(parent))
				require.Equal(t, int64(900), parent.TableMap[11].EffectiveDBID(parent))
			}
		}
	})

	t.Run("bind recreated IDs from persisted source schemas", func(t *testing.T) {
		tm := NewTableMappingManager()
		collector := NewMockMetaInfoCollector()
		require.NoError(t, tm.parseTableValueAndUpdateIdMapping(1, 22, 20, &tableSimpleInfo{Name: "t"}, collector))
		tm.MergeBaseDBReplace(map[UpstreamID]*DBReplace{
			1: {
				Name: "x", SourceName: "s", DbID: 800, SchemaRouted: true,
				TableMap: map[UpstreamID]*TableReplace{
					11: {Name: "copy", TableID: 901, TargetDBName: "y", TargetDBID: 900},
				},
			},
		})
		route := func(schema, table string) (string, string, bool) {
			if schema == "s" && table == "t" {
				return "y", "copy", true
			}
			if schema == "s" {
				return "x", table, true
			}
			return schema, table, false
		}
		require.NoError(t, tm.BindUnresolvedTableRoutes(route, true))
		parent := tm.DBReplaceMap[1]
		require.Equal(t, "s", parent.SourceName)
		require.Equal(t, "x", parent.Name)
		require.True(t, parent.SchemaRouted)
		require.Equal(t, "y", parent.TableMap[22].TargetDBName)
		require.Equal(t, "copy", parent.TableMap[22].Name)
		require.Equal(t, int64(0), parent.TableMap[22].TargetDBID)
		require.Equal(t, int64(900), parent.TableMap[11].TargetDBID)

		parent.SourceName = ""
		parent.TableMap[22].TargetDBName = ""
		require.ErrorContains(t, tm.BindUnresolvedTableRoutes(route, true), "cannot resolve source identity")
		require.NoError(t, tm.BindUnresolvedTableRoutes(route, false))
	})

	t.Run("bind historical buckets using the latest source location", func(t *testing.T) {
		tm := NewTableMappingManager()
		collector := NewMockMetaInfoCollector()
		require.NoError(t, tm.parseTableValueAndUpdateIdMapping(1, 22, 10, &tableSimpleInfo{Name: "old"}, collector))
		require.NoError(t, tm.parseTableValueAndUpdateIdMapping(2, 22, 20, &tableSimpleInfo{Name: "new"}, collector))
		tm.MergeBaseDBReplace(map[UpstreamID]*DBReplace{
			1: {Name: "s", SourceName: "s", DbID: 800, TableMap: map[UpstreamID]*TableReplace{}},
			2: {Name: "moved", SourceName: "moved", DbID: 900, TableMap: map[UpstreamID]*TableReplace{}},
		})
		require.NoError(t, tm.BindUnresolvedTableRoutes(func(schema, table string) (string, string, bool) {
			require.Equal(t, "moved", schema)
			require.Equal(t, "new", table)
			return "target", "copy", true
		}, true))
		require.Equal(t, "target", tm.DBReplaceMap[1].TableMap[22].TargetDBName)
		require.Equal(t, "target", tm.DBReplaceMap[2].TableMap[22].TargetDBName)
	})

	t.Run("a routed rename must not delete its surviving target", func(t *testing.T) {
		tm := NewTableMappingManager()
		collector := NewMockMetaInfoCollector()
		require.NoError(t, tm.parseTableValueAndUpdateIdMapping(1, 22, 10, &tableSimpleInfo{Name: "old"}, collector))
		require.NoError(t, tm.parseTableValueAndUpdateIdMapping(2, 22, 20, &tableSimpleInfo{Name: "new"}, collector))
		for dbID, name := range map[int64]string{1: "s", 2: "moved"} {
			db := tm.DBReplaceMap[dbID]
			db.Name, db.SourceName = name, name
			db.TableMap[22].TableID = 901
		}
		require.NoError(t, tm.BindUnresolvedTableRoutes(func(schema, table string) (string, string, bool) {
			require.Equal(t, "moved", schema)
			require.Equal(t, "new", table)
			return "target", "copy", true
		}, true))
		for _, db := range tm.DBReplaceMap {
			db.TableMap[22].TargetDBID = 1000
		}
		sr := MockEmptySchemasReplace(nil, tm.DBReplaceMap)
		for _, field := range [][]byte{meta.TableKey(22), meta.AutoIncrementIDKey(22), meta.AutoTableIDKey(22), meta.AutoRandomTableIDKey(22), meta.SequenceKey(22)} {
			rewritten, err := sr.RewriteMetaKvEntry(&kv.Entry{
				Key:   utils.EncodeTxnMetaKey(meta.DBkey(1), field, (1<<60)+20),
				Value: (&RawWriteCFValue{t: WriteTypeDelete, startTs: (1 << 60) + 19}).EncodeTo(),
			}, consts.WriteCF)
			require.NoError(t, err)
			require.Nil(t, rewritten, "the old alias tombstone collides with the new location's put")
		}
		require.Empty(t, sr.GetDeletedTables())
<<<<<<< HEAD
		value, err := json.Marshal(&model.TableInfo{ID: 22, Name: pmodel.NewCIStr("new")})
=======
		value, err := json.Marshal(&model.TableInfo{ID: 22, Name: ast.NewCIStr("new")})
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
		require.NoError(t, err)
		rewritten, err := sr.RewriteMetaKvEntry(&kv.Entry{
			Key: utils.EncodeTxnMetaKey(meta.DBkey(2), meta.TableKey(22), (1<<60)+19), Value: value,
		}, consts.DefaultCF)
		require.NoError(t, err)
		require.NotNil(t, rewritten)
		rewritten, err = sr.RewriteMetaKvEntry(&kv.Entry{
			Key:   utils.EncodeTxnMetaKey(meta.DBkey(2), meta.TableKey(22), (1<<60)+20),
			Value: (&RawWriteCFValue{t: WriteTypePut, startTs: (1 << 60) + 19}).EncodeTo(),
		}, consts.WriteCF)
		require.NoError(t, err)
		require.NotNil(t, rewritten)
		// A later actual DROP from the final location must still be replayed.
		rewritten, err = sr.RewriteMetaKvEntry(&kv.Entry{
			Key:   utils.EncodeTxnMetaKey(meta.DBkey(2), meta.TableKey(22), (1<<60)+30),
			Value: (&RawWriteCFValue{t: WriteTypeDelete, startTs: (1 << 60) + 29}).EncodeTo(),
		}, consts.WriteCF)
		require.NoError(t, err)
		require.NotNil(t, rewritten)
		require.Contains(t, sr.GetDeletedTables()[2], int64(22))
	})

	t.Run("ignore metadata-only IDs absent from the base map", func(t *testing.T) {
		tm := NewTableMappingManager()
		require.NoError(t, tm.ParseMetaKvAndUpdateIdMapping(&kv.Entry{
			Key: utils.EncodeTxnMetaKey(meta.DBkey(99), meta.AutoIncrementIDKey(11), 1<<60), Value: []byte("1"),
		}, consts.DefaultCF, 1<<60, NewMockMetaInfoCollector()))
		tm.MergeBaseDBReplace(map[UpstreamID]*DBReplace{})
		require.NoError(t, tm.BindUnresolvedTableRoutes(func(_, _ string) (string, string, bool) {
			t.Fatal("an ID without TableInfo or a baseline identity cannot be routed")
			return "", "", false
		}, true))
		require.True(t, tm.DBReplaceMap[99].TableMap[11].FilteredOut)
		require.True(t, tm.DBReplaceMap[99].FilteredOut)
		require.False(t, tm.DBReplaceMap[99].RestoresDatabaseMetadata())
	})

	t.Run("reject a legacy target name as an unverified source", func(t *testing.T) {
		tm := NewTableMappingManager()
		require.NoError(t, tm.parseTableValueAndUpdateIdMapping(1, 22, 20, &tableSimpleInfo{Name: "t"}, NewMockMetaInfoCollector()))
		tm.MergeBaseDBReplace(map[UpstreamID]*DBReplace{
			1: {Name: "x", DbID: 800, TableMap: map[UpstreamID]*TableReplace{
				11: {Name: "copy", TableID: 901, TargetDBName: "x", TargetDBID: 800},
			}},
		})
		called := false
		err := tm.BindUnresolvedTableRoutes(func(schema, table string) (string, string, bool) {
			called = true
			if schema == "s" && table == "t" {
				return "x", "copy", true
			}
			return schema, table, false
		}, true)
		require.ErrorContains(t, err, "cannot resolve source identity")
		require.False(t, called)
		require.Empty(t, tm.DBReplaceMap[1].SourceName)
	})

	t.Run("legacy parents cannot prove their source from Name alone", func(t *testing.T) {
		tm := NewTableMappingManager()
		collector := NewMockMetaInfoCollector()
		require.NoError(t, tm.parseTableValueAndUpdateIdMapping(1, 22, 10, &tableSimpleInfo{Name: "old"}, collector))
		require.NoError(t, tm.parseTableValueAndUpdateIdMapping(2, 22, 20, &tableSimpleInfo{Name: "new"}, collector))
		tm.MergeBaseDBReplace(map[UpstreamID]*DBReplace{
			1: {Name: "s", DbID: 800, TableMap: map[UpstreamID]*TableReplace{}},
			2: {Name: "moved", DbID: 900, TableMap: map[UpstreamID]*TableReplace{}},
		})
		require.ErrorContains(t, tm.BindUnresolvedTableRoutes(func(_, _ string) (string, string, bool) {
			t.Fatal("an unverified legacy name must not be routed")
			return "", "", false
		}, true), "cannot resolve source identity")
	})

	t.Run("validate surviving schema target owners", func(t *testing.T) {
		for _, testCase := range []struct {
			name      string
			configure func(*TableMappingManager)
			wantErr   bool
		}{
			{name: "identity source collides with routed baseline", wantErr: true},
			{name: "empty routed baseline still owns its target", wantErr: true, configure: func(tm *TableMappingManager) {
				tm.DBReplaceMap[1].TableMap = nil
			}},
			{name: "schema owner survives all table overrides", wantErr: true, configure: func(tm *TableMappingManager) {
				tm.DBReplaceMap[1].TableMap[11].TargetDBName = "other"
				tm.DBReplaceMap[1].TableMap[11].TargetDBID = 3
			}},
			{name: "committed schema deletion expires the old owner", configure: func(tm *TableMappingManager) {
				tm.recordDatabaseEvent(1, 20, true)
			}},
			{name: "filtered schema is not an owner", configure: func(tm *TableMappingManager) {
				tm.DBReplaceMap[1].FilteredOut = true
			}},
			{name: "table-only routes can share the target container", configure: func(tm *TableMappingManager) {
				tm.DBReplaceMap[1].Name = "b"
				tm.DBReplaceMap[1].SchemaRouted = false
			}},
			{name: "persisted aliases of the same source schema", configure: func(tm *TableMappingManager) {
				tm.DBReplaceMap[2].SourceName = "B"
				tm.DBReplaceMap[2].SchemaRouted = true
			}},
			{name: "legacy target name cannot prove the same source", wantErr: true, configure: func(tm *TableMappingManager) {
				tm.DBReplaceMap[1].SourceName = ""
			}},
		} {
			t.Run(testCase.name, func(t *testing.T) {
				tm := NewTableMappingManager()
				tm.DBReplaceMap[2] = &DBReplace{
					Name: "X", SourceName: "x", DbID: -2,
					TableMap: map[UpstreamID]*TableReplace{22: {Name: "u", TableID: -22}},
				}
				tm.recordDatabaseEvent(2, 30, false)
				tm.recordTableEvent(2, 22, 40, false)
				tm.MergeBaseDBReplace(map[UpstreamID]*DBReplace{
					1: {Name: "x", SourceName: "b", DbID: 1, SchemaRouted: true,
						TableMap: map[UpstreamID]*TableReplace{
							11: {Name: "dummy_table", TableID: 1001, TargetDBName: "x", TargetDBID: 1},
						}},
				})
				if testCase.configure != nil {
					testCase.configure(tm)
				}
				err := tm.ValidateUniqueTargetNames(context.Background(), createMockInfoSchemaWithDBs(map[string]int64{"x": 1}))
				if testCase.wantErr {
					require.ErrorContains(t, err, "same restore target database x")
					// Validation must fail before existing-ID reuse or allocation.
					require.Equal(t, int64(-2), tm.DBReplaceMap[2].DbID)
				} else {
					require.NoError(t, err)
				}
			})
		}

		t.Run("missing or replaced baseline target is not a live owner", func(t *testing.T) {
			tm := NewTableMappingManager()
			tm.DBReplaceMap = map[UpstreamID]*DBReplace{
				1: {Name: "x", SourceName: "b", DbID: 1, SchemaRouted: true},
				2: {Name: "x", SourceName: "x", DbID: -2},
			}
			tm.recordDatabaseEvent(2, 30, false)
			for _, dbs := range []map[string]int64{{}, {"x": 2}} {
				require.NoError(t, tm.ValidateUniqueTargetNames(context.Background(), createMockInfoSchemaWithDBs(dbs)))
			}
		})
	})

	t.Run("validate committed endpoint target names", func(t *testing.T) {
		put := func(t *testing.T, tm *TableMappingManager, dbID, tableID int64, ts uint64) {
			t.Helper()
			ts += 1 << 60
<<<<<<< HEAD
			value, err := json.Marshal(&model.TableInfo{ID: tableID, Name: pmodel.NewCIStr("t")})
=======
			value, err := json.Marshal(&model.TableInfo{ID: tableID, Name: ast.NewCIStr("t")})
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
			require.NoError(t, err)
			collector := NewMockMetaInfoCollector()
			require.NoError(t, tm.ParseMetaKvAndUpdateIdMapping(&kv.Entry{
				Key: utils.EncodeTxnMetaKey(meta.DBkey(dbID), meta.TableKey(tableID), ts-1), Value: value,
			}, consts.DefaultCF, ts-1, collector))
			require.NoError(t, tm.ParseMetaKvAndUpdateIdMapping(&kv.Entry{
				Key:   utils.EncodeTxnMetaKey(meta.DBkey(dbID), meta.TableKey(tableID), ts),
				Value: (&RawWriteCFValue{t: WriteTypePut, startTs: ts - 1}).EncodeTo(),
			}, consts.WriteCF, ts, collector))
			tr := tm.DBReplaceMap[dbID].TableMap[tableID]
			tr.TargetDBName, tr.Name = "target", "copy"
		}
		remove := func(t *testing.T, tm *TableMappingManager, dbID, tableID int64, ts uint64, writeType WriteType) {
			t.Helper()
			ts += 1 << 60
			require.NoError(t, tm.ParseMetaKvAndUpdateIdMapping(&kv.Entry{
				Key:   utils.EncodeTxnMetaKey(meta.DBkey(dbID), meta.TableKey(tableID), ts),
				Value: (&RawWriteCFValue{t: writeType, startTs: ts - 1}).EncodeTo(),
			}, consts.WriteCF, ts, NewMockMetaInfoCollector()))
		}
		t.Run("two live IDs with the same source name must conflict", func(t *testing.T) {
			tm := NewTableMappingManager()
			put(t, tm, 1, 11, 10)
			put(t, tm, 1, 22, 30)
			require.ErrorContains(t, tm.ValidateUniqueTargetNames(context.Background(), nil), "same restore target")
		})
		t.Run("committed truncate replacement is allowed", func(t *testing.T) {
			tm := NewTableMappingManager()
			put(t, tm, 1, 11, 10)
			remove(t, tm, 1, 11, 20, WriteTypeDelete)
			put(t, tm, 1, 22, 30)
			require.NoError(t, tm.ValidateUniqueTargetNames(context.Background(), nil))
			// Older records arriving later cannot revive the deleted predecessor.
			put(t, tm, 1, 11, 15)
			require.NoError(t, tm.ValidateUniqueTargetNames(context.Background(), nil))
		})
		t.Run("a rollback does not delete the predecessor", func(t *testing.T) {
			tm := NewTableMappingManager()
			put(t, tm, 1, 11, 10)
			remove(t, tm, 1, 11, 20, WriteTypeRollback)
			put(t, tm, 1, 22, 30)
			require.ErrorContains(t, tm.ValidateUniqueTargetNames(context.Background(), nil), "same restore target")
		})
		t.Run("rename removes only the old location", func(t *testing.T) {
			tm := NewTableMappingManager()
			put(t, tm, 1, 11, 10)
			remove(t, tm, 1, 11, 20, WriteTypeDelete)
			put(t, tm, 2, 11, 20)
			require.NoError(t, tm.ValidateUniqueTargetNames(context.Background(), nil))
			put(t, tm, 3, 22, 30)
			require.ErrorContains(t, tm.ValidateUniqueTargetNames(context.Background(), nil), "same restore target")
		})
		t.Run("database deletion removes its tables", func(t *testing.T) {
			tm := NewTableMappingManager()
			put(t, tm, 1, 11, 10)
			require.NoError(t, tm.ParseMetaKvAndUpdateIdMapping(&kv.Entry{
				Key:   utils.EncodeTxnMetaKey([]byte("DBs"), meta.DBkey(1), (1<<60)+20),
				Value: (&RawWriteCFValue{t: WriteTypeDelete, startTs: (1 << 60) + 19}).EncodeTo(),
			}, consts.WriteCF, (1<<60)+20, NewMockMetaInfoCollector()))
			put(t, tm, 2, 22, 30)
			require.NoError(t, tm.ValidateUniqueTargetNames(context.Background(), nil))
		})
		t.Run("baseline table without source names still participates", func(t *testing.T) {
			tm := NewTableMappingManager()
			tm.MergeBaseDBReplace(map[UpstreamID]*DBReplace{
				1: {Name: "target", DbID: 1, TableMap: map[UpstreamID]*TableReplace{
					11: {Name: "dummy_table", TableID: 1001},
				}},
			})
			put(t, tm, 2, 22, 30)
			tm.DBReplaceMap[2].TableMap[22].Name = "dummy_table"
			is := createMockInfoSchemaWithDBs(map[string]int64{"target": 1})
			require.ErrorContains(t, tm.ValidateUniqueTargetNames(context.Background(), is), "same restore target")
			tm.DBReplaceMap[1].TableMap[11].TableID = 1002
			require.NoError(t, tm.ValidateUniqueTargetNames(context.Background(), is))
		})
		t.Run("historical alias of one table ID keeps one identity", func(t *testing.T) {
			tm := NewTableMappingManager()
			// The same table ID appears under two source buckets after an upstream
			// cross-schema rename; both resolve to the same target, so they are one
			// surviving object rather than a duplicate target name.
			put(t, tm, 1, 11, 10)
			put(t, tm, 2, 11, 20)
			require.NoError(t, tm.ValidateUniqueTargetNames(context.Background(), nil))
			// A second, different identity for the same table ID is ambiguous and
			// must be rejected.
			tm.DBReplaceMap[2].TableMap[11].TargetDBName = "other"
			require.ErrorContains(t, tm.ValidateUniqueTargetNames(context.Background(), nil), "conflicting target identities")
		})
	})

	t.Run("record route for a snapshot-only table", func(t *testing.T) {
		dom := domain.NewMockDomain()
		dom.MockInfoCacheAndLoadInfoSchema(createMockInfoSchemaWithDBs(map[string]int64{"source": 800, "target": 900}))

<<<<<<< HEAD
		sourceDB := &model.DBInfo{ID: 1, Name: pmodel.NewCIStr("source")}
		targetDB := &model.DBInfo{ID: 900, Name: pmodel.NewCIStr("target")}
=======
		sourceDB := &model.DBInfo{ID: 1, Name: ast.NewCIStr("source")}
		targetDB := &model.DBInfo{ID: 900, Name: ast.NewCIStr("target")}
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
		tm := NewTableMappingManager()
		// The route was configured, but the table has no log event, so the log
		// mapping has no entry for it and cannot carry a route marker.
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {
				Name:     "source",
				DbID:     800,
				TableMap: map[UpstreamID]*TableReplace{},
			},
		}

		err := tm.UpdateDownstreamIds(
			[]*restoreutils.DatabaseRestorePlan{
				{Source: &metautil.Database{Info: sourceDB}, Target: sourceDB.Clone()},
				{Source: &metautil.Database{Info: sourceDB}, Target: targetDB},
			},
			[]*restoreutils.CreatedTable{{
<<<<<<< HEAD
				OldTable: &metautil.Table{DB: sourceDB, Info: &model.TableInfo{ID: 11, Name: pmodel.NewCIStr("t")}},
				Table:    &model.TableInfo{ID: 901, Name: pmodel.NewCIStr("copy")},
				TargetDB: pmodel.NewCIStr("target"),
=======
				OldTable: &metautil.Table{DB: sourceDB, Info: &model.TableInfo{ID: 11, Name: ast.NewCIStr("t")}},
				Table:    &model.TableInfo{ID: 901, Name: ast.NewCIStr("copy")},
				TargetDB: ast.NewCIStr("target"),
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
			}},
			dom,
		)
		require.NoError(t, err)
		got := tm.DBReplaceMap[1].TableMap[11]
		require.NotNil(t, got)
		require.Equal(t, "copy", got.Name)
		require.Equal(t, "target", got.TargetDBName)
		require.Equal(t, int64(900), got.TargetDBID)
	})

	t.Run("adopt the persisted target identity as a whole", func(t *testing.T) {
		tm := NewTableMappingManager()
		// The new log interval re-resolved the renamed source table to another
		// rule, but the persisted ID map had already restored it to y.copy. The
		// target name and the target database ID must not come from two identities.
		tm.DBReplaceMap = map[UpstreamID]*DBReplace{
			1: {
				Name: "s",
				DbID: 100,
				TableMap: map[UpstreamID]*TableReplace{
					11: {Name: "u", TableID: 201, TargetDBName: "x", TargetDBID: -1},
				},
			},
		}
		tm.MergeBaseDBReplace(map[UpstreamID]*DBReplace{
			1: {
				Name: "s",
				DbID: 100,
				TableMap: map[UpstreamID]*TableReplace{
					11: {Name: "copy", TableID: 200, TargetDBName: "y", TargetDBID: 900},
				},
			},
		})
		got := tm.DBReplaceMap[1].TableMap[11]
		require.Equal(t, "copy", got.Name)
		require.Equal(t, "y", got.TargetDBName)
		require.Equal(t, int64(900), got.TargetDBID)
	})
}

func TestExtractTableSimpleInfoTracksUnsupportedDependencies(t *testing.T) {
	tableInfo := &model.TableInfo{
		ID:   10,
<<<<<<< HEAD
		Name: pmodel.NewCIStr("v"),
		View: &model.ViewInfo{},
		ForeignKeys: []*model.FKInfo{{
			Name:      pmodel.NewCIStr("fk"),
			RefSchema: pmodel.NewCIStr("source"),
			RefTable:  pmodel.NewCIStr("parent"),
=======
		Name: ast.NewCIStr("v"),
		View: &model.ViewInfo{},
		ForeignKeys: []*model.FKInfo{{
			Name:      ast.NewCIStr("fk"),
			RefSchema: ast.NewCIStr("source"),
			RefTable:  ast.NewCIStr("parent"),
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
		}},
	}
	value, err := json.Marshal(tableInfo)
	require.NoError(t, err)

	tableID, simpleInfo, err := extractTableSimpleInfo(value)
	require.NoError(t, err)
	require.Equal(t, int64(10), tableID)
	require.Equal(t, "v", simpleInfo.Name)
	require.True(t, simpleInfo.IsView)
	require.True(t, simpleInfo.HasForeignKeys)
	require.Equal(t, []ForeignKeyReference{{Schema: "source", Table: "parent"}}, simpleInfo.ForeignKeyReferences)
}

func TestFilterDBReplaceMap(t *testing.T) {
	tests := []struct {
		name     string
		initial  map[UpstreamID]*DBReplace
		filter   *utils.PiTRIdTracker
		expected map[UpstreamID]*DBReplace
	}{
		{
			name: "empty filter marks all as filtered out",
			initial: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: 1010, Name: "table1"},
					},
				},
			},
			filter: &utils.PiTRIdTracker{
				DBIds:          map[int64]struct{}{},
				TableIdToDBIds: make(map[int64]map[int64]struct{}),
			},
			expected: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: 1010, Name: "table1", FilteredOut: true},
					},
					FilteredOut: true,
				},
			},
		},
		{
			name: "filter specific database",
			initial: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: 1010, Name: "table1"},
					},
				},
				2: {
					Name: "db2",
					DbID: 2000,
					TableMap: map[UpstreamID]*TableReplace{
						20: {TableID: 2020, Name: "table2"},
					},
				},
			},
			filter: &utils.PiTRIdTracker{
				DBIds: map[int64]struct{}{
					1: {},
				},
				TableIdToDBIds: map[int64]map[int64]struct{}{
					10: {1: {}},
				},
			},
			expected: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: 1010, Name: "table1"},
					},
				},
				2: {
					Name: "db2",
					DbID: 2000,
					TableMap: map[UpstreamID]*TableReplace{
						20: {TableID: 2020, Name: "table2", FilteredOut: true},
					},
					FilteredOut: true,
				},
			},
		},
		{
			name: "filter specific tables within database",
			initial: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: 1010, Name: "table1"},
						11: {TableID: 1011, Name: "table2"},
						12: {TableID: 1012, Name: "table3"},
					},
				},
			},
			filter: &utils.PiTRIdTracker{
				DBIds: map[int64]struct{}{
					1: {},
				},
				TableIdToDBIds: map[int64]map[int64]struct{}{
					10: {1: {}},
					12: {1: {}},
				},
			},
			expected: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: 1010, Name: "table1"},
						11: {TableID: 1011, Name: "table2", FilteredOut: true},
						12: {TableID: 1012, Name: "table3"},
					},
				},
			},
		},
		{
			name: "filter tables with partitions",
			initial: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID: 1010,
							Name:    "table1",
							PartitionMap: map[UpstreamID]DownstreamID{
								100: 1100,
								101: 1101,
							},
						},
						11: {
							TableID: 1011,
							Name:    "table2",
							PartitionMap: map[UpstreamID]DownstreamID{
								102: 1102,
								103: 1103,
							},
						},
					},
				},
			},
			filter: &utils.PiTRIdTracker{
				DBIds: map[int64]struct{}{
					1: {},
				},
				TableIdToDBIds: map[int64]map[int64]struct{}{
					10: {1: {}},
				},
			},
			expected: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID: 1010,
							Name:    "table1",
							PartitionMap: map[UpstreamID]DownstreamID{
								100: 1100,
								101: 1101,
							},
						},
						11: {
							TableID: 1011,
							Name:    "table2",
							PartitionMap: map[UpstreamID]DownstreamID{
								102: 1102,
								103: 1103,
							},
							FilteredOut: true,
						},
					},
				},
			},
		},
		{
			name: "filter with multiple databases and tables",
			initial: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: 1010, Name: "table1"},
						11: {TableID: 1011, Name: "table2"},
					},
				},
				2: {
					Name: "db2",
					DbID: 2000,
					TableMap: map[UpstreamID]*TableReplace{
						20: {TableID: 2020, Name: "table3"},
						21: {TableID: 2021, Name: "table4"},
					},
				},
				3: {
					Name: "db3",
					DbID: 3000,
					TableMap: map[UpstreamID]*TableReplace{
						30: {TableID: 3030, Name: "table5"},
					},
				},
			},
			filter: &utils.PiTRIdTracker{
				DBIds: map[int64]struct{}{
					1: {},
					2: {},
				},
				TableIdToDBIds: map[int64]map[int64]struct{}{
					10: {1: {}},
					20: {2: {}},
				},
			},
			expected: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: 1010, Name: "table1"},
						11: {TableID: 1011, Name: "table2", FilteredOut: true},
					},
				},
				2: {
					Name: "db2",
					DbID: 2000,
					TableMap: map[UpstreamID]*TableReplace{
						20: {TableID: 2020, Name: "table3"},
						21: {TableID: 2021, Name: "table4", FilteredOut: true},
					},
				},
				3: {
					Name: "db3",
					DbID: 3000,
					TableMap: map[UpstreamID]*TableReplace{
						30: {TableID: 3030, Name: "table5", FilteredOut: true},
					},
					FilteredOut: true,
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tm := NewTableMappingManager()
			tm.DBReplaceMap = tt.initial

			tm.ApplyFilterToDBReplaceMap(tt.filter)

			// verify DBReplaceMap is as expected
			require.Equal(t, tt.expected, tm.DBReplaceMap)

			// Additional verification for FilteredOut flags
			for dbID, dbReplace := range tt.expected {
				require.Contains(t, tm.DBReplaceMap, dbID)
				require.Equal(t, dbReplace.FilteredOut, tm.DBReplaceMap[dbID].FilteredOut)

				for tblID, tblReplace := range dbReplace.TableMap {
					require.Contains(t, tm.DBReplaceMap[dbID].TableMap, tblID)
					require.Equal(t, tblReplace.FilteredOut, tm.DBReplaceMap[dbID].TableMap[tblID].FilteredOut)
				}
			}
		})
	}
}

func TestReplaceTemporaryIDs(t *testing.T) {
	tests := []struct {
		name         string
		initial      map[UpstreamID]*DBReplace
		tempCounter  DownstreamID
		genGlobalIDs func(context.Context, int) ([]int64, error)
		expected     map[UpstreamID]*DBReplace
		expectedErr  error
	}{
		{
			name: "no temporary IDs",
			initial: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: 1010, Name: "table1"},
					},
				},
			},
			tempCounter: InitialTempId,
			genGlobalIDs: func(ctx context.Context, n int) ([]int64, error) {
				return nil, nil
			},
			expected: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: 1010, Name: "table1"},
					},
				},
			},
			expectedErr: nil,
		},
		{
			name: "replace all temporary IDs",
			initial: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: -1,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID: -2,
							Name:    "table1",
							PartitionMap: map[UpstreamID]DownstreamID{
								100: -3,
							},
						},
					},
				},
			},
			tempCounter: -3,
			genGlobalIDs: func(ctx context.Context, n int) ([]int64, error) {
				return []int64{1000, 1010, 1020}, nil
			},
			expected: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID: 1010,
							Name:    "table1",
							PartitionMap: map[UpstreamID]DownstreamID{
								100: 1020,
							},
						},
					},
				},
			},
			expectedErr: nil,
		},
		{
			name: "mixed temporary and global IDs",
			initial: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID: -1,
							Name:    "table1",
							PartitionMap: map[UpstreamID]DownstreamID{
								100: 1100,
								101: -2,
							},
						},
					},
				},
				2: {
					Name: "db2",
					DbID: -3,
					TableMap: map[UpstreamID]*TableReplace{
						20: {TableID: 2000, Name: "table2"},
					},
				},
			},
			tempCounter: -3,
			genGlobalIDs: func(ctx context.Context, n int) ([]int64, error) {
				return []int64{2010, 2020, 2030}, nil
			},
			expected: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID: 2010,
							Name:    "table1",
							PartitionMap: map[UpstreamID]DownstreamID{
								100: 1100,
								101: 2020,
							},
						},
					},
				},
				2: {
					Name: "db2",
					DbID: 2030,
					TableMap: map[UpstreamID]*TableReplace{
						20: {TableID: 2000, Name: "table2"},
					},
				},
			},
			expectedErr: nil,
		},
		{
			name: "error generating global IDs",
			initial: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: -1,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: -2, Name: "table1"},
					},
				},
			},
			tempCounter: -2,
			genGlobalIDs: func(ctx context.Context, n int) ([]int64, error) {
				return nil, errors.New("failed to generate global IDs")
			},
			expected: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: -1,
					TableMap: map[UpstreamID]*TableReplace{
						10: {TableID: -2, Name: "table1"},
					},
				},
			},
			expectedErr: errors.New("failed to generate global IDs"),
		},
		{
			name: "complex structure with multiple temporary IDs",
			initial: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: -1,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID: -2,
							Name:    "table1",
							PartitionMap: map[UpstreamID]DownstreamID{
								100: -3,
								101: -4,
							},
						},
						11: {
							TableID: -5,
							Name:    "table2",
							PartitionMap: map[UpstreamID]DownstreamID{
								102: -6,
							},
						},
					},
				},
				2: {
					Name: "db2",
					DbID: -7,
					TableMap: map[UpstreamID]*TableReplace{
						20: {
							TableID: -8,
							Name:    "table3",
						},
					},
				},
			},
			tempCounter: -8,
			genGlobalIDs: func(ctx context.Context, n int) ([]int64, error) {
				ids := make([]int64, n)
				for i := 0; i < n; i++ {
					ids[i] = int64(1000 + i*10)
				}
				return ids, nil
			},
			expected: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 1000,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID: 1010,
							Name:    "table1",
							PartitionMap: map[UpstreamID]DownstreamID{
								100: 1020,
								101: 1030,
							},
						},
						11: {
							TableID: 1040,
							Name:    "table2",
							PartitionMap: map[UpstreamID]DownstreamID{
								102: 1050,
							},
						},
					},
				},
				2: {
					Name: "db2",
					DbID: 1060,
					TableMap: map[UpstreamID]*TableReplace{
						20: {
							TableID: 1070,
							Name:    "table3",
						},
					},
				},
			},
			expectedErr: nil,
		},
		{
			name: "non-consecutive temporary IDs",
			initial: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: -5,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID:    -2,
							Name:       "table1",
							TargetDBID: -5,
							PartitionMap: map[UpstreamID]DownstreamID{
								100: -8,
								101: -1,
							},
						},
						11: {
							TableID: -15,
							Name:    "table2",
							PartitionMap: map[UpstreamID]DownstreamID{
								102: -3,
							},
						},
					},
				},
			},
			tempCounter: -15,
			genGlobalIDs: func(ctx context.Context, n int) ([]int64, error) {
				ids := make([]int64, n)
				for i := 0; i < n; i++ {
					ids[i] = int64(2000 + i*10)
				}
				return ids, nil
			},
			expected: map[UpstreamID]*DBReplace{
				1: {
					Name: "db1",
					DbID: 2030,
					TableMap: map[UpstreamID]*TableReplace{
						10: {
							TableID:    2010,
							Name:       "table1",
							TargetDBID: 2030,
							PartitionMap: map[UpstreamID]DownstreamID{
								100: 2040,
								101: 2000,
							},
						},
						11: {
							TableID: 2050,
							Name:    "table2",
							PartitionMap: map[UpstreamID]DownstreamID{
								102: 2020,
							},
						},
					},
				},
			},
			expectedErr: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tm := NewTableMappingManager()
			tm.DBReplaceMap = tt.initial
			tm.tempIDCounter = tt.tempCounter

			err := tm.ReplaceTemporaryIDs(context.Background(), tt.genGlobalIDs)

			if tt.expectedErr != nil {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.expectedErr.Error())
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.expected, tm.DBReplaceMap)
			require.Equal(t, InitialTempId, tm.tempIDCounter)
		})
	}
}

// TestReplaceTemporaryIDsAllowsPartitionAndTableSharingUpstreamID is a
// regression test for a PiTR restore that observed the same upstream ID both as
// a partition of one table and as a standalone table entry. They share one
// temporary downstream ID and must not be reported as a duplicate.
func TestReplaceTemporaryIDsAllowsPartitionAndTableSharingUpstreamID(t *testing.T) {
	tm := NewTableMappingManager()
	tm.DBReplaceMap = map[UpstreamID]*DBReplace{
		1: {
			Name: "db1",
			DbID: -1,
			TableMap: map[UpstreamID]*TableReplace{
				10: {
					TableID: -2,
					Name:    "table1",
					PartitionMap: map[UpstreamID]DownstreamID{
						20: -3,
					},
				},
				20: {
					TableID: -3,
					Name:    "table2",
				},
			},
		},
	}
	tm.tempIDCounter = -3

	require.NoError(t, tm.ReplaceTemporaryIDs(context.Background(), func(_ context.Context, n int) ([]int64, error) {
		ids := make([]int64, 0, n)
		for i := 0; i < n; i++ {
			ids = append(ids, int64(1000+i))
		}
		return ids, nil
	}))
}

func TestParseMetaKvAndUpdateIdMapping(t *testing.T) {
	var (
		dbID      int64  = 40
		dbName           = "test_db"
		tableID   int64  = 100
		tableName        = "test_table"
		pt1ID     int64  = 101
		pt2ID     int64  = 102
		pt1Name          = "pt1"
		pt2Name          = "pt2"
		ts        uint64 = 400036290571534337
	)

	t.Run("DefaultCF and WriteCF flow", func(t *testing.T) {
		tc := NewTableMappingManager()
		collector := NewMockMetaInfoCollector()

		// Test DB key with DefaultCF
		dbKey := meta.DBkey(dbID)
		dbInfo := &model.DBInfo{
			ID:   dbID,
			Name: pmodel.NewCIStr(dbName),
		}
		dbValue, err := json.Marshal(dbInfo)
		require.NoError(t, err)

		// Encode DB key in a transaction for DefaultCF
		txnDBKey := utils.EncodeTxnMetaKey([]byte("DBs"), dbKey, ts)
		defaultCFEntry := &kv.Entry{
			Key:   txnDBKey,
			Value: dbValue,
		}

		// Test parsing DB key and value with DefaultCF
		err = tc.ParseMetaKvAndUpdateIdMapping(defaultCFEntry, consts.DefaultCF, ts, collector)
		require.NoError(t, err)
		require.Contains(t, tc.DBReplaceMap, dbID)
		// With DefaultCF, the database name is stored in tempDefaultKVDbMap, not in DBReplace
		require.Equal(t, "", tc.DBReplaceMap[dbID].Name)
		// Collector is not called for DefaultCF
		require.NotContains(t, collector.dbInfos, dbID)

		// Now test with WriteCF - this should process the DefaultCF entry and call collector
		// Create a WriteCF value that references the DefaultCF entry by timestamp (no short value)
		writeCFData := []byte{WriteTypePut}                // Write type: Put
		writeCFData = codec.EncodeUvarint(writeCFData, ts) // Start timestamp (same as DefaultCF)
		writeCFEntry := &kv.Entry{
			Key:   txnDBKey,
			Value: writeCFData,
		}

		err = tc.ParseMetaKvAndUpdateIdMapping(writeCFEntry, consts.WriteCF, ts, collector)
		require.NoError(t, err)
		require.Contains(t, tc.DBReplaceMap, dbID)
		// With WriteCF, the database name should now be set in DBReplace
		require.Equal(t, dbName, tc.DBReplaceMap[dbID].Name)
		// Collector should now be called
		require.Contains(t, collector.dbInfos, dbID)
		require.Equal(t, dbName, collector.dbInfos[dbID].Name.O)

		// Test write cf kvs are more than default cf kvs
		err = tc.ParseMetaKvAndUpdateIdMapping(writeCFEntry, consts.WriteCF, ts, collector)
		require.NoError(t, err)
		require.Contains(t, tc.DBReplaceMap, dbID)
		// With WriteCF, the database name should now be set in DBReplace
		require.Equal(t, dbName, tc.DBReplaceMap[dbID].Name)
		// Collector should now be called
		require.Contains(t, collector.dbInfos, dbID)
		require.Equal(t, dbName, collector.dbInfos[dbID].Name.O)

		// Test table key with DefaultCF
		pi := model.PartitionInfo{
			Enable:      true,
			Definitions: make([]model.PartitionDefinition, 0),
		}
		pi.Definitions = append(pi.Definitions,
			model.PartitionDefinition{
				ID:   pt1ID,
				Name: pmodel.NewCIStr(pt1Name),
			},
			model.PartitionDefinition{
				ID:   pt2ID,
				Name: pmodel.NewCIStr(pt2Name),
			},
		)

		tableInfo := &model.TableInfo{
			ID:        tableID,
			Name:      pmodel.NewCIStr(tableName),
			Partition: &pi,
		}
		tableValue, err := json.Marshal(tableInfo)
		require.NoError(t, err)

		// Encode table key in a transaction for DefaultCF
		txnTableKey := utils.EncodeTxnMetaKey(meta.DBkey(dbID), meta.TableKey(tableID), ts)
		tableDefaultCFEntry := &kv.Entry{
			Key:   txnTableKey,
			Value: tableValue,
		}

		// Test parsing table key and value with DefaultCF
		err = tc.ParseMetaKvAndUpdateIdMapping(tableDefaultCFEntry, consts.DefaultCF, ts, collector)
		require.NoError(t, err)
		require.Contains(t, tc.DBReplaceMap[dbID].TableMap, tableID)
		// With DefaultCF, the table name is stored in tempDefaultKVTableMap, not in TableReplace
		require.Equal(t, "", tc.DBReplaceMap[dbID].TableMap[tableID].Name)
		// Collector is not called for DefaultCF
		require.NotContains(t, collector.tableInfos, dbID)

		// Now test with WriteCF for table
		// Create a WriteCF value that references the DefaultCF entry by timestamp (no short value)
		tableWriteCFData := []byte{WriteTypePut}                     // Write type: Put
		tableWriteCFData = codec.EncodeUvarint(tableWriteCFData, ts) // Start timestamp (same as DefaultCF)
		tableWriteCFEntry := &kv.Entry{
			Key:   txnTableKey,
			Value: tableWriteCFData,
		}

		err = tc.ParseMetaKvAndUpdateIdMapping(tableWriteCFEntry, consts.WriteCF, ts, collector)
		require.NoError(t, err)
		require.Contains(t, tc.DBReplaceMap[dbID].TableMap, tableID)
		// With WriteCF, the table name should now be set in TableReplace
		require.Equal(t, tableName, tc.DBReplaceMap[dbID].TableMap[tableID].Name)
		// Collector should now be called
		require.Contains(t, collector.tableInfos, dbID)
		require.Contains(t, collector.tableInfos[dbID], tableID)
		require.Equal(t, tableName, collector.tableInfos[dbID][tableID].Name.O)

		// Verify partition IDs are mapped
		require.Contains(t, tc.DBReplaceMap[dbID].TableMap[tableID].PartitionMap, pt1ID)
		require.Contains(t, tc.DBReplaceMap[dbID].TableMap[tableID].PartitionMap, pt2ID)

		// Test write cf kvs are more than default cf kvs
		err = tc.ParseMetaKvAndUpdateIdMapping(tableWriteCFEntry, consts.WriteCF, ts, collector)
		require.NoError(t, err)
		require.Contains(t, tc.DBReplaceMap[dbID].TableMap, tableID)
		// With WriteCF, the table name should now be set in TableReplace
		require.Equal(t, tableName, tc.DBReplaceMap[dbID].TableMap[tableID].Name)
		// Collector should now be called
		require.Contains(t, collector.tableInfos, dbID)
		require.Contains(t, collector.tableInfos[dbID], tableID)
		require.Equal(t, tableName, collector.tableInfos[dbID][tableID].Name.O)

		// Verify partition IDs are mapped
		require.Contains(t, tc.DBReplaceMap[dbID].TableMap[tableID].PartitionMap, pt1ID)
		require.Contains(t, tc.DBReplaceMap[dbID].TableMap[tableID].PartitionMap, pt2ID)
	})

	t.Run("Key-only entries", func(t *testing.T) {
		tc := NewTableMappingManager()
		collector := NewMockMetaInfoCollector()

		// Test non-meta key
		nonMetaEntry := &kv.Entry{
			Key:   []byte("not_a_meta_key"),
			Value: []byte("some_value"),
		}
		err := tc.ParseMetaKvAndUpdateIdMapping(nonMetaEntry, consts.DefaultCF, ts, collector)
		require.NoError(t, err)

		// Test auto increment key with different IDs
		autoIncrDBID := int64(50)
		autoIncrTableID := int64(200)
		autoIncrKey := utils.EncodeTxnMetaKey(meta.DBkey(autoIncrDBID), meta.AutoIncrementIDKey(autoIncrTableID), ts)
		autoIncrEntry := &kv.Entry{
			Key:   autoIncrKey,
			Value: []byte("1"),
		}
		err = tc.ParseMetaKvAndUpdateIdMapping(autoIncrEntry, consts.DefaultCF, ts, collector)
		require.NoError(t, err)
		require.Contains(t, tc.DBReplaceMap, autoIncrDBID)
		require.Contains(t, tc.DBReplaceMap[autoIncrDBID].TableMap, autoIncrTableID)

		// Test auto table ID key with different IDs
		autoTableDBID := int64(60)
		autoTableTableID := int64(300)
		autoTableKey := utils.EncodeTxnMetaKey(meta.DBkey(autoTableDBID), meta.AutoTableIDKey(autoTableTableID), ts)
		autoTableEntry := &kv.Entry{
			Key:   autoTableKey,
			Value: []byte("1"),
		}
		err = tc.ParseMetaKvAndUpdateIdMapping(autoTableEntry, consts.DefaultCF, ts, collector)
		require.NoError(t, err)
		require.Contains(t, tc.DBReplaceMap, autoTableDBID)
		require.Contains(t, tc.DBReplaceMap[autoTableDBID].TableMap, autoTableTableID)

		// Test sequence key with different IDs
		seqDBID := int64(70)
		seqTableID := int64(400)
		seqKey := utils.EncodeTxnMetaKey(meta.DBkey(seqDBID), meta.SequenceKey(seqTableID), ts)
		seqEntry := &kv.Entry{
			Key:   seqKey,
			Value: []byte("1"),
		}
		err = tc.ParseMetaKvAndUpdateIdMapping(seqEntry, consts.DefaultCF, ts, collector)
		require.NoError(t, err)
		require.Contains(t, tc.DBReplaceMap, seqDBID)
		require.Contains(t, tc.DBReplaceMap[seqDBID].TableMap, seqTableID)

		// Test auto random table ID key with different IDs
		autoRandomDBID := int64(80)
		autoRandomTableID := int64(500)
		autoRandomKey := utils.EncodeTxnMetaKey(meta.DBkey(autoRandomDBID), meta.AutoRandomTableIDKey(autoRandomTableID), ts)
		autoRandomEntry := &kv.Entry{
			Key:   autoRandomKey,
			Value: []byte("1"),
		}
		err = tc.ParseMetaKvAndUpdateIdMapping(autoRandomEntry, consts.DefaultCF, ts, collector)
		require.NoError(t, err)
		require.Contains(t, tc.DBReplaceMap, autoRandomDBID)
		require.Contains(t, tc.DBReplaceMap[autoRandomDBID].TableMap, autoRandomTableID)
	})
}

func TestParseDBValueNormalizesForeignKeyReferences(t *testing.T) {
	tm := NewTableMappingManager()
	collector := NewMockMetaInfoCollector()
	dbReplace := NewDBReplace("", 200)
	tableReplace := NewTableReplace("child", 201)
	tableReplace.ForeignKeyReferences = []ForeignKeyReference{
		{Schema: "", Table: "parent"},
		{Schema: "source", Table: "parent"},
		{Schema: "SOURCE", Table: "PARENT"},
	}
	dbReplace.TableMap[100] = tableReplace
	tm.DBReplaceMap[40] = dbReplace

<<<<<<< HEAD
	require.NoError(t, tm.parseDBValueAndUpdateIdMapping(40, &model.DBInfo{ID: 40, Name: pmodel.NewCIStr("source")}, 1, collector))
=======
	require.NoError(t, tm.parseDBValueAndUpdateIdMapping(40, &model.DBInfo{ID: 40, Name: ast.NewCIStr("source")}, 1, collector))
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
	require.Equal(t, "source", dbReplace.Name)
	require.NotNil(t, dbReplace.SourceDBInfo)
	require.Equal(t, "source", dbReplace.SourceDBInfo.Name.O)
	require.Equal(t, []ForeignKeyReference{{Schema: "source", Table: "parent"}}, tableReplace.ForeignKeyReferences)
}

func TestTableHistoryManagerOutOfOrderTS(t *testing.T) {
	const (
		dbID     int64 = 40
		tableID  int64 = 100
		partID   int64 = 101
		parentID int64 = 200
	)

	tests := []struct {
		name        string
		description string
		operations  []struct {
			ts        uint64
			operation string // "db", "table", "partition"
			name      string
			expected  bool // whether this should be the final state
		}
		expectedDBName    string
		expectedTableName string
	}{
		{
			name:        "database updates out of order",
			description: "database name updates processed out of chronological order",
			operations: []struct {
				ts        uint64
				operation string
				name      string
				expected  bool
			}{
				{ts: 100, operation: "db", name: "old_db", expected: false},
				{ts: 200, operation: "db", name: "new_db", expected: true},
				{ts: 50, operation: "db", name: "oldest_db", expected: false}, // should be ignored
			},
			expectedDBName: "new_db",
		},
		{
			name:        "table updates out of order",
			description: "table name updates processed out of chronological order",
			operations: []struct {
				ts        uint64
				operation string
				name      string
				expected  bool
			}{
				{ts: 100, operation: "db", name: "test_db", expected: true},
				{ts: 150, operation: "table", name: "old_table", expected: false},
				{ts: 200, operation: "table", name: "new_table", expected: true},
				{ts: 120, operation: "table", name: "intermediate_table", expected: false}, // should be ignored
			},
			expectedDBName:    "test_db",
			expectedTableName: "new_table",
		},
		{
			name:        "partition updates out of order",
			description: "partition name updates processed out of chronological order",
			operations: []struct {
				ts        uint64
				operation string
				name      string
				expected  bool
			}{
				{ts: 100, operation: "db", name: "test_db", expected: true},
				{ts: 150, operation: "partition", name: "old_partition", expected: false},
				{ts: 200, operation: "partition", name: "new_partition", expected: true},
				{ts: 120, operation: "partition", name: "intermediate_partition", expected: false}, // should be ignored
			},
			expectedDBName: "test_db",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			manager := NewTableHistoryManager()

			// process operations in the specified order
			for _, op := range tt.operations {
				switch op.operation {
				case "db":
					manager.RecordDBIdToName(dbID, op.name, op.ts)
				case "table":
					manager.AddTableHistory(tableID, op.name, dbID, op.ts)
				case "partition":
					manager.AddPartitionHistory(partID, op.name, dbID, parentID, op.ts)
				default:
					t.Fatalf("unknown operation type: %s", op.operation)
				}
			}

			// verify final state
			if tt.expectedDBName != "" {
				dbName, exists := manager.GetDBNameByID(dbID)
				require.True(t, exists, "database should exist in history")
				require.Equal(t, tt.expectedDBName, dbName,
					"database name should match the entry with latest timestamp")
			}

			if tt.expectedTableName != "" {
				history := manager.GetTableHistory()
				require.Contains(t, history, tableID, "table should exist in history")
				require.Equal(t, tt.expectedTableName, history[tableID][1].TableName,
					"table name should match the entry with latest timestamp")
			}

			// verify partition history if applicable
			if len(tt.operations) > 0 && tt.operations[len(tt.operations)-1].operation == "partition" {
				history := manager.GetTableHistory()
				require.Contains(t, history, partID, "partition should exist in history")

				// find the expected partition name from the latest timestamp
				var expectedPartitionName string
				var latestTS uint64
				for _, op := range tt.operations {
					if op.operation == "partition" && op.ts >= latestTS {
						latestTS = op.ts
						expectedPartitionName = op.name
					}
				}

				require.Equal(t, expectedPartitionName, history[partID][1].TableName,
					"partition name should match the entry with latest timestamp")
			}
		})
	}
}

func TestReportError(t *testing.T) {
	manager := NewTableMappingManager()
	manager.noDefaultKVErrorMap[1] = errors.New("test")
	require.Error(t, manager.ReportIfError())
	manager.CleanError(2)
	require.Error(t, manager.ReportIfError())
	manager.CleanError(1)
	require.NoError(t, manager.ReportIfError())
}

// createMockInfoSchemaWithDBs creates a mock InfoSchema with specified databases
// This helper function creates an InfoSchema with multiple databases for testing
func createMockInfoSchemaWithDBs(dbNameToID map[string]int64) infoschema.InfoSchema {
	// Create DBInfos from the map
	dbInfos := make([]*model.DBInfo, 0, len(dbNameToID))
	for name, id := range dbNameToID {
		// Create a dummy table for this database to make MockInfoSchema work
		tableInfo := &model.TableInfo{
			ID:   id*1000 + 1, // Use a unique table ID
			Name: pmodel.NewCIStr("dummy_table"),
			Columns: []*model.ColumnInfo{
				{
					ID:     1,
					Name:   pmodel.NewCIStr("id"),
					Offset: 0,
					State:  model.StatePublic,
				},
			},
			State: model.StatePublic,
		}

		dbInfo := &model.DBInfo{
			ID:   id,
			Name: pmodel.NewCIStr(name),
		}
		dbInfo.Deprecated.Tables = []*model.TableInfo{tableInfo}
		tableInfo.DBID = id
		dbInfos = append(dbInfos, dbInfo)
	}

	// Create InfoSchema with all tables from all databases
	allTables := make([]*model.TableInfo, 0, len(dbInfos))
	for _, dbInfo := range dbInfos {
		allTables = append(allTables, dbInfo.Deprecated.Tables...)
	}

	// MockInfoSchema creates a single "test" database, so we need a wrapper
	// to override SchemaByName to return the correct database
	return &mockInfoSchemaWrapper{
		InfoSchema: infoschema.MockInfoSchema(allTables),
		dbNameToID: dbNameToID,
		dbInfos:    dbInfos,
	}
}

// mockInfoSchemaWrapper wraps an InfoSchema and overrides SchemaByName
// to support multiple databases for testing
type mockInfoSchemaWrapper struct {
	infoschema.InfoSchema
	dbNameToID map[string]int64
	dbInfos    []*model.DBInfo
}

func (m *mockInfoSchemaWrapper) SchemaByName(schema pmodel.CIStr) (val *model.DBInfo, ok bool) {
	// Check our custom database map first
	for _, dbInfo := range m.dbInfos {
		if dbInfo.Name.L == schema.L {
			return dbInfo, true
		}
	}
	// Fall back to the wrapped InfoSchema (which may have "test" and "mysql" databases)
	return m.InfoSchema.SchemaByName(schema)
}

func TestReuseExistingDatabaseIDs(t *testing.T) {
	t.Run("reuse table-level target database independently", func(t *testing.T) {
		dbReplace := NewDBReplace("db1", 100)
		tableReplace := NewTableReplace("t1", -2)
		tableReplace.TargetDBName = "db2"
		tableReplace.TargetDBID = -3
		dbReplace.TableMap[10] = tableReplace
		tm := NewTableMappingManager()
		tm.DBReplaceMap[1] = dbReplace

		tm.ReuseExistingDatabaseIDs(createMockInfoSchemaWithDBs(map[string]int64{
			"db1": 100,
			"db2": 200,
		}))

		require.Equal(t, int64(200), tableReplace.TargetDBID)
	})

	tests := []struct {
		name           string
		initialMap     map[UpstreamID]*DBReplace
		infoSchemaDBs  map[string]int64 // db name -> db id
		expectedMap    map[UpstreamID]*DBReplace
		expectedReused map[UpstreamID]bool
	}{
		{
			name: "reuse existing database id when name matches",
			initialMap: map[UpstreamID]*DBReplace{
				1: NewDBReplace("db1", -1),
				2: NewDBReplace("db2", -2),
			},
			infoSchemaDBs: map[string]int64{
				"db1": 100,
				"db2": 200,
			},
			expectedMap: map[UpstreamID]*DBReplace{
				1: {
					Name:        "db1",
					DbID:        100,
					TableMap:    make(map[UpstreamID]*TableReplace),
					FilteredOut: false,
					Reused:      true,
				},
				2: {
					Name:        "db2",
					DbID:        200,
					TableMap:    make(map[UpstreamID]*TableReplace),
					FilteredOut: false,
					Reused:      true,
				},
			},
			expectedReused: map[UpstreamID]bool{
				1: true,
				2: true,
			},
		},
		{
			name: "skip when database name not found in infoschema",
			initialMap: map[UpstreamID]*DBReplace{
				1: NewDBReplace("db1", -1),
				2: NewDBReplace("db2", -2),
			},
			infoSchemaDBs: map[string]int64{
				"db1": 100,
			},
			expectedMap: map[UpstreamID]*DBReplace{
				1: {
					Name:        "db1",
					DbID:        100,
					TableMap:    make(map[UpstreamID]*TableReplace),
					FilteredOut: false,
					Reused:      true,
				},
				2: {
					Name:        "db2",
					DbID:        -2,
					TableMap:    make(map[UpstreamID]*TableReplace),
					FilteredOut: false,
					Reused:      false,
				},
			},
			expectedReused: map[UpstreamID]bool{
				1: true,
				2: false,
			},
		},
		{
			name: "skip when database is filtered out",
			initialMap: map[UpstreamID]*DBReplace{
				1: func() *DBReplace {
					dr := NewDBReplace("db1", -1)
					dr.FilteredOut = true
					return dr
				}(),
				2: NewDBReplace("db2", -2),
			},
			infoSchemaDBs: map[string]int64{
				"db1": 100,
				"db2": 200,
			},
			expectedMap: map[UpstreamID]*DBReplace{
				1: {
					Name:        "db1",
					DbID:        -1,
					TableMap:    make(map[UpstreamID]*TableReplace),
					FilteredOut: true,
					Reused:      false,
				},
				2: {
					Name:        "db2",
					DbID:        200,
					TableMap:    make(map[UpstreamID]*TableReplace),
					FilteredOut: false,
					Reused:      true,
				},
			},
			expectedReused: map[UpstreamID]bool{
				1: false,
				2: true,
			},
		},
		{
			name: "skip when database already has positive id",
			initialMap: map[UpstreamID]*DBReplace{
				1: NewDBReplace("db1", 100),
				2: NewDBReplace("db2", -2),
			},
			infoSchemaDBs: map[string]int64{
				"db1": 999,
				"db2": 200,
			},
			expectedMap: map[UpstreamID]*DBReplace{
				1: {
					Name:        "db1",
					DbID:        100,
					TableMap:    make(map[UpstreamID]*TableReplace),
					FilteredOut: false,
					Reused:      false,
				},
				2: {
					Name:        "db2",
					DbID:        200,
					TableMap:    make(map[UpstreamID]*TableReplace),
					FilteredOut: false,
					Reused:      true,
				},
			},
			expectedReused: map[UpstreamID]bool{
				1: false,
				2: true,
			},
		},
		{
			name: "case insensitive database name matching",
			initialMap: map[UpstreamID]*DBReplace{
				1: NewDBReplace("DB1", -1),
				2: NewDBReplace("db2", -2),
			},
			infoSchemaDBs: map[string]int64{
				"db1": 100,
				"DB2": 200,
			},
			expectedMap: map[UpstreamID]*DBReplace{
				1: {
					Name:        "DB1",
					DbID:        100,
					TableMap:    make(map[UpstreamID]*TableReplace),
					FilteredOut: false,
					Reused:      true,
				},
				2: {
					Name:        "db2",
					DbID:        200,
					TableMap:    make(map[UpstreamID]*TableReplace),
					FilteredOut: false,
					Reused:      true,
				},
			},
			expectedReused: map[UpstreamID]bool{
				1: true,
				2: true,
			},
		},
		{
			name: "empty database name should not match",
			initialMap: map[UpstreamID]*DBReplace{
				1: NewDBReplace("", -1),
				2: NewDBReplace("db2", -2),
			},
			infoSchemaDBs: map[string]int64{
				"db2": 200,
			},
			expectedMap: map[UpstreamID]*DBReplace{
				1: {
					Name:        "",
					DbID:        -1,
					TableMap:    make(map[UpstreamID]*TableReplace),
					FilteredOut: false,
					Reused:      false,
				},
				2: {
					Name:        "db2",
					DbID:        200,
					TableMap:    make(map[UpstreamID]*TableReplace),
					FilteredOut: false,
					Reused:      true,
				},
			},
			expectedReused: map[UpstreamID]bool{
				1: false,
				2: true,
			},
		},
		{
			name:           "empty map should not cause issues",
			initialMap:     map[UpstreamID]*DBReplace{},
			infoSchemaDBs:  map[string]int64{"db1": 100},
			expectedMap:    map[UpstreamID]*DBReplace{},
			expectedReused: map[UpstreamID]bool{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create manager with initial map
			tm := NewTableMappingManager()
			tm.DBReplaceMap = make(map[UpstreamID]*DBReplace)
			for k, v := range tt.initialMap {
				// Create a copy to avoid modifying the original
				dbReplace := &DBReplace{
					Name:        v.Name,
					DbID:        v.DbID,
					TableMap:    make(map[UpstreamID]*TableReplace),
					FilteredOut: v.FilteredOut,
					Reused:      v.Reused,
				}
				for tk, tv := range v.TableMap {
					dbReplace.TableMap[tk] = tv
				}
				tm.DBReplaceMap[k] = dbReplace
			}

			// Create mock infoschema
			mockIS := createMockInfoSchemaWithDBs(tt.infoSchemaDBs)

			// Call the method under test
			tm.ReuseExistingDatabaseIDs(mockIS)

			// Verify results
			require.Equal(t, len(tt.expectedMap), len(tm.DBReplaceMap), "number of databases should match")

			for upID, expected := range tt.expectedMap {
				actual, exists := tm.DBReplaceMap[upID]
				require.True(t, exists, "database %d should exist", upID)
				require.Equal(t, expected.Name, actual.Name, "database name should match")
				require.Equal(t, expected.DbID, actual.DbID, "database ID should match")
				require.Equal(t, expected.FilteredOut, actual.FilteredOut, "FilteredOut should match")
				if expectedReused, ok := tt.expectedReused[upID]; ok {
					require.Equal(t, expectedReused, actual.Reused, "Reused flag should match for db %d", upID)
				}
			}
		})
	}
}
