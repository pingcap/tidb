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

package model

import (
	"encoding/json"
	"testing"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/stretchr/testify/require"
	pdhttp "github.com/tikv/pd/client/http"
)

func TestGetOrDecodeArgsV2(t *testing.T) {
	j := &Job{
		Version: JobVersion2,
		Type:    ActionTruncateTable,
	}
	j.FillArgs(&TruncateTableArgs{
		FKCheck: true,
	})
	_, err := j.Encode(true)
	require.NoError(t, err)
	require.NotNil(t, j.RawArgs)
	// return existing argsV2
	argsV2, err := getOrDecodeArgsV2[*TruncateTableArgs](j)
	require.NoError(t, err)
	require.Same(t, j.args[0], argsV2)
	// unmarshal from json
	var argsBak *TruncateTableArgs
	argsBak, j.args = j.args[0].(*TruncateTableArgs), nil
	argsV2, err = getOrDecodeArgsV2[*TruncateTableArgs](j)
	require.NoError(t, err)
	require.NotNil(t, argsV2)
	require.NotSame(t, argsBak, argsV2)
}

func getJobBytes(t *testing.T, inArgs JobArgs, ver JobVersion, tp ActionType) []byte {
	j := &Job{
		Version: ver,
		Type:    tp,
	}
	j.FillArgs(inArgs)
	bytes, err := j.Encode(true)
	require.NoError(t, err)
	return bytes
}

func getFinishedJobBytes(t *testing.T, inArgs FinishedJobArgs, ver JobVersion, tp ActionType) []byte {
	j := &Job{
		Version: ver,
		Type:    tp,
	}
	j.FillFinishedArgs(inArgs)
	bytes, err := j.Encode(true)
	require.NoError(t, err)
	return bytes
}

func TestCreateSchemaArgs(t *testing.T) {
	inArgs := &CreateSchemaArgs{
		DBInfo: &DBInfo{ID: 100},
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionCreateSchema)))
		args, err := GetCreateSchemaArgs(j2)
		require.NoError(t, err)
		require.EqualValues(t, inArgs.DBInfo, args.DBInfo)
	}
}

func TestDropSchemaArgs(t *testing.T) {
	inArgs := &DropSchemaArgs{
		FKCheck: true,
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionDropSchema)))
		args, err := GetDropSchemaArgs(j2)
		require.NoError(t, err)
		require.EqualValues(t, inArgs.FKCheck, args.FKCheck)
	}

	inArgs = &DropSchemaArgs{
		AllDroppedTableIDs: []int64{1, 2},
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getFinishedJobBytes(t, inArgs, v, ActionDropSchema)))
		args, err := GetFinishedDropSchemaArgs(j2)
		require.NoError(t, err)
		require.Equal(t, []int64{1, 2}, args.AllDroppedTableIDs)
	}
}

func TestOldAffinityGroupIDsArgsCompat(t *testing.T) {
	t.Run("DropSchemaArgs", func(t *testing.T) {
		inArgs := &DropSchemaArgs{
			AllDroppedTableIDs:  []int64{10, 11},
			OldAffinityGroupIDs: []string{"_tidb_t_10", "_tidb_t_11"},
		}
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j := &Job{}
			require.NoError(t, j.Decode(getFinishedJobBytes(t, inArgs, v, ActionDropSchema)))
			args, err := GetFinishedDropSchemaArgs(j)
			require.NoError(t, err)
			require.Equal(t, inArgs.AllDroppedTableIDs, args.AllDroppedTableIDs)
			require.Equal(t, inArgs.OldAffinityGroupIDs, args.OldAffinityGroupIDs)
		}

		// Non-affinity V1 encoding must remain byte-identical to legacy 1-element raw args.
		nonAff := &DropSchemaArgs{AllDroppedTableIDs: []int64{10, 11}}
		jNonAff := &Job{}
		require.NoError(t, jNonAff.Decode(getFinishedJobBytes(t, nonAff, JobVersion1, ActionDropSchema)))
		require.JSONEq(t, `[[10,11]]`, string(jNonAff.RawArgs))
		args, err := GetFinishedDropSchemaArgs(jNonAff)
		require.NoError(t, err)
		require.Equal(t, []int64{10, 11}, args.AllDroppedTableIDs)
		require.Empty(t, args.OldAffinityGroupIDs)

		legacyV2 := &Job{Version: JobVersion2, Type: ActionDropSchema, RawArgs: json.RawMessage(`{"all_dropped_table_ids":[10,11]}`)}
		args, err = GetFinishedDropSchemaArgs(legacyV2)
		require.NoError(t, err)
		require.Equal(t, []int64{10, 11}, args.AllDroppedTableIDs)
		require.Empty(t, args.OldAffinityGroupIDs)
	})

	t.Run("DropTableArgs", func(t *testing.T) {
		inArgs := &DropTableArgs{
			StartKey:            []byte("k"),
			OldPartitionIDs:     []int64{21, 22},
			OldRuleIDs:          []string{"r1"},
			OldAffinityGroupIDs: []string{"_tidb_pt_20_p21", "_tidb_pt_20_p22"},
		}
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j := &Job{}
			require.NoError(t, j.Decode(getFinishedJobBytes(t, inArgs, v, ActionDropTable)))
			args, err := GetFinishedDropTableArgs(j)
			require.NoError(t, err)
			require.Equal(t, inArgs.StartKey, args.StartKey)
			require.Equal(t, inArgs.OldPartitionIDs, args.OldPartitionIDs)
			require.Equal(t, inArgs.OldRuleIDs, args.OldRuleIDs)
			require.Equal(t, inArgs.OldAffinityGroupIDs, args.OldAffinityGroupIDs)
		}

		// Non-affinity V1 encoding must remain byte-identical to legacy 3-element raw args.
		nonAff := &DropTableArgs{StartKey: []byte("k"), OldPartitionIDs: []int64{21, 22}, OldRuleIDs: []string{"r1"}}
		jNonAff := &Job{}
		require.NoError(t, jNonAff.Decode(getFinishedJobBytes(t, nonAff, JobVersion1, ActionDropTable)))
		var rawSlots []json.RawMessage
		require.NoError(t, json.Unmarshal(jNonAff.RawArgs, &rawSlots))
		require.Len(t, rawSlots, 3)

		legacyV2 := &Job{Version: JobVersion2, Type: ActionDropTable, RawArgs: json.RawMessage(`{"old_partition_ids":[21,22]}`)}
		args, err := GetFinishedDropTableArgs(legacyV2)
		require.NoError(t, err)
		require.Equal(t, []int64{21, 22}, args.OldPartitionIDs)
		require.Empty(t, args.OldAffinityGroupIDs)
	})

	t.Run("TruncateTableArgs", func(t *testing.T) {
		for _, tp := range []ActionType{ActionTruncateTable, ActionTruncateTablePartition} {
			inArgs := &TruncateTableArgs{
				OldPartitionIDs:        []int64{31},
				NewPartitionIDs:        []int64{32},
				AffinityGroupsPrepared: true,
				OldAffinityGroupIDs:    []string{"_tidb_pt_30_p31"},
			}
			for _, v := range []JobVersion{JobVersion1, JobVersion2} {
				j := &Job{}
				require.NoError(t, j.Decode(getFinishedJobBytes(t, inArgs, v, tp)))
				args, err := GetFinishedTruncateTableArgs(j)
				require.NoError(t, err)
				require.Equal(t, inArgs.OldPartitionIDs, args.OldPartitionIDs)
				require.Equal(t, inArgs.OldAffinityGroupIDs, args.OldAffinityGroupIDs)
				if tp == ActionTruncateTablePartition {
					require.Equal(t, inArgs.NewPartitionIDs, args.NewPartitionIDs)
					require.True(t, args.AffinityGroupsPrepared)
				}

				if v == JobVersion1 && tp == ActionTruncateTablePartition {
					// V1 finished ActionTruncateTablePartition puts:
					// slot 1 = OldPartitionIDs ([]int64), slot 2 = NewPartitionIDs ([]int64),
					// slot 3 = AffinityGroupsPrepared (bool, matching #72677),
					// slot 4 = OldAffinityGroupIDs ([]string).
					jForDelRange := &Job{}
					require.NoError(t, jForDelRange.Decode(getFinishedJobBytes(t, inArgs, JobVersion1, tp)))
					var rawSlots []json.RawMessage
					require.NoError(t, json.Unmarshal(jForDelRange.RawArgs, &rawSlots))
					require.Len(t, rawSlots, 4)
					var slot3 bool
					require.NoError(t, json.Unmarshal(rawSlots[2], &slot3))
					require.True(t, slot3)

					// Current 4-slot GetTruncateTableArgs decoder succeeds.
					drArgs, drErr := GetTruncateTableArgs(jForDelRange)
					require.NoError(t, drErr)
					require.Equal(t, []int64{31}, drArgs.OldPartitionIDs)
					require.Equal(t, []int64{32}, drArgs.NewPartitionIDs)
					require.True(t, drArgs.AffinityGroupsPrepared)
					require.Equal(t, []string{"_tidb_pt_30_p31"}, drArgs.OldAffinityGroupIDs)

					// Simulated #72677 3-slot decoder (&OldPartitionIDs, &NewPartitionIDs, &AffinityGroupsPrepared)
					// must decode without error on slot 3.
					jFor72677 := &Job{}
					require.NoError(t, jFor72677.Decode(getFinishedJobBytes(t, inArgs, JobVersion1, tp)))
					var (
						oldPIDs  []int64
						newPIDs  []int64
						prepared bool
					)
					require.NoError(t, jFor72677.decodeArgs(&oldPIDs, &newPIDs, &prepared))
					require.Equal(t, []int64{31}, oldPIDs)
					require.Equal(t, []int64{32}, newPIDs)
					require.True(t, prepared)
				}
			}

			// #72677 V1 payload with AffinityGroupsPrepared=true and no OldAffinityGroupIDs
			// uses 3 slots in both submission and finished encodings.
			if tp == ActionTruncateTablePartition {
				prepOnly := &TruncateTableArgs{
					OldPartitionIDs:        []int64{31},
					NewPartitionIDs:        []int64{32},
					AffinityGroupsPrepared: true,
				}
				jSub := &Job{}
				require.NoError(t, jSub.Decode(getJobBytes(t, prepOnly, JobVersion1, tp)))
				var subSlots []json.RawMessage
				require.NoError(t, json.Unmarshal(jSub.RawArgs, &subSlots))
				require.Len(t, subSlots, 3)
				subArgs, err := GetTruncateTableArgs(jSub)
				require.NoError(t, err)
				require.Equal(t, []int64{31}, subArgs.OldPartitionIDs)
				require.Equal(t, []int64{32}, subArgs.NewPartitionIDs)
				require.True(t, subArgs.AffinityGroupsPrepared)
				require.Empty(t, subArgs.OldAffinityGroupIDs)

				jFin := &Job{}
				require.NoError(t, jFin.Decode(getFinishedJobBytes(t, prepOnly, JobVersion1, tp)))
				var finSlots []json.RawMessage
				require.NoError(t, json.Unmarshal(jFin.RawArgs, &finSlots))
				require.Len(t, finSlots, 3)
				finArgs, err := GetFinishedTruncateTableArgs(jFin)
				require.NoError(t, err)
				require.Equal(t, []int64{31}, finArgs.OldPartitionIDs)
				require.Equal(t, []int64{32}, finArgs.NewPartitionIDs)
				require.True(t, finArgs.AffinityGroupsPrepared)
				require.Empty(t, finArgs.OldAffinityGroupIDs)
			}

			// Non-affinity V1 encoding must remain byte-identical to legacy slot counts.
			nonAff := &TruncateTableArgs{OldPartitionIDs: []int64{31}}
			jNonAff := &Job{}
			require.NoError(t, jNonAff.Decode(getFinishedJobBytes(t, nonAff, JobVersion1, tp)))
			var rawSlots []json.RawMessage
			require.NoError(t, json.Unmarshal(jNonAff.RawArgs, &rawSlots))
			if tp == ActionTruncateTable {
				require.Len(t, rawSlots, 2)
			} else {
				require.Len(t, rawSlots, 1)
			}

			legacyV2 := &Job{Version: JobVersion2, Type: tp, RawArgs: json.RawMessage(`{"old_partition_ids":[31]}`)}
			args, err := GetFinishedTruncateTableArgs(legacyV2)
			require.NoError(t, err)
			require.Equal(t, []int64{31}, args.OldPartitionIDs)
			require.Empty(t, args.OldAffinityGroupIDs)
		}
	})

	t.Run("RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs", func(t *testing.T) {
		for _, oldHasAffinity := range []bool{false, true} {
			inArgs := &RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs{
				OldMViewID:          50,
				ShadowTableID:       51,
				BuildReadTSO:        100,
				OldMViewHasAffinity: oldHasAffinity,
				OldAffinityGroupIDs: []string{"_tidb_t_50"},
			}
			for _, v := range []JobVersion{JobVersion1, JobVersion2} {
				j := &Job{}
				require.NoError(t, j.Decode(getJobBytes(t, inArgs, v, ActionMViewRefreshOutOfPlaceCutover)))
				if v == JobVersion1 {
					var rawSlots []json.RawMessage
					require.NoError(t, json.Unmarshal(j.RawArgs, &rawSlots))
					require.Len(t, rawSlots, 13)
					var slot12 bool
					require.NoError(t, json.Unmarshal(rawSlots[11], &slot12))
					require.Equal(t, oldHasAffinity, slot12)
				}
				args, err := GetRefreshMaterializedViewCompleteOutOfPlaceCutoverArgs(j)
				require.NoError(t, err)
				require.Equal(t, inArgs.OldMViewID, args.OldMViewID)
				require.Equal(t, oldHasAffinity, args.OldMViewHasAffinity)
				require.Equal(t, inArgs.OldAffinityGroupIDs, args.OldAffinityGroupIDs)
			}
		}

		// PR #73720 12-slot V1 payload (bool at slot 12, no OldAffinityGroupIDs at slot 13).
		slot12Only := &RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs{
			OldMViewID:          50,
			ShadowTableID:       51,
			BuildReadTSO:        100,
			OldMViewHasAffinity: true,
		}
		jSlot12 := &Job{}
		require.NoError(t, jSlot12.Decode(getJobBytes(t, slot12Only, JobVersion1, ActionMViewRefreshOutOfPlaceCutover)))
		var rawSlots12 []json.RawMessage
		require.NoError(t, json.Unmarshal(jSlot12.RawArgs, &rawSlots12))
		require.Len(t, rawSlots12, 12)
		args12, err := GetRefreshMaterializedViewCompleteOutOfPlaceCutoverArgs(jSlot12)
		require.NoError(t, err)
		require.Equal(t, int64(50), args12.OldMViewID)
		require.True(t, args12.OldMViewHasAffinity)
		require.Empty(t, args12.OldAffinityGroupIDs)

		// Non-affinity V1 encoding must remain byte-identical (11 slots).
		nonAff := &RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs{
			OldMViewID:    50,
			ShadowTableID: 51,
			BuildReadTSO:  100,
		}
		jNonAff := &Job{}
		require.NoError(t, jNonAff.Decode(getJobBytes(t, nonAff, JobVersion1, ActionMViewRefreshOutOfPlaceCutover)))
		var rawSlots []json.RawMessage
		require.NoError(t, json.Unmarshal(jNonAff.RawArgs, &rawSlots))
		require.Len(t, rawSlots, 11)
		args11, err := GetRefreshMaterializedViewCompleteOutOfPlaceCutoverArgs(jNonAff)
		require.NoError(t, err)
		require.Equal(t, int64(50), args11.OldMViewID)
		require.False(t, args11.OldMViewHasAffinity)
		require.Empty(t, args11.OldAffinityGroupIDs)

		legacyV2 := &Job{Version: JobVersion2, Type: ActionMViewRefreshOutOfPlaceCutover, RawArgs: json.RawMessage(`{"old_mview_id":50,"shadow_table_id":51,"build_read_tso":100}`)}
		args, err := GetRefreshMaterializedViewCompleteOutOfPlaceCutoverArgs(legacyV2)
		require.NoError(t, err)
		require.Equal(t, int64(50), args.OldMViewID)
		require.False(t, args.OldMViewHasAffinity)
		require.Empty(t, args.OldAffinityGroupIDs)
	})
}

func TestModifySchemaArgs(t *testing.T) {
	inArgs := &ModifySchemaArgs{
		ToCharset: "aa",
		ToCollate: "bb",
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionModifySchemaCharsetAndCollate)))
		args, err := GetModifySchemaArgs(j2)
		require.NoError(t, err)
		require.Equal(t, "aa", args.ToCharset)
		require.Equal(t, "bb", args.ToCollate)
	}
	for _, inArgs = range []*ModifySchemaArgs{
		{PolicyRef: &PolicyRefInfo{ID: 123}},
		{},
	} {
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionModifySchemaDefaultPlacement)))
			args, err := GetModifySchemaArgs(j2)
			require.NoError(t, err)
			require.EqualValues(t, inArgs.PolicyRef, args.PolicyRef)
		}
	}
	inArgs = &ModifySchemaArgs{
		ReadOnly:   true,
		DDLStartTS: 123,
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionModifySchemaReadOnly)))
		args, err := GetModifySchemaArgs(j2)
		require.NoError(t, err)
		require.True(t, args.ReadOnly)
		require.Equal(t, uint64(123), args.DDLStartTS)
	}
}

func TestCreateTableArgs(t *testing.T) {
	t.Run("create table", func(t *testing.T) {
		inArgs := &CreateTableArgs{
			TableInfo: &TableInfo{ID: 100},
			FKCheck:   true,
		}
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionCreateTable)))
			args, err := GetCreateTableArgs(j2)
			require.NoError(t, err)
			require.EqualValues(t, inArgs.TableInfo, args.TableInfo)
			require.EqualValues(t, inArgs.FKCheck, args.FKCheck)
		}
	})
	t.Run("create materialized view shadow", func(t *testing.T) {
		inArgs := &CreateTableArgs{
			TableInfo: &TableInfo{
				ID:                     101,
				MaterializedViewShadow: &MaterializedViewShadowInfo{SourceMViewID: 88},
			},
			FKCheck: true,
		}
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionCreateMaterializedViewShadow)))
			args, err := GetCreateTableArgs(j2)
			require.NoError(t, err)
			require.EqualValues(t, inArgs.TableInfo, args.TableInfo)
			require.EqualValues(t, inArgs.FKCheck, args.FKCheck)
		}
	})
	t.Run("create materialized view", func(t *testing.T) {
		inArgs := &CreateMaterializedViewArgs{
			TableInfo:    &TableInfo{ID: 102, MaterializedView: &MaterializedViewInfo{BaseTableIDs: []int64{88}}},
			MLogTableIDs: []int64{99},
		}
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionCreateMaterializedView)))
			args, err := GetCreateMaterializedViewArgs(j2)
			require.NoError(t, err)
			require.EqualValues(t, inArgs.TableInfo, args.TableInfo)
			require.EqualValues(t, inArgs.MLogTableIDs, args.MLogTableIDs)
		}
	})
	t.Run("create view", func(t *testing.T) {
		inArgs := &CreateTableArgs{
			TableInfo:      &TableInfo{ID: 122},
			OnExistReplace: true,
			OldViewTblID:   123,
		}
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionCreateView)))
			args, err := GetCreateTableArgs(j2)
			require.NoError(t, err)
			require.EqualValues(t, inArgs.TableInfo, args.TableInfo)
			require.EqualValues(t, inArgs.OnExistReplace, args.OnExistReplace)
			require.EqualValues(t, inArgs.OldViewTblID, args.OldViewTblID)
		}
	})
	t.Run("create sequence", func(t *testing.T) {
		inArgs := &CreateTableArgs{
			TableInfo: &TableInfo{ID: 22},
		}
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionCreateSequence)))
			args, err := GetCreateTableArgs(j2)
			require.NoError(t, err)
			require.EqualValues(t, inArgs.TableInfo, args.TableInfo)
		}
	})
}

func TestBatchCreateTableArgs(t *testing.T) {
	inArgs := &BatchCreateTableArgs{
		Tables: []*CreateTableArgs{
			{TableInfo: &TableInfo{ID: 100}, FKCheck: true},
			{TableInfo: &TableInfo{ID: 101}, FKCheck: false},
		},
	}
	// in job version 1, we only save one FKCheck value for all tables.
	j2 := &Job{}
	require.NoError(t, j2.Decode(getJobBytes(t, inArgs, JobVersion1, ActionCreateTables)))
	args, err := GetBatchCreateTableArgs(j2)
	require.NoError(t, err)
	for i := range inArgs.Tables {
		require.EqualValues(t, inArgs.Tables[i].TableInfo, args.Tables[i].TableInfo)
		require.EqualValues(t, true, args.Tables[i].FKCheck)
	}

	j2 = &Job{}
	require.NoError(t, j2.Decode(getJobBytes(t, inArgs, JobVersion2, ActionCreateTables)))
	args, err = GetBatchCreateTableArgs(j2)
	require.NoError(t, err)
	require.EqualValues(t, inArgs.Tables, args.Tables)
}

func TestDropTableArgs(t *testing.T) {
	inArgs := &DropTableArgs{
		Identifiers: []ast.Ident{
			{Schema: ast.NewCIStr("db"), Name: ast.NewCIStr("tbl")},
			{Schema: ast.NewCIStr("db2"), Name: ast.NewCIStr("tbl2")},
		},
		FKCheck: true,
	}
	for _, tp := range []ActionType{ActionDropTable, ActionDropMaterializedView, ActionDropMaterializedViewLog, ActionDropMaterializedViewShadow} {
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, tp)))
			args, err := GetDropTableArgs(j2)
			require.NoError(t, err)
			require.EqualValues(t, inArgs, args)
		}
	}
	for _, tp := range []ActionType{ActionDropView, ActionDropSequence} {
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, tp)))
			if v == JobVersion1 {
				require.Equal(t, json.RawMessage("null"), j2.RawArgs)
			} else {
				args, err := GetDropTableArgs(j2)
				require.NoError(t, err)
				require.EqualValues(t, inArgs, args)
			}
		}
	}
}

func TestFinishedDropTableArgs(t *testing.T) {
	inArgs := &DropTableArgs{
		StartKey:        []byte("xxx"),
		OldPartitionIDs: []int64{1, 2},
		OldRuleIDs:      []string{"schema/test/a/par1", "schema/test/a/par2"},
	}
	for _, tp := range []ActionType{ActionDropTable, ActionDropMaterializedView, ActionDropMaterializedViewLog, ActionDropMaterializedViewShadow} {
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getFinishedJobBytes(t, inArgs, v, tp)))
			args, err := GetFinishedDropTableArgs(j2)
			require.NoError(t, err)
			require.EqualValues(t, inArgs, args)
		}
	}
}

func TestTruncateTableArgs(t *testing.T) {
	inArgs := &TruncateTableArgs{
		NewTableID:      1,
		FKCheck:         true,
		OldPartitionIDs: []int64{11, 2},
		NewPartitionIDs: []int64{2, 3},
	}
	for _, tp := range []ActionType{ActionTruncateTable, ActionTruncateTablePartition} {
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, tp)))
			args, err := GetTruncateTableArgs(j2)
			require.NoError(t, err)
			if tp == ActionTruncateTable {
				require.Equal(t, int64(1), args.NewTableID)
				require.Equal(t, true, args.FKCheck)
			} else {
				require.Equal(t, []int64{11, 2}, args.OldPartitionIDs)
				require.False(t, args.AffinityGroupsPrepared)
			}
			require.Equal(t, []int64{2, 3}, args.NewPartitionIDs)
		}
	}

	preparedArgs := &TruncateTableArgs{
		OldPartitionIDs:        []int64{11, 2},
		NewPartitionIDs:        []int64{2, 3},
		AffinityGroupsPrepared: true,
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, preparedArgs, v, ActionTruncateTablePartition)))
		args, err := GetTruncateTableArgs(j2)
		require.NoError(t, err)
		require.Equal(t, []int64{11, 2}, args.OldPartitionIDs)
		require.Equal(t, []int64{2, 3}, args.NewPartitionIDs)
		require.True(t, args.AffinityGroupsPrepared)
	}

	inArgs = &TruncateTableArgs{
		OldPartitionIDs: []int64{5, 6},
	}
	for _, tp := range []ActionType{ActionTruncateTable, ActionTruncateTablePartition} {
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getFinishedJobBytes(t, inArgs, v, tp)))
			args, err := GetFinishedTruncateTableArgs(j2)
			require.NoError(t, err)
			require.Equal(t, []int64{5, 6}, args.OldPartitionIDs)
		}
	}
}

func TestTablePartitionArgs(t *testing.T) {
	inArgs := &TablePartitionArgs{
		PartNames: []string{"a", "b"},
		PartInfo: &PartitionInfo{Type: ast.PartitionTypeRange, Definitions: []PartitionDefinition{
			{ID: 1, Name: ast.NewCIStr("a"), LessThan: []string{"1"}},
			{ID: 2, Name: ast.NewCIStr("b"), LessThan: []string{"2"}},
		}},
	}
	for _, tp := range []ActionType{
		ActionAlterTablePartitioning,
		ActionRemovePartitioning,
		ActionReorganizePartition,
		ActionAddTablePartition,
		ActionDropTablePartition,
	} {
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, tp)))
			args, err := GetTablePartitionArgs(j2)
			require.NoError(t, err)
			if v == JobVersion2 {
				require.Equal(t, inArgs, args)
			} else {
				if j2.Type != ActionAddTablePartition {
					require.Equal(t, inArgs.PartNames, args.PartNames)
				}
				if j2.Type != ActionDropTablePartition {
					require.Equal(t, inArgs.PartInfo, args.PartInfo)
				} else {
					require.EqualValues(t, &PartitionInfo{}, args.PartInfo)
				}
			}
		}
	}

	// for ActionDropTablePartition in V2, check PartInfo is not nil
	j2 := &Job{}
	require.NoError(t, j2.Decode(getJobBytes(t, &TablePartitionArgs{PartNames: []string{"a", "b"}},
		JobVersion2, ActionDropTablePartition)))
	args, err := GetTablePartitionArgs(j2)
	require.NoError(t, err)
	require.EqualValues(t, &PartitionInfo{}, args.PartInfo)

	for _, ver := range []JobVersion{JobVersion1, JobVersion2} {
		j := &Job{
			Version: ver,
			Type:    ActionAddTablePartition,
		}
		j.FillArgs(inArgs)
		_, err := j.Encode(true)
		require.NoError(t, err)
		partNames := []string{"aaaa", "bbb"}
		FillRollbackArgsForAddPartition(j,
			&TablePartitionArgs{
				PartNames: partNames,
				PartInfo: &PartitionInfo{Type: ast.PartitionTypeRange, Definitions: []PartitionDefinition{
					{ID: 1, Name: ast.NewCIStr("aaaa"), LessThan: []string{"1"}},
					{ID: 2, Name: ast.NewCIStr("bbb"), LessThan: []string{"2"}},
				}},
			})
		require.Len(t, j.args, 1)
		if ver == JobVersion1 {
			require.EqualValues(t, partNames, j.args[0].([]string))
		} else {
			args := j.args[0].(*TablePartitionArgs)
			require.EqualValues(t, partNames, args.PartNames)
			require.Nil(t, args.PartInfo)
			require.Nil(t, args.OldPhysicalTblIDs)
		}

		j.State = JobStateRollingback
		bytes, err := j.Encode(true)
		require.NoError(t, err)

		j2 := &Job{}
		require.NoError(t, j2.Decode(bytes))
		args, err := GetTablePartitionArgs(j2)
		require.NoError(t, err)
		require.EqualValues(t, partNames, args.PartNames)
		require.EqualValues(t, &PartitionInfo{}, args.PartInfo)
	}
}

func TestFinishedTablePartitionArgs(t *testing.T) {
	inArgs := &TablePartitionArgs{
		OldPhysicalTblIDs: []int64{1, 2},
	}
	for _, tp := range []ActionType{
		ActionAlterTablePartitioning,
		ActionRemovePartitioning,
		ActionReorganizePartition,
		ActionDropTablePartition,
	} {
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getFinishedJobBytes(t, inArgs, v, tp)))
			args, err := GetFinishedTablePartitionArgs(j2)
			require.NoError(t, err)
			require.EqualValues(t, inArgs.OldPhysicalTblIDs, args.OldPhysicalTblIDs)
		}
	}

	// ActionAddTablePartition can use FillFinishedArgs when rollback
	for _, ver := range []JobVersion{JobVersion1, JobVersion2} {
		j := &Job{
			Version: ver,
			Type:    ActionAddTablePartition,
			State:   JobStateRollbackDone,
		}
		j.FillFinishedArgs(inArgs)
		bytes, err := j.Encode(true)
		require.NoError(t, err)

		j2 := &Job{}
		require.NoError(t, j2.Decode(bytes))
		args, err := GetFinishedTablePartitionArgs(j2)
		require.NoError(t, err)
		require.EqualValues(t, inArgs.OldPhysicalTblIDs, args.OldPhysicalTblIDs)
	}
}

func TestExchangeTablePartitionArgs(t *testing.T) {
	inArgs := &ExchangeTablePartitionArgs{
		PartitionID:    100,
		PTSchemaID:     123,
		PTTableID:      345,
		PartitionName:  "c",
		WithValidation: true,
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionExchangeTablePartition)))
		args, err := GetExchangeTablePartitionArgs(j2)
		require.NoError(t, err)
		require.EqualValues(t, inArgs, args)
	}
}

func TestAlterTablePartitionArgs(t *testing.T) {
	inArgs := &AlterTablePartitionArgs{
		PartitionID:   123,
		LabelRule:     &pdhttp.LabelRule{ID: "ss"},
		PolicyRefInfo: &PolicyRefInfo{ID: 462},
	}
	for _, tp := range []ActionType{ActionAlterTablePartitionAttributes, ActionAlterTablePartitionPlacement} {
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, tp)))
			args, err := GetAlterTablePartitionArgs(j2)
			require.NoError(t, err)
			require.EqualValues(t, inArgs.PartitionID, args.PartitionID)
			if tp == ActionAlterTablePartitionAttributes {
				require.EqualValues(t, inArgs.LabelRule, args.LabelRule)
			} else {
				require.EqualValues(t, inArgs.PolicyRefInfo, args.PolicyRefInfo)
			}
		}
	}
}

func TestRenameTableArgs(t *testing.T) {
	inArgs := &RenameTableArgs{
		OldSchemaID:   9527,
		OldSchemaName: ast.NewCIStr("old_schema_name"),
		NewTableName:  ast.NewCIStr("new_table_name"),
	}

	jobvers := []JobVersion{JobVersion1, JobVersion2}
	for _, jobver := range jobvers {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, jobver, ActionRenameTable)))

		// get the args after decode
		args, err := GetRenameTableArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs, args)
	}
}

func TestRenameTablesArgs(t *testing.T) {
	inArgs := &RenameTablesArgs{
		RenameTableInfos: []*RenameTableArgs{
			{OldSchemaID: 1, OldSchemaName: ast.CIStr{O: "db1", L: "db1"},
				NewTableName: ast.CIStr{O: "tb3", L: "tb3"}, OldTableName: ast.CIStr{O: "tb1", L: "tb1"},
				NewSchemaID: 3, TableID: 100},
			{OldSchemaID: 2, OldSchemaName: ast.CIStr{O: "db2", L: "db2"},
				NewTableName: ast.CIStr{O: "tb2", L: "tb2"}, OldTableName: ast.CIStr{O: "tb4", L: "tb4"},
				NewSchemaID: 3, TableID: 101},
		},
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionRenameTables)))

		args, err := GetRenameTablesArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs.RenameTableInfos[0], args.RenameTableInfos[0])
		require.Equal(t, inArgs.RenameTableInfos[1], args.RenameTableInfos[1])

		if v == JobVersion1 {
			// Mock the job is executed in old version TiDB, where the last arg is truncated.
			j2.args = j2.args[:len(j2.args)-1]
			bytes, err := j2.Encode(true)
			require.NoError(t, err)
			require.NoError(t, j2.Decode(bytes))
			_, err = GetRenameTablesArgs(j2)
			require.NoError(t, err)
		}
	}
}

func TestResourceGroupArgs(t *testing.T) {
	inArgs := &ResourceGroupArgs{
		RGInfo: &ResourceGroupInfo{ID: 100, Name: ast.NewCIStr("rg_name")},
	}
	for _, tp := range []ActionType{ActionCreateResourceGroup, ActionAlterResourceGroup, ActionDropResourceGroup} {
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, tp)))
			args, err := GetResourceGroupArgs(j2)
			require.NoError(t, err)
			if tp == ActionDropResourceGroup {
				require.EqualValues(t, inArgs.RGInfo.Name, args.RGInfo.Name)
			} else {
				require.EqualValues(t, inArgs, args)
			}
		}
	}
}

func TestGetAlterSequenceArgs(t *testing.T) {
	inArgs := &AlterSequenceArgs{
		Ident: ast.Ident{
			Schema: ast.NewCIStr("test_db"),
			Name:   ast.NewCIStr("test_t"),
		},
		SeqOptions: []*ast.SequenceOption{
			{
				Tp:       ast.SequenceOptionIncrementBy,
				IntValue: 7527,
			}, {
				Tp:       ast.SequenceCache,
				IntValue: 9528,
			},
		},
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionAlterSequence)))
		args, err := GetAlterSequenceArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs, args)
	}
}

func TestGetRebaseAutoIDArgs(t *testing.T) {
	inArgs := &RebaseAutoIDArgs{
		NewBase: 9527,
		Force:   true,
	}
	for _, tp := range []ActionType{ActionRebaseAutoID, ActionRebaseAutoRandomBase} {
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, tp)))
			args, err := GetRebaseAutoIDArgs(j2)
			require.NoError(t, err)
			require.Equal(t, inArgs, args)
		}
	}
}

func TestGetModifyTableCommentArgs(t *testing.T) {
	inArgs := &ModifyTableCommentArgs{
		Comment: "TiDB is great",
	}

	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionModifyTableComment)))
		args, err := GetModifyTableCommentArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs, args)
	}
}

func TestGetAlterMaterializedViewRefreshArgs(t *testing.T) {
	inArgs := &AlterMaterializedViewRefreshArgs{
		RefreshMethod:          "FAST",
		RefreshStartWith:       "DATE_ADD(NOW(), INTERVAL 1 HOUR)",
		RefreshNext:            "DATE_ADD(NOW(), INTERVAL 30 MINUTE)",
		RefreshScheduleSQLMode: mysql.ModePipesAsConcat,
		UpdateRefreshSchedule:  true,
	}

	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionAlterMaterializedViewRefresh)))
		args, err := GetAlterMaterializedViewRefreshArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs, args)
	}
}

func TestGetAlterMaterializedViewAttributesArgs(t *testing.T) {
	inArgs := &AlterMaterializedViewAttributesArgs{
		AlertWarningSec:    10,
		AlertOverdueSec:    20,
		AlertRefreshFailed: true,
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionAlterMaterializedViewAttributes)))
		args, err := GetAlterMaterializedViewAttributesArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs, args)
	}

	legacy := &AlterMaterializedViewAttributesArgs{
		AlertWarningSec: 10,
		AlertOverdueSec: 20,
	}
	legacyRawArgs, err := marshalArgs(JobVersion1, []any{legacy.AlertWarningSec, legacy.AlertOverdueSec})
	require.NoError(t, err)
	j := &Job{
		Version: JobVersion1,
		Type:    ActionAlterMaterializedViewAttributes,
		RawArgs: legacyRawArgs,
	}
	args, err := GetAlterMaterializedViewAttributesArgs(j)
	require.NoError(t, err)
	require.Equal(t, legacy.AlertWarningSec, args.AlertWarningSec)
	require.Equal(t, legacy.AlertOverdueSec, args.AlertOverdueSec)
	require.False(t, args.AlertRefreshFailed)
}

func TestGetAlterMaterializedViewLogPurgeArgs(t *testing.T) {
	inArgs := &AlterMaterializedViewLogPurgeArgs{
		PurgeMethod:          "DEFERRED",
		PurgeStartWith:       "DATE_ADD(NOW(), INTERVAL 1 HOUR)",
		PurgeNext:            "DATE_ADD(NOW(), INTERVAL 30 MINUTE)",
		PurgeScheduleSQLMode: mysql.ModeNoBackslashEscapes,
		UpdatePurgeSchedule:  true,
	}

	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionAlterMaterializedViewLogPurge)))
		args, err := GetAlterMaterializedViewLogPurgeArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs, args)
	}
}

func TestGetRefreshMaterializedViewCompleteOutOfPlaceCutoverArgs(t *testing.T) {
	nextRefreshUnixSeconds := int64(123456)
	revision := uint64(789)
	testCases := []*RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs{
		{
			OldMLogID:                          501,
			NewMLogID:                          502,
			OldMViewID:                         101,
			ShadowTableID:                      202,
			BuildReadTSO:                       (uint64(1) << 63) + 303,
			BuildSources:                       []MViewRefreshSource{{TableID: 20, MLogID: 30}, {TableID: 21}},
			ExpectedOldMViewRevision:           &revision,
			ExpectedLastSuccessReadTSO:         404,
			ExpectedLastSuccessReadTSONull:     false,
			NextRefreshUnixSeconds:             &nextRefreshUnixSeconds,
			ShouldUpdateNextRefreshUnixSeconds: true,
			OldMViewHasAffinity:                true,
		},
		{
			OldMViewID:                         101,
			ShadowTableID:                      202,
			BuildReadTSO:                       (uint64(1) << 63) + 303,
			ExpectedLastSuccessReadTSONull:     true,
			NextRefreshUnixSeconds:             nil,
			ShouldUpdateNextRefreshUnixSeconds: true,
		},
		{
			OldMViewID:                         101,
			ShadowTableID:                      202,
			BuildReadTSO:                       (uint64(1) << 63) + 303,
			ExpectedLastSuccessReadTSONull:     true,
			NextRefreshUnixSeconds:             nil,
			ShouldUpdateNextRefreshUnixSeconds: false,
		},
	}

	for _, inArgs := range testCases {
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionMViewRefreshOutOfPlaceCutover)))
			args, err := GetRefreshMaterializedViewCompleteOutOfPlaceCutoverArgs(j2)
			require.NoError(t, err)
			require.Equal(t, inArgs, args)
		}
	}
}

func TestGetAlterIndexVisibilityArgs(t *testing.T) {
	inArgs := &AlterIndexVisibilityArgs{
		IndexName: ast.NewCIStr("index-name"),
		Invisible: true,
	}

	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionAlterIndexVisibility)))
		args, err := GetAlterIndexVisibilityArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs, args)
	}
}

func TestGetAddForeignKeyArgs(t *testing.T) {
	inArgs := &AddForeignKeyArgs{
		FkInfo: &FKInfo{
			ID:   7527,
			Name: ast.NewCIStr("fk-name"),
		},
		FkCheck: true,
	}

	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionAddForeignKey)))
		args, err := GetAddForeignKeyArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs, args)
	}
}

func TestGetModifyTableAutoIDCacheArgs(t *testing.T) {
	inArgs := &ModifyTableAutoIDCacheArgs{
		NewCache: 7527,
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionModifyTableAutoIDCache)))
		args, err := GetModifyTableAutoIDCacheArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs, args)
	}
}

func TestGetShardRowIDArgs(t *testing.T) {
	inArgs := &ShardRowIDArgs{
		ShardRowIDBits: 101,
	}

	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionShardRowID)))
		args, err := GetShardRowIDArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs, args)
	}
}

func TestGetDropForeignKeyArgs(t *testing.T) {
	inArgs := &DropForeignKeyArgs{
		FkName: ast.NewCIStr("fk-name"),
	}

	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionDropForeignKey)))
		args, err := GetDropForeignKeyArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs, args)
	}
}

func TestGetAlterTTLInfoArgs(t *testing.T) {
	ttlEanble := true
	ttlCronJobSchedule := "ttl-schedule"
	inArgs := &AlterTTLInfoArgs{
		TTLInfo: &TTLInfo{
			ColumnName:       ast.NewCIStr("column_name"),
			IntervalExprStr:  "1",
			IntervalTimeUnit: 10010,
		},
		TTLEnable:          &ttlEanble,
		TTLCronJobSchedule: &ttlCronJobSchedule,
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionAlterTTLInfo)))
		args, err := GetAlterTTLInfoArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs, args)
	}
}

func TestAddCheckConstraintArgs(t *testing.T) {
	Constraint :=
		&ConstraintInfo{
			Name:       ast.NewCIStr("t3_c1"),
			Table:      ast.NewCIStr("t3"),
			ExprString: "id<10",
			State:      StateDeleteOnly,
		}
	inArgs := &AddCheckConstraintArgs{
		Constraint: Constraint,
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionAddCheckConstraint)))
		args, err := GetAddCheckConstraintArgs(j2)
		require.NoError(t, err)
		require.Equal(t, "t3_c1", args.Constraint.Name.O)
		require.Equal(t, "t3", args.Constraint.Table.O)
		require.Equal(t, "id<10", args.Constraint.ExprString)
		require.Equal(t, StateDeleteOnly, args.Constraint.State)
	}
}

func TestCheckConstraintArgs(t *testing.T) {
	inArgs := &CheckConstraintArgs{
		ConstraintName: ast.NewCIStr("c1"),
		Enforced:       true,
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionDropCheckConstraint)))
		args, err := GetCheckConstraintArgs(j2)
		require.NoError(t, err)
		require.Equal(t, "c1", args.ConstraintName.O)
		require.True(t, args.Enforced)
	}
}

func TestGetAlterTablePlacementArgs(t *testing.T) {
	inArgs := &AlterTablePlacementArgs{
		PlacementPolicyRef: &PolicyRefInfo{
			ID:   7527,
			Name: ast.NewCIStr("placement-policy"),
		},
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionAlterTablePlacement)))
		args, err := GetAlterTablePlacementArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs, args)
	}

	// test PlacementPolicyRef is nil
	inArgs = &AlterTablePlacementArgs{
		PlacementPolicyRef: nil,
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionAlterTablePlacement)))
		args, err := GetAlterTablePlacementArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs, args)
	}
}

func TestGetSetTiFlashReplicaArgs(t *testing.T) {
	inArgs := &SetTiFlashReplicaArgs{
		TiflashReplica: ast.TiFlashReplicaSpec{
			Count:  3,
			Labels: []string{"TiFlash1", "TiFlash2", "TiFlash3"},
			Hypo:   true,
		},
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionSetTiFlashReplica)))
		args, err := GetSetTiFlashReplicaArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs, args)
		require.Equal(t, inArgs.ResetAvailable, false)
	}
	// With the `ResetAvailable` field
	inArgsWithReset := &SetTiFlashReplicaArgs{
		TiflashReplica: ast.TiFlashReplicaSpec{
			Count:  3,
			Labels: []string{"TiFlash1", "TiFlash2", "TiFlash3"},
			Hypo:   true,
		},
		ResetAvailable: true,
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j3 := &Job{}
		require.NoError(t, j3.Decode(getJobBytes(t, inArgsWithReset, v, ActionSetTiFlashReplica)))
		args, err := GetSetTiFlashReplicaArgs(j3)
		require.NoError(t, err)
		require.Equal(t, inArgsWithReset.TiflashReplica, args.TiflashReplica)
		if v == JobVersion2 {
			require.Equal(t, inArgsWithReset.ResetAvailable, true)
		}
	}
	// With the `SkipColumnarStorageGate` field
	inArgsWithSkipGate := &SetTiFlashReplicaArgs{
		TiflashReplica: ast.TiFlashReplicaSpec{
			Count:  3,
			Labels: []string{"TiFlash1", "TiFlash2", "TiFlash3"},
			Hypo:   true,
		},
		ResetAvailable:          true,
		SkipColumnarStorageGate: true,
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j4 := &Job{}
		require.NoError(t, j4.Decode(getJobBytes(t, inArgsWithSkipGate, v, ActionSetTiFlashReplica)))
		args, err := GetSetTiFlashReplicaArgs(j4)
		require.NoError(t, err)
		require.Equal(t, inArgsWithSkipGate.TiflashReplica, args.TiflashReplica)
		if v == JobVersion2 {
			require.Equal(t, inArgsWithSkipGate.ResetAvailable, true)
			require.Equal(t, inArgsWithSkipGate.SkipColumnarStorageGate, true)
		} else {
			require.False(t, args.SkipColumnarStorageGate)
		}
	}
}

func TestGetUpdateTiFlashReplicaStatusArgs(t *testing.T) {
	inArgs := &UpdateTiFlashReplicaStatusArgs{
		Available:  true,
		PhysicalID: 1001,
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionUpdateTiFlashReplicaStatus)))
		args, err := GetUpdateTiFlashReplicaStatusArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs, args)
	}
}
func TestLockTableArgs(t *testing.T) {
	inArgs := &LockTablesArgs{
		LockTables:    []TableLockTpInfo{{1, 1, ast.TableLockNone}},
		UnlockTables:  []TableLockTpInfo{{2, 2, ast.TableLockNone}},
		IndexOfLock:   13,
		IndexOfUnlock: 24,
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		for _, tp := range []ActionType{ActionLockTable, ActionUnlockTable} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, tp)))

			args, err := GetLockTablesArgs(j2)
			require.NoError(t, err)
			require.Equal(t, inArgs.LockTables, args.LockTables)
			require.Equal(t, inArgs.UnlockTables, args.UnlockTables)
			require.Equal(t, inArgs.IndexOfLock, args.IndexOfLock)
			require.Equal(t, inArgs.IndexOfUnlock, args.IndexOfUnlock)
		}
	}
}

func TestRepairTableArgs(t *testing.T) {
	inArgs := &RepairTableArgs{&TableInfo{ID: 1, Name: ast.NewCIStr("t")}}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionRepairTable)))

		args, err := GetRepairTableArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs.TableInfo, args.TableInfo)
	}
}

func TestRecoverArgs(t *testing.T) {
	recoverInfo := &RecoverTableInfo{
		SchemaID:  1,
		DropJobID: 2,
		TableInfo: &TableInfo{
			ID:   100,
			Name: ast.NewCIStr("table"),
		},
		OldSchemaName: "old",
		OldTableName:  "table",
	}

	inArgs := &RecoverArgs{
		RecoverInfo: &RecoverSchemaInfo{
			RecoverTableInfos: []*RecoverTableInfo{recoverInfo},
		},
		CheckFlag: 2,
	}

	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		for _, tp := range []ActionType{ActionRecoverTable, ActionRecoverSchema} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, tp)))

			args, err := GetRecoverArgs(j2)
			require.NoError(t, err)
			require.Equal(t, inArgs.CheckFlag, args.CheckFlag)
			require.Equal(t, inArgs.RecoverInfo, args.RecoverInfo)
		}
	}
}

func TestPlacementPolicyArgs(t *testing.T) {
	inArgs := &PlacementPolicyArgs{
		Policy:         &PolicyInfo{ID: 1, Name: ast.NewCIStr("policy"), State: StateDeleteOnly},
		PolicyName:     ast.NewCIStr("policy_name"),
		PolicyID:       123,
		ReplaceOnExist: false,
	}
	for _, tp := range []ActionType{ActionCreatePlacementPolicy, ActionAlterPlacementPolicy, ActionDropPlacementPolicy} {
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, tp)))
			j2.SchemaID = inArgs.PolicyID
			args, err := GetPlacementPolicyArgs(j2)
			require.NoError(t, err)
			if tp == ActionCreatePlacementPolicy {
				require.EqualValues(t, inArgs.Policy, args.Policy)
				require.EqualValues(t, inArgs.ReplaceOnExist, args.ReplaceOnExist)
			} else if tp == ActionAlterPlacementPolicy {
				require.EqualValues(t, inArgs.Policy, args.Policy)
				require.EqualValues(t, inArgs.PolicyID, args.PolicyID)
			} else {
				require.EqualValues(t, inArgs.PolicyName, args.PolicyName)
				require.EqualValues(t, inArgs.PolicyID, args.PolicyID)
			}
		}
	}
}

func TestMaskingPolicyArgs(t *testing.T) {
	inArgs := &MaskingPolicyArgs{
		Policy:         &MaskingPolicyInfo{ID: 1, Name: ast.NewCIStr("policy"), State: StateDeleteOnly},
		PolicyName:     ast.NewCIStr("policy_name"),
		PolicyID:       123,
		ReplaceOnExist: false,
		AlterAction:    MaskingPolicyAlterRestrictOn,
	}
	for _, tp := range []ActionType{ActionCreateMaskingPolicy, ActionAlterMaskingPolicy, ActionDropMaskingPolicy} {
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, tp)))
			j2.SchemaID = inArgs.PolicyID
			args, err := GetMaskingPolicyArgs(j2)
			require.NoError(t, err)
			if tp == ActionCreateMaskingPolicy {
				require.EqualValues(t, inArgs.Policy, args.Policy)
				require.EqualValues(t, inArgs.ReplaceOnExist, args.ReplaceOnExist)
			} else if tp == ActionAlterMaskingPolicy {
				require.EqualValues(t, inArgs.Policy, args.Policy)
				require.EqualValues(t, inArgs.PolicyID, args.PolicyID)
				require.EqualValues(t, inArgs.AlterAction, args.AlterAction)
			} else {
				require.EqualValues(t, inArgs.PolicyName, args.PolicyName)
				require.EqualValues(t, inArgs.PolicyID, args.PolicyID)
			}
		}
	}

	// Golden payloads use release-8.5's persisted values. Parser AST enums
	// differ between branches and must not change the meaning of these jobs.
	for _, tc := range []struct {
		name, v1, v2 string
		action       MaskingPolicyAlterAction
	}{
		{"enable", `[{"id":1},61]`, `{"policy":{"id":1},"policy_id":1,"alter_action":61}`, MaskingPolicyAlterEnable},
		{"disable", `[{"id":1},62]`, `{"policy":{"id":1},"policy_id":1,"alter_action":62}`, MaskingPolicyAlterDisable},
		{"expression", `[{"id":1},64]`, `{"policy":{"id":1},"policy_id":1,"alter_action":64}`, MaskingPolicyAlterExpression},
		{"restrict_on", `[{"id":1},65]`, `{"policy":{"id":1},"policy_id":1,"alter_action":65}`, MaskingPolicyAlterRestrictOn},
		// Jobs from before AlterAction carry a full replacement policy.
		{"legacy", `[{"id":1}]`, `{"policy":{"id":1},"policy_id":1}`, 0},
	} {
		for _, ver := range []JobVersion{JobVersion1, JobVersion2} {
			t.Run(tc.name+"/"+ver.String(), func(t *testing.T) {
				raw := tc.v1
				if ver == JobVersion2 {
					raw = tc.v2
				}
				job := &Job{Version: ver, Type: ActionAlterMaskingPolicy, SchemaID: 1, RawArgs: json.RawMessage(raw)}
				args, err := GetMaskingPolicyArgs(job)
				require.NoError(t, err)
				require.Equal(t, tc.action, args.AlterAction)
				if tc.action != 0 {
					encoded := &Job{}
					require.NoError(t, encoded.Decode(getJobBytes(t, args, ver, ActionAlterMaskingPolicy)))
					if ver == JobVersion1 {
						var payload, want []json.RawMessage
						require.NoError(t, json.Unmarshal(encoded.RawArgs, &payload))
						require.NoError(t, json.Unmarshal([]byte(raw), &want))
						require.Len(t, payload, 2)
						require.JSONEq(t, string(want[1]), string(payload[1]))
					} else {
						var payload, want map[string]json.RawMessage
						require.NoError(t, json.Unmarshal(encoded.RawArgs, &payload))
						require.NoError(t, json.Unmarshal([]byte(raw), &want))
						require.JSONEq(t, string(want["alter_action"]), string(payload["alter_action"]))
					}
				}
			})
		}
	}
}

func TestGetSetDefaultValueArgs(t *testing.T) {
	inArgs := &SetDefaultValueArgs{
		Col: &ColumnInfo{
			ID:   7527,
			Name: ast.NewCIStr("col_name"),
		},
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionSetDefaultValue)))
		args, err := GetSetDefaultValueArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs, args)
	}
}

func TestFlashbackClusterArgs(t *testing.T) {
	inArgs := &FlashbackClusterArgs{
		FlashbackTS:       111,
		StartTS:           222,
		CommitTS:          333,
		EnableGC:          true,
		EnableAutoAnalyze: true,
		EnableTTLJob:      true,
		SuperReadOnly:     true,
		LockedRegionCnt:   444,
		PDScheduleValue:   map[string]any{"t1": 123.0},
		FlashbackKeyRanges: []KeyRange{
			{StartKey: []byte("db1"), EndKey: []byte("db2")},
			{StartKey: []byte("db2"), EndKey: []byte("db3")},
		},
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionFlashbackCluster)))
		args, err := GetFlashbackClusterArgs(j2)
		require.NoError(t, err)

		require.Equal(t, inArgs, args)
	}
}

func TestDropColumnArgs(t *testing.T) {
	inArgs := &TableColumnArgs{
		Col: &ColumnInfo{
			Name: ast.NewCIStr("col_name"),
		},
		IgnoreExistenceErr: true,
		IndexIDs:           []int64{1, 2, 3},
		PartitionIDs:       []int64{4, 5, 6},
		Pos:                &ast.ColumnPosition{},
	}

	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionDropColumn)))
		args, err := GetTableColumnArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs, args)
		if v == JobVersion1 {
			require.Len(t, j2.args, 4)
		}
	}

	j2 := &Job{}
	require.NoError(t, j2.Decode(getJobBytes(t, &TableColumnArgs{Col: &ColumnInfo{}}, JobVersion1, ActionDropColumn)))
	var rawArgs []json.RawMessage
	require.NoError(t, json.Unmarshal(j2.RawArgs, &rawArgs))
	require.Len(t, rawArgs, 2)
}

func TestAddColumnArgs(t *testing.T) {
	inArgs := &TableColumnArgs{
		Col: &ColumnInfo{
			ID:   7527,
			Name: ast.NewCIStr("col_name"),
		},
		Pos: &ast.ColumnPosition{
			Tp: ast.ColumnPositionFirst,
		},
		Offset:             1001,
		IgnoreExistenceErr: true,
	}
	dropArgs := &TableColumnArgs{
		Col: &ColumnInfo{
			Name: ast.NewCIStr("drop_column"),
		},
		Pos: &ast.ColumnPosition{},
	}

	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionAddColumn)))
		args, err := GetTableColumnArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs, args)

		FillRollBackArgsForAddColumn(j2, dropArgs)
		j2.State = JobStateRollingback
		jobBytes, err := j2.Encode(true)
		require.NoError(t, err)
		j3 := &Job{}
		require.NoError(t, j3.Decode(jobBytes))
		args, err = GetTableColumnArgs(j3)
		require.NoError(t, err)
		require.Equal(t, dropArgs, args)
	}
}
func TestAlterTableAttributesArgs(t *testing.T) {
	inArgs := &AlterTableAttributesArgs{
		LabelRule: &pdhttp.LabelRule{
			ID:       "id",
			Index:    2,
			RuleType: "rule",
			Labels:   []pdhttp.RegionLabel{{Key: "key", Value: "value"}},
		},
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionAlterTableAttributes)))
		args, err := GetAlterTableAttributesArgs(j2)
		require.NoError(t, err)

		require.Equal(t, *inArgs.LabelRule, *args.LabelRule)
	}
}

func TestAlterTableAffinityPolicyArgs(t *testing.T) {
	for _, inArgs := range []*AlterTableAffinityPolicyArgs{
		{Policy: "fixed"},
		{Policy: "auto", PartitionNames: []ast.CIStr{ast.NewCIStr("P0")}},
	} {
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionAlterTableAffinityPolicy)))
			args, err := GetAlterTableAffinityPolicyArgs(j2)
			require.NoError(t, err)
			require.Equal(t, inArgs, args)
		}
	}
}

func TestAddIndexArgs(t *testing.T) {
	inArgs := &ModifyIndexArgs{
		IndexArgs: []*IndexArg{{
			Global:                  false,
			Unique:                  true,
			IndexName:               ast.NewCIStr("idx1"),
			IndexPartSpecifications: []*ast.IndexPartSpecification{{Length: 2}},
			IndexOption:             &ast.IndexOption{},
			HiddenCols:              []*ColumnInfo{{}, {}},
			SQLMode:                 mysql.ModeANSI,
			IndexID:                 1,
			IfExist:                 false,
			IsGlobal:                false,
			FuncExpr:                "test_string",
			SplitOpt:                &IndexArgSplitOpt{Num: 4},
		}},
		PartitionIDs: []int64{100, 101, 102},
		OpType:       OpAddIndex,
	}

	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		inArgs.IndexArgs[0].IsColumnar = false
		inArgs.IndexArgs[0].IsPK = false
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionAddIndex)))

		args, err := GetModifyIndexArgs(j2)
		require.NoError(t, err)

		a := args.IndexArgs[0]
		require.Equal(t, inArgs.IndexArgs[0].Global, a.Global)
		require.Equal(t, inArgs.IndexArgs[0].Unique, a.Unique)
		require.Equal(t, inArgs.IndexArgs[0].IndexName, a.IndexName)
		require.Equal(t, inArgs.IndexArgs[0].IndexPartSpecifications, a.IndexPartSpecifications)
		require.Equal(t, inArgs.IndexArgs[0].IndexOption, a.IndexOption)
		require.Equal(t, inArgs.IndexArgs[0].HiddenCols, a.HiddenCols)
		if v == JobVersion2 {
			require.Equal(t, inArgs.IndexArgs[0].SplitOpt, a.SplitOpt)
		} else {
			require.Nil(t, a.SplitOpt)
		}
	}

	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		inArgs.IndexArgs[0].IsColumnar = false
		inArgs.IndexArgs[0].IsPK = true
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionAddPrimaryKey)))

		args, err := GetModifyIndexArgs(j2)
		require.NoError(t, err)

		a := args.IndexArgs[0]
		require.Equal(t, inArgs.IndexArgs[0].Global, a.Global)
		require.Equal(t, inArgs.IndexArgs[0].Unique, a.Unique)
		require.Equal(t, inArgs.IndexArgs[0].IndexName, a.IndexName)
		require.Equal(t, inArgs.IndexArgs[0].IndexPartSpecifications, a.IndexPartSpecifications)
		require.Equal(t, inArgs.IndexArgs[0].SQLMode, a.SQLMode)
		require.Equal(t, inArgs.IndexArgs[0].IndexOption, a.IndexOption)
		if v == JobVersion2 {
			require.Equal(t, inArgs.IndexArgs[0].SplitOpt, a.SplitOpt)
		} else {
			require.Nil(t, a.SplitOpt)
		}
	}

	autoArgs := &ModifyIndexArgs{IndexArgs: []*IndexArg{{
		AutoPreSplit: true,
	}}}
	for _, tp := range []ActionType{ActionAddIndex, ActionAddPrimaryKey} {
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, autoArgs, v, tp)))
			args, err := GetModifyIndexArgs(j2)
			require.NoError(t, err)
			require.Equal(t, v == JobVersion2, args.IndexArgs[0].AutoPreSplit)
			require.Nil(t, args.IndexArgs[0].SplitOpt)
		}
	}

	job := &Job{Version: JobVersion2, Type: ActionAddIndex}
	job.FillArgs(autoArgs)
	_, err := job.Encode(true)
	require.NoError(t, err)
	var legacyArgs struct {
		IndexArgs []struct {
			SplitOpt *struct{} `json:"split_opt,omitempty"`
		} `json:"index_args,omitempty"`
	}
	require.NoError(t, json.Unmarshal(job.RawArgs, &legacyArgs))
	require.Len(t, legacyArgs.IndexArgs, 1)
	require.Nil(t, legacyArgs.IndexArgs[0].SplitOpt)

	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		inArgs.IndexArgs[0].IsColumnar = true
		inArgs.IndexArgs[0].IsPK = false
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionAddColumnarIndex)))

		args, err := GetModifyIndexArgs(j2)
		require.NoError(t, err)

		a := args.IndexArgs[0]
		require.Equal(t, inArgs.IndexArgs[0].IsColumnar, a.IsColumnar)
		require.Equal(t, inArgs.IndexArgs[0].IndexName, a.IndexName)
		require.Equal(t, inArgs.IndexArgs[0].IndexPartSpecifications, a.IndexPartSpecifications)
		require.Equal(t, inArgs.IndexArgs[0].IndexOption, a.IndexOption)
		require.Equal(t, inArgs.IndexArgs[0].FuncExpr, a.FuncExpr)
	}

	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		inArgs.IndexArgs[0].ColumnarIndexType = ColumnarIndexTypeInverted
		inArgs.IndexArgs[0].IsColumnar = true
		inArgs.IndexArgs[0].IsPK = false
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionAddColumnarIndex)))

		args, err := GetModifyIndexArgs(j2)
		require.NoError(t, err)

		a := args.IndexArgs[0]
		require.Equal(t, inArgs.IndexArgs[0].ColumnarIndexType, a.ColumnarIndexType)
		require.Equal(t, inArgs.IndexArgs[0].IsColumnar, a.IsColumnar)
		require.Equal(t, inArgs.IndexArgs[0].IndexName, a.IndexName)
		require.Equal(t, inArgs.IndexArgs[0].IndexPartSpecifications, a.IndexPartSpecifications)
		require.Equal(t, inArgs.IndexArgs[0].IndexOption, a.IndexOption)
		require.Equal(t, inArgs.IndexArgs[0].FuncExpr, a.FuncExpr)
	}

	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getFinishedJobBytes(t, inArgs, v, ActionAddIndex)))

		args, err := GetFinishedModifyIndexArgs(j2)
		require.NoError(t, err)

		a := args.IndexArgs[0]
		require.Equal(t, inArgs.IndexArgs[0].IndexID, a.IndexID)
		require.Equal(t, inArgs.IndexArgs[0].IfExist, a.IfExist)
		require.Equal(t, inArgs.IndexArgs[0].IsGlobal, a.IsGlobal)
		require.Equal(t, inArgs.PartitionIDs, args.PartitionIDs)
	}
}

func TestDropIndexArguements(t *testing.T) {
	checkFunc := func(t *testing.T, inArgs *ModifyIndexArgs) {
		for _, v := range []JobVersion{JobVersion1, JobVersion2} {
			j2 := &Job{}
			require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionDropIndex)))
			args, err := GetDropIndexArgs(j2)
			require.NoError(t, err)
			for i, expect := range inArgs.IndexArgs {
				require.EqualValues(t, expect.IndexName, args.IndexArgs[i].IndexName)
				require.EqualValues(t, expect.IfExist, args.IndexArgs[i].IfExist)
			}

			j2 = &Job{}
			require.NoError(t, j2.Decode(getFinishedJobBytes(t, inArgs, v, ActionDropIndex)))
			args2, err := GetFinishedModifyIndexArgs(j2)
			require.NoError(t, err)
			require.EqualValues(t, inArgs.IndexArgs, args2.IndexArgs)
			require.EqualValues(t, inArgs.PartitionIDs, args2.PartitionIDs)
		}
	}

	inArgs := &ModifyIndexArgs{
		IndexArgs: []*IndexArg{
			{
				IndexName:  ast.NewCIStr("i2"),
				IfExist:    true,
				IsColumnar: true,
				IndexID:    1,
			},
		},
		PartitionIDs: []int64{100, 101, 102, 103},
		OpType:       OpDropIndex,
	}
	checkFunc(t, inArgs)
}

func TestGetRenameIndexArgs(t *testing.T) {
	inArgs := &ModifyIndexArgs{
		IndexArgs: []*IndexArg{
			{IndexName: ast.NewCIStr("old")},
			{IndexName: ast.NewCIStr("new")},
		},
	}
	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionRenameIndex)))

		args, err := GetModifyIndexArgs(j2)
		require.NoError(t, err)
		require.Equal(t, inArgs, args)
	}
}

func TestModifyColumnsArgs(t *testing.T) {
	inArgs := &ModifyColumnArgs{
		Column:           &ColumnInfo{ID: 111, Name: ast.NewCIStr("col1")},
		OldColumnName:    ast.NewCIStr("aa"),
		Position:         &ast.ColumnPosition{Tp: ast.ColumnPositionFirst},
		ModifyColumnType: 1,
		NewShardBits:     123,
		ChangingColumn:   &ColumnInfo{ID: 222, Name: ast.NewCIStr("col2")},
		RedundantIdxs:    []int64{1, 2},
		IndexIDs:         []int64{3, 4},
		PartitionIDs:     []int64{5, 6},
	}

	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getJobBytes(t, inArgs, v, ActionModifyColumn)))
		args, err := GetModifyColumnArgs(j2)
		require.NoError(t, err)

		require.Equal(t, *inArgs.Column, *args.Column)
		require.Equal(t, inArgs.OldColumnName, args.OldColumnName)
		require.Equal(t, inArgs.Position, args.Position)
		require.Equal(t, inArgs.ModifyColumnType, args.ModifyColumnType)
		require.Equal(t, inArgs.NewShardBits, args.NewShardBits)
		require.Equal(t, *inArgs.ChangingColumn, *args.ChangingColumn)
		require.Equal(t, inArgs.ChangingIdxs, args.ChangingIdxs)
		require.Equal(t, inArgs.RedundantIdxs, args.RedundantIdxs)

		if v == JobVersion1 {
			var rawArgs []json.RawMessage
			require.NoError(t, json.Unmarshal(j2.RawArgs, &rawArgs))
			require.Len(t, rawArgs, 9)
		}
	}

	for _, v := range []JobVersion{JobVersion1, JobVersion2} {
		j2 := &Job{}
		require.NoError(t, j2.Decode(getFinishedJobBytes(t, inArgs, v, ActionModifyColumn)))
		args, err := GetFinishedModifyColumnArgs(j2)
		require.NoError(t, err)

		require.Equal(t, inArgs.IndexIDs, args.IndexIDs)
		require.Equal(t, inArgs.PartitionIDs, args.PartitionIDs)
	}

	j2 := &Job{}
	require.NoError(t, j2.Decode(getJobBytes(t, &ModifyColumnArgs{}, JobVersion1, ActionModifyColumn)))
	var rawArgs []json.RawMessage
	require.NoError(t, json.Unmarshal(j2.RawArgs, &rawArgs))
	require.Len(t, rawArgs, 5)
}

func TestAlterTableAffinityArgs(t *testing.T) {
	for _, version := range []JobVersion{JobVersion1, JobVersion2} {
		for _, newAffinity := range []*TableAffinityInfo{nil, {Level: ast.TableAffinityLevelPartition}} {
			for _, oldAffinity := range []*TableAffinityInfo{nil, {Level: ast.TableAffinityLevelTable}, {Level: ast.TableAffinityLevelPartition}} {
				args := &AlterTableAffinityArgs{Affinity: newAffinity, OldAffinity: oldAffinity}
				job := &Job{}
				require.NoError(t, job.Decode(getJobBytes(t, args, version, ActionAlterTableAffinity)))
				decoded, err := GetAlterTableAffinityArgs(job)
				require.NoError(t, err)
				require.Equal(t, args, decoded)
			}
		}
	}
}
