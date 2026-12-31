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

package infoschema

import (
	"context"
	"fmt"
	"math"
	"testing"

	_ "github.com/pingcap/tidb/pkg/autoid_service"
	"github.com/pingcap/tidb/pkg/infoschema/internal"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

type mockAlloc struct {
	autoid.Allocator
	tp autoid.AllocatorType
}

func (m *mockAlloc) GetType() autoid.AllocatorType {
	return m.tp
}

func TestGetKeptAllocators(t *testing.T) {
	checkAllocators := func(allocators autoid.Allocators, expected []autoid.AllocatorType) {
		require.Len(t, allocators.Allocs, len(expected))
		for i, tp := range expected {
			require.Equal(t, tp, allocators.Allocs[i].GetType())
		}
	}
	allocators := autoid.Allocators{Allocs: []autoid.Allocator{
		&mockAlloc{tp: autoid.RowIDAllocType},
		&mockAlloc{tp: autoid.AutoIncrementType},
		&mockAlloc{tp: autoid.AutoRandomType},
	}}
	cases := []struct {
		diff     *model.SchemaDiff
		expected []autoid.AllocatorType
	}{
		{
			diff:     &model.SchemaDiff{Type: model.ActionTruncateTable},
			expected: []autoid.AllocatorType{autoid.RowIDAllocType, autoid.AutoIncrementType, autoid.AutoRandomType},
		},
		{
			diff:     &model.SchemaDiff{Type: model.ActionRebaseAutoID},
			expected: []autoid.AllocatorType{autoid.AutoRandomType},
		},
		{
			diff:     &model.SchemaDiff{Type: model.ActionModifyTableAutoIDCache},
			expected: nil,
		},
		{
			diff:     &model.SchemaDiff{Type: model.ActionRebaseAutoRandomBase},
			expected: []autoid.AllocatorType{autoid.RowIDAllocType, autoid.AutoIncrementType},
		},
		{
			diff: &model.SchemaDiff{Type: model.ActionMultiSchemaChange,
				SubActionTypes: []model.ActionType{model.ActionAddColumn, model.ActionRebaseAutoID}},
			expected: []autoid.AllocatorType{autoid.AutoRandomType},
		},
		{
			diff: &model.SchemaDiff{Type: model.ActionMultiSchemaChange,
				SubActionTypes: []model.ActionType{model.ActionModifyTableAutoIDCache}},
			expected: nil,
		},
		{
			diff: &model.SchemaDiff{Type: model.ActionMultiSchemaChange,
				SubActionTypes: []model.ActionType{model.ActionRebaseAutoRandomBase}},
			expected: []autoid.AllocatorType{autoid.RowIDAllocType, autoid.AutoIncrementType},
		},
		{
			diff: &model.SchemaDiff{Type: model.ActionMultiSchemaChange,
				SubActionTypes: []model.ActionType{model.ActionRebaseAutoID, model.ActionRebaseAutoRandomBase}},
			expected: nil,
		},
		{
			diff: &model.SchemaDiff{Type: model.ActionMultiSchemaChange,
				SubActionTypes: []model.ActionType{model.ActionAddColumn}},
			expected: []autoid.AllocatorType{autoid.RowIDAllocType, autoid.AutoIncrementType, autoid.AutoRandomType},
		},
		{
			diff: &model.SchemaDiff{
				Type:           model.ActionMultiSchemaChange,
				SubActionTypes: []model.ActionType{model.ActionRebaseAutoRandomBase, model.ActionRebaseAutoID},
			},
		},
	}
	for i, c := range cases {
		t.Run(fmt.Sprintf("case %d", i), func(t *testing.T) {
			res := getKeptAllocators(c.diff, allocators)
			checkAllocators(res, c.expected)
		})
	}
}

// TestTableName2IDCaseSensitive tests that TableName2ID uses the original
// case-sensitive table name (Name.O) instead of the lowercase name (Name.L).
// This is a regression test for https://github.com/pingcap/tidb/issues/64369
func TestTableName2IDCaseSensitive(t *testing.T) {
	re := internal.CreateAutoIDRequirement(t)
	defer func() {
		err := re.Store().Close()
		require.NoError(t, err)
	}()

	// Create a table with mixed case name
	mixedCaseTableName := "MyTable"
	tblInfo := internal.MockTableInfo(t, re.Store(), mixedCaseTableName)

	// Create a database
	dbInfo := internal.MockDBInfo(t, re.Store(), "testdb")
	dbInfo.Deprecated.Tables = []*model.TableInfo{tblInfo}
	tblInfo.DBID = dbInfo.ID

	// Set up TableName2ID with the original case name (as it would be extracted from JSON "O" field)
	// The key should be the original name "MyTable", not the lowercase "mytable"
	dbInfo.TableName2ID = map[string]int64{
		mixedCaseTableName: tblInfo.ID, // Using original case "MyTable"
	}

	internal.AddDB(t, re.Store(), dbInfo)
	internal.AddTable(t, re.Store(), dbInfo.ID, tblInfo)

	// Build infoschema
	schemaCacheSize := vardef.SchemaCacheSize.Load()
	builder := NewBuilder(re, schemaCacheSize, nil, NewData(), schemaCacheSize > 0)
	err := builder.InitWithDBInfos([]*model.DBInfo{dbInfo}, nil, nil, nil, 1)
	require.NoError(t, err)

	// After InitWithDBInfos, the table should be processed and removed from TableName2ID
	// Before the fix, delete(di.TableName2ID, t.Name.L) would try to delete "mytable"
	// but the key is "MyTable", so it would fail to delete.
	// After the fix, delete(di.TableName2ID, t.Name.O) correctly deletes "MyTable".
	require.Empty(t, dbInfo.TableName2ID, "TableName2ID should be empty after processing, but it still contains: %v", dbInfo.TableName2ID)
}

// TestTableName2IDCaseSensitiveMultipleTables tests that TableName2ID handles
// multiple tables with different case patterns correctly.
func TestTableName2IDCaseSensitiveMultipleTables(t *testing.T) {
	re := internal.CreateAutoIDRequirement(t)
	defer func() {
		err := re.Store().Close()
		require.NoError(t, err)
	}()

	// Create tables with different case patterns
	tableNames := []string{"lowercase", "UPPERCASE", "MixedCase", "CamelCase"}
	tables := make([]*model.TableInfo, 0, len(tableNames))
	tableName2ID := make(map[string]int64)

	for _, name := range tableNames {
		tblInfo := internal.MockTableInfo(t, re.Store(), name)
		tables = append(tables, tblInfo)
		tableName2ID[name] = tblInfo.ID // Use original case as key
	}

	// Create a database
	dbInfo := internal.MockDBInfo(t, re.Store(), "testdb")
	dbInfo.Deprecated.Tables = tables
	dbInfo.TableName2ID = tableName2ID

	for _, tbl := range tables {
		tbl.DBID = dbInfo.ID
	}

	internal.AddDB(t, re.Store(), dbInfo)
	for _, tbl := range tables {
		internal.AddTable(t, re.Store(), dbInfo.ID, tbl)
	}

	// Build infoschema
	schemaCacheSize := vardef.SchemaCacheSize.Load()
	builder := NewBuilder(re, schemaCacheSize, nil, NewData(), schemaCacheSize > 0)
	err := builder.InitWithDBInfos([]*model.DBInfo{dbInfo}, nil, nil, nil, 1)
	require.NoError(t, err)

	// All entries should be deleted from TableName2ID
	require.Empty(t, dbInfo.TableName2ID, "TableName2ID should be empty after processing, but it still contains: %v", dbInfo.TableName2ID)
}

// TestTableName2IDWithUnloadedTables tests that tables not in Deprecated.Tables
// remain in TableName2ID for lazy loading.
func TestTableName2IDWithUnloadedTables(t *testing.T) {
	re := internal.CreateAutoIDRequirement(t)
	defer func() {
		err := re.Store().Close()
		require.NoError(t, err)
	}()

	// Create a loaded table
	loadedTbl := internal.MockTableInfo(t, re.Store(), "LoadedTable")

	// Create a database with only one table loaded
	dbInfo := internal.MockDBInfo(t, re.Store(), "testdb")
	dbInfo.Deprecated.Tables = []*model.TableInfo{loadedTbl}
	loadedTbl.DBID = dbInfo.ID

	// But TableName2ID contains both loaded and unloaded tables
	// (simulating schema cache scenario)
	unloadedTableName := "UnloadedTable"
	unloadedTableID := int64(99999)
	dbInfo.TableName2ID = map[string]int64{
		"LoadedTable":     loadedTbl.ID,
		unloadedTableName: unloadedTableID,
	}

	internal.AddDB(t, re.Store(), dbInfo)
	internal.AddTable(t, re.Store(), dbInfo.ID, loadedTbl)

	// Build infoschema
	schemaCacheSize := vardef.SchemaCacheSize.Load()
	builder := NewBuilder(re, schemaCacheSize, nil, NewData(), schemaCacheSize > 0)
	err := builder.InitWithDBInfos([]*model.DBInfo{dbInfo}, nil, nil, nil, 1)
	require.NoError(t, err)

	// LoadedTable should be removed from TableName2ID
	_, exists := dbInfo.TableName2ID["LoadedTable"]
	require.False(t, exists, "LoadedTable should be removed from TableName2ID")

	// UnloadedTable should remain in TableName2ID for lazy loading
	id, exists := dbInfo.TableName2ID[unloadedTableName]
	require.True(t, exists, "UnloadedTable should remain in TableName2ID")
	require.Equal(t, unloadedTableID, id)
}

func TestMaskingPolicyCacheInvalidatedByMaterializedViewDrop(t *testing.T) {
	for _, useV2 := range []bool{false, true} {
		for _, action := range []model.ActionType{model.ActionDropMaterializedView, model.ActionDropMaterializedViewLog} {
			t.Run(fmt.Sprintf("v2=%t/%s", useV2, action), func(t *testing.T) {
				re := internal.CreateAutoIDRequirement(t)
				t.Cleanup(func() { require.NoError(t, re.Store().Close()) })
				db := internal.MockDBInfo(t, re.Store(), "test")
				tbl := internal.MockTableInfo(t, re.Store(), "mv")
				if action == model.ActionDropMaterializedView {
					tbl.MaterializedView = &model.MaterializedViewInfo{}
				} else {
					tbl.MaterializedViewLog = &model.MaterializedViewLogInfo{}
				}
				db.Deprecated.Tables = []*model.TableInfo{tbl}
				internal.AddDB(t, re.Store(), db)
				internal.AddTable(t, re.Store(), db.ID, tbl)

				schemaCacheSize := uint64(0)
				if useV2 {
					schemaCacheSize = 1
				}
				data := NewData()
				builder := NewBuilder(re, schemaCacheSize, nil, data, useV2)
				require.NoError(t, builder.InitWithDBInfos([]*model.DBInfo{db}, nil, nil, nil, 1))
				policy := &model.MaskingPolicyInfo{ID: 1, TableID: tbl.ID, ColumnID: tbl.Columns[0].ID}
				// Seed the state of a schema whose policies have already been loaded.
				builder.infoSchema.maskingPolicyTableColumnMap[tbl.ID] = map[int64]*model.MaskingPolicyInfo{policy.ColumnID: policy}
				builder.infoSchema.maskingPoliciesLoaded = true
				oldInfoSchema := builder.Build(math.MaxUint64)

				internal.DropTable(t, re.Store(), db, tbl.ID, tbl.Name.O)
				txn, err := re.Store().Begin()
				require.NoError(t, err)
				defer func() { require.NoError(t, txn.Rollback()) }()
				builder = NewBuilder(re, schemaCacheSize, nil, data, useV2)
				require.NoError(t, builder.InitWithOldInfoSchema(oldInfoSchema))
				_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{
					Type: action, SchemaID: db.ID, TableID: tbl.ID, Version: 2,
				})
				require.NoError(t, err)
				policies, err := builder.Build(math.MaxUint64).AllMaskingPolicies(context.Background())
				require.NoError(t, err)
				require.Empty(t, policies, "the dropped table's policy must not survive the diff")
				policies, err = oldInfoSchema.AllMaskingPolicies(context.Background())
				require.NoError(t, err)
				require.Equal(t, []*model.MaskingPolicyInfo{policy}, policies, "the old snapshot must retain its policy")
			})
		}
	}
}

func makeTestAutoIDTableInfo(id int64, name string, cache int64, pkAutoInc, pkAutoRand, pkUnsigned, extraAutoInc, extraUnsigned bool) *model.TableInfo {
	pkFT := types.NewFieldType(mysql.TypeLonglong)
	pkFT.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	if pkAutoInc {
		pkFT.AddFlag(mysql.AutoIncrementFlag)
	}
	if pkUnsigned {
		pkFT.AddFlag(mysql.UnsignedFlag)
	}
	cols := []*model.ColumnInfo{
		{
			ID:        1,
			Name:      ast.NewCIStr("id"),
			Offset:    0,
			FieldType: *pkFT,
			State:     model.StatePublic,
		},
	}
	if extraAutoInc {
		incFT := types.NewFieldType(mysql.TypeLonglong)
		incFT.AddFlag(mysql.AutoIncrementFlag | mysql.NotNullFlag)
		if extraUnsigned {
			incFT.AddFlag(mysql.UnsignedFlag)
		}
		cols = append(cols, &model.ColumnInfo{
			ID:        2,
			Name:      ast.NewCIStr("b"),
			Offset:    1,
			FieldType: *incFT,
			State:     model.StatePublic,
		})
	}
	var autoRandBits uint64
	if pkAutoRand {
		autoRandBits = 5
	}
	return &model.TableInfo{
		ID:             id,
		Name:           ast.NewCIStr(name),
		Version:        model.TableInfoVersion5,
		State:          model.StatePublic,
		PKIsHandle:     true,
		AutoIDCache:    cache,
		AutoRandomBits: autoRandBits,
		Columns:        cols,
	}
}

func allocatorTypes(allocs autoid.Allocators) []autoid.AllocatorType {
	tps := make([]autoid.AllocatorType, 0, len(allocs.Allocs))
	for _, a := range allocs.Allocs {
		tps = append(tps, a.GetType())
	}
	return tps
}

func TestBuildAllocsForCreateTableReconcile(t *testing.T) {
	re := internal.CreateAutoIDRequirement(t)
	t.Cleanup(func() { require.NoError(t, re.Store().Close()) })
	db := internal.MockDBInfo(t, re.Store(), "test")
	internal.AddDB(t, re.Store(), db)

	t.Run("convert_auto_inc_to_auto_random_preserves_cache_and_sep_auto_inc", func(t *testing.T) {
		nextTableID := int64(101)
		for _, cache := range []int64{0, 1} {
			for _, unsigned := range []bool{false, true} {
				tid := nextTableID
				nextTableID++
				oldTbl := makeTestAutoIDTableInfo(tid, "t_conv", cache, true, false, unsigned, false, false)
				newTbl := makeTestAutoIDTableInfo(tid, "t_conv", cache, false, true, unsigned, false, false)
				oldAllocs := autoid.NewAllocatorsFromTblInfo(re, db.ID, oldTbl)

				got := autoid.ReconcileAllocators(re, db.ID, newTbl, oldAllocs)
				require.Equal(t, newTbl.SepAutoInc(), got.SepAutoInc)
				require.Equal(t, []autoid.AllocatorType{autoid.AutoRandomType}, allocatorTypes(got))
				randAlloc := got.Get(autoid.AutoRandomType)
				require.NotNil(t, randAlloc)

				if cache == 1 {
					minv, maxv, err := randAlloc.Alloc(context.Background(), 1, 1, 1)
					require.NoError(t, err)
					require.Equal(t, int64(0), minv)
					require.Equal(t, int64(1), maxv)
					require.Equal(t, randAlloc.Base(), randAlloc.End(), "auto_id_cache=1 must not reserve extra IDs")
				}
			}
		}
	})

	t.Run("dual_allocator_rebase_preserves_auto_random_and_rebuilds_exact_inc_type", func(t *testing.T) {
		for _, cache := range []int64{0, 1} {
			tbl := makeTestAutoIDTableInfo(110+cache, "t_dual", cache, false, true, false, true, false)
			oldAllocs := autoid.NewAllocatorsFromTblInfo(re, db.ID, tbl)
			oldAutoRand := oldAllocs.Get(autoid.AutoRandomType)
			oldAutoInc := oldAllocs.Get(autoid.AutoIncrementType)
			require.NotNil(t, oldAutoRand)
			require.NotNil(t, oldAutoInc)

			kept := getKeptAllocators(&model.SchemaDiff{
				Type:           model.ActionMultiSchemaChange,
				SubActionTypes: []model.ActionType{model.ActionRebaseAutoID, model.ActionAddColumn},
			}, oldAllocs)
			require.Equal(t, []autoid.AllocatorType{autoid.AutoRandomType}, allocatorTypes(kept))

			got := autoid.ReconcileAllocators(re, db.ID, tbl, kept)
			require.Equal(t, tbl.SepAutoInc(), got.SepAutoInc)
			expectedIncType := autoid.RowIDAllocType
			if cache == 1 {
				expectedIncType = autoid.AutoIncrementType
			}
			require.Equal(t, []autoid.AllocatorType{expectedIncType, autoid.AutoRandomType}, allocatorTypes(got))
			require.Same(t, oldAutoRand, got.Get(autoid.AutoRandomType))
			require.NotSame(t, oldAutoInc, got.Get(autoid.AutoIncrementType))
		}
	})

	t.Run("nonclustered_sep_auto_inc_reconciles_both_allocators", func(t *testing.T) {
		tbl := makeTestAutoIDTableInfo(120, "t_nonclustered", 1, false, false, false, true, false)
		tbl.PKIsHandle = false
		oldAllocs := autoid.NewAllocatorsFromTblInfo(re, db.ID, tbl)
		require.Equal(t, []autoid.AllocatorType{autoid.RowIDAllocType, autoid.AutoIncrementType}, allocatorTypes(oldAllocs))

		// Unrelated DDL preserves both RowIDAllocType and AutoIncrementType.
		kept := getKeptAllocators(&model.SchemaDiff{
			Type:           model.ActionMultiSchemaChange,
			SubActionTypes: []model.ActionType{model.ActionAddColumn},
		}, oldAllocs)
		got := autoid.ReconcileAllocators(re, db.ID, tbl, kept)
		require.True(t, got.SepAutoInc)
		require.Equal(t, []autoid.AllocatorType{autoid.RowIDAllocType, autoid.AutoIncrementType}, allocatorTypes(got))
		require.Same(t, oldAllocs.Get(autoid.RowIDAllocType), got.Get(autoid.RowIDAllocType))
		require.Same(t, oldAllocs.Get(autoid.AutoIncrementType), got.Get(autoid.AutoIncrementType))

		// Removing AUTO_INCREMENT keeps RowIDAllocType and drops AutoIncrementType.
		noIncTbl := makeTestAutoIDTableInfo(120, "t_nonclustered", 1, false, false, false, false, false)
		noIncTbl.PKIsHandle = false
		gotNoInc := autoid.ReconcileAllocators(re, db.ID, noIncTbl, oldAllocs)
		require.True(t, gotNoInc.SepAutoInc)
		require.Equal(t, []autoid.AllocatorType{autoid.RowIDAllocType}, allocatorTypes(gotNoInc))
		require.Same(t, oldAllocs.Get(autoid.RowIDAllocType), gotNoInc.Get(autoid.RowIDAllocType))
	})

	t.Run("legacy_table_v4_cache_1_keeps_shared_rowid_allocator", func(t *testing.T) {
		tbl := makeTestAutoIDTableInfo(130, "t_v4", 1, false, true, false, true, false)
		tbl.Version = model.TableInfoVersion4
		require.False(t, tbl.SepAutoInc())

		oldAllocs := autoid.NewAllocatorsFromTblInfo(re, db.ID, tbl)
		require.Equal(t, []autoid.AllocatorType{autoid.RowIDAllocType, autoid.AutoRandomType}, allocatorTypes(oldAllocs))

		kept := getKeptAllocators(&model.SchemaDiff{
			Type:           model.ActionMultiSchemaChange,
			SubActionTypes: []model.ActionType{model.ActionRebaseAutoID, model.ActionAddColumn},
		}, oldAllocs)
		got := autoid.ReconcileAllocators(re, db.ID, tbl, kept)
		require.False(t, got.SepAutoInc)
		require.Equal(t, []autoid.AllocatorType{autoid.RowIDAllocType, autoid.AutoRandomType}, allocatorTypes(got))
		require.Same(t, oldAllocs.Get(autoid.AutoRandomType), got.Get(autoid.AutoRandomType))
		require.NotSame(t, oldAllocs.Get(autoid.AutoIncrementType), got.Get(autoid.AutoIncrementType))
	})

	t.Run("remove_auto_inc_drops_stale_allocator", func(t *testing.T) {
		oldTbl := makeTestAutoIDTableInfo(140, "t_rm", 0, true, false, false, false, false)
		newTbl := makeTestAutoIDTableInfo(140, "t_rm", 0, false, false, false, false, false)
		oldAllocs := autoid.NewAllocatorsFromTblInfo(re, db.ID, oldTbl)

		got := autoid.ReconcileAllocators(re, db.ID, newTbl, oldAllocs)
		require.Equal(t, newTbl.SepAutoInc(), got.SepAutoInc)
		require.Empty(t, got.Allocs)
	})

	t.Run("auto_id_cache_change_action_rebuilds_all_allocators", func(t *testing.T) {
		oldTbl := makeTestAutoIDTableInfo(150, "t_cache", 100, false, true, false, true, false)
		newTbl := makeTestAutoIDTableInfo(150, "t_cache", 10, false, true, false, true, false)
		oldAllocs := autoid.NewAllocatorsFromTblInfo(re, db.ID, oldTbl)

		kept := getKeptAllocators(&model.SchemaDiff{Type: model.ActionModifyTableAutoIDCache}, oldAllocs)
		require.Empty(t, kept.Allocs)
		got := autoid.ReconcileAllocators(re, db.ID, newTbl, kept)
		require.NotSame(t, oldAllocs.Get(autoid.AutoRandomType), got.Get(autoid.AutoRandomType))
		require.NotSame(t, oldAllocs.Get(autoid.AutoIncrementType), got.Get(autoid.AutoIncrementType))
	})

	t.Run("sequence_reused_when_kept_and_rebuilt_when_dropped", func(t *testing.T) {
		seqTbl := &model.TableInfo{
			ID:      160,
			Name:    ast.NewCIStr("seq1"),
			Version: model.TableInfoVersion5,
			State:   model.StatePublic,
			Sequence: &model.SequenceInfo{
				Start:      1,
				Increment:  1,
				MinValue:   1,
				MaxValue:   1000,
				Cache:      true,
				CacheValue: 10,
			},
		}
		oldAllocs := autoid.NewAllocatorsFromTblInfo(re, db.ID, seqTbl)
		require.Equal(t, []autoid.AllocatorType{autoid.RowIDAllocType, autoid.SequenceType}, allocatorTypes(oldAllocs))

		reused := autoid.ReconcileAllocators(re, db.ID, seqTbl, oldAllocs)
		require.Same(t, oldAllocs.Get(autoid.SequenceType), reused.Get(autoid.SequenceType))

		rebuilt := autoid.ReconcileAllocators(re, db.ID, seqTbl, autoid.Allocators{})
		require.NotSame(t, oldAllocs.Get(autoid.SequenceType), rebuilt.Get(autoid.SequenceType))
	})
}

func TestApplyDiffWarmAllocatorReconcileV1V2(t *testing.T) {
	for _, useV2 := range []bool{false, true} {
		t.Run(fmt.Sprintf("v2=%t", useV2), func(t *testing.T) {
			schemaCacheSize := uint64(0)
			if useV2 {
				schemaCacheSize = 100 << 20
			}

			t.Run("multi_schema_convert_with_and_without_sub_actions", func(t *testing.T) {
				evictModes := []bool{false}
				if useV2 {
					evictModes = append(evictModes, true)
				}
				for _, evictBeforeDiff := range evictModes {
					for _, subActions := range [][]model.ActionType{
						{model.ActionModifyColumn, model.ActionAddColumn},
						nil,
					} {
						re := internal.CreateAutoIDRequirement(t)
						t.Cleanup(func() { require.NoError(t, re.Store().Close()) })
						db := internal.MockDBInfo(t, re.Store(), "test")
						oldTbl := makeTestAutoIDTableInfo(201, "t_conv", 1, true, false, false, false, false)
						db.Deprecated.Tables = []*model.TableInfo{oldTbl}
						internal.AddDB(t, re.Store(), db)
						internal.AddTable(t, re.Store(), db.ID, oldTbl)

						oldVer, err := re.Store().CurrentVersion(kv.GlobalTxnScope)
						require.NoError(t, err)
						data := NewData()
						builder := NewBuilder(re, schemaCacheSize, nil, data, useV2)
						require.NoError(t, builder.InitWithDBInfos([]*model.DBInfo{db}, nil, nil, nil, 1))
						oldIS := builder.Build(oldVer.Ver)
						if useV2 {
							_, hit := data.tableCache.Peek(tableCacheKey{tableID: oldTbl.ID, schemaVersion: 1})
							require.True(t, hit, "table must be warm in InfoSchema v2 cache")
							if evictBeforeDiff {
								require.True(t, data.tableCache.Remove(tableCacheKey{tableID: oldTbl.ID, schemaVersion: 1}))
								_, hit = data.tableCache.Peek(tableCacheKey{tableID: oldTbl.ID, schemaVersion: 1})
								require.False(t, hit)
							}
						}

						newTbl := makeTestAutoIDTableInfo(201, "t_conv", 1, false, true, false, false, false)
						internal.UpdateTable(t, re.Store(), db, newTbl)
						txn, err := re.Store().Begin()
						require.NoError(t, err)
						defer func() { require.NoError(t, txn.Rollback()) }()

						builder = NewBuilder(re, schemaCacheSize, nil, data, useV2)
						require.NoError(t, builder.InitWithOldInfoSchema(oldIS))
						_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{
							Type:           model.ActionMultiSchemaChange,
							SubActionTypes: subActions,
							SchemaID:       db.ID,
							TableID:        oldTbl.ID,
							Version:        2,
						})
						require.NoError(t, err)
						newVer, err := re.Store().CurrentVersion(kv.GlobalTxnScope)
						require.NoError(t, err)
						newIS := builder.Build(newVer.Ver)
						var allocs autoid.Allocators
						if useV2 {
							cachedTbl, hit := data.tableCache.Peek(tableCacheKey{tableID: oldTbl.ID, schemaVersion: 2})
							require.True(t, hit, "incremental ApplyDiff must populate version 2 in v2 tableCache")
							allocs = cachedTbl.Allocators(nil)
						} else {
							tbl, ok := newIS.TableByID(context.Background(), oldTbl.ID)
							require.True(t, ok)
							allocs = tbl.Allocators(nil)
						}
						require.Equal(t, []autoid.AllocatorType{autoid.AutoRandomType}, allocatorTypes(allocs))
						require.True(t, allocs.SepAutoInc)
					}
				}
			})

			t.Run("multi_schema_dual_allocator_rebase", func(t *testing.T) {
				re := internal.CreateAutoIDRequirement(t)
				t.Cleanup(func() { require.NoError(t, re.Store().Close()) })
				db := internal.MockDBInfo(t, re.Store(), "test")
				tblInfo := makeTestAutoIDTableInfo(202, "t_dual", 0, false, true, false, true, false)
				db.Deprecated.Tables = []*model.TableInfo{tblInfo}
				internal.AddDB(t, re.Store(), db)
				internal.AddTable(t, re.Store(), db.ID, tblInfo)

				oldVer, err := re.Store().CurrentVersion(kv.GlobalTxnScope)
				require.NoError(t, err)
				data := NewData()
				builder := NewBuilder(re, schemaCacheSize, nil, data, useV2)
				require.NoError(t, builder.InitWithDBInfos([]*model.DBInfo{db}, nil, nil, nil, 1))
				oldIS := builder.Build(oldVer.Ver)
				oldTbl, ok := oldIS.TableByID(context.Background(), tblInfo.ID)
				require.True(t, ok)
				oldAutoRand := oldTbl.Allocators(nil).Get(autoid.AutoRandomType)
				oldAutoInc := oldTbl.Allocators(nil).Get(autoid.AutoIncrementType)

				txn, err := re.Store().Begin()
				require.NoError(t, err)
				defer func() { require.NoError(t, txn.Rollback()) }()

				builder = NewBuilder(re, schemaCacheSize, nil, data, useV2)
				require.NoError(t, builder.InitWithOldInfoSchema(oldIS))
				_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{
					Type:           model.ActionMultiSchemaChange,
					SubActionTypes: []model.ActionType{model.ActionRebaseAutoID, model.ActionAddColumn},
					SchemaID:       db.ID,
					TableID:        tblInfo.ID,
					Version:        2,
				})
				require.NoError(t, err)
				newVer, err := re.Store().CurrentVersion(kv.GlobalTxnScope)
				require.NoError(t, err)
				newIS := builder.Build(newVer.Ver)
				var allocs autoid.Allocators
				if useV2 {
					cachedTbl, hit := data.tableCache.Peek(tableCacheKey{tableID: tblInfo.ID, schemaVersion: 2})
					require.True(t, hit)
					allocs = cachedTbl.Allocators(nil)
				} else {
					newTbl, ok := newIS.TableByID(context.Background(), tblInfo.ID)
					require.True(t, ok)
					allocs = newTbl.Allocators(nil)
				}
				require.Equal(t, []autoid.AllocatorType{autoid.RowIDAllocType, autoid.AutoRandomType}, allocatorTypes(allocs))
				require.Same(t, oldAutoRand, allocs.Get(autoid.AutoRandomType))
				require.NotSame(t, oldAutoInc, allocs.Get(autoid.AutoIncrementType))
			})
		})
	}
}

func TestApplyExchangeTablePartitionAutoID(t *testing.T) {
	t.Run("shared", func(t *testing.T) {
		testApplyExchangeTablePartitionAutoID(t, 0, 100)
	})
	t.Run("separate on partitioned table only", func(t *testing.T) {
		testApplyExchangeTablePartitionAutoID(t, 1, 0)
	})
}

func testApplyExchangeTablePartitionAutoID(t *testing.T, ptCache, ptRowID int64) {
	re := internal.CreateAutoIDRequirement(t)
	store := re.Store()
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	ptDB := internal.MockDBInfo(t, store, "pt_db")
	ntDB := internal.MockDBInfo(t, store, "nt_db")
	pt := internal.MockTableInfo(t, store, "pt")
	nt := internal.MockTableInfo(t, store, "nt")
	for _, tbl := range []*model.TableInfo{pt, nt} {
		tbl.Version = model.TableInfoVersion5
		tbl.Columns[0].FieldType.AddFlag(mysql.AutoIncrementFlag | mysql.UnsignedFlag)
	}
	pt.AutoIDCache = ptCache
	require.Equal(t, ptCache == 1, pt.SepAutoInc())
	require.False(t, nt.SepAutoInc())
	partID, err := internal.GenGlobalID(store)
	require.NoError(t, err)
	pt.Partition = &model.PartitionInfo{
		Type:        ast.PartitionTypeHash,
		Expr:        "a",
		Enable:      true,
		Num:         1,
		Definitions: []model.PartitionDefinition{{ID: partID, Name: ast.NewCIStr("p0")}},
	}
	ptDB.Deprecated.Tables = []*model.TableInfo{pt}
	ntDB.Deprecated.Tables = []*model.TableInfo{nt}
	internal.AddDB(t, store, ptDB)
	internal.AddDB(t, store, ntDB)
	internal.AddTable(t, store, ptDB.ID, pt)
	internal.AddTable(t, store, ntDB.ID, nt)

	builder := NewBuilder(re, 0, nil, NewData(), false)
	require.NoError(t, builder.InitWithDBInfos([]*model.DBInfo{ptDB, ntDB}, nil, nil, nil, 1))
	oldIS := builder.Build(0)
	oldNTID := nt.ID
	pt, nt = pt.Clone(), nt.Clone()
	pt.Partition.Definitions[0].ID, nt.ID = oldNTID, partID
	internal.DropTable(t, store, ntDB, oldNTID, nt.Name.L)
	internal.AddTable(t, store, ntDB.ID, nt)
	internal.UpdateTable(t, store, ptDB, pt)

	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	require.NoError(t, m.GetAutoIDAccessors(ptDB.ID, pt.ID).Put(model.AutoIDGroup{
		RowID:       ptRowID,
		IncrementID: 20,
		RandomID:    300,
	}))
	require.NoError(t, m.GetAutoIDAccessors(ntDB.ID, partID).Put(model.AutoIDGroup{
		RowID:       math.MinInt64,
		IncrementID: 30,
	}))
	// A concurrent allocation can still reserve IDs under the pre-swap table ID.
	oldIDs := model.AutoIDGroup{IncrementID: 200}
	require.NoError(t, m.GetAutoIDAccessors(ntDB.ID, oldNTID).Put(oldIDs))
	require.NoError(t, txn.Commit(ctx))

	// The old IncrementID already equals the merged value. A reservation
	// against that snapshot must still conflict with the exchange.
	reservation, err := store.Begin()
	require.NoError(t, err)
	_, err = meta.NewMutator(reservation).GetAutoIDAccessors(ntDB.ID, oldNTID).IncrementID(nt.Version).Inc(1)
	require.NoError(t, err)

	builder = NewBuilder(re, 0, nil, NewData(), false)
	require.NoError(t, builder.InitWithOldInfoSchema(oldIS))
	readTxn, err := store.Begin()
	require.NoError(t, err)
	defer func() { require.NoError(t, readTxn.Rollback()) }()
	_, err = builder.ApplyDiff(meta.NewMutator(readTxn), &model.SchemaDiff{
		Type:         model.ActionExchangeTablePartition,
		Version:      2,
		OldSchemaID:  ntDB.ID,
		OldTableID:   oldNTID,
		SchemaID:     ntDB.ID,
		TableID:      partID,
		AffectedOpts: []*model.AffectedOption{{SchemaID: ptDB.ID, TableID: pt.ID}},
	})
	require.NoError(t, err)

	checkTxn, err := store.Begin()
	require.NoError(t, err)
	defer func() { require.NoError(t, checkTxn.Rollback()) }()
	checkIDs := func(dbID, tableID int64, want model.AutoIDGroup) {
		t.Helper()
		got, err := meta.NewMutator(checkTxn).GetAutoIDAccessors(dbID, tableID).Get()
		require.NoError(t, err)
		require.Equal(t, want, got, "db %d table %d", dbID, tableID)
	}
	want := model.AutoIDGroup{
		RowID:       math.MinInt64,
		IncrementID: 200,
		RandomID:    300,
	}
	checkIDs(ntDB.ID, partID, want)
	checkIDs(ptDB.ID, pt.ID, want)
	checkIDs(ntDB.ID, oldNTID, want)
	err = reservation.Commit(ctx)
	require.True(t, kv.IsTxnRetryableError(err), "expected write conflict, got %v", err)
}
