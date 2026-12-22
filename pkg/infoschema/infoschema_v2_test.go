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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/btree"
	infoschemacontext "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/infoschema/internal"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
)

func TestV2Basic(t *testing.T) {
	r := internal.CreateAutoIDRequirement(t)
	defer func() {
		r.Store().Close()
	}()
	is := NewInfoSchemaV2(r, nil, NewData())

	schemaName := ast.NewCIStr("testDB")
	tableName := ast.NewCIStr("test")

	dbInfo := internal.MockDBInfo(t, r.Store(), schemaName.O)
	is.Data.addDB(1, dbInfo)
	internal.AddDB(t, r.Store(), dbInfo)
	tblInfo := internal.MockTableInfo(t, r.Store(), tableName.O)
	tblInfo.DBID = dbInfo.ID
	is.Data.add(tableItem{schemaName, dbInfo.ID, tableName, tblInfo.ID, 2, false}, internal.MockTable(t, r.Store(), tblInfo))
	internal.AddTable(t, r.Store(), dbInfo.ID, tblInfo)
	is.base().schemaMetaVersion = 1
	require.Equal(t, 1, len(is.AllSchemas()))
	ver, err := r.Store().CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	is.base().schemaMetaVersion = 2
	is.ts = ver.Ver
	require.Equal(t, 1, len(is.AllSchemas()))
	tblInfos, err := is.SchemaTableInfos(context.Background(), is.AllSchemas()[0].Name)
	require.NoError(t, err)
	require.Equal(t, 1, len(tblInfos))

	getDBInfo, ok := is.SchemaByName(schemaName)
	require.True(t, ok)
	require.Equal(t, dbInfo, getDBInfo)
	require.True(t, is.SchemaExists(schemaName))

	getTableInfo, err := is.TableByName(context.Background(), schemaName, tableName)
	require.NoError(t, err)
	require.NotNil(t, getTableInfo)
	require.True(t, is.TableExists(schemaName, tableName))

	gotTblInfo, err := is.TableInfoByName(schemaName, tableName)
	require.NoError(t, err)
	require.Same(t, gotTblInfo, getTableInfo.Meta())

	gotTblInfo, err = is.TableInfoByName(schemaName, ast.NewCIStr("notexist"))
	require.Error(t, err)
	require.Nil(t, gotTblInfo)

	getDBInfo, ok = is.SchemaByID(dbInfo.ID)
	require.True(t, ok)
	require.Equal(t, dbInfo, getDBInfo)

	getTableInfo, ok = is.TableByID(context.Background(), tblInfo.ID)
	require.True(t, ok)
	require.NotNil(t, getTableInfo)

	gotTblInfo, ok = is.TableInfoByID(tblInfo.ID)
	require.True(t, ok)
	require.Same(t, gotTblInfo, getTableInfo.Meta())

	// negative id should always be seen as not exists
	getTableInfo, ok = is.TableByID(context.Background(), -1)
	require.False(t, ok)
	require.Nil(t, getTableInfo)
	gotTblInfo, ok = is.TableInfoByID(-1)
	require.False(t, ok)
	require.Nil(t, gotTblInfo)
	getDBInfo, ok = is.SchemaByID(-1)
	require.False(t, ok)
	require.Nil(t, getDBInfo)

	gotTblInfo, ok = is.TableInfoByID(1234567)
	require.False(t, ok)
	require.Nil(t, gotTblInfo)

	tables, err := is.SchemaTableInfos(context.Background(), schemaName)
	require.NoError(t, err)
	require.Equal(t, 1, len(tables))
	require.Equal(t, tblInfo.ID, tables[0].ID)

	tblInfos, err1 := is.SchemaTableInfos(context.Background(), schemaName)
	require.NoError(t, err1)
	require.Equal(t, 1, len(tblInfos))
	require.Equal(t, tables[0], tblInfos[0])

	var iteratedTableIDs []int64
	err = is.iterSchemaTableInfos(context.Background(), schemaName, func(tblInfo *model.TableInfo) error {
		iteratedTableIDs = append(iteratedTableIDs, tblInfo.ID)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []int64{tblInfo.ID}, iteratedTableIDs)

	err = is.iterSchemaTableInfos(context.Background(), schemaName, func(*model.TableInfo) error {
		return context.Canceled
	})
	require.ErrorIs(t, err, context.Canceled)

	tables, err = is.SchemaTableInfos(context.Background(), ast.NewCIStr("notexist"))
	require.NoError(t, err)
	require.Equal(t, 0, len(tables))

	tblInfos, err = is.SchemaTableInfos(context.Background(), ast.NewCIStr("notexist"))
	require.NoError(t, err)
	require.Equal(t, 0, len(tblInfos))

	require.Equal(t, int64(2), is.SchemaMetaVersion())

	// Test SchemaNameByTableID
	schemaNameByTableIDTests := []struct {
		name       string
		tableID    int64
		wantSchema ast.CIStr
		wantOK     bool
	}{
		{
			name:       "valid table ID",
			tableID:    tblInfo.ID,
			wantSchema: schemaName,
			wantOK:     true,
		},
		{
			name:       "non-existent table ID",
			tableID:    tblInfo.ID + 1,
			wantSchema: ast.CIStr{},
			wantOK:     false,
		},
		{
			name:       "invalid table ID (negative)",
			tableID:    -1,
			wantSchema: ast.CIStr{},
			wantOK:     false,
		},
	}

	for _, tt := range schemaNameByTableIDTests {
		t.Run(tt.name, func(t *testing.T) {
			gotItem, gotOK := is.TableItemByID(tt.tableID)

			require.Equal(t, tt.wantOK, gotOK)
			require.Equal(t, tt.wantSchema, gotItem.DBName)
		})
	}

	// TODO: support FindTableByPartitionID.
}

func TestAffinityTableGroupLoading(t *testing.T) {
	r := internal.CreateAutoIDRequirement(t)
	defer func() { require.NoError(t, r.Store().Close()) }()
	g1 := &model.AffinityTableGroupInfo{ID: 10, Name: ast.NewCIStr("G1"), Partitions: 2, MemberSlots: 4, StartID: 11, State: model.StatePublic}
	g2 := &model.AffinityTableGroupInfo{ID: 20, Name: ast.NewCIStr("g2"), Partitions: 2, MemberSlots: 4, StartID: 21, State: model.StatePublic}

	for _, enableV2 := range []bool{false, true} {
		t.Run(fmt.Sprintf("v2=%v", enableV2), func(t *testing.T) {
			txn, err := r.Store().Begin()
			require.NoError(t, err)
			defer func() { require.NoError(t, txn.Rollback()) }()
			m := meta.NewMutator(txn)
			require.NoError(t, m.CreateAffinityTableGroup(g1))
			data := NewData()
			builder := NewBuilder(r, 0, nil, data, enableV2).WithAffinityTableGroups([]*model.AffinityTableGroupInfo{g1})
			require.NoError(t, builder.InitWithDBInfos(nil, nil, nil, nil, 1))
			full := builder.Build(math.MaxUint64)

			prev, ver := full, int64(1)
			applyDiff := func(tp model.ActionType, id int64) InfoSchema {
				ver++
				b := NewBuilder(r, 0, nil, data, enableV2)
				require.NoError(t, b.InitWithOldInfoSchema(prev))
				_, err := b.ApplyDiff(m, &model.SchemaDiff{Version: ver, Type: tp, SchemaID: id})
				require.NoError(t, err)
				prev = b.Build(math.MaxUint64)
				return prev
			}

			require.NoError(t, m.CreateAffinityTableGroup(g2))
			created := applyDiff(model.ActionCreateAffinityTableGroup, g2.ID)
			require.Len(t, created.AllAffinityTableGroups(), 2)
			got, ok := created.AffinityTableGroupByName(ast.NewCIStr("G2"))
			require.True(t, ok)
			require.Equal(t, g2, got)

			// A delete-only group stays visible with its state.
			deleteOnly := *g1
			deleteOnly.State = model.StateDeleteOnly
			require.NoError(t, m.UpdateAffinityTableGroup(&deleteOnly))
			dropping := applyDiff(model.ActionDropAffinityTableGroup, g1.ID)
			got, ok = dropping.AffinityTableGroupByName(g1.Name)
			require.True(t, ok)
			require.Equal(t, model.StateDeleteOnly, got.State)

			require.NoError(t, m.DropAffinityTableGroup(g1.ID))
			dropped := applyDiff(model.ActionDropAffinityTableGroup, g1.ID)
			_, ok = dropped.AffinityTableGroupByName(g1.Name)
			require.False(t, ok)
			require.Len(t, dropped.AllAffinityTableGroups(), 1)

			// Unrelated diffs keep the groups, and published schemas never change.
			require.NoError(t, m.CreateDatabase(&model.DBInfo{ID: 30 + ver, Name: ast.NewCIStr("d"), State: model.StatePublic}))
			unrelated := applyDiff(model.ActionCreateSchema, 30+ver)
			require.Len(t, unrelated.AllAffinityTableGroups(), 1)
			require.Len(t, full.AllAffinityTableGroups(), 1)
			require.Len(t, created.AllAffinityTableGroups(), 2)
			got, ok = full.AffinityTableGroupByName(g1.Name)
			require.True(t, ok)
			require.Equal(t, model.StatePublic, got.State)

			forTables, err := BuildForTables(created, ver, math.MaxUint64)
			require.NoError(t, err)
			require.Len(t, forTables.AllAffinityTableGroups(), 2)
		})
	}
}

func TestMisc(t *testing.T) {
	r := internal.CreateAutoIDRequirement(t)
	defer func() {
		r.Store().Close()
	}()

	schemaCacheSize := vardef.SchemaCacheSize.Load()
	builder := NewBuilder(r, schemaCacheSize, nil, NewData(), schemaCacheSize > 0)
	err := builder.InitWithDBInfos(nil, nil, nil, nil, 1)
	require.NoError(t, err)
	is := builder.Build(math.MaxUint64)
	require.Len(t, is.AllResourceGroups(), 0)

	// test create resource group
	resourceGroupInfo := internal.MockResourceGroupInfo(t, r.Store(), "test")
	internal.AddResourceGroup(t, r.Store(), resourceGroupInfo)
	txn, err := r.Store().Begin()
	require.NoError(t, err)
	err = applyCreateOrAlterResourceGroup(builder, meta.NewMutator(txn), &model.SchemaDiff{SchemaID: resourceGroupInfo.ID})
	require.NoError(t, err)
	is = builder.Build(math.MaxUint64)
	require.Len(t, is.AllResourceGroups(), 1)
	getResourceGroupInfo, ok := is.ResourceGroupByName(resourceGroupInfo.Name)
	require.True(t, ok)
	require.Equal(t, resourceGroupInfo, getResourceGroupInfo)
	require.NoError(t, txn.Rollback())

	// create another resource group
	resourceGroupInfo2 := internal.MockResourceGroupInfo(t, r.Store(), "test2")
	internal.AddResourceGroup(t, r.Store(), resourceGroupInfo2)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	err = applyCreateOrAlterResourceGroup(builder, meta.NewMutator(txn), &model.SchemaDiff{SchemaID: resourceGroupInfo2.ID})
	require.NoError(t, err)
	is = builder.Build(math.MaxUint64)
	require.Len(t, is.AllResourceGroups(), 2)
	getResourceGroupInfo, ok = is.ResourceGroupByName(resourceGroupInfo2.Name)
	require.True(t, ok)
	require.Equal(t, resourceGroupInfo2, getResourceGroupInfo)
	require.NoError(t, txn.Rollback())

	// test alter resource group
	resourceGroupInfo.State = model.StatePublic
	internal.UpdateResourceGroup(t, r.Store(), resourceGroupInfo)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	err = applyCreateOrAlterResourceGroup(builder, meta.NewMutator(txn), &model.SchemaDiff{SchemaID: resourceGroupInfo.ID})
	require.NoError(t, err)
	is = builder.Build(math.MaxUint64)
	require.Len(t, is.AllResourceGroups(), 2)
	getResourceGroupInfo, ok = is.ResourceGroupByName(resourceGroupInfo.Name)
	require.True(t, ok)
	require.Equal(t, resourceGroupInfo, getResourceGroupInfo)
	require.NoError(t, txn.Rollback())

	// test drop resource group
	internal.DropResourceGroup(t, r.Store(), resourceGroupInfo)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_ = applyDropResourceGroup(builder, meta.NewMutator(txn), &model.SchemaDiff{SchemaID: resourceGroupInfo.ID})
	is = builder.Build(math.MaxUint64)
	require.Len(t, is.AllResourceGroups(), 1)
	getResourceGroupInfo, ok = is.ResourceGroupByName(resourceGroupInfo2.Name)
	require.True(t, ok)
	require.Equal(t, resourceGroupInfo2, getResourceGroupInfo)
	require.NoError(t, txn.Rollback())

	// test create policy
	policyInfo := internal.MockPolicyInfo(t, r.Store(), "test")
	internal.CreatePolicy(t, r.Store(), policyInfo)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	err = applyCreatePolicy(builder, meta.NewMutator(txn), &model.SchemaDiff{SchemaID: policyInfo.ID})
	require.NoError(t, err)
	is = builder.Build(math.MaxUint64)
	require.Len(t, is.AllPlacementPolicies(), 1)
	getPolicyInfo, ok := is.PolicyByName(policyInfo.Name)
	require.True(t, ok)
	require.Equal(t, policyInfo, getPolicyInfo)
	require.NoError(t, txn.Rollback())

	// create another policy
	policyInfo2 := internal.MockPolicyInfo(t, r.Store(), "test2")
	internal.CreatePolicy(t, r.Store(), policyInfo2)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	err = applyCreatePolicy(builder, meta.NewMutator(txn), &model.SchemaDiff{SchemaID: policyInfo2.ID})
	require.NoError(t, err)
	is = builder.Build(math.MaxUint64)
	require.Len(t, is.AllPlacementPolicies(), 2)
	getPolicyInfo, ok = is.PolicyByName(policyInfo2.Name)
	require.True(t, ok)
	require.Equal(t, policyInfo2, getPolicyInfo)
	require.NoError(t, txn.Rollback())

	// test alter policy
	policyInfo.State = model.StatePublic
	internal.UpdatePolicy(t, r.Store(), policyInfo)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = applyAlterPolicy(builder, meta.NewMutator(txn), &model.SchemaDiff{SchemaID: policyInfo.ID})
	require.NoError(t, err)
	is = builder.Build(math.MaxUint64)
	require.Len(t, is.AllPlacementPolicies(), 2)
	getPolicyInfo, ok = is.PolicyByName(policyInfo.Name)
	require.True(t, ok)
	require.Equal(t, policyInfo, getPolicyInfo)
	require.NoError(t, txn.Rollback())

	// test drop policy
	internal.DropPolicy(t, r.Store(), policyInfo)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_ = applyDropPolicy(builder, policyInfo.ID)
	is = builder.Build(math.MaxUint64)
	require.Len(t, is.AllPlacementPolicies(), 1)
	getPolicyInfo, ok = is.PolicyByName(policyInfo2.Name)
	require.True(t, ok)
	require.Equal(t, policyInfo2, getPolicyInfo)
	require.NoError(t, txn.Rollback())
}

func testRefreshSchemaReadOnly(t *testing.T) {
	for _, useV2 := range []bool{false, true} {
		for _, action := range []model.ActionType{model.ActionRefreshMeta, model.ActionModifySchemaReadOnly} {
			r := internal.CreateAutoIDRequirement(t)
			t.Cleanup(func() { require.NoError(t, r.Store().Close()) })
			db := internal.MockDBInfo(t, r.Store(), "refresh_read_only")
			db.Charset, db.Collate = "latin1", "latin1_bin"
			internal.AddDB(t, r.Store(), db)
			tbl := internal.MockTableInfo(t, r.Store(), "kept_table")
			internal.AddTable(t, r.Store(), db.ID, tbl)
			db.Deprecated.Tables = []*model.TableInfo{tbl}
			data := NewData()
			builder := NewBuilder(r, vardef.SchemaCacheSize.Load(), nil, data, useV2)
			require.NoError(t, builder.InitWithDBInfos([]*model.DBInfo{db}, nil, nil, nil, 1))
			is := builder.Build(math.MaxUint64)
			for i, readOnly := range []bool{true, false, true} {
				oldIS := is
				previous, ok := oldIS.SchemaByID(db.ID)
				require.True(t, ok)
				previousCharset, previousCollate := previous.Charset, previous.Collate
				db = previous.Clone()
				db.ReadOnly = readOnly
				if i == 2 && action == model.ActionRefreshMeta {
					db.Charset, db.Collate = "utf8mb4", "utf8mb4_bin"
				}
				txn, err := r.Store().Begin()
				require.NoError(t, err)
				m := meta.NewMutator(txn)
				require.NoError(t, m.UpdateDatabase(db))
				builder = NewBuilder(r, vardef.SchemaCacheSize.Load(), nil, data, useV2)
				require.NoError(t, builder.InitWithOldInfoSchema(is))
				_, err = builder.ApplyDiff(m, &model.SchemaDiff{Type: action, SchemaID: db.ID, Version: int64(i + 2), IsRefreshMeta: action == model.ActionRefreshMeta})
				require.NoError(t, err)
				is = builder.Build(math.MaxUint64)
				updated, ok := is.SchemaByID(db.ID)
				require.True(t, ok)
				require.Equal(t, readOnly, updated.ReadOnly)
				oldDB, ok := oldIS.SchemaByID(db.ID)
				require.True(t, ok)
				require.Equal(t, previous.ReadOnly, oldDB.ReadOnly)
				require.NotEqual(t, updated.ReadOnly, oldDB.ReadOnly, "older schema snapshots must stay immutable")
				require.Equal(t, db.Charset, updated.Charset)
				require.Equal(t, db.Collate, updated.Collate)
				require.Equal(t, previousCharset, oldDB.Charset)
				require.Equal(t, previousCollate, oldDB.Collate)
				for _, snapshot := range []InfoSchema{oldIS, is} {
					got, err := snapshot.TableByName(context.Background(), db.Name, tbl.Name)
					require.NoError(t, err)
					require.Equal(t, tbl.ID, got.Meta().ID)
				}
				require.NoError(t, txn.Rollback())
			}
		}
		t.Run("missing cached schema", func(t *testing.T) {
			r := internal.CreateAutoIDRequirement(t)
			t.Cleanup(func() { require.NoError(t, r.Store().Close()) })
			db := internal.MockDBInfo(t, r.Store(), "missing_cached")
			internal.AddDB(t, r.Store(), db)
			builder := NewBuilder(r, vardef.SchemaCacheSize.Load(), nil, NewData(), useV2)
			require.NoError(t, builder.InitWithDBInfos(nil, nil, nil, nil, 1))
			txn, err := r.Store().Begin()
			require.NoError(t, err)
			defer func() { require.NoError(t, txn.Rollback()) }()
			require.NotPanics(t, func() {
				_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{Type: model.ActionModifySchemaReadOnly, SchemaID: db.ID, Version: 2})
			})
			require.ErrorIs(t, err, ErrDatabaseNotExists)
		})
	}
}

func TestBundles(t *testing.T) {
	t.Run("refresh schema read-only flag", testRefreshSchemaReadOnly)
	t.Run("drop schema streams table IDs", testDropSchemaStreamsTableIDs)
	t.Run("collect physical table IDs propagates iteration errors", testCollectPhysicalTableIDsPropagatesIterationErrors)
	t.Run("retry flashback in progress", testRetryOnFlashbackInProgress)

	r := internal.CreateAutoIDRequirement(t)
	defer func() {
		r.Store().Close()
	}()

	schemaName := ast.NewCIStr("testDB")
	tableName := ast.NewCIStr("test")
	schemaCacheSize := vardef.SchemaCacheSize.Load()
	builder := NewBuilder(r, schemaCacheSize, nil, NewData(), schemaCacheSize > 0)
	err := builder.InitWithDBInfos(nil, nil, nil, nil, 1)
	require.NoError(t, err)
	is := builder.Build(math.MaxUint64)
	require.Equal(t, 2, len(is.AllSchemas()))

	// create database
	dbInfo := internal.MockDBInfo(t, r.Store(), schemaName.O)
	internal.AddDB(t, r.Store(), dbInfo)
	txn, err := r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{Type: model.ActionCreateSchema, Version: 1, SchemaID: dbInfo.ID})
	require.NoError(t, err)
	is = builder.Build(math.MaxUint64)
	require.Equal(t, 3, len(is.AllSchemas()))
	require.NoError(t, txn.Rollback())

	// create table
	tblInfo := internal.MockTableInfo(t, r.Store(), tableName.O)
	tblInfo.Partition = &model.PartitionInfo{Definitions: []model.PartitionDefinition{{ID: 1}, {ID: 2}}}
	internal.AddTable(t, r.Store(), dbInfo.ID, tblInfo)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{Type: model.ActionCreateTable, Version: 2, SchemaID: dbInfo.ID, TableID: tblInfo.ID})
	require.NoError(t, err)
	is = builder.Build(math.MaxUint64)
	tblInfos, err := is.SchemaTableInfos(context.Background(), dbInfo.Name)
	require.NoError(t, err)
	require.Equal(t, 1, len(tblInfos))
	require.NoError(t, txn.Rollback())

	// test create policy
	policyInfo := internal.MockPolicyInfo(t, r.Store(), "test")
	policyInfo.PlacementSettings = &model.PlacementSettings{
		PrimaryRegion: "r1",
		Regions:       "r1,r2",
	}
	internal.CreatePolicy(t, r.Store(), policyInfo)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{Type: model.ActionCreatePlacementPolicy, Version: 3, SchemaID: policyInfo.ID})
	require.NoError(t, err)
	is = builder.Build(math.MaxUint64)
	require.Len(t, is.AllPlacementPolicies(), 1)
	getPolicyInfo, ok := is.PolicyByName(policyInfo.Name)
	require.True(t, ok)
	require.Equal(t, policyInfo, getPolicyInfo)
	require.NoError(t, txn.Rollback())

	// markTableBundleShouldUpdate
	// test alter table placement
	policyRefInfo := internal.MockPolicyRefInfo(t, r.Store(), "test")
	policyRefInfo.ID = policyInfo.ID
	tblInfo.PlacementPolicyRef = policyRefInfo
	internal.UpdateTable(t, r.Store(), dbInfo, tblInfo)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{Type: model.ActionAlterTablePlacement, Version: 4, SchemaID: dbInfo.ID, TableID: tblInfo.ID})
	require.NoError(t, err)
	is = builder.Build(math.MaxUint64)
	getTableInfo, err := is.TableByName(context.Background(), schemaName, tableName)
	require.NoError(t, err)
	require.Equal(t, policyRefInfo, getTableInfo.Meta().PlacementPolicyRef)
	require.NoError(t, txn.Rollback())
	bundle, ok := is.PlacementBundleByPhysicalTableID(tblInfo.ID)
	require.True(t, ok)
	require.Equal(t, bundle.Rules[0].LabelConstraints[0].Values[0], policyInfo.PrimaryRegion)

	// markBundlesReferPolicyShouldUpdate
	// test alter policy
	policyInfo.State = model.StatePublic
	policyInfo.PrimaryRegion = "r2"
	internal.UpdatePolicy(t, r.Store(), policyInfo)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{Type: model.ActionAlterPlacementPolicy, Version: 5, SchemaID: policyInfo.ID})
	require.NoError(t, err)
	is = builder.Build(math.MaxUint64)
	getTableInfo, err = is.TableByName(context.Background(), schemaName, tableName)
	require.NoError(t, err)
	getPolicyInfo, ok = is.PolicyByName(getTableInfo.Meta().PlacementPolicyRef.Name)
	require.True(t, ok)
	require.Equal(t, policyInfo, getPolicyInfo)
	bundle, ok = is.PlacementBundleByPhysicalTableID(tblInfo.ID)
	require.True(t, ok)
	require.Equal(t, bundle.Rules[0].LabelConstraints[0].Values[0], policyInfo.PrimaryRegion)

	// test alter table partition placement
	tblInfo.Partition.Definitions[0].PlacementPolicyRef = policyRefInfo
	internal.UpdateTable(t, r.Store(), dbInfo, tblInfo)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{Type: model.ActionAlterTablePartitionPlacement, Version: 6, SchemaID: dbInfo.ID, TableID: tblInfo.ID})
	require.NoError(t, err)
	is = builder.Build(math.MaxUint64)
	bundle, ok = is.PlacementBundleByPhysicalTableID(tblInfo.Partition.Definitions[0].ID)
	require.True(t, ok)
	require.Equal(t, bundle.Rules[0].LabelConstraints[0].Values[0], policyInfo.PrimaryRegion)

	// markPartitionBundleShouldUpdate
	// test alter policy
	policyInfo.PrimaryRegion = "r1"
	internal.UpdatePolicy(t, r.Store(), policyInfo)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{Type: model.ActionAlterPlacementPolicy, Version: 6, SchemaID: policyInfo.ID})
	require.NoError(t, err)
	is = builder.Build(math.MaxUint64)
	bundle, ok = is.PlacementBundleByPhysicalTableID(tblInfo.Partition.Definitions[0].ID)
	require.True(t, ok)
	require.Equal(t, bundle.Rules[0].LabelConstraints[0].Values[0], policyInfo.PrimaryRegion)
}

func testDropSchemaStreamsTableIDs(t *testing.T) {
	r := internal.CreateAutoIDRequirement(t)
	defer func() {
		r.Store().Close()
	}()

	schemaCacheSize := vardef.SchemaCacheSize.Load()
	builder := NewBuilder(r, schemaCacheSize, nil, NewData(), schemaCacheSize > 0)
	err := builder.InitWithDBInfos(nil, nil, nil, nil, 1)
	require.NoError(t, err)

	dbInfo := internal.MockDBInfo(t, r.Store(), "testDB")
	internal.AddDB(t, r.Store(), dbInfo)
	txn, err := r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{
		Type:     model.ActionCreateSchema,
		Version:  1,
		SchemaID: dbInfo.ID,
	})
	require.NoError(t, err)
	require.NoError(t, txn.Rollback())

	tblInfo1 := internal.MockTableInfo(t, r.Store(), "t1")
	tblInfo1.Partition = &model.PartitionInfo{
		Enable: true,
		Definitions: []model.PartitionDefinition{
			{ID: tblInfo1.ID + 1000},
			{ID: tblInfo1.ID + 1001},
		},
	}
	internal.AddTable(t, r.Store(), dbInfo.ID, tblInfo1)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{
		Type:     model.ActionCreateTable,
		Version:  2,
		SchemaID: dbInfo.ID,
		TableID:  tblInfo1.ID,
	})
	require.NoError(t, err)
	require.NoError(t, txn.Rollback())

	tblInfo2 := internal.MockTableInfo(t, r.Store(), "t2")
	internal.AddTable(t, r.Store(), dbInfo.ID, tblInfo2)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{
		Type:     model.ActionCreateTable,
		Version:  3,
		SchemaID: dbInfo.ID,
		TableID:  tblInfo2.ID,
	})
	require.NoError(t, err)
	require.NoError(t, txn.Rollback())

	ver, err := r.Store().CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	builder.Build(ver.Ver)
	internal.DropDB(t, r.Store(), dbInfo)

	txn, err = r.Store().Begin()
	require.NoError(t, err)
	tableIDs, err := builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{
		Type:     model.ActionDropSchema,
		Version:  4,
		SchemaID: dbInfo.ID,
	})
	require.NoError(t, err)
	require.ElementsMatch(t, []int64{
		tblInfo1.ID,
		tblInfo1.ID + 1000,
		tblInfo1.ID + 1001,
		tblInfo2.ID,
	}, tableIDs)
	require.NoError(t, txn.Rollback())
}

func testCollectPhysicalTableIDsPropagatesIterationErrors(t *testing.T) {
	tableIDs, err := collectPhysicalTableIDs(func(visit func(*model.TableInfo) error) error {
		if err := visit(&model.TableInfo{ID: 1}); err != nil {
			return err
		}
		if err := visit(&model.TableInfo{
			ID: 2,
			Partition: &model.PartitionInfo{
				Enable:      true,
				Definitions: []model.PartitionDefinition{{ID: 3}},
			},
		}); err != nil {
			return err
		}
		return context.Canceled
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, tableIDs)
}

type flashbackInProgressTestError struct{}

func (flashbackInProgressTestError) Error() string {
	return "is in flashback progress"
}

func testRetryOnFlashbackInProgress(t *testing.T) {
	t.Run("retries", func(t *testing.T) {
		attempts := 0
		result, err := retryOnFlashbackInProgress(context.Background(), func() (int, error) {
			attempts++
			if attempts == 1 {
				return 0, flashbackInProgressTestError{}
			}
			return attempts, nil
		})
		require.NoError(t, err)
		require.Equal(t, 2, result)
		require.Equal(t, 2, attempts)
	})

	t.Run("does not retry other errors", func(t *testing.T) {
		attempts := 0
		_, err := retryOnFlashbackInProgress(context.Background(), func() (int, error) {
			attempts++
			return 0, context.Canceled
		})
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 1, attempts)
	})

	t.Run("stops on cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		attempts := 0
		_, err := retryOnFlashbackInProgress(ctx, func() (int, error) {
			attempts++
			return 0, flashbackInProgressTestError{}
		})
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 1, attempts)
	})
}

func TestReferredFKInfo(t *testing.T) {
	r := internal.CreateAutoIDRequirement(t)
	defer func() {
		r.Store().Close()
	}()

	schemaName := ast.NewCIStr("testDB")
	tableName := ast.NewCIStr("testTable")
	schemaCacheSize := vardef.SchemaCacheSize.Load()
	builder := NewBuilder(r, schemaCacheSize, nil, NewData(), schemaCacheSize > 0)
	err := builder.InitWithDBInfos(nil, nil, nil, nil, 1)
	require.NoError(t, err)
	is := builder.Build(math.MaxUint64)
	v2, ok := is.(*infoschemaV2)
	require.True(t, ok)

	// create database
	dbInfo := internal.MockDBInfo(t, r.Store(), schemaName.O)
	internal.AddDB(t, r.Store(), dbInfo)
	txn, err := r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{Type: model.ActionCreateSchema, Version: 1, SchemaID: dbInfo.ID})
	require.NoError(t, err)

	// check ReferredFKInfo after create table
	tblInfo := internal.MockTableInfo(t, r.Store(), tableName.O)
	tblInfo.ForeignKeys = []*model.FKInfo{{
		ID:        1,
		Name:      ast.NewCIStr("fk_1"),
		RefSchema: ast.NewCIStr("t1"),
		RefTable:  ast.NewCIStr("parent"),
		Version:   1,
	}}
	internal.AddTable(t, r.Store(), dbInfo.ID, tblInfo)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{Type: model.ActionCreateTable, Version: 2, SchemaID: dbInfo.ID, TableID: tblInfo.ID})
	require.NoError(t, err)
	require.Equal(t, v2.Data.referredForeignKeys.Load().Len(), 1)
	ref := v2.GetTableReferredForeignKeys(tblInfo.ForeignKeys[0].RefSchema.L, tblInfo.ForeignKeys[0].RefTable.L)
	require.Equal(t, len(ref), 1)
	require.Equal(t, ref[0].ChildFKName, tblInfo.ForeignKeys[0].Name)

	// check ReferredFKInfo after add foreign key
	tblInfo.ForeignKeys = append(tblInfo.ForeignKeys, &model.FKInfo{
		ID:        2,
		Name:      ast.NewCIStr("fk_2"),
		RefSchema: ast.NewCIStr("t1"),
		RefTable:  ast.NewCIStr("parent"),
		Version:   1,
	})
	internal.UpdateTable(t, r.Store(), dbInfo, tblInfo)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{Type: model.ActionAddForeignKey, Version: 3, SchemaID: dbInfo.ID, TableID: tblInfo.ID})
	require.NoError(t, err)
	require.Equal(t, v2.Data.referredForeignKeys.Load().Len(), 2)
	ref = v2.GetTableReferredForeignKeys(tblInfo.ForeignKeys[0].RefSchema.L, tblInfo.ForeignKeys[0].RefTable.L)
	require.Equal(t, len(ref), 2)
	require.Equal(t, ref[1].ChildFKName, tblInfo.ForeignKeys[1].Name)

	// check ReferredFKInfo after drop foreign key
	tblInfo.ForeignKeys = tblInfo.ForeignKeys[:1]
	internal.UpdateTable(t, r.Store(), dbInfo, tblInfo)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{Type: model.ActionDropForeignKey, Version: 4, SchemaID: dbInfo.ID, TableID: tblInfo.ID})
	require.NoError(t, err)
	require.Equal(t, v2.Data.referredForeignKeys.Load().Len(), 3)
	ref = v2.GetTableReferredForeignKeys(tblInfo.ForeignKeys[0].RefSchema.L, tblInfo.ForeignKeys[0].RefTable.L)
	require.Equal(t, len(ref), 1)
	require.Equal(t, ref[0].ChildFKName, tblInfo.ForeignKeys[0].Name)

	// check ReferredFKInfo after drop table
	internal.DropTable(t, r.Store(), dbInfo, tblInfo.ID, tblInfo.Name.L)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{Type: model.ActionDropTable, Version: 5, SchemaID: dbInfo.ID, TableID: tblInfo.ID})
	require.NoError(t, err)
	require.Equal(t, v2.Data.referredForeignKeys.Load().Len(), 4)
	ref = v2.GetTableReferredForeignKeys(tblInfo.ForeignKeys[0].RefSchema.L, tblInfo.ForeignKeys[0].RefTable.L)
	require.Equal(t, len(ref), 0)
}

func updateTableSpecialAttribute(t *testing.T, dbInfo *model.DBInfo, tblInfo *model.TableInfo, builder *Builder, r autoid.Requirement,
	actionType model.ActionType, ver int64, filter infoschemacontext.SpecialAttributeFilter, add bool) *model.TableInfo {
	internal.UpdateTable(t, r.Store(), dbInfo, tblInfo)
	txn, err := r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{Type: actionType, Version: ver, SchemaID: dbInfo.ID, TableID: tblInfo.ID})
	require.NoError(t, err)
	is := builder.Build(math.MaxUint64)
	tblInfoRes := is.ListTablesWithSpecialAttribute(filter)
	if add {
		// add special attribute
		require.Equal(t, 1, len(tblInfoRes))
		require.Equal(t, 1, len(tblInfoRes[0].TableInfos))
		return tblInfoRes[0].TableInfos[0]
	}
	require.Equal(t, 0, len(tblInfoRes))
	return nil
}

func TestSpecialAttributeGroupsByDatabase(t *testing.T) {
	is := NewInfoSchemaV2(nil, nil, NewData())
	is.base().schemaMetaVersion = 1
	for dbIndex, dbName := range []string{"a", "z"} {
		for i := range int64(3) {
			info := &model.TableInfo{ID: int64(dbIndex)*10 + i + 1, Affinity: &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable}}
			btreeSet(&is.Data.tableInfoResident, tableInfoItem{dbName: ast.NewCIStr(dbName), tableID: info.ID, schemaVersion: 1, tableInfo: info})
		}
	}
	results := is.ListTablesWithSpecialAttribute(infoschemacontext.AffinityAttribute)
	require.Len(t, results, 2)
	for i, dbName := range []string{"z", "a"} {
		require.Equal(t, dbName, results[i].DBName.L)
		require.Len(t, results[i].TableInfos, 3)
	}
}

func TestSpecialAttributeCorrectnessInSchemaChange(t *testing.T) {
	r := internal.CreateAutoIDRequirement(t)
	defer func() {
		r.Store().Close()
	}()

	schemaName := ast.NewCIStr("testDB")
	tableName := ast.NewCIStr("testTable")
	schemaCacheSize := vardef.SchemaCacheSize.Load()
	builder := NewBuilder(r, schemaCacheSize, nil, NewData(), schemaCacheSize > 0)
	err := builder.InitWithDBInfos(nil, nil, nil, nil, 1)
	require.NoError(t, err)
	is := builder.Build(math.MaxUint64)
	require.Equal(t, 2, len(is.AllSchemas()))

	// create database
	dbInfo := internal.MockDBInfo(t, r.Store(), schemaName.O)
	internal.AddDB(t, r.Store(), dbInfo)
	txn, err := r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{Type: model.ActionCreateSchema, Version: 1, SchemaID: dbInfo.ID})
	require.NoError(t, err)
	is = builder.Build(math.MaxUint64)
	require.Equal(t, 3, len(is.AllSchemas()))
	require.NoError(t, txn.Rollback())

	// create table
	tblInfo := internal.MockTableInfo(t, r.Store(), tableName.O)
	internal.AddTable(t, r.Store(), dbInfo.ID, tblInfo)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{Type: model.ActionCreateTable, Version: 2, SchemaID: dbInfo.ID, TableID: tblInfo.ID})
	require.NoError(t, err)
	is = builder.Build(math.MaxUint64)
	tblInfos, err := is.SchemaTableInfos(context.Background(), dbInfo.Name)
	require.NoError(t, err)
	require.Equal(t, 1, len(tblInfos))
	require.NoError(t, txn.Rollback())

	// tests partition info correctness in schema change
	tblInfo.Partition = &model.PartitionInfo{
		Expr: "aa+1",
		Columns: []ast.CIStr{
			ast.NewCIStr("aa"),
		},
		Definitions: []model.PartitionDefinition{
			{ID: 1, Name: ast.NewCIStr("p1")},
			{ID: 2, Name: ast.NewCIStr("p2")},
		},
		Enable:   true,
		DDLState: model.StatePublic,
	}
	// add partition
	tblInfo1 := updateTableSpecialAttribute(t, dbInfo, tblInfo, builder, r, model.ActionAddTablePartition, 3, infoschemacontext.PartitionAttribute, true)
	require.Equal(t, tblInfo.Partition, tblInfo1.Partition)
	// drop partition
	tblInfo.Partition.Definitions = tblInfo.Partition.Definitions[:1]
	tblInfo1 = updateTableSpecialAttribute(t, dbInfo, tblInfo, builder, r, model.ActionDropTablePartition, 4, infoschemacontext.PartitionAttribute, true)
	require.Equal(t, tblInfo.Partition, tblInfo1.Partition)

	// test placement policy correctness in schema change
	tblInfo.PlacementPolicyRef = &model.PolicyRefInfo{
		ID:   1,
		Name: ast.NewCIStr("p3"),
	}
	tblInfo1 = updateTableSpecialAttribute(t, dbInfo, tblInfo, builder, r, model.ActionAlterTablePlacement, 5, infoschemacontext.PlacementPolicyAttribute, true)
	require.Equal(t, tblInfo.PlacementPolicyRef, tblInfo1.PlacementPolicyRef)
	tblInfo.PlacementPolicyRef = nil
	updateTableSpecialAttribute(t, dbInfo, tblInfo, builder, r, model.ActionAlterTablePlacement, 6, infoschemacontext.PlacementPolicyAttribute, false)

	// test tiflash replica correctness in schema change
	tblInfo.TiFlashReplica = &model.TiFlashReplicaInfo{
		Count:          1,
		Available:      true,
		LocationLabels: []string{"zone"},
	}
	tblInfo1 = updateTableSpecialAttribute(t, dbInfo, tblInfo, builder, r, model.ActionSetTiFlashReplica, 7, infoschemacontext.TiFlashAttribute, true)
	require.Equal(t, tblInfo.TiFlashReplica, tblInfo1.TiFlashReplica)
	tblInfo.TiFlashReplica = nil
	updateTableSpecialAttribute(t, dbInfo, tblInfo, builder, r, model.ActionSetTiFlashReplica, 8, infoschemacontext.TiFlashAttribute, false)

	// test table lock correctness in schema change
	tblInfo.Lock = &model.TableLockInfo{
		Tp:    ast.TableLockRead,
		State: model.TableLockStatePublic,
		TS:    1,
	}
	tblInfo1 = updateTableSpecialAttribute(t, dbInfo, tblInfo, builder, r, model.ActionLockTable, 9, infoschemacontext.TableLockAttribute, true)
	require.Equal(t, tblInfo.Lock, tblInfo1.Lock)
	tblInfo.Lock = nil
	updateTableSpecialAttribute(t, dbInfo, tblInfo, builder, r, model.ActionUnlockTable, 10, infoschemacontext.TableLockAttribute, false)
}

func TestDataStructFieldsCorrectnessInSchemaChange(t *testing.T) {
	r := internal.CreateAutoIDRequirement(t)
	defer func() {
		r.Store().Close()
	}()

	schemaName := ast.NewCIStr("testDB")
	tableName := ast.NewCIStr("testTable")
	schemaCacheSize := vardef.SchemaCacheSize.Load()
	builder := NewBuilder(r, schemaCacheSize, nil, NewData(), schemaCacheSize > 0)
	err := builder.InitWithDBInfos(nil, nil, nil, nil, 1)
	require.NoError(t, err)
	is := builder.Build(math.MaxUint64)
	v2, ok := is.(*infoschemaV2)
	require.True(t, ok)

	// verify schema related fields after create database
	dbInfo := internal.MockDBInfo(t, r.Store(), schemaName.O)
	internal.AddDB(t, r.Store(), dbInfo)
	txn, err := r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{Type: model.ActionCreateSchema, Version: 1, SchemaID: dbInfo.ID})
	require.NoError(t, err)
	dbIDName, ok := v2.Data.schemaID2Name.Load().Get(schemaIDName{id: dbInfo.ID, schemaVersion: 1})
	require.True(t, ok)
	require.Equal(t, dbIDName.name, dbInfo.Name)
	dbItem, ok := v2.Data.schemaMap.Load().Get(schemaItem{schemaVersion: 1, dbInfo: &model.DBInfo{Name: dbInfo.Name}})
	require.True(t, ok)
	require.Equal(t, dbItem.dbInfo.ID, dbInfo.ID)

	// verify table related fields after create table
	tblInfo := internal.MockTableInfo(t, r.Store(), tableName.O)
	internal.AddTable(t, r.Store(), dbInfo.ID, tblInfo)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{Type: model.ActionCreateTable, Version: 2, SchemaID: dbInfo.ID, TableID: tblInfo.ID})
	require.NoError(t, err)
	tblItem, ok := v2.Data.byName.Load().Get(&tableItem{dbName: dbInfo.Name, tableName: tblInfo.Name, schemaVersion: 2})
	require.True(t, ok)
	require.Equal(t, tblItem.tableID, tblInfo.ID)
	tblItem, ok = v2.Data.byID.Load().Get(&tableItem{tableID: tblInfo.ID, schemaVersion: 2})
	require.True(t, ok)
	require.Equal(t, tblItem.dbID, dbInfo.ID)
	tbl, ok := v2.Data.tableCache.Get(tableCacheKey{tableID: tblInfo.ID, schemaVersion: 2})
	require.True(t, ok)
	require.Equal(t, tbl.Meta().Name, tblInfo.Name)

	// verify partition related fields after add partition
	require.Equal(t, v2.Data.pid2tid.Load().Len(), 0)
	tblInfo.Partition = &model.PartitionInfo{
		Definitions: []model.PartitionDefinition{
			{ID: 1, Name: ast.NewCIStr("p1")},
			{ID: 2, Name: ast.NewCIStr("p2")},
		},
		Enable:   true,
		DDLState: model.StatePublic,
	}
	tblInfo1 := updateTableSpecialAttribute(t, dbInfo, tblInfo, builder, r, model.ActionAddTablePartition, 3, infoschemacontext.PartitionAttribute, true)
	require.Equal(t, tblInfo.Partition, tblInfo1.Partition)
	require.Equal(t, v2.Data.pid2tid.Load().Len(), 2)
	tblInfoItem, ok := v2.Data.pid2tid.Load().Get(partitionItem{partitionID: 2, schemaVersion: 3})
	require.True(t, ok)
	require.Equal(t, tblInfoItem.tableID, tblInfo.ID)

	// verify partition related fields drop partition
	tblInfo.Partition.Definitions = tblInfo.Partition.Definitions[:1]
	tblInfo1 = updateTableSpecialAttribute(t, dbInfo, tblInfo, builder, r, model.ActionDropTablePartition, 4, infoschemacontext.PartitionAttribute, true)
	require.Equal(t, tblInfo.Partition, tblInfo1.Partition)
	require.Equal(t, v2.Data.pid2tid.Load().Len(), 4)
	tblInfoItem, ok = v2.Data.pid2tid.Load().Get(partitionItem{partitionID: 1, schemaVersion: 4})
	require.True(t, ok)
	require.False(t, tblInfoItem.tomb)
	tblInfoItem, ok = v2.Data.pid2tid.Load().Get(partitionItem{partitionID: 2, schemaVersion: 4})
	require.True(t, ok)
	require.True(t, tblInfoItem.tomb)

	// verify table and partition related fields after drop table
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	_, err = builder.ApplyDiff(m, &model.SchemaDiff{Type: model.ActionDropTable, Version: 5, SchemaID: dbInfo.ID, TableID: tblInfo.ID})
	require.NoError(t, err)
	// at first, the table will not be removed
	tblItem, ok = v2.Data.byName.Load().Get(&tableItem{dbName: dbInfo.Name, tableName: tblInfo.Name, schemaVersion: 5})
	require.True(t, ok)
	require.False(t, tblItem.tomb)
	tblItem, ok = v2.Data.byID.Load().Get(&tableItem{tableID: tblInfo.ID, schemaVersion: 5})
	require.True(t, ok)
	require.False(t, tblItem.tomb)
	_, ok = v2.Data.tableCache.Get(tableCacheKey{tableID: tblInfo.ID, schemaVersion: 5})
	require.True(t, ok)
	require.Equal(t, v2.Data.pid2tid.Load().Len(), 5) // tomb partition info
	tblInfoItem, ok = v2.Data.pid2tid.Load().Get(partitionItem{partitionID: 1, schemaVersion: 5})
	require.True(t, ok)
	require.False(t, tblInfoItem.tomb)
	// after actually drop the table, the info will be tomb
	m.DropTableOrView(dbInfo.ID, tblInfo.ID)
	_, err = builder.ApplyDiff(m, &model.SchemaDiff{Type: model.ActionDropTable, Version: 5, SchemaID: dbInfo.ID, TableID: tblInfo.ID})
	require.NoError(t, err)
	// at first, the table will not be removed
	tblItem, ok = v2.Data.byName.Load().Get(&tableItem{dbName: dbInfo.Name, tableName: tblInfo.Name, schemaVersion: 5})
	require.True(t, ok)
	require.True(t, tblItem.tomb)
	tblItem, ok = v2.Data.byID.Load().Get(&tableItem{tableID: tblInfo.ID, schemaVersion: 5})
	require.True(t, ok)
	require.True(t, tblItem.tomb)
	_, ok = v2.Data.tableCache.Get(tableCacheKey{tableID: tblInfo.ID, schemaVersion: 5})
	require.False(t, ok)
	require.Equal(t, v2.Data.pid2tid.Load().Len(), 5) // tomb partition info
	tblInfoItem, ok = v2.Data.pid2tid.Load().Get(partitionItem{partitionID: 1, schemaVersion: 5})
	require.True(t, ok)
	require.True(t, tblInfoItem.tomb)

	// verify schema related fields after drop database
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{Type: model.ActionDropSchema, Version: 6, SchemaID: dbInfo.ID})
	require.NoError(t, err)
	dbIDName, ok = v2.Data.schemaID2Name.Load().Get(schemaIDName{id: dbInfo.ID, schemaVersion: 6})
	require.True(t, ok)
	require.True(t, dbIDName.tomb)
	dbItem, ok = v2.Data.schemaMap.Load().Get(schemaItem{schemaVersion: 6, dbInfo: &model.DBInfo{Name: dbInfo.Name}})
	require.True(t, ok)
	require.True(t, dbItem.tomb)
}

func TestReferredForeignKeys(t *testing.T) {
	data := NewData()

	// schema1.table1 with two FKs
	tbl1 := &model.TableInfo{
		Name: ast.NewCIStr("table1"),
		ForeignKeys: []*model.FKInfo{
			{Name: ast.NewCIStr("fk1"), RefSchema: ast.NewCIStr("db1"), RefTable: ast.NewCIStr("table1"), Version: model.FKVersion1},
			{Name: ast.NewCIStr("fk2"), RefSchema: ast.NewCIStr("db1"), RefTable: ast.NewCIStr("table1"), Version: model.FKVersion1},
		},
	}
	data.addReferredForeignKeys(ast.NewCIStr("db1"), tbl1, 1)
	got1 := data.getTableReferredForeignKeys("db1", "table1", 1)
	expected1 := []*model.ReferredFKInfo{
		{ChildSchema: ast.NewCIStr("db1"), ChildTable: ast.NewCIStr("table1"), ChildFKName: ast.NewCIStr("fk1")},
		{ChildSchema: ast.NewCIStr("db1"), ChildTable: ast.NewCIStr("table1"), ChildFKName: ast.NewCIStr("fk2")},
	}
	require.Equal(t, expected1, got1)

	// schema1.table2 has none
	require.Empty(t, data.getTableReferredForeignKeys("db1", "table2", 1))

	// schema2.tableA with one FK
	tblA := &model.TableInfo{
		Name: ast.NewCIStr("tableA"),
		ForeignKeys: []*model.FKInfo{
			{Name: ast.NewCIStr("fkA"), RefSchema: ast.NewCIStr("db2"), RefTable: ast.NewCIStr("tableA"), Version: model.FKVersion1},
		},
	}
	data.addReferredForeignKeys(ast.NewCIStr("db2"), tblA, 2)
	got2 := data.getTableReferredForeignKeys("db2", "tablea", 2)
	expected2 := []*model.ReferredFKInfo{
		{ChildSchema: ast.NewCIStr("db2"), ChildTable: ast.NewCIStr("tableA"), ChildFKName: ast.NewCIStr("fkA")},
	}
	require.Equal(t, expected2, got2)

	// cross-schema/table lookups return empty
	require.Empty(t, data.getTableReferredForeignKeys("db1", "tablea", 2))
	require.Empty(t, data.getTableReferredForeignKeys("db2", "table1", 2))

	// delete all FKs for db1.table1
	data.deleteReferredForeignKeys(ast.NewCIStr("db1"), tbl1, 3)
	require.Empty(t, data.getTableReferredForeignKeys("db1", "table1", 3))
	require.Equal(t, expected2, data.getTableReferredForeignKeys("db2", "tablea", 3))

	// delete the FK for db2.tableA
	data.deleteReferredForeignKeys(ast.NewCIStr("db2"), tblA, 4)
	require.Empty(t, data.getTableReferredForeignKeys("db2", "tablea", 4))

	// get with old version
	require.Equal(t, expected1, data.getTableReferredForeignKeys("db1", "table1", 2))
	require.Equal(t, expected2, data.getTableReferredForeignKeys("db2", "tablea", 2))
}

func TestGCOldFKVersion(t *testing.T) {
	data := NewData()
	// helper to make items
	mk := func(db, tbl, cs, ct, cf string, ver int64, tomb bool) *referredForeignKeyItem {
		return &referredForeignKeyItem{
			dbName:        db,
			tableName:     tbl,
			schemaVersion: ver,
			tomb:          tomb,
			referredFKInfo: []*model.ReferredFKInfo{{
				ChildSchema: ast.NewCIStr(cs),
				ChildTable:  ast.NewCIStr(ct),
				ChildFKName: ast.NewCIStr(cf),
			}},
		}
	}
	// prepare two groups: db1.table1.fkX and db2.table2.fkY
	items := []*referredForeignKeyItem{
		mk("db1", "table1", "s", "t", "fk", 5, false),
		mk("db1", "table1", "s", "t", "fk", 4, true),
		mk("db1", "table1", "s", "t", "fk", 3, false),
		mk("db1", "table1", "s", "t", "fk", 2, true),
		mk("db1", "table1", "s", "t", "fk", 1, false),
		mk("db2", "table2", "s", "t", "fk", 1, false), // unaffected
	}
	for _, it := range items {
		btreeSet(&data.referredForeignKeys, it)
	}
	before := data.referredForeignKeys.Load().Len()
	require.Equal(t, 6, before)

	// GC entries older than version 4
	deleted := data.gcOldFKVersion(4)
	require.Equal(t, 2, deleted) // versions 2,1 for group1; keep pivot version 3
	after := data.referredForeignKeys.Load().Len()
	require.Equal(t, 4, after) // kept versions 5,4,3 for group1, and the single group2

	// verify surviving versions
	var vers []int64
	data.referredForeignKeys.Load().Ascend(func(item *referredForeignKeyItem) bool {
		vers = append(vers, item.schemaVersion)
		return true
	})
	require.Equal(t, []int64{3, 4, 5, 1}, vers)

	// ensure getTableReferredForeignKeys respects GC boundary
	require.NotEmpty(t, data.getTableReferredForeignKeys("db1", "table1", 3))
	require.Empty(t, data.getTableReferredForeignKeys("db1", "table1", 4))
	got := data.getTableReferredForeignKeys("db1", "table1", 5)
	require.Equal(t, &model.ReferredFKInfo{
		ChildSchema: ast.NewCIStr("s"),
		ChildTable:  ast.NewCIStr("t"),
		ChildFKName: ast.NewCIStr("fk"),
	}, got[0])
}

func TestSpecialAttributeCrossDatabaseRename(t *testing.T) {
	for _, dbs := range [][2]string{{"z_db", "a_db"}, {"a_db", "z_db"}} {
		t.Run(dbs[0]+"_to_"+dbs[1], func(t *testing.T) {
			is := NewInfoSchemaV2(nil, nil, NewData())
			info := &model.TableInfo{ID: 100, Name: ast.NewCIStr("t1"), Affinity: &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable}}
			btreeSet(&is.Data.tableInfoResident, tableInfoItem{dbName: ast.NewCIStr(dbs[0]), tableID: info.ID, schemaVersion: 1, tableInfo: info})
			btreeSet(&is.Data.tableInfoResident, tableInfoItem{dbName: ast.NewCIStr(dbs[0]), tableID: info.ID, schemaVersion: 2, tomb: true})
			btreeSet(&is.Data.tableInfoResident, tableInfoItem{dbName: ast.NewCIStr(dbs[1]), tableID: info.ID, schemaVersion: 2, tableInfo: info})
			is.base().schemaMetaVersion = 1
			before := is.ListTablesWithSpecialAttribute(infoschemacontext.AffinityAttribute)
			require.Len(t, before, 1)
			require.Equal(t, dbs[0], before[0].DBName.L)
			is.base().schemaMetaVersion = 2
			after := is.ListTablesWithSpecialAttribute(infoschemacontext.AffinityAttribute)
			require.Len(t, after, 1)
			require.Equal(t, dbs[1], after[0].DBName.L)
			require.Equal(t, []*model.TableInfo{info}, after[0].TableInfos)
		})
	}
}

func TestGCOldVersionTruncateAndResident(t *testing.T) {
	r := internal.CreateAutoIDRequirement(t)
	defer func() {
		r.Store().Close()
	}()

	dbName := ast.NewCIStr("testdb")
	tblName := ast.NewCIStr("t1")
	data := NewData()
	schemaCacheSize := vardef.SchemaCacheSize.Load()
	builder := NewBuilder(r, schemaCacheSize, nil, data, schemaCacheSize > 0)
	require.NoError(t, builder.InitWithDBInfos(nil, nil, nil, nil, 1))
	baseByNameLen := data.byName.Load().Len()
	baseByIDLen := data.byID.Load().Len()
	is := builder.Build(math.MaxUint64)
	v2, ok := is.(*infoschemaV2)
	require.True(t, ok)

	dbInfo := internal.MockDBInfo(t, r.Store(), dbName.O)
	internal.AddDB(t, r.Store(), dbInfo)
	txn, err := r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{
		Type:     model.ActionCreateSchema,
		Version:  1,
		SchemaID: dbInfo.ID,
	})
	require.NoError(t, err)

	// 1. Create a normal table (no special attributes) and truncate it multiple times.
	curInfo := internal.MockTableInfo(t, r.Store(), tblName.O)
	internal.AddTable(t, r.Store(), dbInfo.ID, curInfo)
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{
		Type:     model.ActionCreateTable,
		Version:  2,
		SchemaID: dbInfo.ID,
		TableID:  curInfo.ID,
	})
	require.NoError(t, err)

	var truncatedIDs []int64
	var truncatedVers []int64
	ver := int64(2)
	for i := 0; i < 5; i++ {
		oldID := curInfo.ID
		oldVer := ver
		truncatedIDs = append(truncatedIDs, oldID)
		truncatedVers = append(truncatedVers, oldVer)

		ver++
		newInfo := internal.MockTableInfo(t, r.Store(), tblName.O)
		internal.AddTable(t, r.Store(), dbInfo.ID, newInfo)
		txn, err = r.Store().Begin()
		require.NoError(t, err)
		m := meta.NewMutator(txn)
		require.NoError(t, m.DropTableOrView(dbInfo.ID, oldID))
		_, err = builder.ApplyDiff(m, &model.SchemaDiff{
			Type:        model.ActionTruncateTable,
			Version:     ver,
			SchemaID:    dbInfo.ID,
			TableID:     newInfo.ID,
			OldSchemaID: dbInfo.ID,
			OldTableID:  oldID,
		})
		require.NoError(t, err)
		curInfo = newInfo
	}

	// Normal table without special attributes must not pollute tableInfoResident with tombstones.
	require.Equal(t, 0, data.tableInfoResident.Load().Len())

	// Direct TableItemByID on a historical snapshot must report recentMinTS and survive GC at that cutoff.
	oldTblSnap := NewInfoSchemaV2(r, nil, data)
	oldTblSnap.ts = 200
	oldTblSnap.base().schemaMetaVersion = truncatedVers[0]
	data.recentMinTS.Store(math.MaxUint64)
	gotItem, ok := oldTblSnap.TableItemByID(truncatedIDs[0])
	require.True(t, ok)
	require.Equal(t, TableItem{DBName: dbName, TableName: tblName}, gotItem)
	require.Equal(t, uint64(200), data.recentMinTS.Load())
	data.GCOldVersion(truncatedVers[0])
	gotItem, ok = oldTblSnap.TableItemByID(truncatedIDs[0])
	require.True(t, ok)
	require.Equal(t, TableItem{DBName: dbName, TableName: tblName}, gotItem)

	// GC with cutVer after all truncates: byName, byID, and tableCache should only retain the latest table.
	cutVer := ver + 1
	deleted, total := data.GCOldVersion(cutVer)
	require.Greater(t, deleted, 0)
	require.Equal(t, int64(baseByNameLen+1), total)
	require.Equal(t, baseByNameLen+1, data.byName.Load().Len())
	require.Equal(t, baseByIDLen+1, data.byID.Load().Len())
	for i, oldID := range truncatedIDs {
		_, found := data.tableCache.Get(tableCacheKey{tableID: oldID, schemaVersion: truncatedVers[i]})
		require.False(t, found)
	}
	_, found := data.tableCache.Get(tableCacheKey{tableID: curInfo.ID, schemaVersion: ver})
	require.True(t, found)
	v2.base().schemaMetaVersion = cutVer
	gotTbl, err := v2.TableByName(context.Background(), dbName, tblName)
	require.NoError(t, err)
	require.Equal(t, curInfo.ID, gotTbl.Meta().ID)

	// 2. Table with special attributes: tombstones are written on truncate/drop and reclaimed by GCOldVersion.
	specialName := ast.NewCIStr("t_special")
	spInfo := internal.MockTableInfo(t, r.Store(), specialName.O)
	spInfo.Affinity = &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable}
	internal.AddTable(t, r.Store(), dbInfo.ID, spInfo)
	ver = cutVer + 1
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{
		Type:     model.ActionCreateTable,
		Version:  ver,
		SchemaID: dbInfo.ID,
		TableID:  spInfo.ID,
	})
	require.NoError(t, err)
	require.Equal(t, 1, data.tableInfoResident.Load().Len())

	// Truncate the special-attribute table twice.
	for i := 0; i < 2; i++ {
		oldID := spInfo.ID
		ver++
		newSpInfo := internal.MockTableInfo(t, r.Store(), specialName.O)
		newSpInfo.Affinity = &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable}
		internal.AddTable(t, r.Store(), dbInfo.ID, newSpInfo)
		txn, err = r.Store().Begin()
		require.NoError(t, err)
		m := meta.NewMutator(txn)
		require.NoError(t, m.DropTableOrView(dbInfo.ID, oldID))
		_, err = builder.ApplyDiff(m, &model.SchemaDiff{
			Type:        model.ActionTruncateTable,
			Version:     ver,
			SchemaID:    dbInfo.ID,
			TableID:     newSpInfo.ID,
			OldSchemaID: dbInfo.ID,
			OldTableID:  oldID,
		})
		require.NoError(t, err)
		spInfo = newSpInfo
	}
	// Before GC: 2 old (add + tomb) + 1 current (add) = 5 entries in tableInfoResident.
	require.Equal(t, 5, data.tableInfoResident.Load().Len())

	// GC with cutVer after all truncates reclaims all old entries and tombstones, keeping only the current table.
	cutVer = ver + 1
	data.GCOldVersion(cutVer)
	require.Equal(t, 1, data.tableInfoResident.Load().Len())
	v2.base().schemaMetaVersion = cutVer
	res := v2.ListTablesWithSpecialAttribute(infoschemacontext.AffinityAttribute)
	require.Len(t, res, 1)
	require.Len(t, res[0].TableInfos, 1)
	require.Equal(t, spInfo.ID, res[0].TableInfos[0].ID)

	// 3. Rename table: deleting old name's tombstone in byName must not delete the renamed table in byID.
	renamedName := ast.NewCIStr("t1_renamed")
	ver = cutVer + 1
	renamedInfo := curInfo.Clone()
	renamedInfo.Name = renamedName
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	require.NoError(t, m.UpdateTable(dbInfo.ID, renamedInfo))
	_, err = builder.ApplyDiff(m, &model.SchemaDiff{
		Type:        model.ActionRenameTable,
		Version:     ver,
		SchemaID:    dbInfo.ID,
		TableID:     curInfo.ID,
		OldSchemaID: dbInfo.ID,
	})
	require.NoError(t, err)
	cutVer = ver + 1
	data.GCOldVersion(cutVer)
	v2.base().schemaMetaVersion = cutVer
	gotByID, ok := v2.TableByID(context.Background(), curInfo.ID)
	require.True(t, ok)
	require.Equal(t, renamedName, gotByID.Meta().Name)
	gotByName, err := v2.TableByName(context.Background(), dbName, renamedName)
	require.NoError(t, err)
	require.Equal(t, curInfo.ID, gotByName.Meta().ID)
	_, err = v2.TableByName(context.Background(), dbName, tblName)
	require.Error(t, err)

	// 4. Respect maxItems boundary: do not drop a tombstone pivot while an older version remains.
	bt := btree.NewG[tableInfoItem](btreeDegree, compareTableInfoItem)
	bt.ReplaceOrInsert(tableInfoItem{dbName: dbName, tableID: 999, schemaVersion: 1, tableInfo: spInfo, tomb: false})
	bt.ReplaceOrInsert(tableInfoItem{dbName: dbName, tableID: 999, schemaVersion: 2, tomb: true})
	dels := gcCollectTableInfoResident(bt, 10, 1)
	require.Len(t, dels, 1)
	require.Equal(t, int64(1), dels[0].schemaVersion)
	require.False(t, dels[0].tomb)
	bt.Delete(dels[0])
	dels = gcCollectTableInfoResident(bt, 10, 1)
	require.Len(t, dels, 1)
	require.Equal(t, int64(2), dels[0].schemaVersion)
	require.True(t, dels[0].tomb)

	// 5. Concurrent DDL writes (add/remove on special-attribute table) and GCOldVersion must be race-free.
	var curVer atomic.Int64
	var gcRuns atomic.Int64
	curVer.Store(ver)
	started := make(chan struct{})
	done := make(chan struct{})
	var wg sync.WaitGroup
	var stopOnce sync.Once
	stopWorker := func() {
		stopOnce.Do(func() {
			close(done)
			wg.Wait()
		})
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		data.GCOldVersion(curVer.Load())
		gcRuns.Add(1)
		close(started)
		for {
			select {
			case <-done:
				return
			default:
				data.GCOldVersion(curVer.Load())
				gcRuns.Add(1)
			}
		}
	}()
	defer stopWorker()
	<-started
	for i := 0; i < 30; i++ {
		oldID := spInfo.ID
		ver++
		newSpInfo := internal.MockTableInfo(t, r.Store(), specialName.O)
		newSpInfo.Affinity = &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable}
		internal.AddTable(t, r.Store(), dbInfo.ID, newSpInfo)
		txn, err = r.Store().Begin()
		require.NoError(t, err)
		m := meta.NewMutator(txn)
		require.NoError(t, m.DropTableOrView(dbInfo.ID, oldID))
		_, err = builder.ApplyDiff(m, &model.SchemaDiff{
			Type:        model.ActionTruncateTable,
			Version:     ver,
			SchemaID:    dbInfo.ID,
			TableID:     newSpInfo.ID,
			OldSchemaID: dbInfo.ID,
			OldTableID:  oldID,
		})
		require.NoError(t, err)
		spInfo = newSpInfo
		curVer.Store(ver)
	}
	stopWorker()
	require.Greater(t, gcRuns.Load(), int64(0))
	data.GCOldVersion(ver + 1)
	require.Equal(t, 1, data.tableInfoResident.Load().Len())

	// 6. Partitioned table truncate and drop database: pid2tid, schemaMap, and schemaID2Name are GC'd.
	tempDBName := ast.NewCIStr("tempdb")
	tempDB := internal.MockDBInfo(t, r.Store(), tempDBName.O)
	internal.AddDB(t, r.Store(), tempDB)
	ver += 2
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{
		Type:     model.ActionCreateSchema,
		Version:  ver,
		SchemaID: tempDB.ID,
	})
	require.NoError(t, err)

	partTbl := internal.MockTableInfo(t, r.Store(), "t_part")
	partTbl.Partition = &model.PartitionInfo{
		Definitions: []model.PartitionDefinition{
			{ID: 5001, Name: ast.NewCIStr("p0")},
			{ID: 5002, Name: ast.NewCIStr("p1")},
		},
		Enable:   true,
		DDLState: model.StatePublic,
	}
	internal.AddTable(t, r.Store(), tempDB.ID, partTbl)
	ver++
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{
		Type:     model.ActionCreateTable,
		Version:  ver,
		SchemaID: tempDB.ID,
		TableID:  partTbl.ID,
	})
	require.NoError(t, err)
	require.Equal(t, 2, data.pid2tid.Load().Len())
	partCreateVer := ver

	// Truncate partitioned table with new partition IDs.
	newPartTbl := internal.MockTableInfo(t, r.Store(), "t_part")
	newPartTbl.Partition = &model.PartitionInfo{
		Definitions: []model.PartitionDefinition{
			{ID: 5003, Name: ast.NewCIStr("p0")},
			{ID: 5004, Name: ast.NewCIStr("p1")},
		},
		Enable:   true,
		DDLState: model.StatePublic,
	}
	internal.AddTable(t, r.Store(), tempDB.ID, newPartTbl)
	ver++
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	m = meta.NewMutator(txn)
	require.NoError(t, m.DropTableOrView(tempDB.ID, partTbl.ID))
	_, err = builder.ApplyDiff(m, &model.SchemaDiff{
		Type:        model.ActionTruncateTable,
		Version:     ver,
		SchemaID:    tempDB.ID,
		TableID:     newPartTbl.ID,
		OldSchemaID: tempDB.ID,
		OldTableID:  partTbl.ID,
	})
	require.NoError(t, err)
	require.Equal(t, 6, data.pid2tid.Load().Len())

	// Lightweight partition lookups must report recentMinTS so historical snapshots survive GC.
	oldPartSnap := NewInfoSchemaV2(r, nil, data)
	oldPartSnap.ts = 100
	oldPartSnap.base().schemaMetaVersion = partCreateVer

	data.recentMinTS.Store(math.MaxUint64)
	gotPartTID, ok := oldPartSnap.TableIDByPartitionID(5001)
	require.True(t, ok)
	require.Equal(t, partTbl.ID, gotPartTID)
	require.Equal(t, uint64(100), data.recentMinTS.Load())

	data.recentMinTS.Store(math.MaxUint64)
	gotPartItem, ok := oldPartSnap.TableItemByPartitionID(5002)
	require.True(t, ok)
	require.Equal(t, TableItem{DBName: tempDBName, TableName: ast.NewCIStr("t_part")}, gotPartItem)
	require.Equal(t, uint64(100), data.recentMinTS.Load())

	data.GCOldVersion(partCreateVer)
	gotPartTID, ok = oldPartSnap.TableIDByPartitionID(5001)
	require.True(t, ok)
	require.Equal(t, partTbl.ID, gotPartTID)
	gotPartItem, ok = oldPartSnap.TableItemByPartitionID(5002)
	require.True(t, ok)
	require.Equal(t, TableItem{DBName: tempDBName, TableName: ast.NewCIStr("t_part")}, gotPartItem)

	data.GCOldVersion(ver + 1)
	require.Equal(t, 2, data.pid2tid.Load().Len())
	v2.base().schemaMetaVersion = ver + 1
	gotPartTbl, gotPartDB, gotPartDef := v2.FindTableByPartitionID(5003)
	require.NotNil(t, gotPartTbl)
	require.Equal(t, newPartTbl.ID, gotPartTbl.Meta().ID)
	require.Equal(t, tempDB.ID, gotPartDB.ID)
	require.Equal(t, int64(5003), gotPartDef.ID)
	gotOldPartTbl, _, _ := v2.FindTableByPartitionID(5001)
	require.Nil(t, gotOldPartTbl)

	// Drop tempDB and verify schemaMap / schemaID2Name reclaim its entries.
	ver += 2
	txn, err = r.Store().Begin()
	require.NoError(t, err)
	_, err = builder.ApplyDiff(meta.NewMutator(txn), &model.SchemaDiff{
		Type:     model.ActionDropSchema,
		Version:  ver,
		SchemaID: tempDB.ID,
	})
	require.NoError(t, err)
	data.GCOldVersion(ver + 1)
	require.Equal(t, 1, data.schemaMap.Load().Len())
	require.Equal(t, 1, data.schemaID2Name.Load().Len())
	v2.base().schemaMetaVersion = ver + 1
	_, ok = v2.SchemaByName(tempDBName)
	require.False(t, ok)
	_, ok = v2.SchemaByID(tempDB.ID)
	require.False(t, ok)
	gotDB, ok := v2.SchemaByName(dbName)
	require.True(t, ok)
	require.Equal(t, dbInfo.ID, gotDB.ID)

	// 7. gcBTree must not delete a live replacement sharing the same key as a collected tombstone.
	tombItem := &tableItem{dbName: dbName, tableName: tblName, tableID: 1001, schemaVersion: 1, tomb: true}
	liveItem := &tableItem{dbName: dbName, tableName: tblName, tableID: 1002, schemaVersion: 1, tomb: false}
	var testTree atomic.Pointer[btree.BTreeG[*tableItem]]
	tr := btree.NewG[*tableItem](btreeDegree, compareByName)
	tr.ReplaceOrInsert(liveItem)
	testTree.Store(tr)
	var testMu sync.Mutex
	require.Equal(t, 0, gcBTree(&testMu, &testTree, []*tableItem{tombItem}))
	kept, ok := testTree.Load().Get(liveItem)
	require.True(t, ok)
	require.Equal(t, liveItem, kept)

	// 8. gcOldVersionAll drains >gcBatchSize obsolete entries in bounded batches within a single O(N) scan.
	drainData := NewData()
	const obsoletePartitions = gcBatchSize + 300
	for i := int64(1); i <= obsoletePartitions; i++ {
		btreeSet(&drainData.pid2tid, partitionItem{partitionID: i, schemaVersion: 1, tableID: 10, tomb: false})
		btreeSet(&drainData.pid2tid, partitionItem{partitionID: i, schemaVersion: 2, tableID: 10, tomb: true})
	}
	var batches int
	var batchSizes []int
	gcVisitOldItems(
		drainData.pid2tid.Load(), 3, gcBatchSize,
		func(a, b partitionItem) bool { return a.partitionID == b.partitionID },
		func(item partitionItem) int64 { return item.schemaVersion },
		func(item partitionItem) bool { return item.tomb },
		func(batch []partitionItem) bool {
			batches++
			batchSizes = append(batchSizes, len(batch))
			return true
		},
	)
	require.Equal(t, 3, batches)
	require.Equal(t, []int{gcBatchSize, gcBatchSize, obsoletePartitions*2 - 2*gcBatchSize}, batchSizes)

	totalDeleted, _ := drainData.gcOldVersionAll(3)
	require.Equal(t, obsoletePartitions*2, totalDeleted)
	require.Equal(t, 0, drainData.pid2tid.Load().Len())

	// 9. Expired or zero-TS snapshots must not hide eligible reader timestamps in recentMinTS.
	ic := NewCache(nil, 2)
	now := time.Now()
	nowTS := oracle.GoTimeToTS(now)
	ic.GetAndResetRecentInfoSchemaTS(nowTS)

	expiredSnap := NewInfoSchemaV2(r, nil, ic.Data)
	expiredSnap.ts = oracle.GoTimeToTS(now.Add(-time.Duration(vardef.GCMaxWaitTime.Load()+60) * time.Second))
	_, _ = expiredSnap.TableItemByID(1)

	zeroSnap := NewInfoSchemaV2(r, nil, ic.Data)
	zeroSnap.ts = 0
	_, _ = zeroSnap.TableItemByID(1)

	eligibleTS := oracle.GoTimeToTS(now.Add(-10 * time.Second))
	eligibleSnap := NewInfoSchemaV2(r, nil, ic.Data)
	eligibleSnap.ts = eligibleTS
	_, _ = eligibleSnap.TableItemByID(1)

	require.Equal(t, eligibleTS, ic.GetAndResetRecentInfoSchemaTS(nowTS))
}
