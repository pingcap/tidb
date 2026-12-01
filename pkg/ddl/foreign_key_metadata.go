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

package ddl

import (
	"context"
	"fmt"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
)

// FK metadata mutations use the DDL transaction, while the previous InfoSchema
// resolves names to identities. Keep these separate from read-only validation.

type foreignKeyHelper struct {
	loaded map[schemaAndTable]schemaIDAndTableInfo
	dirty  map[int64]schemaIDAndTableInfo
}

type schemaAndTable struct {
	schema string
	table  string
}

func newForeignKeyHelper() foreignKeyHelper {
	return foreignKeyHelper{
		loaded: make(map[schemaAndTable]schemaIDAndTableInfo),
		dirty:  make(map[int64]schemaIDAndTableInfo),
	}
}

func (h *foreignKeyHelper) addLoadedTable(schemaName, tableName string, schemaID int64, tblInfo *model.TableInfo) {
	k := schemaAndTable{schema: schemaName, table: tableName}
	h.loaded[k] = schemaIDAndTableInfo{schemaID: schemaID, tblInfo: tblInfo}
}

func (h *foreignKeyHelper) getLoadedTables() []schemaIDAndTableInfo {
	tableList := make([]schemaIDAndTableInfo, 0, len(h.dirty))
	for _, info := range h.dirty {
		tableList = append(tableList, info)
	}
	return tableList
}

func (h *foreignKeyHelper) getTableFromStorage(is infoschema.InfoSchema, t *meta.Mutator, schema, table ast.CIStr) (result schemaIDAndTableInfo, _ error) {
	k := schemaAndTable{schema: schema.L, table: table.L}
	if info, ok := h.loaded[k]; ok {
		return info, nil
	}
	db, ok := is.SchemaByName(schema)
	if !ok {
		return result, errors.Trace(infoschema.ErrDatabaseNotExists.GenWithStackByArgs(schema))
	}
	tb, err := is.TableByName(context.Background(), schema, table)
	if err != nil {
		return result, errors.Trace(err)
	}
	tbInfo, err := getTableInfo(t, tb.Meta().ID, db.ID)
	if err != nil {
		return result, errors.Trace(err)
	}
	result.schemaID, result.tblInfo = db.ID, tbInfo
	h.loaded[k] = result
	return result, nil
}

func adjustForeignKeyChildTableInfoAfterRenameTable(
	infoCache *infoschema.InfoCache, t *meta.Mutator, job *model.Job,
	fkh *foreignKeyHelper, tblInfo *model.TableInfo,
	oldSchemaName, oldTableName, newTableName ast.CIStr, newSchemaID int64) error {
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	renameArg := &model.RenameTableArgs{
		OldSchemaID:   job.SchemaID,
		OldSchemaName: oldSchemaName,
		OldTableName:  oldTableName,
		NewSchemaID:   newSchemaID,
		NewTableName:  newTableName,
		TableID:       tblInfo.ID,
	}
	byID := map[int64]*model.RenameTableArgs{tblInfo.ID: renameArg}
	renamed := map[int64]schemaIDAndTableInfo{tblInfo.ID: {schemaID: newSchemaID, tblInfo: tblInfo}}
	err := adjustForeignKeyChildTableInfoAfterRenameTables(infoCache.GetLatest(), t, fkh, byID, byID, renamed)
	if infoschema.ErrDatabaseNotExists.Equal(err) {
		job.State = model.JobStateCancelled
	}
	return err
}

func adjustForeignKeyChildTableInfoAfterRenameTables(
	is infoschema.InfoSchema,
	t *meta.Mutator,
	fkh *foreignKeyHelper,
	firstRenameByTableID, finalRenameByTableID map[int64]*model.RenameTableArgs,
	renamedTableByID map[int64]schemaIDAndTableInfo,
) error {
	if !vardef.EnableForeignKey.Load() {
		return nil
	}

	// The InfoSchema referred-FK map describes table names before the statement.
	// Register each renamed object under its original name, but point to the
	// TableInfo at its final location so child tables renamed earlier in the same
	// statement are updated in place.
	for tableID, firstRename := range firstRenameByTableID {
		renamedTable := renamedTableByID[tableID]
		fkh.addLoadedTable(firstRename.OldSchemaName.L, firstRename.OldTableName.L,
			renamedTable.schemaID, renamedTable.tblInfo)
	}

	for tableID, firstRename := range firstRenameByTableID {
		finalRename := finalRenameByTableID[tableID]
		newDB, ok := is.SchemaByID(finalRename.NewSchemaID)
		if !ok {
			return infoschema.ErrDatabaseNotExists.GenWithStackByArgs(fmt.Sprintf("schema-ID: %v", finalRename.NewSchemaID))
		}
		if firstRename.OldSchemaName.L == newDB.Name.L && firstRename.OldTableName.O == finalRename.NewTableName.O {
			continue
		}
		referredFKs := is.GetTableReferredForeignKeys(firstRename.OldSchemaName.L, firstRename.OldTableName.L)
		if len(referredFKs) == 0 {
			continue
		}
		if err := adjustReferredForeignKeysAfterRename(
			is, t, fkh, referredFKs, newDB.Name, finalRename.NewTableName); err != nil {
			return err
		}
	}
	return updateLoadedForeignKeyTables(t, fkh)
}

func adjustReferredForeignKeysAfterRename(
	is infoschema.InfoSchema,
	t *meta.Mutator,
	fkh *foreignKeyHelper,
	referredFKs []*model.ReferredFKInfo,
	newSchemaName, newTableName ast.CIStr,
) error {
	return fkh.updateReferences(is, t, referredFKs, func(fk *model.FKInfo) bool {
		if fk.RefSchema.O == newSchemaName.O && fk.RefTable.O == newTableName.O {
			return false
		}
		fk.RefSchema = newSchemaName
		fk.RefTable = newTableName
		return true
	})
}

func updateLoadedForeignKeyTables(t *meta.Mutator, fkh *foreignKeyHelper) error {
	for _, info := range fkh.dirty {
		err := updateTable(t, info.schemaID, info.tblInfo, false)
		if err != nil {
			return err
		}
	}
	return nil
}

func updateFKInfoWhenModifyColumn(tblInfo *model.TableInfo, oldCol, newCol ast.CIStr) {
	if oldCol.L == newCol.L {
		return
	}
	for _, fk := range tblInfo.ForeignKeys {
		for i := range fk.Cols {
			if fk.Cols[i].L == oldCol.L {
				fk.Cols[i] = newCol
			}
		}
	}
}

func adjustForeignKeyChildTableInfoAfterModifyColumn(infoCache *infoschema.InfoCache, t *meta.Mutator, job *model.Job, tblInfo *model.TableInfo, newCol, oldCol *model.ColumnInfo) ([]schemaIDAndTableInfo, error) {
	if !vardef.EnableForeignKey.Load() || newCol.Name.L == oldCol.Name.L {
		return nil, nil
	}
	is := infoCache.GetLatest()
	referredFKs := is.GetTableReferredForeignKeys(job.SchemaName, tblInfo.Name.L)
	if len(referredFKs) == 0 {
		return nil, nil
	}
	fkh := newForeignKeyHelper()
	fkh.addLoadedTable(job.SchemaName, tblInfo.Name.L, job.SchemaID, tblInfo)
	err := fkh.updateReferences(is, t, referredFKs, func(fk *model.FKInfo) bool {
		changed := false
		for i, col := range fk.RefCols {
			if col.L == oldCol.Name.L {
				fk.RefCols[i] = newCol.Name
				changed = true
			}
		}
		return changed
	})
	if err != nil {
		return nil, err
	}
	infoList := make([]schemaIDAndTableInfo, 0, len(fkh.dirty))
	for _, info := range fkh.dirty {
		if info.tblInfo.ID == tblInfo.ID {
			continue
		}
		infoList = append(infoList, info)
	}
	return infoList, nil
}

// updateReferences resolves child identities through the pre-change InfoSchema,
// but edits TableInfo loaded from the DDL transaction. Registered renamed/self
// tables take precedence, so updates affect their final objects, not reused names.
func (h *foreignKeyHelper) updateReferences(is infoschema.InfoSchema, t *meta.Mutator, refs []*model.ReferredFKInfo, update func(*model.FKInfo) bool) error {
	for _, ref := range refs {
		child, err := h.getTableFromStorage(is, t, ref.ChildSchema, ref.ChildTable)
		if err != nil {
			if infoschema.ErrTableNotExists.Equal(err) || infoschema.ErrDatabaseNotExists.Equal(err) {
				continue
			}
			return err
		}
		if fk := model.FindFKInfoByName(child.tblInfo.ForeignKeys, ref.ChildFKName.L); fk != nil {
			if update(fk) {
				h.dirty[child.tblInfo.ID] = child
			}
		}
	}
	return nil
}
