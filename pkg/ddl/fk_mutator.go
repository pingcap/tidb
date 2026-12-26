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
	"maps"
	"slices"

	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
)

// fkMutator resolves old names against the graph but edits only transaction-local metadata.
// Renamed tables are registered under their first name at their final storage location.
type fkMutator struct {
	fkGraph
	ctx     *jobContext
	job     *model.Job
	renamed fkOpRename
	loaded  map[fkTable]schemaIDAndTableInfo
	dirty   map[int64]schemaIDAndTableInfo
}

func newFKMutator(ctx *jobContext, job *model.Job) (*fkMutator, error) {
	is, err := ownerFKInfoSchema(ctx)
	if err != nil {
		return nil, err
	}
	return &fkMutator{
		fkGraph: fkGraph{is},
		ctx:     ctx,
		job:     job,
		loaded:  make(map[fkTable]schemaIDAndTableInfo),
		dirty:   make(map[int64]schemaIDAndTableInfo),
	}, nil
}

func (m *fkMutator) addRenamed(oldSchema, oldTable ast.CIStr, newSchemaID int64, tblInfo *model.TableInfo) {
	if m.renamed == nil {
		m.renamed = make(map[fkTable]schemaIDAndTableInfo)
	}
	old := fkTable{oldSchema.L, oldTable.L}
	m.renamed[old] = schemaIDAndTableInfo{schemaID: newSchemaID, tblInfo: tblInfo}
}

func (m *fkMutator) child(ref *model.ReferredFKInfo) (schemaIDAndTableInfo, error) {
	k := fkTable{ref.ChildSchema.L, ref.ChildTable.L}
	if info, ok := m.renamed[k]; ok {
		return info, nil
	}
	if info, ok := m.loaded[k]; ok {
		return info, nil
	}
	db, ok := m.is.SchemaByName(ref.ChildSchema)
	if !ok {
		return schemaIDAndTableInfo{}, infoschema.ErrDatabaseNotExists.GenWithStackByArgs(ref.ChildSchema)
	}
	child, err := m.is.TableInfoByName(ref.ChildSchema, ref.ChildTable)
	if err != nil {
		return schemaIDAndTableInfo{}, err
	}
	t, err := getTableInfo(m.ctx.metaMut, child.ID, db.ID)
	// Only a missing child in the graph itself is safe to skip.
	if isFKTableMissing(err) {
		return schemaIDAndTableInfo{}, kv.ErrTxnRetryable.GenWithStackByArgs("FK child missing from transaction metadata")
	}
	if err != nil {
		return schemaIDAndTableInfo{}, err
	}
	info := schemaIDAndTableInfo{schemaID: db.ID, tblInfo: t}
	m.loaded[k] = info
	return info, nil
}

func (m *fkMutator) rewrite(parent fkTable, edit func(*model.FKInfo) bool) error {
	for _, ref := range m.incomingRefs(parent.schema, parent.table) {
		info, err := m.child(ref)
		if isFKTableMissing(err) {
			continue
		}
		if err != nil {
			return err
		}
		fk := model.FindFKInfoByName(info.tblInfo.ForeignKeys, ref.ChildFKName.L)
		// Rewrite every constraint, but check and persist each child only once.
		if fk == nil || !edit(fk) {
			continue
		}
		if _, ok := m.dirty[info.tblInfo.ID]; ok {
			continue
		}
		if m.job.CheckSchemaReadOnly {
			db, err := m.ctx.metaMut.GetDatabase(info.schemaID)
			if err != nil {
				return err
			}
			if db != nil && db.ReadOnly {
				err = infoschema.ErrSchemaInReadOnlyMode.GenWithStackByArgs(db.Name.O)
				return fkError{err: err}
			}
		}
		m.dirty[info.tblInfo.ID] = info
	}
	return nil
}

func (m *fkMutator) dirtyTables() []schemaIDAndTableInfo {
	return slices.Collect(maps.Values(m.dirty))
}

func (m *fkMutator) rewriteAfterRename() error {
	if err := validateFK(m.is, m.job, m.renamed); err != nil {
		return err
	}
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	for old, info := range m.renamed {
		db, _ := m.is.SchemaByID(info.schemaID)
		if !m.renameChangesReference(old, info.tblInfo.ID, db.Name, info.tblInfo.Name) {
			continue
		}
		err := m.rewrite(old, func(fk *model.FKInfo) bool {
			fk.RefSchema = db.Name
			fk.RefTable = info.tblInfo.Name
			return true
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (m *fkMutator) persistRenamedChildren() error {
	for _, info := range m.dirty {
		if err := updateTable(m.ctx.metaMut, info.schemaID, info.tblInfo, false); err != nil {
			return err
		}
	}
	return nil
}

func rewriteAfterColumnRename(
	ctx *jobContext, job *model.Job,
	t *model.TableInfo, old, newName ast.CIStr,
) ([]schemaIDAndTableInfo, error) {
	if old.L == newName.L {
		return nil, nil
	}
	m, err := newFKMutator(ctx, job)
	if err != nil {
		return nil, err
	}
	for _, fk := range t.ForeignKeys {
		for i, c := range fk.Cols {
			if c.L == old.L {
				fk.Cols[i] = newName
			}
		}
	}
	if !vardef.EnableForeignKey.Load() {
		return nil, nil
	}
	parent := fkTable{m.job.SchemaName, t.Name.L}
	// Reuse t so self-referencing foreign keys update the in-flight table.
	m.loaded[parent] = schemaIDAndTableInfo{schemaID: m.job.SchemaID, tblInfo: t}
	err = m.rewrite(parent, func(fk *model.FKInfo) bool {
		changed := false
		for i, c := range fk.RefCols {
			if c.L == old.L {
				fk.RefCols[i] = newName
				changed = true
			}
		}
		return changed
	})
	// The caller writes the modified table and all dirty children with one schema diff.
	delete(m.dirty, t.ID)
	return m.dirtyTables(), err
}
