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
	"slices"

	"github.com/pingcap/tidb/pkg/infoschema"
	infoschemactx "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/util/dbterror"
)

// fkGraph borrows one schema snapshot for one planning or owner step.
type fkGraph struct {
	is infoschemactx.MetaOnlyInfoSchema
}

type fkTable struct {
	schema string
	table  string
}

type fkIndexMatch uint8

const (
	fkIndexAny fkIndexMatch = iota
	fkIndexPublic
	fkIndexPublicOrWriteReorg
)

func fkIndexMatchForJob(job *model.Job) fkIndexMatch {
	if job != nil && job.MultiSchemaInfo != nil {
		return fkIndexPublicOrWriteReorg
	}
	return fkIndexPublic
}

func hasSupportingIndex(
	t *model.TableInfo, indices []*model.IndexInfo, cols []ast.CIStr, match fkIndexMatch,
) bool {
	if t.PKIsHandle && len(cols) == 1 {
		if pk := t.GetPkColInfo(); pk != nil && pk.Name.L == cols[0].L {
			return true
		}
	}
	for _, idx := range indices {
		if match != fkIndexAny && idx.State != model.StatePublic &&
			!(match == fkIndexPublicOrWriteReorg && idx.State == model.StateWriteReorganization) {
			continue
		}
		if model.IsIndexPrefixCoveredForForeignKey(t, idx, cols...) {
			return true
		}
	}
	return false
}

func (g fkGraph) incomingRefs(schema, name string) []*model.ReferredFKInfo {
	return g.is.GetTableReferredForeignKeys(schema, name)
}

func isFKTableMissing(err error) bool {
	return infoschema.ErrTableNotExists.Equal(err) || infoschema.ErrDatabaseNotExists.Equal(err)
}

// TableExists treats a failed cache refill as a missing child.
func (g fkGraph) childExists(ref *model.ReferredFKInfo) (bool, error) {
	_, err := g.is.TableInfoByName(ref.ChildSchema, ref.ChildTable)
	if isFKTableMissing(err) {
		return false, nil
	}
	return err == nil, err
}

func (g fkGraph) hasLiveIncomingRef(schema, name string) (bool, error) {
	for _, ref := range g.incomingRefs(schema, name) {
		live, err := g.childExists(ref)
		if err != nil {
			return false, fkLookupError{err}
		}
		if live {
			return true, nil
		}
	}
	return false, nil
}

func (g fkGraph) liveTableEdges(schema, name string, outgoing []*model.FKInfo) ([]fkEdge, error) {
	edges := g.tableEdges(schema, name, outgoing)
	live := edges[:0]
	for _, edge := range edges {
		if edge.child != nil {
			exists, err := g.childExists(edge.child)
			if err != nil {
				return nil, fkLookupError{err}
			}
			if !exists {
				continue
			}
		}
		live = append(live, edge)
	}
	return live, nil
}

// A rename chain can return to the same lookup key with different casing.
// Compare with the stored name because the SQL source spelling may differ.
func (g fkGraph) renameChangesReference(old fkTable, id int64, schema, name ast.CIStr) bool {
	if old.schema != schema.L || old.table != name.L {
		return true
	}
	original, ok := g.is.TableInfoByID(id)
	return !ok || original.Name.O != name.O
}

// fkEdge describes one local endpoint. A self-reference has both roles.
type fkEdge struct {
	cols     []ast.CIStr
	name     ast.CIStr
	child    *model.ReferredFKInfo
	outgoing *model.FKInfo
}

func (g fkGraph) tableEdges(schema, name string, outgoing []*model.FKInfo) []fkEdge {
	refs := g.incomingRefs(schema, name)
	edges := make([]fkEdge, 0, len(outgoing)+len(refs))
	for _, fk := range outgoing {
		if fk.Version >= model.FKVersion1 {
			edges = append(edges, fkEdge{
				cols:     fk.Cols,
				name:     fk.Name,
				outgoing: fk,
			})
		}
	}
	for _, ref := range refs {
		edges = append(edges, fkEdge{
			cols:  ref.Cols,
			name:  ref.ChildFKName,
			child: ref,
		})
	}
	return edges
}

// Include implicit child writes in the submitted job's scheduling and read-only checks.
func involveFKChildren(is infoschemactx.MetaOnlyInfoSchema, jobW *JobWrapper) {
	g := fkGraph{is}
	job := jobW.Job
	var children []model.InvolvingSchemaInfo
	addColumnChildren := func(raw model.JobArgs) {
		args, ok := raw.(*model.ModifyColumnArgs)
		if !ok || args.Column == nil || args.OldColumnName.L == args.Column.Name.L {
			return
		}
		parent := ast.Ident{Schema: ast.NewCIStr(job.SchemaName), Name: ast.NewCIStr(job.TableName)}
		children = append(children, g.affectedChildren([]ast.Ident{parent}, args.OldColumnName.L)...)
	}

	switch job.Type {
	case model.ActionRenameTable:
		args, ok := jobW.JobArgs.(*model.RenameTableArgs)
		if !ok {
			return
		}
		old := fkTable{args.OldSchemaName.L, job.TableName}
		if g.renameChangesReference(old, job.TableID, ast.NewCIStr(job.SchemaName), args.NewTableName) {
			parent := ast.Ident{Schema: args.OldSchemaName, Name: ast.NewCIStr(job.TableName)}
			children = g.affectedChildren([]ast.Ident{parent}, "")
		}
	case model.ActionRenameTables:
		args, ok := jobW.JobArgs.(*model.RenameTablesArgs)
		if !ok {
			return
		}
		// Compare each table's first source with its final destination to skip round trips.
		final := make(map[int64]*model.RenameTableArgs)
		for _, r := range args.RenameTableInfos {
			final[r.TableID] = r
		}
		targets := make([]ast.Ident, 0, len(final))
		for _, r := range args.RenameTableInfos {
			dest, ok := final[r.TableID]
			if !ok {
				continue
			}
			delete(final, r.TableID)
			old := fkTable{r.OldSchemaName.L, r.OldTableName.L}
			db, found := g.is.SchemaByID(dest.NewSchemaID)
			if !found || g.renameChangesReference(old, r.TableID, db.Name, dest.NewTableName) {
				targets = append(targets, ast.Ident{Schema: r.OldSchemaName, Name: r.OldTableName})
			}
		}
		children = g.affectedChildren(targets, "")
	case model.ActionModifyColumn:
		addColumnChildren(jobW.JobArgs)
	case model.ActionMultiSchemaChange:
		if job.MultiSchemaInfo == nil {
			return
		}
		for _, sub := range job.MultiSchemaInfo.SubJobs {
			if sub.Type == model.ActionModifyColumn {
				addColumnChildren(sub.JobArgs)
			}
		}
	}
	if len(children) > 0 {
		job.InvolvingSchemaInfo = appendInvolvingSchemaInfo(job.GetInvolvingSchemaInfo(), children...)
	}
}

func (g fkGraph) affectedChildren(targets []ast.Ident, renamedCol string) []model.InvolvingSchemaInfo {
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	seen := make(map[fkTable]struct{})
	var result []model.InvolvingSchemaInfo
	for _, target := range targets {
		for _, ref := range g.incomingRefs(target.Schema.L, target.Name.L) {
			if renamedCol != "" && !slices.ContainsFunc(ref.Cols, func(c ast.CIStr) bool {
				return c.L == renamedCol
			}) {
				continue
			}
			child := fkTable{ref.ChildSchema.L, ref.ChildTable.L}
			if _, ok := seen[child]; ok {
				continue
			}
			seen[child] = struct{}{}
			result = append(result, model.InvolvingSchemaInfo{
				Database: ref.ChildSchema.L,
				Table:    ref.ChildTable.L,
			})
		}
	}
	return result
}

// References inside the target set, including self-references, do not block the drop.
func (g fkGraph) firstExternalIncoming(targets []ast.Ident) (ast.CIStr, *model.ReferredFKInfo, error) {
	dropping := make(map[fkTable]struct{}, len(targets))
	for _, target := range targets {
		dropping[fkTable{target.Schema.L, target.Name.L}] = struct{}{}
	}
	for _, target := range targets {
		for _, ref := range g.incomingRefs(target.Schema.L, target.Name.L) {
			_, internal := dropping[fkTable{ref.ChildSchema.L, ref.ChildTable.L}]
			if internal {
				continue
			}
			exists, err := g.childExists(ref)
			if err != nil || exists {
				return target.Name, ref, err
			}
		}
	}
	return ast.CIStr{}, nil, nil
}

// Each DROP uses its own job. Prove that the entire order exists before submitting any job.
func (g fkGraph) planDrop(
	objects []*ast.TableName, idents []ast.Ident, fkCheck bool,
) ([]*ast.TableName, error) {
	if !fkCheck || !vardef.EnableForeignKey.Load() {
		return objects, nil
	}
	name, ref, err := g.firstExternalIncoming(idents)
	if err != nil {
		return nil, err
	}
	if ref != nil {
		return nil, dbterror.ErrForeignKeyCannotDropParent.GenWithStackByArgs(
			name, ref.ChildFKName, ref.ChildTable,
		)
	}
	groups := make(map[fkTable][]*ast.TableName, len(objects))
	for i, id := range idents {
		k := fkTable{id.Schema.L, id.Name.L}
		groups[k] = append(groups[k], objects[i])
	}
	ordered := make([]*ast.TableName, 0, len(objects))
	visiting := make(map[fkTable]bool)
	var visit func(fkTable) error
	visit = func(k fkTable) error {
		group := groups[k]
		if group == nil {
			return nil
		}
		visiting[k] = true
		for _, ref := range g.incomingRefs(k.schema, k.table) {
			child := fkTable{ref.ChildSchema.L, ref.ChildTable.L}
			if child == k {
				continue
			}
			if visiting[child] {
				return dbterror.ErrForeignKeyCannotDropParent.GenWithStackByArgs(
					group[0].Name, ref.ChildFKName, ref.ChildTable,
				)
			}
			if err := visit(child); err != nil {
				return err
			}
		}
		visiting[k] = false
		groups[k] = nil
		// Each occurrence needs its own missing-table diagnostic.
		ordered = append(ordered, group...)
		return nil
	}
	for _, id := range idents {
		if err := visit(fkTable{id.Schema.L, id.Name.L}); err != nil {
			return nil, err
		}
	}
	return ordered, nil
}

func (g fkGraph) parentForAddFK(childID int64, fk *model.FKInfo) (schemaIDAndTableInfo, error) {
	parent, err := g.is.TableInfoByName(fk.RefSchema, fk.RefTable)
	if isFKTableMissing(err) {
		return schemaIDAndTableInfo{}, nil
	}
	if err != nil {
		return schemaIDAndTableInfo{}, err
	}
	db, ok := g.is.SchemaByName(fk.RefSchema)
	if !ok || parent.ID == childID {
		return schemaIDAndTableInfo{}, nil
	}
	return schemaIDAndTableInfo{schemaID: db.ID, tblInfo: parent}, nil
}

func (g fkGraph) relatedTable(schema, table ast.CIStr) (*model.TableInfo, error) {
	tbl, err := g.is.TableInfoByName(schema, table)
	if err != nil && !isFKTableMissing(err) {
		return nil, fkLookupError{err}
	}
	return tbl, err
}

// oppositeColumn resolves only the endpoint needed by a column change.
func (g fkGraph) oppositeColumn(edge fkEdge, i int) (*model.ColumnInfo, error) {
	if fk := edge.outgoing; fk != nil {
		parent, err := g.relatedTable(fk.RefSchema, fk.RefTable)
		if err != nil {
			return nil, err
		}
		col := model.FindColumnInfo(parent.Columns, fk.RefCols[i].L)
		if col == nil {
			return nil, infoschema.ErrColumnNotExists.GenWithStackByArgs(fk.RefCols[i].L, parent.Name.L)
		}
		return col, nil
	}
	child, fk, err := g.childConstraint(edge.child)
	if err != nil || fk == nil {
		return nil, err
	}
	return model.FindColumnInfo(child.Columns, fk.Cols[i].L), nil
}

func (g fkGraph) childConstraint(ref *model.ReferredFKInfo) (*model.TableInfo, *model.FKInfo, error) {
	child, err := g.relatedTable(ref.ChildSchema, ref.ChildTable)
	if isFKTableMissing(err) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	return child, model.FindFKInfoByName(child.ForeignKeys, ref.ChildFKName.L), nil
}
