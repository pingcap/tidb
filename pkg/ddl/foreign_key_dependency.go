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
	infoschemactx "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/util/dbterror"
)

// Incoming table- and schema-level FK dependency checks and DROP ordering use a
// statement-scoped view. No view survives a job boundary; owner checks resolve
// dependencies again from fresh metadata before mutating storage.

// foreignKeyDependencies belongs to one metadata view. It contains incoming
// references to the requested tables, including children outside that set.
// Names identify tables only within this view; owner checks must build a new view.
type foreignKeyDependencies map[schemaAndTable][]*model.ReferredFKInfo

func loadForeignKeyDependencies(is infoschemactx.MetaOnlyInfoSchema, tables []ast.Ident) foreignKeyDependencies {
	deps := make(foreignKeyDependencies, len(tables))
	for _, tbl := range tables {
		key := schemaAndTable{schema: tbl.Schema.L, table: tbl.Name.L}
		if _, loaded := deps[key]; loaded {
			continue
		}
		deps[key] = nil
		for _, ref := range is.GetTableReferredForeignKeys(key.schema, key.table) {
			if is.TableExists(ref.ChildSchema, ref.ChildTable) {
				deps[key] = append(deps[key], ref)
			}
		}
	}
	return deps
}

func hasIncomingForeignKeys(is infoschemactx.MetaOnlyInfoSchema, schema string, tblName ast.CIStr) bool {
	if is == nil {
		return false
	}
	ident := ast.Ident{Schema: ast.NewCIStr(schema), Name: tblName}
	deps := loadForeignKeyDependencies(is, []ast.Ident{ident})
	return len(deps[schemaAndTable{schema: ident.Schema.L, table: ident.Name.L}]) > 0
}

func foreignKeyTableSet(tables []ast.Ident) map[schemaAndTable]struct{} {
	set := make(map[schemaAndTable]struct{}, len(tables))
	for _, tbl := range tables {
		set[schemaAndTable{schema: tbl.Schema.L, table: tbl.Name.L}] = struct{}{}
	}
	return set
}

func (deps foreignKeyDependencies) firstReferenceOutside(
	table schemaAndTable, removed map[schemaAndTable]struct{},
) *model.ReferredFKInfo {
	for _, ref := range deps[table] {
		child := schemaAndTable{schema: ref.ChildSchema.L, table: ref.ChildTable.L}
		if _, included := removed[child]; !included {
			return ref
		}
	}
	return nil
}

func (deps foreignKeyDependencies) checkDrop(tables []ast.Ident) error {
	removed := foreignKeyTableSet(tables)
	for _, tbl := range tables {
		key := schemaAndTable{schema: tbl.Schema.L, table: tbl.Name.L}
		if ref := deps.firstReferenceOutside(key, removed); ref != nil {
			return errors.Trace(dbterror.ErrForeignKeyCannotDropParent.GenWithStackByArgs(
				tbl.Name, ref.ChildFKName, ref.ChildTable))
		}
	}
	return nil
}

func checkTableHasForeignKeyReferred(is infoschemactx.MetaOnlyInfoSchema, schema, tbl string, ignoreTables []ast.Ident, fkCheck bool) *model.ReferredFKInfo {
	if !fkCheck {
		return nil
	}
	ident := ast.Ident{Schema: ast.NewCIStr(schema), Name: ast.NewCIStr(tbl)}
	deps := loadForeignKeyDependencies(is, []ast.Ident{ident})
	return deps.firstReferenceOutside(schemaAndTable{schema: ident.Schema.L, table: ident.Name.L}, foreignKeyTableSet(ignoreTables))
}

func checkDropTableHasForeignKeyReferredInOwner(infoCache *infoschema.InfoCache, job *model.Job, tblName ast.CIStr, args *model.DropTableArgs) error {
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	// DROP TABLE jobs commit independently. Only a self-reference is safe to
	// ignore; another table named in the statement may survive a later job.
	ignoreSelf := []ast.Ident{{Schema: ast.NewCIStr(job.SchemaName), Name: ast.NewCIStr(job.TableName)}}
	referredFK := checkTableHasForeignKeyReferred(infoCache.GetLatest(), job.SchemaName, job.TableName, ignoreSelf, args.FKCheck)
	if referredFK != nil {
		job.State = model.JobStateCancelled
		return errors.Trace(dbterror.ErrForeignKeyCannotDropParent.GenWithStackByArgs(
			tblName, referredFK.ChildFKName, referredFK.ChildTable))
	}
	return nil
}

func checkTruncateTableHasForeignKeyReferredInOwner(infoCache *infoschema.InfoCache, job *model.Job, tblInfo *model.TableInfo, fkCheck bool) error {
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	ignoreSelf := []ast.Ident{{Schema: ast.NewCIStr(job.SchemaName), Name: tblInfo.Name}}
	referredFK := checkTableHasForeignKeyReferred(infoCache.GetLatest(), job.SchemaName, job.TableName, ignoreSelf, fkCheck)
	if referredFK != nil {
		job.State = model.JobStateCancelled
		msg := fmt.Sprintf("`%s`.`%s` CONSTRAINT `%s`", referredFK.ChildSchema, referredFK.ChildTable, referredFK.ChildFKName)
		return errors.Trace(dbterror.ErrTruncateIllegalForeignKey.GenWithStackByArgs(msg))
	}
	return nil
}

func checkDatabaseHasForeignKeyReferred(ctx context.Context, is infoschema.InfoSchema, schema ast.CIStr, fkCheck bool) error {
	if !fkCheck {
		return nil
	}
	tableNameInfos, err := is.SchemaSimpleTableInfos(ctx, schema)
	if err != nil {
		return errors.Trace(err)
	}
	tableNames := make([]ast.Ident, len(tableNameInfos))
	for i := range tableNameInfos {
		tableNames[i] = ast.Ident{Schema: schema, Name: tableNameInfos[i].Name}
	}
	return loadForeignKeyDependencies(is, tableNames).checkDrop(tableNames)
}

func checkDatabaseHasForeignKeyReferredInOwner(jobCtx *jobContext, job *model.Job) error {
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	args, err := model.GetDropSchemaArgs(job)
	if err != nil {
		return errors.Trace(cancelJobOnForeignKeyError(job, err))
	}
	if !args.FKCheck {
		return nil
	}
	err = checkDatabaseHasForeignKeyReferred(jobCtx.stepCtx, jobCtx.infoCache.GetLatest(), ast.NewCIStr(job.SchemaName), args.FKCheck)
	return errors.Trace(cancelJobOnForeignKeyError(job, err))
}

// prepareDropTablesWithForeignKeys validates the statement's dependency scope
// and orders its jobs. This does not authorize a parent job to ignore other
// tables: owner-side checks must use fresh metadata and ignore only itself,
// because the jobs commit independently.
func prepareDropTablesWithForeignKeys(
	is infoschema.InfoSchema, objects []*ast.TableName, idents []ast.Ident, fkCheck bool,
) ([]*ast.TableName, error) {
	if !fkCheck {
		return objects, nil
	}
	deps := loadForeignKeyDependencies(is, idents)
	if err := deps.checkDrop(idents); err != nil {
		return nil, err
	}
	return deps.orderDropTables(objects)
}

// orderDropTables orders children before their referenced parents. Each table is
// dropped by an independent DDL job, so this prevents a referring child from
// being renamed between an earlier parent job and its own later job. Multi-table
// cycles cannot succeed through independent jobs while foreign_key_checks is
// enabled, so reject them before submitting any job.
func (deps foreignKeyDependencies) orderDropTables(objects []*ast.TableName) ([]*ast.TableName, error) {
	// The graph represents tables, not occurrences in the DROP statement.
	// Keep occurrences together when expanding the order so duplicate/missing-table
	// diagnostics remain the responsibility of the existing DROP executor.
	objectIndex := make(map[schemaAndTable]int, len(objects))
	groups := make([][]*ast.TableName, 0, len(objects))
	unique := make([]*ast.TableName, 0, len(objects))
	for _, object := range objects {
		key := schemaAndTable{schema: object.Schema.L, table: object.Name.L}
		idx, exists := objectIndex[key]
		if !exists {
			idx = len(unique)
			objectIndex[key] = idx
			unique = append(unique, object)
			groups = append(groups, nil)
		}
		groups[idx] = append(groups[idx], object)
	}
	objects = unique

	children := make([][]int, len(objects))
	indegree := make([]int, len(objects))
	edges := make(map[[2]int]struct{})
	for parentIdx, parent := range objects {
		key := schemaAndTable{schema: parent.Schema.L, table: parent.Name.L}
		for _, ref := range deps[key] {
			childIdx, ok := objectIndex[schemaAndTable{schema: ref.ChildSchema.L, table: ref.ChildTable.L}]
			if !ok || childIdx == parentIdx {
				continue
			}
			edge := [2]int{childIdx, parentIdx}
			if _, ok := edges[edge]; ok {
				continue
			}
			edges[edge] = struct{}{}
			children[childIdx] = append(children[childIdx], parentIdx)
			indegree[parentIdx]++
		}
	}

	ordered := make([]*ast.TableName, 0, len(objects))
	processed := make([]bool, len(objects))
	for processedCount := 0; processedCount < len(objects); processedCount++ {
		selected := -1
		for i := range objects {
			if !processed[i] && indegree[i] == 0 {
				selected = i
				break
			}
		}
		if selected < 0 {
			for i, parent := range objects {
				if processed[i] {
					continue
				}
				key := schemaAndTable{schema: parent.Schema.L, table: parent.Name.L}
				for _, ref := range deps[key] {
					childIdx, ok := objectIndex[schemaAndTable{schema: ref.ChildSchema.L, table: ref.ChildTable.L}]
					if ok && childIdx != i && !processed[childIdx] {
						return nil, errors.Trace(dbterror.ErrForeignKeyCannotDropParent.GenWithStackByArgs(
							parent.Name, ref.ChildFKName, ref.ChildTable))
					}
				}
			}
			break
		}
		processed[selected] = true
		ordered = append(ordered, groups[selected]...)
		for _, parentIdx := range children[selected] {
			indegree[parentIdx]--
		}
	}
	return ordered, nil
}
