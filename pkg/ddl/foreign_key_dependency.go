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
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/infoschema"
	infoschemactx "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/util/dbterror"
)

// DROP planning uses a statement-scoped dependency view. No view survives a job
// boundary; owner checks resolve dependencies again before changing metadata.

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

// orderDropTables orders children before their referenced
// parents. Each table is dropped by an independent DDL job, so this prevents a
// referring child from being renamed between an earlier parent job and its own
// later job. Multi-table cycles cannot succeed through independent jobs while
// foreign_key_checks is enabled, so reject them before submitting any job.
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
