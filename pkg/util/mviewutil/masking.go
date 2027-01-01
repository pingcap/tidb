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

package mviewutil

import (
	"context"
	"maps"
	"slices"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/meta/masking"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
)

// SourceColumnDependencies maps source table IDs to referenced column IDs.
type SourceColumnDependencies map[int64]map[int64]struct{}

// ViewColumnDependencies resolves a stored definition and its upstream MV definitions.
func ViewColumnDependencies(schema ast.CIStr, mv *model.MaterializedViewInfo, loadTable func(int64) (*model.TableInfo, error)) (SourceColumnDependencies, error) {
	deps := make(SourceColumnDependencies)
	if err := deps.addView(schema, mv, loadTable); err != nil {
		return nil, err
	}
	return deps, nil
}

// TableColumnDependencies resolves a maintenance query against a captured source table.
// If selectStmt is nil, it includes every column of the captured table.
func TableColumnDependencies(schema ast.CIStr, selectStmt *ast.SelectStmt, source *model.TableInfo, loadTable func(int64) (*model.TableInfo, error)) (SourceColumnDependencies, error) {
	deps := make(SourceColumnDependencies)
	if selectStmt != nil {
		if err := deps.addSelect(schema, selectStmt, source, loadTable); err != nil {
			return nil, err
		}
		return deps, nil
	}
	columns := make(map[int64]struct{}, len(source.Columns))
	for _, col := range source.Columns {
		columns[col.ID] = struct{}{}
	}
	deps[source.ID] = columns
	if err := deps.addUpstreamView(schema, source, loadTable); err != nil {
		return nil, err
	}
	return deps, nil
}

func (deps SourceColumnDependencies) addView(schema ast.CIStr, mv *model.MaterializedViewInfo, loadTable func(int64) (*model.TableInfo, error)) error {
	if len(mv.BaseTableIDs) != 1 {
		return errors.New("materialized view column dependencies require exactly one source table")
	}
	id := mv.BaseTableIDs[0]
	source, err := loadTable(id)
	if err != nil {
		return errors.Annotatef(err, "load materialized view source table %d", id)
	}
	if source == nil || source.ID != id {
		return errors.Errorf("materialized view source table %d is missing", id)
	}

	p := parser.New()
	p.SetSQLMode(mv.DefinitionSQLMode)
	stmt, err := p.ParseOneStmt(mv.SQLContent, "", "")
	if err != nil {
		return errors.New("cannot parse materialized view definition for column dependency check")
	}
	selectNode, ok := stmt.(*ast.SelectStmt)
	if !ok {
		return errors.New("materialized view definition requires a SELECT")
	}
	return deps.addSelect(schema, selectNode, source, loadTable)
}

func (deps SourceColumnDependencies) addSelect(schema ast.CIStr, selectStmt *ast.SelectStmt, source *model.TableInfo, loadTable func(int64) (*model.TableInfo, error)) error {
	if err := CheckMaterializedViewSelect(selectStmt); err != nil {
		return errors.Errorf("cannot bind materialized view definition: %s", err)
	}
	name, alias, err := SingleSelectSource(selectStmt)
	if err != nil {
		return err
	}
	if name.Name.L != source.Name.L || (name.Schema.L != "" && name.Schema.L != schema.L) {
		return errors.Errorf("materialized view definition does not bind to source %s.%s", schema.O, source.Name.O)
	}
	if _, exists := deps[source.ID]; exists {
		return errors.Errorf("cyclic materialized view dependency on %s.%s", schema.O, source.Name.O)
	}

	columns := make(map[string]*model.ColumnInfo, len(source.Columns))
	for _, col := range source.Columns {
		if col.State == model.StatePublic && !col.Hidden {
			columns[col.Name.L] = col
		}
	}
	visitor := sourceColumnVisitor{
		schema: schema, source: source.Name, alias: alias,
		columns: columns, used: make(map[int64]struct{}),
		orderBy: selectStmt.OrderBy, fields: selectStmt.Fields.Fields,
	}
	if !ast.Walk(selectStmt, &visitor) {
		return visitor.err
	}
	deps[source.ID] = visitor.used
	return deps.addUpstreamView(schema, source, loadTable)
}

func (deps SourceColumnDependencies) addUpstreamView(schema ast.CIStr, source *model.TableInfo, loadTable func(int64) (*model.TableInfo, error)) error {
	// An upstream MV has already materialized its whole definition, including
	// the predicates and group keys that determine which rows the child reads.
	if source.MaterializedView != nil {
		return deps.addView(schema, source.MaterializedView, loadTable)
	}
	return nil
}

type sourceColumnVisitor struct {
	schema, source, alias ast.CIStr
	columns               map[string]*model.ColumnInfo
	used                  map[int64]struct{}
	orderBy               *ast.OrderByClause
	fields                []*ast.SelectField
	inOrderByExpr         bool
	err                   error
}

func (v *sourceColumnVisitor) Enter(n ast.Node) bool {
	switch node := n.(type) {
	case *ast.OrderByClause:
		if node != v.orderBy {
			break
		}
		for _, item := range node.Items {
			// A bare name prefers a SELECT alias. Inside an expression, a
			// same-named source column takes precedence over the alias.
			if col, ok := item.Expr.(*ast.ColumnNameExpr); ok && v.isOutputAlias(col.Name) {
				continue
			}
			v.inOrderByExpr = true
			ok := ast.Walk(item.Expr, v)
			v.inOrderByExpr = false
			if !ok {
				break
			}
		}
		return true
	case *ast.ColumnNameExpr:
		name := node.Name
		if !v.matchesSource(name.Schema, name.Table) {
			v.err = errors.Errorf("materialized view column %s does not bind to source %s.%s", name.Name.O, v.schema.O, v.source.O)
		} else if v.inOrderByExpr && v.columns[name.Name.L] == nil && v.isOutputAlias(name) {
			// The alias's expression is already checked in the SELECT list.
			return true
		} else {
			v.err = v.addColumn(name.Name.L)
		}
	case *ast.SelectField:
		if node.WildCard != nil {
			name := node.WildCard
			if !v.matchesSource(name.Schema, name.Table) {
				v.err = errors.Errorf("materialized view wildcard does not bind to source %s.%s", v.schema.O, v.source.O)
				break
			}
			for col := range v.columns {
				if v.err = v.addColumn(col); v.err != nil {
					break
				}
			}
		}
	case *ast.SubqueryExpr:
		v.err = errors.New("materialized view column dependencies do not support subqueries")
	}
	return v.err != nil
}

func (v *sourceColumnVisitor) Leave(ast.Node) bool { return v.err == nil }

func (v *sourceColumnVisitor) matchesSource(schema, table ast.CIStr) bool {
	return (schema.L == "" || schema.L == v.schema.L) && (table.L == "" || table.L == v.source.L || table.L == v.alias.L)
}

func (v *sourceColumnVisitor) isOutputAlias(name *ast.ColumnName) bool {
	if name.Schema.L != "" || name.Table.L != "" {
		return false
	}
	for _, field := range v.fields {
		if field.AsName.L != "" && field.AsName.L == name.Name.L {
			return true
		}
	}
	return false
}

func (v *sourceColumnVisitor) addColumn(name string) error {
	col := v.columns[name]
	if col == nil {
		return errors.Errorf("materialized view column %s is missing from source %s.%s", name, v.schema.O, v.source.O)
	}
	if _, exists := v.used[col.ID]; exists {
		return nil
	}
	v.used[col.ID] = struct{}{}
	for dependency := range col.Dependences {
		if err := v.addColumn(dependency); err != nil {
			return err
		}
	}
	return nil
}

// CheckMaskingPolicies reads policies for the resolved source tables through exec.
// The caller must supply a target-tenant executor that reads current policy data.
func (deps SourceColumnDependencies) CheckMaskingPolicies(ctx context.Context, exec sqlexec.SQLExecutor) error {
	if len(deps) == 0 {
		return nil
	}
	ids := slices.Sorted(maps.Keys(deps))
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	query := masking.SelectSQL() + " WHERE table_id IN (" + strings.Repeat("%?,", len(ids)-1) + "%?) ORDER BY policy_id"
	rows, err := sqlexec.ExecSQL(ctx, exec, query, args...)
	if err != nil {
		return errors.Annotate(err, "read materialized view source masking policies")
	}
	for _, row := range rows {
		policy, err := masking.DecodeMaskingPolicyRow(row)
		if err != nil {
			return errors.Annotate(err, "decode materialized view source masking policy")
		}
		if _, referenced := deps[policy.TableID][policy.ColumnID]; referenced && policy.Status == model.MaskingPolicyStatusEnable {
			return dbterror.ErrGeneralUnsupportedDDL.GenWithStack(
				"materialized view depends on enabled masking policy %s for %s.%s.%s",
				policy.Name.O, policy.DBName.O, policy.TableName.O, policy.ColumnName.O)
		}
	}
	return nil
}
