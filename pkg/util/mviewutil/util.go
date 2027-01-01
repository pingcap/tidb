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
	"fmt"
	"strings"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/generatedexpr"
)

// ShadowTablePrefix identifies candidate tables for abandoned refresh-shadow cleanup.
const ShadowTablePrefix = "__mv_shadow_"

// RefreshAdvisoryLockName identifies the lock shared by MV refresh and DDL that
// must exclude an in-flight refresh of the same MV.
func RefreshAdvisoryLockName(schemaID, mviewID int64) string {
	return fmt.Sprintf("mv_refresh_%d_%d", schemaID, mviewID)
}

// PurgeAdvisoryLockName identifies the lock shared by a log purge and DDL
// retiring that physical log.
func PurgeAdvisoryLockName(mlogID int64) string {
	return fmt.Sprintf("mlog_purge_%d", mlogID)
}

// SingleSelectSource returns the table name and alias of a single-table SELECT.
func SingleSelectSource(sel *ast.SelectStmt) (*ast.TableName, ast.CIStr, error) {
	if sel.From != nil && sel.From.TableRefs != nil && sel.From.TableRefs.Right == nil {
		if ts, ok := sel.From.TableRefs.Left.(*ast.TableSource); ok {
			if tbl, ok := ts.Source.(*ast.TableName); ok {
				return tbl, ts.AsName, nil
			}
		}
	}
	return nil, ast.CIStr{}, dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW only supports a single base table")
}

// CheckMaterializedViewSelect checks the SELECT clauses that are not supported
// by materialized views. It is called before the planner builds the SELECT so
// unsupported clauses do not get reported as unrelated planner errors.
func CheckMaterializedViewSelect(selectNode ast.ResultSetNode) error {
	sel, ok := selectNode.(*ast.SelectStmt)
	if !ok {
		return nil
	}
	if sel.With != nil {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW does not support common table expressions")
	}
	if sel.LockInfo != nil && sel.LockInfo.LockType != ast.SelectLockNone {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW does not support locking clauses")
	}
	if sel.SelectIntoOpt != nil {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW does not support SELECT INTO")
	}
	// DEFAULT(col) can change without generating log rows. FAST refresh also
	// evaluates the predicate against the log, which has its own column defaults.
	if !ast.Walk(sel, defaultExprChecker{}) {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW does not support DEFAULT(column) expressions")
	}
	if sel.From == nil || sel.From.TableRefs == nil || sel.From.TableRefs.Right != nil {
		return nil
	}
	ts, ok := sel.From.TableRefs.Left.(*ast.TableSource)
	if !ok {
		return nil
	}
	tbl, ok := ts.Source.(*ast.TableName)
	if !ok {
		return nil
	}
	if tbl.AsOf != nil {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW does not support AS OF")
	}
	if tbl.TableSample != nil {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW does not support TABLESAMPLE")
	}
	return nil
}

type defaultExprChecker struct{}

func (defaultExprChecker) Enter(ast.Node) bool { return false }

func (defaultExprChecker) Leave(n ast.Node) bool {
	_, isDefault := n.(*ast.DefaultExpr)
	return !isDefault
}

// CheckVirtualColumns rejects DEFAULT(column) and checks each virtual expression
// reachable from the view once. Stored columns are not recomputed on read.
func CheckVirtualColumns(
	cols map[string]*model.ColumnInfo, usedCols map[string]struct{},
	checkExpr func(*model.ColumnInfo, ast.ExprNode) error,
) error {
	checked := make(map[string]struct{})
	var check func(string) error
	check = func(name string) error {
		col := cols[name]
		if col == nil || !col.IsVirtualGenerated() {
			return nil
		}
		if _, ok := checked[name]; ok {
			return nil
		}
		checked[name] = struct{}{}
		// Dependences records references to other columns but omits DEFAULT's argument.
		expr, err := generatedexpr.ParseExpression(col.GeneratedExprString)
		if err != nil {
			return err
		}
		if !ast.Walk(expr, defaultExprChecker{}) {
			return dbterror.ErrGeneralUnsupportedDDL.GenWithStack("CREATE MATERIALIZED VIEW does not support DEFAULT(column) in virtual generated column %s", col.Name.O)
		}
		if err := checkExpr(col, expr); err != nil {
			return err
		}
		for dep := range col.Dependences {
			if err := check(dep); err != nil {
				return err
			}
		}
		return nil
	}
	for name := range usedCols {
		if err := check(name); err != nil {
			return err
		}
	}
	return nil
}

// FindVisibleIndexWithPrefixCoveringColumns returns the first public visible key layout
// usable by MIN/MAX materialized-view refresh.
func FindVisibleIndexWithPrefixCoveringColumns(baseTableInfo *model.TableInfo, groupByCols []string) (string, bool) {
	indexNames := findIndexesWithPrefixCoveringColumns(baseTableInfo, groupByCols, "", true)
	if len(indexNames) == 0 {
		return "", false
	}
	return indexNames[0], true
}

// FindVisibleIndexesWithPrefixCoveringColumns returns all public visible key layouts
// usable by MIN/MAX materialized-view refresh.
func FindVisibleIndexesWithPrefixCoveringColumns(baseTableInfo *model.TableInfo, groupByCols []string) []string {
	return findIndexesWithPrefixCoveringColumns(baseTableInfo, groupByCols, "", true)
}

// HasIndexWithPrefixCoveringColumns reports whether the table has a key layout
// whose leading columns cover all group-by columns without prefix length.
// excludedIndexName is used by DDL checks to evaluate a post-DDL table shape
// where that index should not be considered.
func HasIndexWithPrefixCoveringColumns(
	baseTableInfo *model.TableInfo,
	groupByCols []string,
	excludedIndexName string,
	requireVisiblePublic bool,
) bool {
	return len(findIndexesWithPrefixCoveringColumns(baseTableInfo, groupByCols, excludedIndexName, requireVisiblePublic)) > 0
}

func findIndexesWithPrefixCoveringColumns(
	baseTableInfo *model.TableInfo,
	groupByCols []string,
	excludedIndexName string,
	requireVisiblePublic bool,
) []string {
	if baseTableInfo == nil {
		return nil
	}
	prefixLen := len(groupByCols)
	if prefixLen == 0 {
		return nil
	}
	groupBySet := make(map[string]struct{}, prefixLen)
	for _, col := range groupByCols {
		groupBySet[strings.ToLower(col)] = struct{}{}
	}

	indexNames := make([]string, 0, len(baseTableInfo.Indices))
	excludedIndexName = strings.ToLower(excludedIndexName)
	if baseTableInfo.PKIsHandle && prefixLen == 1 && excludedIndexName != strings.ToLower(mysql.PrimaryKeyName) {
		if pkCol := baseTableInfo.GetPkColInfo(); pkCol != nil {
			if _, ok := groupBySet[pkCol.Name.L]; ok {
				indexNames = append(indexNames, mysql.PrimaryKeyName)
			}
		}
	}

	for _, idx := range baseTableInfo.Indices {
		if idx == nil || len(idx.Columns) < prefixLen {
			continue
		}
		if requireVisiblePublic && (idx.State != model.StatePublic || idx.Invisible) {
			continue
		}
		if excludedIndexName != "" && idx.Name.L == excludedIndexName {
			continue
		}
		if indexPrefixCoversColumns(idx, prefixLen, groupBySet) {
			indexNames = append(indexNames, idx.Name.O)
		}
	}
	return indexNames
}

func indexPrefixCoversColumns(idx *model.IndexInfo, prefixLen int, groupBySet map[string]struct{}) bool {
	matched := make(map[string]struct{}, prefixLen)
	for i := range prefixLen {
		idxCol := idx.Columns[i]
		if idxCol.Length > 0 {
			return false
		}
		name := idxCol.Name.L
		if _, exists := groupBySet[name]; !exists {
			return false
		}
		if _, exists := matched[name]; exists {
			return false
		}
		matched[name] = struct{}{}
	}
	return len(matched) == prefixLen
}
