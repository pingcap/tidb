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

package table

import (
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/opcode"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/generatedexpr"
)

// UTCTimestampPartialConditionColOffset returns the column offset and ok = true
// when condExprStr is a comparison between a TIMESTAMP column and a string literal
// with an explicit timezone offset (for example, `+00:00`).
//
// Legacy offset-less predicates return (-1, false) so callers preserve existing behavior.
func UTCTimestampPartialConditionColOffset(tblInfo *model.TableInfo, condExprStr string) (int, bool) {
	if tblInfo == nil || len(condExprStr) == 0 {
		return -1, false
	}
	expr, err := generatedexpr.ParseExpression(condExprStr)
	if err != nil {
		return -1, false
	}
	binExpr, ok := expr.(*ast.BinaryOperationExpr)
	if !ok {
		return -1, false
	}
	switch binExpr.Op {
	case opcode.EQ, opcode.NE, opcode.GT, opcode.LT, opcode.GE, opcode.LE:
	default:
		return -1, false
	}
	var colName *ast.ColumnNameExpr
	var anotherSide ast.ExprNode
	if leftCol, isCol := binExpr.L.(*ast.ColumnNameExpr); isCol {
		colName, anotherSide = leftCol, binExpr.R
	} else if rightCol, isCol := binExpr.R.(*ast.ColumnNameExpr); isCol {
		colName, anotherSide = rightCol, binExpr.L
	} else {
		return -1, false
	}
	colInfo := model.FindColumnInfo(tblInfo.Columns, colName.Name.Name.L)
	if colInfo == nil || colInfo.GetType() != mysql.TypeTimestamp {
		return -1, false
	}
	valExpr, ok := anotherSide.(ast.ValueExpr)
	if !ok || !types.IsString(valExpr.GetType().GetType()) {
		return -1, false
	}
	str := valExpr.GetDatumString()
	if !types.HasExplicitTimeZone(str) {
		return -1, false
	}
	t, err := types.ParseTimestampToUTC(types.StrictContext, str, types.MaxFsp)
	if err != nil || t.IsZero() {
		return -1, false
	}
	return colInfo.Offset, true
}
