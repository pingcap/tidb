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

package executor

import (
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	plannerutil "github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/resourcegroup/ruv2"
	"github.com/pingcap/tipb/go-tipb"
)

// statementRUExprWork counts work before multiplying by the owning operator's rows.
type statementRUExprWork struct {
	base             float64
	evaluateDeferred bool
	ruv2.ExprUnits
}

func (w *statementRUExprWork) addExprs(exprs []expression.Expression, rootSlot bool) bool {
	for _, expr := range exprs {
		if !w.addExpr(expr, rootSlot) {
			return false
		}
	}
	return true
}

// addExpr charges leaves only when they occupy independent slots. Logical
// connectives preserve slot ownership, so splitting or combining top-level
// predicates does not change their cost.
func (w *statementRUExprWork) addExpr(expr expression.Expression, rootSlot bool) bool {
	for {
		switch e := expr.(type) {
		case *expression.Column:
			if e == nil {
				return false
			}
		case *expression.CorrelatedColumn:
			if e == nil {
				return false
			}
		case *expression.Constant:
			if e == nil {
				return false
			}
			// Root operators evaluate the deferred tree. Pushdown encodes the
			// constant's value in the request before remote rows are processed.
			if w.evaluateDeferred && e.ParamMarker == nil && e.DeferredExpr != nil {
				expr = e.DeferredExpr
				continue
			}
		case *expression.ScalarFunction:
			if e == nil || e.Function == nil {
				return false
			}
			args := e.GetArgs()
			if e.FuncName.L == ast.In && e.HasLeafOnlyInList() {
				args = args[:1] // Only the probe can contribute expression work.
			}
			switch e.FuncName.L {
			case ast.LogicAnd, ast.LogicOr, ast.LogicXor, ast.UnaryNot:
			default:
				w.addFunction(e.FuncName.L)
				// Count potential string parses, including binary input and bound parameters.
				if e.FuncName.L == ast.Cast && e.Function.PbCode() == tipb.ScalarFuncSig_CastStringAsJson &&
					e.RetType != nil && mysql.HasParseToJSONFlag(e.RetType.GetFlag()) {
					w.ExprJSON++
				}
				rootSlot = false
			}
			if len(args) == 0 {
				return true
			}
			if !w.addExprs(args[1:], rootSlot) {
				return false
			}
			// Iterate down the first argument to bound stack use on left-deep trees.
			expr = args[0]
			continue
		default:
			return false
		}
		if rootSlot {
			w.base++
		}
		return true
	}
}

func (w *statementRUExprWork) addFunction(name string) {
	w.base++
	switch name {
	case ast.Like, ast.Ilike:
		w.ExprLike++
	case ast.Regexp, ast.RegexpLike, ast.RegexpInStr, ast.RegexpSubstr, ast.RegexpReplace:
		w.ExprRegexp++
	case ast.MD5, ast.SHA, ast.SHA1, ast.SHA2, ast.SM3, ast.PasswordFunc:
		w.ExprHash++
	case ast.JSONArray, ast.JSONArrayAppend, ast.JSONArrayInsert, ast.JSONContains, ast.JSONContainsPath,
		ast.JSONDepth, ast.JSONExtract, ast.JSONInsert, ast.JSONKeys, ast.JSONLength, ast.JSONMemberOf,
		ast.JSONMerge, ast.JSONMergePatch, ast.JSONMergePreserve, ast.JSONObject, ast.JSONOverlaps,
		ast.JSONPretty, ast.JSONQuote, ast.JSONRemove, ast.JSONReplace, ast.JSONSchemaValid, ast.JSONSearch,
		ast.JSONSet, ast.JSONStorageFree, ast.JSONStorageSize, ast.JSONSumCrc32, ast.JSONType, ast.JSONUnquote,
		ast.JSONValid, ast.AggFuncJsonArrayagg, ast.AggFuncJsonObjectAgg:
		w.ExprJSON++
	}
}

// Charge functions in ordering keys while skipping materialized columns.
func (w *statementRUExprWork) addOrderBy(items []*plannerutil.ByItems) bool {
	for _, item := range items {
		if item == nil || !w.addExpr(item.Expr, false) {
			return false
		}
	}
	return true
}

func (w *statementRUExprWork) addAgg(agg *physicalop.BasePhysicalAgg) bool {
	for _, desc := range agg.AggFuncs {
		if desc == nil || !w.addExprs(desc.Args, false) || !w.addOrderBy(desc.OrderByItems) {
			return false
		}
		w.addFunction(desc.Name)
	}
	return w.addExprs(agg.GroupByItems, true)
}

func (w *statementRUExprWork) addWindow(window *physicalop.PhysicalWindow) bool {
	for _, desc := range window.WindowFuncDescs {
		if desc == nil || !w.addExprs(desc.Args, false) {
			return false
		}
		w.addFunction(desc.Name)
	}
	w.base += float64(len(window.PartitionBy) + len(window.OrderBy))
	frame := window.Frame
	return frame == nil || (w.addFrameBound(frame.Start) && w.addFrameBound(frame.End))
}

func (w *statementRUExprWork) addFrameBound(bound *logicalop.FrameBound) bool {
	// The ordering column is already counted. RANGE comparisons may cast it.
	return bound == nil || (w.addExprs(bound.CalcFuncs, true) && w.addExprs(bound.CompareCols, false))
}
