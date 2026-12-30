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

package main

import (
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	_ "github.com/pingcap/tidb/pkg/types/parser_driver"
)

// shape is what the comparison needs to know about the SQL of one entry of a
// test file. It comes from the parsed statement, so a keyword inside a
// literal, a comment or an unrelated subquery does not count.
type shape struct {
	// single is set when the text parses as exactly one statement. Nothing
	// is exempted as expected otherwise: the output of several statements
	// cannot be told apart, and unparsed text cannot be understood.
	single bool
	// limitNoOrder is set when some query block has a LIMIT without an
	// ORDER BY, so which rows it returns is not defined.
	limitNoOrder bool
	// ownColumns is set when the statement returns a result set whose column
	// names the test chooses, so a header line proves nothing about its origin.
	ownColumns bool
	// showWarnings is set for SHOW WARNINGS and SHOW ERRORS.
	showWarnings bool
	// listsVariables is set for SHOW VARIABLES, and for a SELECT from one of
	// the tables that list system variables by name, named with its schema.
	listsVariables bool
}

// variableTables are the tables with one row per system variable, by schema.
// A table of the same name in another schema is user data.
var variableTables = map[string]map[string]bool{
	"information_schema": {"variables_info": true},
	"performance_schema": {"global_variables": true, "session_variables": true},
}

func parseShape(query string) shape {
	nodes, _, err := parser.New().Parse(query, "", "")
	if err != nil || len(nodes) != 1 {
		return shape{}
	}
	sh := shape{single: true}
	switch x := nodes[0].(type) {
	case *ast.SelectStmt:
		sh.ownColumns = true
		sh.listsVariables = fromVariableTable(x)
	case *ast.SetOprStmt, *ast.ExecuteStmt, *ast.CallStmt:
		sh.ownColumns = true
	case *ast.ShowStmt:
		sh.showWarnings = x.Tp == ast.ShowWarnings || x.Tp == ast.ShowErrors
		sh.listsVariables = x.Tp == ast.ShowVariables
	}
	v := &limitVisitor{}
	nodes[0].Accept(v)
	sh.limitNoOrder = v.found
	return sh
}

// fromVariableTable reports whether a SELECT reads one variable table and
// nothing else.
func fromVariableTable(sel *ast.SelectStmt) bool {
	if sel.From == nil || sel.From.TableRefs == nil || sel.From.TableRefs.Right != nil {
		return false
	}
	src, ok := sel.From.TableRefs.Left.(*ast.TableSource)
	if !ok {
		return false
	}
	name, ok := src.Source.(*ast.TableName)
	// Without a schema the table depends on the current database, which is
	// not known here: the statement is then compared like any other.
	return ok && variableTables[name.Schema.L][name.Name.L]
}

// limitVisitor looks for a query block with a LIMIT and no ORDER BY. The
// LIMIT of the query directly under EXISTS is skipped: it cannot change the
// result.
type limitVisitor struct {
	found  bool
	exists map[ast.Node]bool
}

func (v *limitVisitor) Enter(n ast.Node) (ast.Node, bool) {
	switch x := n.(type) {
	case *ast.ExistsSubqueryExpr:
		if sub, ok := x.Sel.(*ast.SubqueryExpr); ok && sub.Query != nil {
			if v.exists == nil {
				v.exists = map[ast.Node]bool{}
			}
			v.exists[sub.Query] = true
		}
	case *ast.SelectStmt:
		if x.Limit != nil && x.OrderBy == nil && !v.exists[n] {
			v.found = true
		}
	case *ast.SetOprStmt:
		if x.Limit != nil && x.OrderBy == nil && !v.exists[n] {
			v.found = true
		}
	}
	return n, false
}

func (*limitVisitor) Leave(n ast.Node) (ast.Node, bool) { return n, true }
