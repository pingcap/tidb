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

package masking

import (
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/util/dbterror"
)

// CheckExpressionSyntax rejects syntax that could access sequences or evaluate defaults
// during masking policy validation. It does not resolve or evaluate the expression.
func CheckExpressionSyntax(expr ast.ExprNode) error {
	var checker expressionSyntaxChecker
	ast.Walk(expr, &checker)
	return checker.err
}

type expressionSyntaxChecker struct {
	err error
}

func (v *expressionSyntaxChecker) Enter(in ast.Node) bool {
	switch node := in.(type) {
	case *ast.DefaultExpr:
		v.err = dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs("DEFAULT() in masking policy expressions")
	case *ast.FuncCallExpr:
		switch node.FnName.L {
		case ast.NextVal, ast.SetVal, ast.LastVal:
			v.err = dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs("sequence functions in masking policy expressions")
		}
	}
	return v.err != nil
}

func (v *expressionSyntaxChecker) Leave(ast.Node) bool { return v.err == nil }
