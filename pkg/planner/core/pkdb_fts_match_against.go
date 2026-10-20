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
// See the License for the specific language governing permissions and
// limitations under the License.

package core

import (
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/types"
	driver "github.com/pingcap/tidb/pkg/types/parser_driver"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
)

func validateMatchAgainst(node *ast.MatchAgainst) error {
	if node.Modifier != ast.FulltextSearchModifierNaturalLanguageMode {
		return plannererrors.ErrNotSupportedYet.GenWithStackByArgs("MATCH ... AGAINST only supports natural language mode")
	}
	if len(node.ColumnNames) != 1 {
		return plannererrors.ErrNotSupportedYet.GenWithStackByArgs("MATCH ... AGAINST requires exactly one column")
	}
	query, ok := node.Against.(*driver.ValueExpr)
	if !ok || query.Datum.Kind() != types.KindString {
		return plannererrors.ErrNotSupportedYet.GenWithStackByArgs("MATCH ... AGAINST query must be a string literal")
	}
	return nil
}

func (resolver *havingWindowAndOrderbyExprResolver) resolveMatchAgainstColumns(node *ast.MatchAgainst) error {
	if resolver.curClause != orderByClause {
		return nil
	}
	for _, column := range node.ColumnNames {
		if _, err := resolver.resolveFromPlan(&ast.ColumnNameExpr{Name: column}, resolver.p, false); err != nil {
			return err
		}
	}
	return nil
}

func (er *expressionRewriter) matchAgainstToExpression(node *ast.MatchAgainst) {
	stackLen := er.ctxStackLen()
	column := er.ctxStack[stackLen-2]
	query := er.ctxStack[stackLen-1]
	er.ctxStackPop(2)

	function, err := er.newFunction(ast.FTSMatchWord, &node.Type, query, column)
	if err != nil {
		er.err = err
		return
	}
	er.ctxStackAppend(function, types.EmptyName)
}
