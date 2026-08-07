// Copyright 2026 PingCAP, Inc.

package server

import (
	"context"
	"strings"
	"sync"

	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannererrors "github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
)

var dispatcherEngineParserPool = &sync.Pool{New: func() any { return parser.New() }}

type dispatcherEngineStatement uint8

const (
	dispatcherEngineNotControl dispatcherEngineStatement = iota
	dispatcherEngineSetV1
	dispatcherEngineSetV2
	dispatcherEngineUnsupported
	dispatcherEngineSelect
	dispatcherEngineShow
)

func (cc *clientConn) handleDispatcherEngineQuery(ctx context.Context, sql string) (bool, error) {
	if !cc.isDispatcherV1Session() ||
		!couldBeDispatcherEngineQuery(sql) {
		return false, nil
	}
	parser := dispatcherEngineParserPool.Get().(*parser.Parser)
	defer dispatcherEngineParserPool.Put(parser)
	vars := cc.ctx.GetSessionVars()
	parser.SetSQLMode(vars.SQLMode)
	parser.SetParserConfig(vars.BuildParserConfig())
	statements, _, err := parser.ParseSQL(sql, vars.GetParseParams()...)
	if err != nil {
		// Let the normal query path produce its usual syntax diagnostics and
		// statement bookkeeping when no authoritative AST exists to classify.
		return false, nil
	}
	if len(statements) != 1 {
		for _, statement := range statements {
			if classifyDispatcherEngineStatement(statement) != dispatcherEngineNotControl {
				if err := executor.ResetContextOfStmt(cc.ctx, statement); err != nil {
					return true, err
				}
				return true, dispatcherEngineError("multi-statement engine selector")
			}
		}
		return false, nil
	}

	classification := classifyDispatcherEngineStatement(statements[0])
	if classification == dispatcherEngineSetV1 || classification == dispatcherEngineSetV2 ||
		classification == dispatcherEngineUnsupported {
		if err := executor.ResetContextOfStmt(cc.ctx, statements[0]); err != nil {
			return true, err
		}
	}
	switch classification {
	case dispatcherEngineNotControl:
		return false, nil
	case dispatcherEngineSetV1:
		return true, cc.writeOK(ctx)
	case dispatcherEngineSetV2:
		return true, dispatcherEngineError("V1 to V2 engine switch")
	case dispatcherEngineUnsupported:
		return true, dispatcherEngineError("non-canonical tidbx_execution_engine statement")
	case dispatcherEngineSelect:
		return true, cc.handleQuery(ctx, "SELECT 'v1' AS `@@SESSION.tidbx_execution_engine`")
	case dispatcherEngineShow:
		return true, cc.handleQuery(ctx, "SELECT 'tidbx_execution_engine' AS `Variable_name`, 'v1' AS `Value`")
	default:
		panic("unreachable dispatcher engine statement")
	}
}

func couldBeDispatcherEngineQuery(sql string) bool {
	return containsASCIIEqualFold(sql, dispatcherEngineAttr)
}

func containsASCIIEqualFold(haystack, needle string) bool {
	if len(needle) == 0 || len(haystack) < len(needle) {
		return len(needle) == 0
	}
	first := asciiLower(needle[0])
	for offset := 0; offset <= len(haystack)-len(needle); offset++ {
		if asciiLower(haystack[offset]) != first {
			continue
		}
		if strings.EqualFold(haystack[offset:offset+len(needle)], needle) {
			return true
		}
	}
	return false
}

func asciiLower(value byte) byte {
	if value >= 'A' && value <= 'Z' {
		return value + ('a' - 'A')
	}
	return value
}

func classifyDispatcherEngineStatement(statement ast.StmtNode) dispatcherEngineStatement {
	switch statement := statement.(type) {
	case *ast.SetStmt:
		return classifyDispatcherEngineSet(statement)
	case *ast.SelectStmt:
		if isDispatcherEngineSelect(statement) {
			return dispatcherEngineSelect
		}
	case *ast.ShowStmt:
		if isDispatcherEngineShow(statement) {
			return dispatcherEngineShow
		}
	}
	return dispatcherEngineNotControl
}

func classifyDispatcherEngineSet(statement *ast.SetStmt) dispatcherEngineStatement {
	selectorCount := 0
	for _, assignment := range statement.Variables {
		if strings.EqualFold(assignment.Name, dispatcherEngineAttr) {
			selectorCount++
		}
	}
	if selectorCount == 0 {
		return dispatcherEngineNotControl
	}
	if selectorCount != 1 || len(statement.Variables) != 1 {
		return dispatcherEngineUnsupported
	}
	assignment := statement.Variables[0]
	if !assignment.IsSystem || assignment.IsGlobal || assignment.CanSPVariable ||
		assignment.ExtendValue != nil {
		return dispatcherEngineUnsupported
	}
	literal, ok := assignment.Value.(ast.ValueExpr)
	if !ok || literal.GetType().GetFlag()&mysql.UnderScoreCharsetFlag != 0 &&
		literal.GetType().GetCharset() != mysql.DefaultCharset {
		return dispatcherEngineUnsupported
	}
	value, ok := literal.GetValue().(string)
	if !ok {
		return dispatcherEngineUnsupported
	}
	switch {
	case strings.EqualFold(value, dispatcherEngineV1):
		return dispatcherEngineSetV1
	case strings.EqualFold(value, "v2"):
		return dispatcherEngineSetV2
	default:
		return dispatcherEngineUnsupported
	}
}

func isDispatcherEngineSelect(statement *ast.SelectStmt) bool {
	if statement.Kind != ast.SelectStmtKindSelect || statement.SelectStmtOpts == nil ||
		statement.Distinct || statement.SelectStmtOpts.Distinct ||
		statement.SelectStmtOpts.SQLBigResult || statement.SelectStmtOpts.SQLBufferResult ||
		!statement.SelectStmtOpts.SQLCache || statement.SelectStmtOpts.SQLSmallResult ||
		statement.SelectStmtOpts.CalcFoundRows || statement.SelectStmtOpts.StraightJoin ||
		statement.SelectStmtOpts.Priority != mysql.NoPriority ||
		len(statement.SelectStmtOpts.TableHints) != 0 || statement.SelectStmtOpts.ExplicitAll ||
		len(statement.TableHints) != 0 || statement.IsInBraces || statement.WithBeforeBraces ||
		statement.AfterSetOperator != nil || len(statement.Lists) != 0 || statement.AsViewSchema ||
		statement.From != nil || statement.Where != nil || statement.GroupBy != nil ||
		statement.Having != nil || len(statement.WindowSpecs) != 0 ||
		statement.OrderBy != nil || statement.Limit != nil || statement.LockInfo != nil ||
		statement.With != nil || statement.SelectIntoOpt != nil || statement.Fields == nil ||
		len(statement.Fields.Fields) != 1 {
		return false
	}
	field := statement.Fields.Fields[0]
	variable, ok := field.Expr.(*ast.VariableExpr)
	return ok && field.WildCard == nil && field.AsName.L == "" &&
		!field.Auxiliary && !field.AuxiliaryColInAgg && !field.AuxiliaryColInOrderBy &&
		!field.IsUnfoldFromWildCard &&
		variable.IsSystem && !variable.IsGlobal && variable.Value == nil &&
		strings.EqualFold(variable.Name, dispatcherEngineAttr)
}

func isDispatcherEngineShow(statement *ast.ShowStmt) bool {
	if statement.Tp != ast.ShowVariables || statement.GlobalScope ||
		statement.Full || statement.Extended || statement.Flag != 0 || statement.Limit != nil ||
		statement.CountWarningsOrErrors || len(statement.ShowProfileTypes) != 0 ||
		statement.ShowProfileArgs != nil || statement.ShowProfileLimit != nil ||
		statement.Where != nil || statement.Pattern == nil ||
		statement.Pattern.Not || !statement.Pattern.IsLike {
		return false
	}
	pattern, ok := statement.Pattern.Pattern.(ast.ValueExpr)
	if !ok || pattern.GetType().GetFlag()&mysql.UnderScoreCharsetFlag != 0 &&
		pattern.GetType().GetCharset() != mysql.DefaultCharset {
		return false
	}
	value, ok := pattern.GetValue().(string)
	return ok && strings.EqualFold(value, dispatcherEngineAttr)
}

func dispatcherEngineError(feature string) error {
	return plannererrors.ErrNotSupportedYet.GenWithStackByArgs(feature)
}
