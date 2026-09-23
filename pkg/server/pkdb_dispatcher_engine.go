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
	dispatcherEngineSelect
	dispatcherEngineShow
)

// handleDispatcherEngineQuery answers the session read surfaces of
// tidbx_execution_engine on a Go-owned (`v1` handoff) connection.
//
// The dispatcher answers reads only. A Go-owned connection is owned by `v1` by
// construction, while its Go session resolves `@@SESSION.tidbx_execution_engine`
// from the persisted GLOBAL row, so the canonical read shapes are answered with
// the connection's real owner (design §2.1). Every write reaches the normal query
// path instead, where the sysvar descriptor is the single authority for the
// engine owner on every connection: only the GLOBAL half is writable and the
// session half is read only, so `SET SESSION tidbx_execution_engine` is refused
// with 1238 and an unknown GLOBAL value with 1231, exactly as it is on a session
// that the dispatcher does not govern. The dispatcher therefore owns no second
// value whitelist and no second scope policy.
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
		// A compound statement cannot be answered from the connection's owner: the
		// Go session would resolve the variable it reads from the persisted GLOBAL
		// row. Refusing keeps the dispatcher from reporting an owner that is not the
		// one this connection runs with.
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

	switch classifyDispatcherEngineStatement(statements[0]) {
	case dispatcherEngineSelect:
		return true, cc.handleQuery(ctx, "SELECT 'v1' AS `@@SESSION.tidbx_execution_engine`")
	case dispatcherEngineShow:
		return true, cc.handleQuery(ctx, "SELECT 'tidbx_execution_engine' AS `Variable_name`, 'v1' AS `Value`")
	default:
		return false, nil
	}
}

func couldBeDispatcherEngineQuery(sql string) bool {
	return containsASCIIEqualFold(sql, dispatcherEngineAttr)
}

func containsASCIIEqualFold(haystack string, needle string) bool {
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
