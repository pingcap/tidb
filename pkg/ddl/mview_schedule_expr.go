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
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"go.uber.org/zap"
)

type mviewScheduleExprChecker struct {
	clause string
	err    error
}

func (c *mviewScheduleExprChecker) Enter(node ast.Node) bool {
	switch n := node.(type) {
	case *ast.VariableExpr:
		c.err = dbterror.ErrGeneralUnsupportedDDL.GenWithStack(
			fmt.Sprintf("%s expression cannot reference variables", c.clause))
	case *ast.FuncCallExpr:
		switch n.FnName.L {
		case ast.Database, ast.Schema, ast.User, ast.SessionUser, ast.SystemUser,
			ast.CurrentUser, ast.CurrentRole, ast.CurrentResourceGroup, ast.ConnectionID,
			ast.LastInsertId, ast.LastVal, ast.RowCount, ast.FoundRows, ast.GetVar, ast.SetVar, ast.GetParam,
			ast.GetLock, ast.ReleaseLock, ast.ReleaseAllLocks, ast.IsFreeLock, ast.IsUsedLock:
			c.err = dbterror.ErrGeneralUnsupportedDDL.GenWithStack(
				fmt.Sprintf("%s expression cannot use session-dependent function %s()", c.clause, strings.ToUpper(n.FnName.L)))
		case ast.Sleep, ast.Benchmark, ast.NextVal, ast.SetVal:
			// Schedule evaluation runs synchronously in the DDL worker and may be
			// retried. It must not block the worker or modify a sequence on retry.
			c.err = dbterror.ErrGeneralUnsupportedDDL.GenWithStack(
				fmt.Sprintf("%s expression cannot use function %s()", c.clause, strings.ToUpper(n.FnName.L)))
		}
	}
	return c.err != nil
}

func (c *mviewScheduleExprChecker) Leave(ast.Node) bool {
	return c.err == nil
}

// BuildAndValidateMViewScheduleExpr validates a temporal schedule expression
// and returns its canonical SQL for later evaluation.
func BuildAndValidateMViewScheduleExpr(sctx sessionctx.Context, expr ast.ExprNode, clause string) (string, error) {
	// DDL workers and MV service evaluate the stored SQL in other sessions.
	// Variables and functions such as DATABASE() and BENCHMARK() need explicit
	// checks because they do not require optional evaluation properties.
	checker := &mviewScheduleExprChecker{clause: clause}
	ast.Walk(expr, checker)
	if checker.err != nil {
		return "", checker.err
	}

	exprSQL, err := restoreNodeToCanonicalSQL(expr)
	if err != nil {
		return "", err
	}

	// Check every branch before folding can hide a function's dependencies
	// or evaluate it in the submitting session.
	builtExpr, err := expression.BuildSimpleExpr(sctx.GetExprCtx(), expr, expression.WithDisableConstantFolding())
	if err != nil {
		return "", errors.Trace(err)
	}
	if !expression.GetOptionalEvalPropsForExpr(builtExpr).IsEmpty() {
		return "", dbterror.ErrGeneralUnsupportedDDL.GenWithStack(
			fmt.Sprintf("%s expression cannot use functions that require additional session or server state", clause))
	}

	ft := builtExpr.GetType(sctx.GetExprCtx().GetEvalCtx())
	if ft == nil {
		return "", errors.Errorf("failed to infer expression type for %s", clause)
	}

	tp := ft.GetType()
	if tp != mysql.TypeDate && tp != mysql.TypeDatetime && tp != mysql.TypeTimestamp {
		return "", dbterror.ErrGeneralUnsupportedDDL.GenWithStack(
			fmt.Sprintf("%s expression must return DATE/DATETIME/TIMESTAMP, but got %s", clause, types.TypeStr(tp)),
		)
	}
	return exprSQL, nil
}

// Validate both clauses before submitting DDL. A future or NULL START WITH
// can skip NEXT when the worker computes the first run.
func (e *executor) validateMVSchedule(startExpr, nextExpr string, sqlMode mysql.SQLMode, requireFutureNext bool) error {
	if startExpr == "" && nextExpr == "" {
		return nil
	}
	sctx, err := e.sessPool.Get()
	if err != nil {
		return errors.Trace(err)
	}
	defer e.sessPool.Put(sctx)
	restore := expression.SetMaterializedScheduleEvalSession(sctx, sqlMode)
	defer restore()
	// Refresh the statement timestamp cached by the pooled session.
	now, err := loadCreateMaterializedViewScheduleNow(e.ctx, sess.NewSession(sctx))
	if err != nil {
		return errors.Trace(err)
	}
	eval := func(expr string) (*int64, error) {
		if expr == "" {
			return nil, nil
		}
		at, err := expression.EvalMaterializedScheduleExpr(sctx, expr, sqlMode)
		if err != nil {
			return nil, errors.Trace(err)
		}
		return expression.MaterializedScheduleTimeToUnixSeconds(at)
	}
	if _, err := eval(startExpr); err != nil {
		return errors.Trace(err)
	}
	next, err := eval(nextExpr)
	if err != nil {
		return errors.Trace(err)
	}
	if requireFutureNext && next != nil {
		// Compare at the same precision as NEXT_REFRESH_UNIX_SECONDS.
		evalTime, err := now.GoTime(time.UTC)
		if err != nil {
			return errors.Trace(err)
		}
		if *next <= evalTime.Unix() {
			return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs("REFRESH NEXT expression that evaluates to the current time or earlier")
		}
	}
	return nil
}

func deriveMaterializedScheduleNextUnixSecondsForDDL(
	ctx context.Context,
	ddlSess *sess.Session,
	schemaName string,
	tableName string,
	startExpr string,
	nextExpr string,
	scheduleSQLMode mysql.SQLMode,
	logNullUpdate func(schemaName string, tableName string, nullExprClause string, startExpr string, nextExpr string),
) (nextUnixSeconds *int64, shouldUpdate bool, err error) {
	// shouldUpdate reports whether the persisted NEXT_* value should be overwritten.
	startExpr = strings.TrimSpace(startExpr)
	nextExpr = strings.TrimSpace(nextExpr)
	if startExpr == "" && nextExpr == "" {
		return nil, true, nil
	}
	restore := expression.SetMaterializedScheduleEvalSession(ddlSess.Session(), scheduleSQLMode)
	defer restore()

	nowTime, err := loadCreateMaterializedViewScheduleNow(ctx, ddlSess)
	if err != nil {
		return nil, false, errors.Trace(err)
	}

	// START WITH takes precedence unless it is near now and NEXT is present.
	if startExpr != "" {
		startAt, err := expression.EvalMaterializedScheduleExpr(ddlSess.Session(), startExpr, scheduleSQLMode)
		if err != nil {
			return nil, false, errors.Trace(err)
		}
		if startAt == nil {
			logNullUpdate(schemaName, tableName, "START WITH", startExpr, nextExpr)
			return nil, true, nil
		}
		if nextExpr == "" {
			nextUnixSeconds, err := expression.MaterializedScheduleTimeToUnixSeconds(startAt)
			return nextUnixSeconds, true, errors.Trace(err)
		}

		goNow, err := nowTime.GoTime(time.UTC)
		if err != nil {
			return nil, false, errors.Trace(err)
		}
		nearNowThreshold := types.NewTime(types.FromGoTime(goNow.Add(10*time.Second)), nowTime.Type(), nowTime.Fsp())
		if startAt.Compare(nearNowThreshold) < 0 {
			nextAt, err := expression.EvalMaterializedScheduleExpr(ddlSess.Session(), nextExpr, scheduleSQLMode)
			if err != nil {
				return nil, false, errors.Trace(err)
			}
			if nextAt == nil {
				logNullUpdate(schemaName, tableName, "NEXT", startExpr, nextExpr)
				return nil, true, nil
			}
			nextUnixSeconds, err := expression.MaterializedScheduleTimeToUnixSeconds(nextAt)
			return nextUnixSeconds, true, errors.Trace(err)
		}
		nextUnixSeconds, err := expression.MaterializedScheduleTimeToUnixSeconds(startAt)
		return nextUnixSeconds, true, errors.Trace(err)
	}

	if nextExpr != "" {
		nextAt, err := expression.EvalMaterializedScheduleExpr(ddlSess.Session(), nextExpr, scheduleSQLMode)
		if err != nil {
			return nil, false, errors.Trace(err)
		}
		if nextAt == nil {
			logNullUpdate(schemaName, tableName, "NEXT", startExpr, nextExpr)
			return nil, true, nil
		}
		nextUnixSeconds, err := expression.MaterializedScheduleTimeToUnixSeconds(nextAt)
		return nextUnixSeconds, true, errors.Trace(err)
	}
	return
}

func logCreateMaterializedViewNextUnixSecondsUpdateNull(
	mviewSchemaName string,
	mvTableName string,
	nullExprClause string,
	startExpr string,
	nextExpr string,
) {
	if strings.TrimSpace(nextExpr) != "" {
		logutil.DDLLogger().Error(
			"create materialized view: automatic refresh schedule disabled because schedule expression evaluated to NULL, updating NEXT_REFRESH_UNIX_SECONDS to NULL",
			zap.String("schemaName", mviewSchemaName),
			zap.String("tableName", mvTableName),
			zap.String("nullExprClause", nullExprClause),
			zap.String("refreshStartWith", startExpr),
			zap.String("refreshNext", nextExpr),
		)
		return
	}
	logutil.DDLLogger().Warn(
		"create materialized view: schedule expression evaluated to NULL, updating NEXT_REFRESH_UNIX_SECONDS to NULL",
		zap.String("schemaName", mviewSchemaName),
		zap.String("tableName", mvTableName),
		zap.String("nullExprClause", nullExprClause),
		zap.String("refreshStartWith", startExpr),
		zap.String("refreshNext", nextExpr),
	)
}

func logCreateMaterializedViewLogNextUnixSecondsUpdateNull(
	mlogSchemaName string,
	mlogTableName string,
	nullExprClause string,
	startExpr string,
	nextExpr string,
) {
	if strings.TrimSpace(nextExpr) != "" {
		logutil.DDLLogger().Error(
			"create materialized view log: automatic purge schedule disabled because schedule expression evaluated to NULL, updating NEXT_PURGE_UNIX_SECONDS to NULL",
			zap.String("schemaName", mlogSchemaName),
			zap.String("tableName", mlogTableName),
			zap.String("nullExprClause", nullExprClause),
			zap.String("purgeStartWith", startExpr),
			zap.String("purgeNext", nextExpr),
		)
		return
	}
	logutil.DDLLogger().Warn(
		"create materialized view log: purge schedule expression evaluated to NULL, updating NEXT_PURGE_UNIX_SECONDS to NULL",
		zap.String("schemaName", mlogSchemaName),
		zap.String("tableName", mlogTableName),
		zap.String("nullExprClause", nullExprClause),
		zap.String("purgeStartWith", startExpr),
		zap.String("purgeNext", nextExpr),
	)
}

func loadCreateMaterializedViewScheduleNow(ctx context.Context, ddlSess *sess.Session) (types.Time, error) {
	rows, err := ddlSess.Execute(ctx, "SELECT NOW(6)", "mview-refresh-info-next-time-now")
	if err != nil {
		return types.ZeroTime, errors.Trace(err)
	}
	if len(rows) != 1 || rows[0].IsNull(0) {
		return types.ZeroTime, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: failed to evaluate refresh schedule expression")
	}
	return rows[0].GetTime(0), nil
}

func deriveCreateMaterializedViewNextUnixSeconds(
	ctx context.Context,
	ddlSess *sess.Session,
	mviewSchemaName string,
	mvTableName string,
	mviewInfo *model.MaterializedViewInfo,
) (*int64, bool, error) {
	if mviewInfo == nil {
		return nil, false, nil
	}
	return deriveMaterializedScheduleNextUnixSecondsForDDL(ctx, ddlSess, mviewSchemaName, mvTableName, mviewInfo.RefreshStartWith, mviewInfo.RefreshNext, mviewInfo.RefreshScheduleSQLMode, logCreateMaterializedViewNextUnixSecondsUpdateNull)
}

func deriveCreateMaterializedViewLogNextUnixSeconds(
	ctx context.Context,
	ddlSess *sess.Session,
	mlogSchemaName string,
	mlogTableName string,
	mlogInfo *model.MaterializedViewLogInfo,
) (*int64, bool, error) {
	if mlogInfo == nil {
		return nil, false, nil
	}
	return deriveMaterializedScheduleNextUnixSecondsForDDL(ctx, ddlSess, mlogSchemaName, mlogTableName, mlogInfo.PurgeStartWith, mlogInfo.PurgeNext, mlogInfo.PurgeScheduleSQLMode, logCreateMaterializedViewLogNextUnixSecondsUpdateNull)
}
