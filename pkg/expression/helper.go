// Copyright 2016 PingCAP, Inc.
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

package expression

import (
	"context"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/errctx"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/types"
	driver "github.com/pingcap/tidb/pkg/types/parser_driver"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/generatedexpr"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/pingcap/tidb/pkg/util/timeutil"
	"go.uber.org/zap"
)

func boolToInt64(v bool) int64 {
	if v {
		return 1
	}
	return 0
}

// MaterializedScheduleTimeToUnixSeconds converts a materialized schedule time
// interpreted in UTC to Unix seconds for persisting in internal MV system tables.
func MaterializedScheduleTimeToUnixSeconds(t *types.Time) (*int64, error) {
	if t == nil {
		return nil, nil
	}
	goTime, err := t.GoTime(time.UTC)
	if err != nil {
		return nil, errors.Trace(err)
	}
	unixSeconds := goTime.Unix()
	return &unixSeconds, nil
}

// MaterializedScheduleTypeFlagsWithSQLMode derives the type conversion flags
// used to build and evaluate materialized view schedule expressions.
func MaterializedScheduleTypeFlagsWithSQLMode(mode mysql.SQLMode) types.Flags {
	return types.StrictFlags.
		WithTruncateAsWarning(!mode.HasStrictMode()).
		WithIgnoreInvalidDateErr(mode.HasAllowInvalidDatesMode()).
		WithIgnoreZeroInDate(!mode.HasStrictMode() || mode.HasAllowInvalidDatesMode()).
		WithCastTimeToYearThroughConcat(true)
}

// MaterializedScheduleErrLevelsWithSQLMode derives the error levels used to
// build and evaluate materialized view schedule expressions.
func MaterializedScheduleErrLevelsWithSQLMode(mode mysql.SQLMode) errctx.LevelMap {
	return errctx.LevelMap{
		errctx.ErrGroupTruncate:  errctx.ResolveErrLevel(false, !mode.HasStrictMode()),
		errctx.ErrGroupBadNull:   errctx.ResolveErrLevel(false, !mode.HasStrictMode()),
		errctx.ErrGroupNoDefault: errctx.ResolveErrLevel(false, !mode.HasStrictMode()),
		errctx.ErrGroupDividedByZero: errctx.ResolveErrLevel(
			!mode.HasErrorForDivisionByZeroMode(),
			!mode.HasStrictMode(),
		),
	}
}

// SetMaterializedScheduleEvalSession configures a session for evaluating a
// materialized view schedule expression and returns a function that restores
// the session state.
func SetMaterializedScheduleEvalSession(
	sctx sessionctx.Context,
	sqlMode mysql.SQLMode,
) func() {
	sessVars := sctx.GetSessionVars() //nolint:forbidigo
	originalSQLMode := sessVars.SQLMode
	originalNoBackslashEscaped := sessVars.HasStatusFlag(mysql.ServerStatusNoBackslashEscaped)
	originalTypeFlags := sessVars.StmtCtx.TypeFlags()
	originalErrLevels := sessVars.StmtCtx.ErrLevels()
	originalTimeZone := sessVars.TimeZone
	originalStmtTimeZone := sessVars.StmtCtx.TimeZone()

	sessVars.SQLMode = sqlMode
	// SQLMode is assigned directly below instead of through SetSystemVar, so keep
	// the corresponding server status flag synchronized for this evaluation.
	sessVars.SetStatusFlag(mysql.ServerStatusNoBackslashEscaped, sqlMode.HasNoBackslashEscapesMode())
	sessVars.StmtCtx.SetTypeFlags(MaterializedScheduleTypeFlagsWithSQLMode(sqlMode))
	sessVars.StmtCtx.SetErrLevels(MaterializedScheduleErrLevelsWithSQLMode(sqlMode))
	sessVars.TimeZone = time.UTC
	sessVars.StmtCtx.SetTimeZone(time.UTC)

	return func() {
		sessVars.SQLMode = originalSQLMode
		sessVars.SetStatusFlag(mysql.ServerStatusNoBackslashEscaped, originalNoBackslashEscaped)
		sessVars.StmtCtx.SetTypeFlags(originalTypeFlags)
		sessVars.StmtCtx.SetErrLevels(originalErrLevels)
		sessVars.TimeZone = originalTimeZone
		if originalStmtTimeZone != nil {
			sessVars.StmtCtx.SetTimeZone(originalStmtTimeZone)
		} else {
			sessVars.StmtCtx.SetTimeZone(sessVars.Location())
		}
	}
}

// EvalMaterializedScheduleExpr parses and evaluates a persisted materialized
// view schedule expression. The caller must configure evalSctx with the
// schedule's SQL mode, conversion flags, error levels, and UTC timezone first.
func EvalMaterializedScheduleExpr(
	evalSctx sessionctx.Context,
	exprSQL string,
	scheduleSQLMode mysql.SQLMode,
) (*types.Time, error) {
	if evalSctx == nil {
		return nil, errors.New("materialized schedule eval session is unavailable")
	}
	exprNode, err := generatedexpr.ParseExpressionWithSQLMode(exprSQL, scheduleSQLMode)
	if err != nil {
		return nil, errors.Trace(err)
	}
	builtExpr, err := BuildSimpleExpr(evalSctx.GetExprCtx(), exprNode)
	if err != nil {
		return nil, errors.Trace(err)
	}
	v, err := builtExpr.Eval(evalSctx.GetExprCtx().GetEvalCtx(), chunk.Row{})
	if err != nil {
		return nil, errors.Trace(err)
	}
	if v.IsNull() {
		return nil, nil
	}
	if v.Kind() != types.KindMysqlTime {
		return nil, errors.Errorf(
			"materialized schedule expression evaluated to %s, expected DATE/DATETIME/TIMESTAMP",
			types.KindStr(v.Kind()),
		)
	}
	t := v.GetMysqlTime()
	if tp := t.Type(); tp != mysql.TypeDate && tp != mysql.TypeDatetime && tp != mysql.TypeTimestamp {
		return nil, errors.Errorf(
			"materialized schedule expression evaluated to %s, expected DATE/DATETIME/TIMESTAMP",
			types.TypeStr(tp),
		)
	}
	return &t, nil
}

// DeriveMaterializedScheduleNextTime evaluates a runtime NEXT expression with
// the SQL mode persisted in MV/MLog metadata and UTC as its timezone.
func DeriveMaterializedScheduleNextTime(
	kctx context.Context,
	evalSctx sessionctx.Context,
	nextExpr string,
	scheduleSQLMode mysql.SQLMode,
) (*types.Time, bool, error) {
	next, _, err := EvalMaterializedScheduleNextWithNow(kctx, evalSctx, nextExpr, scheduleSQLMode)
	return next, err == nil, err
}

// EvalMaterializedScheduleNextWithNow returns NEXT and the UTC statement time
// used to evaluate it. An empty NEXT clears the schedule without evaluating NOW.
func EvalMaterializedScheduleNextWithNow(
	kctx context.Context,
	evalSctx sessionctx.Context,
	nextExpr string,
	scheduleSQLMode mysql.SQLMode,
) (next *types.Time, now types.Time, err error) {
	if evalSctx == nil {
		return nil, types.ZeroTime, errors.New("runtime materialized schedule eval session is unavailable")
	}
	nextExpr = strings.TrimSpace(nextExpr)
	if nextExpr == "" {
		return nil, types.ZeroTime, nil
	}

	restore := SetMaterializedScheduleEvalSession(evalSctx, scheduleSQLMode)
	defer restore()

	// Execute a separate statement to refresh the statement timestamp cache.
	// Schedule expressions can contain NOW(), which must use the current
	// evaluation time instead of a timestamp left in the pooled session.
	rows, err := sqlexec.ExecSQL(kctx, evalSctx.GetSQLExecutor(), "SELECT NOW(6)")
	if err != nil {
		return nil, types.ZeroTime, errors.Trace(err)
	}
	if len(rows) != 1 || rows[0].IsNull(0) {
		return nil, types.ZeroTime, errors.New("failed to read materialized schedule evaluation time")
	}
	now = rows[0].GetTime(0)
	next, err = EvalMaterializedScheduleExpr(evalSctx, nextExpr, scheduleSQLMode)
	return next, now, errors.Trace(err)
}

// IsValidCurrentTimestampExpr returns true if exprNode is a valid CurrentTimestamp expression.
// Here `valid` means it is consistent with the given fieldType's decimal.
func IsValidCurrentTimestampExpr(exprNode ast.ExprNode, fieldType *types.FieldType) bool {
	fn, isFuncCall := exprNode.(*ast.FuncCallExpr)
	if !isFuncCall || fn.FnName.L != ast.CurrentTimestamp {
		return false
	}

	containsArg := len(fn.Args) > 0
	// Fsp represents fractional seconds precision.
	containsFsp := fieldType != nil && fieldType.GetDecimal() > 0
	var isConsistent bool
	if containsArg {
		v, ok := fn.Args[0].(*driver.ValueExpr)
		isConsistent = ok && fieldType != nil && v.Datum.GetInt64() == int64(fieldType.GetDecimal())
	}

	return (containsArg && isConsistent) || (!containsArg && !containsFsp)
}

// GetTimeCurrentTimestamp is used for generating a timestamp for some special cases: cast null value to timestamp type with not null flag.
func GetTimeCurrentTimestamp(ctx EvalContext, tp byte, fsp int) (d types.Datum, err error) {
	var t types.Time
	t, err = getTimeCurrentTimeStamp(ctx, tp, fsp)
	if err != nil {
		return d, err
	}
	d.SetMysqlTime(t)
	return d, nil
}

func getTimeCurrentTimeStamp(ctx EvalContext, tp byte, fsp int) (t types.Time, err error) {
	value := types.NewTime(types.ZeroCoreTime, tp, fsp)
	defaultTime, err := getStmtTimestamp(ctx)
	if err != nil {
		return value, err
	}
	value.SetCoreTime(types.FromGoTime(defaultTime.Truncate(time.Duration(math.Pow10(9-fsp)) * time.Nanosecond)))
	if tp == mysql.TypeTimestamp || tp == mysql.TypeDatetime || tp == mysql.TypeDate {
		err = value.ConvertTimeZone(defaultTime.Location(), ctx.Location())
		if err != nil {
			return value, err
		}
	}
	return value, nil
}

// GetTimeValue gets the time value with type tp.
func GetTimeValue(ctx BuildContext, v any, tp byte, fsp int, explicitTz *time.Location) (d types.Datum, err error) {
	var value types.Time
	tc := ctx.GetEvalCtx().TypeCtx()
	if explicitTz != nil {
		tc = tc.WithLocation(explicitTz)
	}

	switch x := v.(type) {
	case string:
		lowerX := strings.ToLower(x)
		switch lowerX {
		case ast.CurrentTimestamp:
			if value, err = getTimeCurrentTimeStamp(ctx.GetEvalCtx(), tp, fsp); err != nil {
				return d, err
			}
		case ast.CurrentDate:
			if value, err = getTimeCurrentTimeStamp(ctx.GetEvalCtx(), tp, fsp); err != nil {
				return d, err
			}
			yy, mm, dd := value.Year(), value.Month(), value.Day()
			truncated := types.FromDate(yy, mm, dd, 0, 0, 0, 0)
			value.SetCoreTime(truncated)
		case types.ZeroDatetimeStr:
			value, err = types.ParseTimeFromNum(tc, 0, tp, fsp)
			terror.Log(err)
		default:
			value, err = types.ParseTime(tc, x, tp, fsp)
			if err != nil {
				return d, err
			}
		}
	case *driver.ValueExpr:
		switch x.Kind() {
		case types.KindString:
			value, err = types.ParseTime(tc, x.GetString(), tp, fsp)
			if err != nil {
				return d, err
			}
		case types.KindInt64:
			value, err = types.ParseTimeFromNum(tc, x.GetInt64(), tp, fsp)
			if err != nil {
				return d, err
			}
		case types.KindNull:
			return d, nil
		default:
			return d, errDefaultValue
		}
	case *ast.FuncCallExpr:
		if x.FnName.L == ast.CurrentTimestamp || x.FnName.L == ast.CurrentDate {
			d.SetString(strings.ToUpper(x.FnName.L), mysql.DefaultCollationName)
			return d, nil
		}
		return d, errDefaultValue
	case *ast.UnaryOperationExpr:
		// support some expression, like `-1`
		v, err := EvalSimpleAst(ctx, x)
		if err != nil {
			return d, err
		}
		ft := types.NewFieldType(mysql.TypeLonglong)
		xval, err := v.ConvertTo(tc, ft)
		if err != nil {
			return d, err
		}

		value, err = types.ParseTimeFromNum(tc, xval.GetInt64(), tp, fsp)
		if err != nil {
			return d, err
		}
	default:
		return d, nil
	}
	d.SetMysqlTime(value)
	return d, nil
}

// randomNowLocationForTest is only used for test
var randomNowLocationForTest *time.Location
var randomNowLocationForTestOnce sync.Once

func pickRandomLocationForTest() *time.Location {
	randomNowLocationForTestOnce.Do(func() {
		names := []string{
			"",
			"UTC",
			"Asia/Shanghai",
			"America/Los_Angeles",
			"Asia/Tokyo",
			"Europe/Berlin",
		}
		name := names[int(time.Now().UnixMilli())%len(names)]
		loc := time.Local
		if name != "" {
			var err error
			loc, err = timeutil.LoadLocation(name)
			terror.MustNil(err)
		}
		randomNowLocationForTest = loc
		logutil.BgLogger().Info(
			"set random timezone for getStmtTimestamp",
			zap.String("timezone", loc.String()),
		)
	})
	return randomNowLocationForTest
}

// if timestamp session variable set, use session variable as current time, otherwise use cached time
// during one sql statement, the "current_time" should be the same
func getStmtTimestamp(ctx EvalContext) (now time.Time, err error) {
	if intest.InTest {
		// When in a test, return the now with random location to make sure all outside code will
		// respect the location of return value `now` instead of having a strong assumption what its location is.
		defer func() {
			now = now.In(pickRandomLocationForTest())
		}()
	}

	failpoint.Inject("injectNow", func(val failpoint.Value) {
		v := time.Unix(int64(val.(int)), 0)
		failpoint.Return(v, nil)
	})
	return ctx.CurrentTime()
}
