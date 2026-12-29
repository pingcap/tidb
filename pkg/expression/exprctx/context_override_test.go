// Copyright 2024 PingCAP, Inc.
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

package exprctx_test

import (
	"errors"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/errctx"
	"github.com/pingcap/tidb/pkg/expression/exprctx"
	"github.com/pingcap/tidb/pkg/expression/expropt"
	"github.com/pingcap/tidb/pkg/expression/exprstatic"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	contextutil "github.com/pingcap/tidb/pkg/util/context"
	"github.com/stretchr/testify/require"
)

func TestCtxWithWarnHandler(t *testing.T) {
	isOwner := false
	evalCtx := exprstatic.NewEvalContext(
		exprstatic.WithSQLMode(mysql.ModeNoZeroDate),
		exprstatic.WithTypeFlags(types.DefaultStmtFlags.WithTruncateAsWarning(true)),
		exprstatic.WithErrLevelMap(errctx.LevelMap{errctx.ErrGroupTruncate: errctx.LevelWarn}),
		exprstatic.WithLocation(time.FixedZone("tz1", 7200)),
		exprstatic.WithCurrentDB("test"),
		exprstatic.WithOptionalProperty(expropt.DDLOwnerInfoProvider(func() bool { return isOwner })),
	)
	ctx := exprstatic.NewExprContext(exprstatic.WithEvalCtx(evalCtx), exprstatic.WithConnectionID(1234))
	warning, note := errors.New("existing warning"), errors.New("existing note")
	evalCtx.AppendWarning(warning)
	evalCtx.AppendNote(note)
	originalWarnings := evalCtx.CopyWarnings(nil)
	tc, ec := evalCtx.TypeCtx(), evalCtx.ErrCtx()

	handler := contextutil.NewStaticWarnHandler(0)
	newCtx := exprctx.CtxWithWarnHandler(ctx, handler)
	newEvalCtx := newCtx.GetEvalCtx()
	newTypeCtx, newErrCtx := newEvalCtx.TypeCtx(), newEvalCtx.ErrCtx()
	require.Zero(t, newEvalCtx.WarningCount())
	require.Equal(t, tc.Flags(), newTypeCtx.Flags())
	require.Same(t, tc.Location(), newTypeCtx.Location())
	require.Equal(t, ec.LevelMap(), newErrCtx.LevelMap())
	require.Equal(t, evalCtx.SQLMode(), newEvalCtx.SQLMode())
	require.Equal(t, evalCtx.CurrentDB(), newEvalCtx.CurrentDB())
	require.Equal(t, ctx.ConnectionID(), newCtx.ConnectionID())
	require.Equal(t, evalCtx.GetOptionalPropSet(), newEvalCtx.GetOptionalPropSet())
	provider, ok := newEvalCtx.GetOptionalPropProvider(exprctx.OptPropDDLOwnerInfo)
	require.True(t, ok)
	isOwner = true
	require.True(t, provider.(expropt.DDLOwnerInfoProvider)())

	newEvalCtx.AppendWarning(warning)
	newEvalCtx.AppendNote(note)
	newTypeCtx.AppendWarning(warning)
	require.NoError(t, newErrCtx.HandleError(types.ErrTruncatedWrongVal))
	newErrCtx.AppendNote(note)
	require.ErrorIs(t, newErrCtx.HandleError(types.ErrDivByZero), types.ErrDivByZero)
	require.Equal(t, 5, newEvalCtx.WarningCount())
	require.Equal(t, []contextutil.SQLWarn{
		{Level: contextutil.WarnLevelWarning, Err: warning},
		{Level: contextutil.WarnLevelNote, Err: note},
		{Level: contextutil.WarnLevelWarning, Err: warning},
		{Level: contextutil.WarnLevelWarning, Err: types.ErrTruncatedWrongVal},
		{Level: contextutil.WarnLevelNote, Err: note},
	}, newEvalCtx.CopyWarnings(nil))
	require.Equal(t, newEvalCtx.CopyWarnings(nil), handler.CopyWarnings(nil))
	require.Equal(t, originalWarnings, evalCtx.CopyWarnings(nil))
	require.Equal(t, tc, evalCtx.TypeCtx())
	require.Equal(t, ec, evalCtx.ErrCtx())
}

func TestCtxWithHandleTruncateErrLevel(t *testing.T) {
	for _, level := range []errctx.Level{errctx.LevelWarn, errctx.LevelIgnore, errctx.LevelError} {
		originalLevelMap := errctx.LevelMap{errctx.ErrGroupDividedByZero: errctx.LevelError}
		expectedLevelMap := originalLevelMap
		expectedLevelMap[errctx.ErrGroupTruncate] = level

		originalFlags := types.DefaultStmtFlags
		originalLoc := time.FixedZone("tz1", 3600*2)
		var expectedFlags types.Flags
		switch level {
		case errctx.LevelError:
			originalFlags = originalFlags.WithTruncateAsWarning(true)
			originalLevelMap[errctx.ErrGroupTruncate] = errctx.LevelWarn
			expectedFlags = originalFlags.WithTruncateAsWarning(false)
		case errctx.LevelWarn:
			expectedFlags = originalFlags.WithTruncateAsWarning(true)
		case errctx.LevelIgnore:
			expectedFlags = originalFlags.WithIgnoreTruncateErr(true)
		default:
			require.FailNow(t, "unexpected level")
		}

		evalCtx := exprstatic.NewEvalContext(
			exprstatic.WithTypeFlags(originalFlags),
			exprstatic.WithLocation(originalLoc),
			exprstatic.WithErrLevelMap(errctx.LevelMap{errctx.ErrGroupTruncate: level}),
		)

		tc, ec := evalCtx.TypeCtx(), evalCtx.ErrCtx()
		ctx := exprstatic.NewExprContext(
			exprstatic.WithEvalCtx(evalCtx),
			exprstatic.WithConnectionID(1234),
		)

		// override should take effect
		newCtx := exprctx.CtxWithHandleTruncateErrLevel(ctx, level)
		newEvalCtx := newCtx.GetEvalCtx()
		newTypeCtx, newErrCtx := newEvalCtx.TypeCtx(), newEvalCtx.ErrCtx()
		require.Equal(t, expectedFlags, newTypeCtx.Flags())
		require.Equal(t, expectedLevelMap, newErrCtx.LevelMap())

		// other fields should not change
		require.Equal(t, originalLoc, newTypeCtx.Location())
		require.Equal(t, originalLoc, newEvalCtx.Location())
		require.Equal(t, uint64(1234), newCtx.ConnectionID())

		// old ctx should not change
		require.Same(t, evalCtx, ctx.GetEvalCtx())
		require.Equal(t, tc, evalCtx.TypeCtx())
		require.Equal(t, ec, evalCtx.ErrCtx())
		require.Same(t, originalLoc, evalCtx.Location())
		require.Equal(t, uint64(1234), ctx.ConnectionID())

		// not create new ctx case
		newCtx2 := exprctx.CtxWithHandleTruncateErrLevel(newCtx, level)
		require.Same(t, newCtx, newCtx2)
	}
}
