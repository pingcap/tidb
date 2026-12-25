// Copyright 2019 PingCAP, Inc.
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

package stmtctx_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/errctx"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	contextutil "github.com/pingcap/tidb/pkg/util/context"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	"github.com/pingcap/tidb/pkg/util/hint"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/util"
)

func TestCopTasksDetails(t *testing.T) {
	ctx := stmtctx.NewStmtCtx()
	backoffs := []string{"tikvRPC", "pdRPC", "regionMiss"}
	for i := range 100 {
		d := &execdetails.CopExecDetails{
			CalleeAddress: fmt.Sprintf("%v", i+1),
			BackoffSleep:  make(map[string]time.Duration),
			BackoffTimes:  make(map[string]int),
			TimeDetail: util.TimeDetail{
				ProcessTime: time.Second * time.Duration(i+1),
				WaitTime:    time.Millisecond * time.Duration(i+1),
			},
		}
		for _, backoff := range backoffs {
			d.BackoffSleep[backoff] = time.Millisecond * 100 * time.Duration(i+1)
			d.BackoffTimes[backoff] = i + 1
		}
		ctx.MergeCopExecDetails(d, 0)
	}
	d := ctx.CopTasksDetails()
	require.Equal(t, 100, d.NumCopTasks)
	require.Equal(t, time.Second*101/2, d.ProcessTimeStats.AvgTime)
	require.Equal(t, time.Second*101/2*100, d.ProcessTimeStats.TotTime)
	require.Equal(t, time.Second*91, d.ProcessTimeStats.P90Time)
	require.Equal(t, time.Second*100, d.ProcessTimeStats.MaxTime)
	require.Equal(t, "100", d.ProcessTimeStats.MaxAddress)
	require.Equal(t, time.Millisecond*101/2, d.WaitTimeStats.AvgTime)
	require.Equal(t, time.Millisecond*101/2*100, d.WaitTimeStats.TotTime)
	require.Equal(t, time.Millisecond*91, d.WaitTimeStats.P90Time)
	require.Equal(t, time.Millisecond*100, d.WaitTimeStats.MaxTime)
	require.Equal(t, "100", d.WaitTimeStats.MaxAddress)
	fields := d.ToZapFields()
	require.Equal(t, 9, len(fields))
	for _, backoff := range backoffs {
		require.Equal(t, "100", d.BackoffTimeStatsMap[backoff].MaxAddress)
		require.Equal(t, 100*time.Millisecond*100, d.BackoffTimeStatsMap[backoff].MaxTime)
		require.Equal(t, time.Millisecond*100*91, d.BackoffTimeStatsMap[backoff].P90Time)
		require.Equal(t, time.Millisecond*100*101/2, d.BackoffTimeStatsMap[backoff].AvgTime)
		require.Equal(t, 101*50, d.TotBackoffTimes[backoff])
		require.Equal(t, 101*50*100*time.Millisecond, d.BackoffTimeStatsMap[backoff].TotTime)
	}
}

func TestStatementContextPushDownFLags(t *testing.T) {
	newStmtCtx := func(fn func(*stmtctx.StatementContext)) *stmtctx.StatementContext {
		sc := stmtctx.NewStmtCtx()
		sc.SetErrLevels(errctx.LevelMap{})
		fn(sc)
		return sc
	}

	testCases := []struct {
		in  *stmtctx.StatementContext
		out uint64
	}{
		{newStmtCtx(func(sc *stmtctx.StatementContext) { sc.InInsertStmt = true }), 8},
		{newStmtCtx(func(sc *stmtctx.StatementContext) { sc.InUpdateStmt = true }), 16},
		{newStmtCtx(func(sc *stmtctx.StatementContext) { sc.InDeleteStmt = true }), 16},
		{newStmtCtx(func(sc *stmtctx.StatementContext) { sc.InSelectStmt = true }), 32},
		{newStmtCtx(func(sc *stmtctx.StatementContext) { sc.SetTypeFlags(sc.TypeFlags().WithIgnoreTruncateErr(true)) }), 1},
		{newStmtCtx(func(sc *stmtctx.StatementContext) { sc.SetTypeFlags(sc.TypeFlags().WithTruncateAsWarning(true)) }), 66},
		{newStmtCtx(func(sc *stmtctx.StatementContext) { sc.SetTypeFlags(sc.TypeFlags().WithIgnoreZeroInDate(true)) }), 128},
		{newStmtCtx(func(sc *stmtctx.StatementContext) {
			var levels errctx.LevelMap
			levels[errctx.ErrGroupDividedByZero] = errctx.LevelWarn
			sc.SetErrLevels(levels)
		}), 256},
		{newStmtCtx(func(sc *stmtctx.StatementContext) { sc.InLoadDataStmt = true }), 1024},
		{newStmtCtx(func(sc *stmtctx.StatementContext) {
			sc.InSelectStmt = true
			sc.SetTypeFlags(sc.TypeFlags().WithTruncateAsWarning(true))
		}), 98},
		{newStmtCtx(func(sc *stmtctx.StatementContext) {
			var levels errctx.LevelMap
			levels[errctx.ErrGroupDividedByZero] = errctx.LevelWarn
			sc.SetErrLevels(levels)
			sc.SetTypeFlags(sc.TypeFlags().WithIgnoreTruncateErr(true))
		}), 257},
		{newStmtCtx(func(sc *stmtctx.StatementContext) {
			sc.InUpdateStmt = true
			sc.SetTypeFlags(sc.TypeFlags().WithIgnoreZeroInDate(true))
			sc.InLoadDataStmt = true
		}), 1168},
		{newStmtCtx(func(sc *stmtctx.StatementContext) {
			sc.EnableTiKVShortCircuitExpression = true
		}), model.FlagEnableTiKVShortCircuitExpression},
	}
	for _, tt := range testCases {
		got := tt.in.PushDownFlags()
		require.Equal(t, tt.out, got)
	}

	sc := stmtctx.NewStmtCtx()
	sc.EnableTiKVShortCircuitExpression = true
	sc.InitFromPBFlagAndTz(0, time.UTC)
	require.False(t, sc.EnableTiKVShortCircuitExpression)
	sc.InitFromPBFlagAndTz(model.FlagEnableTiKVShortCircuitExpression, time.UTC)
	require.True(t, sc.EnableTiKVShortCircuitExpression)
}

func TestWeakConsistencyRead(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(id int primary key, c int, c1 int, unique index i(c))")

	execAndCheck := func(sql string, rows [][]any, isolationLevel kv.IsoLevel) {
		ctx := context.WithValue(context.Background(), "CheckSelectRequestHook", func(req *kv.Request) {
			require.Equal(t, req.IsolationLevel, isolationLevel)
		})
		rss, err := tk.Session().Execute(ctx, sql)
		require.Nil(t, err)
		for _, rs := range rss {
			rs.Close()
		}
		if rows != nil {
			tk.MustQuery(sql).Check(rows)
		}
		lastWeakConsistency := tk.Session().GetSessionVars().StmtCtx.WeakConsistency
		require.Equal(t, lastWeakConsistency, isolationLevel == kv.RC)
	}

	// strict
	execAndCheck("insert into t values(1, 1, 1)", nil, kv.SI)
	execAndCheck("select * from t", testkit.Rows("1 1 1"), kv.SI)
	tk.MustExec("prepare s from 'select * from t'")
	tk.MustExec("prepare u from 'update t set c1 = id + 1'")
	execAndCheck("execute s", testkit.Rows("1 1 1"), kv.SI)
	execAndCheck("execute u", nil, kv.SI)
	execAndCheck("admin check table t", nil, kv.SI)
	// weak
	tk.MustExec("set tidb_read_consistency = weak")
	execAndCheck("insert into t values(2, 2, 2)", nil, kv.SI)
	execAndCheck("select * from t", testkit.Rows("1 1 2", "2 2 2"), kv.RC)
	execAndCheck("execute s", testkit.Rows("1 1 2", "2 2 2"), kv.RC)
	execAndCheck("execute u", nil, kv.SI)
	// non-read-only queries should be strict
	execAndCheck("admin check table t", nil, kv.SI)
	execAndCheck("update t set c = c + 1 where id = 2", nil, kv.SI)
	execAndCheck("delete from t where id = 2", nil, kv.SI)
	// in-transaction queries should be strict
	tk.MustExec("begin")
	execAndCheck("select * from t", testkit.Rows("1 1 2"), kv.SI)
	execAndCheck("execute s", testkit.Rows("1 1 2"), kv.SI)
	tk.MustExec("rollback")
}

func TestMarshalSQLWarn(t *testing.T) {
	warns := []contextutil.SQLWarn{
		{
			Level: contextutil.WarnLevelError,
			Err:   errors.New("any error"),
		},
		{
			Level: contextutil.WarnLevelError,
			Err:   errors.Trace(errors.New("any error")),
		},
		{
			Level: contextutil.WarnLevelWarning,
			Err:   variable.ErrUnknownSystemVar.GenWithStackByArgs("unknown"),
		},
		{
			Level: contextutil.WarnLevelWarning,
			Err:   errors.Trace(variable.ErrUnknownSystemVar.GenWithStackByArgs("unknown")),
		},
	}

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	// First query can trigger loading global variables, which produces warnings.
	tk.MustQuery("select 1")
	tk.Session().GetSessionVars().StmtCtx.SetWarnings(warns)
	rows := tk.MustQuery("show warnings").Rows()
	require.Equal(t, len(warns), len(rows))

	// The unmarshalled result doesn't need to be exactly the same with the original one.
	// We only need that the results of `show warnings` are the same.
	bytes, err := json.Marshal(warns)
	require.NoError(t, err)
	var newWarns []contextutil.SQLWarn
	err = json.Unmarshal(bytes, &newWarns)
	require.NoError(t, err)
	tk.Session().GetSessionVars().StmtCtx.SetWarnings(newWarns)
	tk.MustQuery("show warnings").Check(rows)
}

func TestLogicalPlanBuildStateRestore(t *testing.T) {
	sc := stmtctx.NewStmtCtx()
	sc.AppendWarning(errors.New("baseline warning"))
	sc.AppendExtraWarning(errors.New("baseline extra warning"))
	sc.Tables = []stmtctx.TableEntry{{DB: "test", Table: "t"}}
	sc.TableStats = map[int64]any{42: "baseline stats"}
	sc.LockTableIDs = map[int64]struct{}{1: {}}
	tblInfo := &model.TableInfo{ID: 42}
	sc.TblInfo2UnionScan = map[*model.TableInfo]bool{tblInfo: true}
	sc.UseDynamicPruneMode = true
	sc.ViewDepth = 2
	sc.ColRefFromUpdatePlan.Insert(7)
	sc.SetCacheType(contextutil.SessionNonPrepared)
	sc.EnablePlanCache()
	sc.IgnoreCalcFoundRows = false

	sc.MaskingPolicyChecks = []stmtctx.MaskingPolicyCheck{{PolicyID: 1, TableID: 42, ColumnID: 3}}
	state := sc.SaveLogicalPlanBuildState()

	sc.MaskingPolicyChecks[0].PolicyID = 2
	sc.AppendWarning(errors.New("candidate warning"))
	sc.AppendExtraWarning(errors.New("candidate extra warning"))
	sc.Tables = []stmtctx.TableEntry{{DB: "candidate", Table: "t2"}}
	sc.TableStats = map[int64]any{99: "candidate stats"}
	sc.LockTableIDs[2] = struct{}{}
	sc.TblInfo2UnionScan = map[*model.TableInfo]bool{{ID: 99}: false}
	sc.UseDynamicPruneMode = false
	sc.ViewDepth = 9
	sc.ColRefFromUpdatePlan.Insert(9)
	sc.SetSkipPlanCache("candidate reason")
	sc.IgnoreCalcFoundRows = true

	sc.RestoreLogicalPlanBuildState(state)

	require.Equal(t, int64(1), sc.MaskingPolicyChecks[0].PolicyID)
	warnings := sc.GetWarnings()
	require.Len(t, warnings, 1)
	require.Equal(t, "baseline warning", warnings[0].Err.Error())

	extraWarnings := sc.GetExtraWarnings()
	require.Len(t, extraWarnings, 1)
	require.Equal(t, "baseline extra warning", extraWarnings[0].Err.Error())

	require.Equal(t, []stmtctx.TableEntry{{DB: "test", Table: "t"}}, sc.Tables)
	require.Equal(t, map[int64]any{42: "baseline stats"}, sc.TableStats)
	require.Equal(t, map[int64]struct{}{1: {}}, sc.LockTableIDs)
	require.Equal(t, map[*model.TableInfo]bool{tblInfo: true}, sc.TblInfo2UnionScan)
	require.True(t, sc.UseDynamicPartitionPrune())
	require.Equal(t, int32(2), sc.ViewDepth)
	require.True(t, sc.ColRefFromUpdatePlan.Has(7))
	require.False(t, sc.ColRefFromUpdatePlan.Has(9))
	require.True(t, sc.UseCache())
	require.Empty(t, sc.PlanCacheUnqualified())
	require.False(t, sc.IgnoreCalcFoundRows)
}

func TestQBHintHandlerBuildState(t *testing.T) {
	handler := hint.NewQBHintHandler(nil)
	handler.QBNameToSelOffset = map[string]int{"qb_1": 1}
	handler.ViewQBNameToTable = map[string][]ast.HintTable{
		"view_qb": {{TableName: ast.NewCIStr("t")}},
	}
	handler.ViewQBNameToHints = map[string][]*ast.TableOptimizerHint{
		"view_qb": {{HintName: ast.NewCIStr("merge_join")}},
	}
	handler.Enter(&ast.SelectStmt{})
	handler.Enter(&ast.SelectStmt{})
	state := handler.NewBuildState()
	hints := handler.GetCurrentStmtHints([]*ast.TableOptimizerHint{
		{HintName: ast.NewCIStr("use_index"), QBName: ast.NewCIStr("qb_1")},
	}, 1, state)
	handler.MarkViewQBNameUsed("view_qb", state)

	require.Len(t, hints, 1)
	require.Equal(t, "use_index", hints[0].HintName.L)

	require.Equal(t, 2, handler.MaxSelectStmtOffset())
	require.Equal(t, map[string]int{"qb_1": 1}, handler.QBNameToSelOffset)
	require.Equal(t, map[string][]*ast.TableOptimizerHint{
		"view_qb": {{HintName: ast.NewCIStr("merge_join")}},
	}, handler.ViewQBNameToHints)
	require.Equal(t, map[string][]ast.HintTable{
		"view_qb": {{TableName: ast.NewCIStr("t")}},
	}, handler.ViewQBNameToTable)
	require.Equal(t, map[int][]*ast.TableOptimizerHint{
		1: {{HintName: ast.NewCIStr("use_index"), QBName: ast.NewCIStr("qb_1")}},
	}, state.QBOffsetToHints)
	require.Equal(t, map[string]struct{}{"view_qb": {}}, state.ViewQBNameUsed)

	t.Run("Skip Scan shares the query block hint map", func(t *testing.T) {
		target := ast.NewCIStr("sel_2")
		tableQB := ast.NewCIStr("sel_1")
		skip := &ast.TableOptimizerHint{HintName: ast.NewCIStr(hint.HintSkipScan), QBName: target, Tables: []ast.HintTable{
			{TableName: ast.NewCIStr("t"), QBName: tableQB},
		}, Indexes: []ast.CIStr{ast.NewCIStr("idx")}}
		noSkip := &ast.TableOptimizerHint{HintName: ast.NewCIStr(hint.HintNoSkipScan), QBName: target, Tables: []ast.HintTable{
			{TableName: ast.NewCIStr("t"), QBName: tableQB},
		}}
		useIndex := &ast.TableOptimizerHint{HintName: ast.NewCIStr(hint.HintUseIndex), QBName: target}
		source := &ast.SelectStmt{TableHints: []*ast.TableOptimizerHint{useIndex, skip, noSkip}}
		handler := hint.NewQBHintHandler(nil)
		ast.Walk(source, handler)
		ast.Walk(&ast.SelectStmt{}, handler)
		state := handler.NewBuildState()
		require.Empty(t, state.QBOffsetToHints)

		require.Empty(t, handler.GetCurrentStmtHints(source.TableHints, 1, state))
		require.Equal(t, source.TableHints, handler.GetCurrentStmtHints(nil, 2, state))
	})
}

func TestApproxRuntimeInfo(t *testing.T) {
	var n = rand.Intn(19000) + 1000
	var valRange = rand.Int31n(10000) + 1000
	backoffs := []string{"tikvRPC", "pdRPC", "regionMiss"}
	details := []*execdetails.CopExecDetails{}
	for i := range n {
		d := &execdetails.CopExecDetails{
			CalleeAddress: fmt.Sprintf("%v", i+1),
			BackoffSleep:  make(map[string]time.Duration),
			BackoffTimes:  make(map[string]int),
			TimeDetail: util.TimeDetail{
				ProcessTime: time.Second * time.Duration(rand.Int31n(valRange)),
				WaitTime:    time.Millisecond * time.Duration(rand.Int31n(valRange)),
			},
		}
		details = append(details, d)
		for _, backoff := range backoffs {
			d.BackoffSleep[backoff] = time.Millisecond * 100 * time.Duration(rand.Int31n(valRange))
			d.BackoffTimes[backoff] = rand.Intn(int(valRange))
		}
	}

	// Make CalleeAddress for each max value is deterministic.
	details[rand.Intn(n)].TimeDetail.ProcessTime = time.Second * time.Duration(valRange)
	details[rand.Intn(n)].TimeDetail.WaitTime = time.Millisecond * time.Duration(valRange)
	for _, backoff := range backoffs {
		details[rand.Intn(n)].BackoffSleep[backoff] = time.Millisecond * 100 * time.Duration(valRange)
	}

	ctx := stmtctx.NewStmtCtx()
	for i := range n {
		ctx.MergeCopExecDetails(details[i], 0)
	}
	d := ctx.CopTasksDetails()

	require.Equal(t, d.NumCopTasks, n)
	sort.Slice(details, func(i, j int) bool {
		return details[i].TimeDetail.ProcessTime.Nanoseconds() < details[j].TimeDetail.ProcessTime.Nanoseconds()
	})
	var timeSum time.Duration
	for _, detail := range details {
		timeSum += detail.TimeDetail.ProcessTime
	}
	require.Equal(t, d.ProcessTimeStats.TotTime, timeSum)
	require.Equal(t, d.ProcessTimeStats.AvgTime, timeSum/time.Duration(n))
	require.InEpsilon(t, d.ProcessTimeStats.P90Time.Nanoseconds(), details[n*9/10].TimeDetail.ProcessTime.Nanoseconds(), 0.05)
	require.Equal(t, d.ProcessTimeStats.MaxTime, details[n-1].TimeDetail.ProcessTime)
	require.Equal(t, d.ProcessTimeStats.MaxAddress, details[n-1].CalleeAddress)

	sort.Slice(details, func(i, j int) bool {
		return details[i].TimeDetail.WaitTime.Nanoseconds() < details[j].TimeDetail.WaitTime.Nanoseconds()
	})
	timeSum = 0
	for _, detail := range details {
		timeSum += detail.TimeDetail.WaitTime
	}
	require.Equal(t, d.WaitTimeStats.TotTime, timeSum)
	require.Equal(t, d.WaitTimeStats.AvgTime, timeSum/time.Duration(n))
	require.InEpsilon(t, d.WaitTimeStats.P90Time.Nanoseconds(), details[n*9/10].TimeDetail.WaitTime.Nanoseconds(), 0.05)
	require.Equal(t, d.WaitTimeStats.MaxTime, details[n-1].TimeDetail.WaitTime)
	require.Equal(t, d.WaitTimeStats.MaxAddress, details[n-1].CalleeAddress)

	fields := d.ToZapFields()
	require.Equal(t, 9, len(fields))
	for _, backoff := range backoffs {
		sort.Slice(details, func(i, j int) bool {
			return details[i].BackoffSleep[backoff].Nanoseconds() < details[j].BackoffSleep[backoff].Nanoseconds()
		})
		timeSum = 0
		var timesSum = 0
		for _, detail := range details {
			timeSum += detail.BackoffSleep[backoff]
			timesSum += detail.BackoffTimes[backoff]
		}
		backoffStats := d.BackoffTimeStatsMap[backoff]
		require.Equal(t, backoffStats.MaxAddress, details[n-1].CalleeAddress)
		require.Equal(t, backoffStats.MaxTime, details[n-1].BackoffSleep[backoff])
		require.InEpsilon(t, backoffStats.P90Time, details[n*9/10].BackoffSleep[backoff], 0.1)
		require.Equal(t, backoffStats.AvgTime, timeSum/time.Duration(n))

		require.Equal(t, d.TotBackoffTimes[backoff], timesSum)
		require.Equal(t, backoffStats.TotTime, timeSum)
	}
}

func TestStmtHintsClone(t *testing.T) {
	hints := hint.StmtHints{}
	value := reflect.ValueOf(&hints).Elem()
	for i := range value.NumField() {
		field := value.Field(i)
		switch field.Kind() {
		case reflect.Int, reflect.Int32, reflect.Int64:
			field.SetInt(1)
		case reflect.Uint, reflect.Uint32, reflect.Uint64:
			field.SetUint(1)
		case reflect.Uint8: // byte
			field.SetUint(1)
		case reflect.Bool:
			field.SetBool(true)
		case reflect.String:
			field.SetString("test")
		default:
		}
	}
	require.Equal(t, hints, *hints.Clone())
}

func TestNewStmtCtx(t *testing.T) {
	sc := stmtctx.NewStmtCtx()
	require.Equal(t, types.DefaultStmtFlags, sc.TypeFlags())
	require.Same(t, time.UTC, sc.TimeZone())
	require.Same(t, time.UTC, sc.TimeZone())
	var levels errctx.LevelMap
	levels[errctx.ErrGroupDividedByZero] = errctx.LevelWarn
	require.Equal(t, errctx.NewContextWithLevels(levels, sc.EvalWarnAppender()), sc.ErrCtx())
	sc.AppendWarning(errors.NewNoStackError("err1"))
	warnings := sc.GetWarnings()
	require.Equal(t, 1, len(warnings))
	require.Equal(t, contextutil.WarnLevelWarning, warnings[0].Level)
	require.Equal(t, "err1", warnings[0].Err.Error())

	tz := time.FixedZone("UTC+1", 2*60*60)
	sc = stmtctx.NewStmtCtxWithTimeZone(tz)
	require.Equal(t, types.DefaultStmtFlags, sc.TypeFlags())
	require.Same(t, tz, sc.TimeZone())
	require.Same(t, tz, sc.TimeZone())
	require.Equal(t, errctx.NewContextWithLevels(levels, sc.EvalWarnAppender()), sc.ErrCtx())
	sc.AppendWarning(errors.NewNoStackError("err2"))
	warnings = sc.GetWarnings()
	require.Equal(t, 1, len(warnings))
	require.Equal(t, contextutil.WarnLevelWarning, warnings[0].Level)
	require.Equal(t, "err2", warnings[0].Err.Error())
}

func TestSetStmtCtxTimeZone(t *testing.T) {
	sc := stmtctx.NewStmtCtx()
	require.Same(t, time.UTC, sc.TimeZone())
	tz := time.FixedZone("UTC+1", 2*60*60)
	sc.SetTimeZone(tz)
	require.Same(t, tz, sc.TimeZone())
}

func TestSetStmtCtxTypeFlags(t *testing.T) {
	sc := stmtctx.NewStmtCtx()
	require.Equal(t, types.DefaultStmtFlags, sc.TypeFlags())

	levels := errctx.LevelMap{}
	sc.SetErrLevels(levels)
	sc.SetTypeFlags(types.FlagAllowNegativeToUnsigned | types.FlagSkipASCIICheck)
	require.Equal(t, types.FlagAllowNegativeToUnsigned|types.FlagSkipASCIICheck, sc.TypeFlags())
	require.Equal(t, sc.TypeFlags(), sc.TypeFlags())
	require.Equal(t, errctx.NewContextWithLevels(levels, sc.EvalWarnAppender()), sc.ErrCtx())

	sc.SetTypeFlags(types.FlagSkipASCIICheck | types.FlagSkipUTF8Check | types.FlagTruncateAsWarning)
	require.Equal(t, types.FlagSkipASCIICheck|types.FlagSkipUTF8Check|types.FlagTruncateAsWarning, sc.TypeFlags())
	require.Equal(t, sc.TypeFlags(), sc.TypeFlags())
	levels[errctx.ErrGroupTruncate] = errctx.LevelWarn
	require.Equal(t, errctx.NewContextWithLevels(levels, sc.EvalWarnAppender()), sc.ErrCtx())
}

func TestResetStmtCtx(t *testing.T) {
	t.Run("retry explicit insert ID", func(t *testing.T) {
		sc := stmtctx.NewStmtCtx()
		sc.PrevLastInsertID = 7
		sc.InsertID = 42
		sc.ResetForRetry()
		require.Zero(t, sc.InsertID)
		require.Equal(t, uint64(7), sc.PrevLastInsertID)
		sc.ResetForRetry()
		require.Zero(t, sc.InsertID)
	})
	sc := stmtctx.NewStmtCtx()
	sc.SetFoundRows(3)
	require.Equal(t, uint64(3), sc.FoundRows())
	sc.ResetForRetry()
	require.Zero(t, sc.FoundRows())
	sc.SetFoundRows(2)
	require.Equal(t, uint64(2), sc.FoundRows())
	sc.SetFoundRows(3)
	require.Equal(t, types.DefaultStmtFlags, sc.TypeFlags())

	tz := time.FixedZone("UTC+1", 2*60*60)
	sc.SetTimeZone(tz)
	sc.SetTypeFlags(types.FlagIgnoreTruncateErr | types.FlagAllowNegativeToUnsigned | types.FlagSkipASCIICheck)
	sc.AppendWarning(errors.NewNoStackError("err1"))
	sc.InRestrictedSQL = true
	sc.StmtType = "Insert"

	require.Same(t, tz, sc.TimeZone())
	require.Equal(t, types.FlagIgnoreTruncateErr|types.FlagAllowNegativeToUnsigned|types.FlagSkipASCIICheck, sc.TypeFlags())
	require.Equal(t, 1, len(sc.GetWarnings()))
	levels := errctx.LevelMap{}
	levels[errctx.ErrGroupTruncate] = errctx.LevelIgnore
	levels[errctx.ErrGroupDividedByZero] = errctx.LevelWarn
	require.Equal(t, errctx.NewContextWithLevels(levels, sc.EvalWarnAppender()), sc.ErrCtx())

	sc.Reset()
	require.Zero(t, sc.FoundRows())
	sc.SetFoundRows(1)
	require.Equal(t, uint64(1), sc.FoundRows())
	require.Same(t, time.UTC, sc.TimeZone())
	require.Same(t, time.UTC, sc.TimeZone())
	require.Equal(t, types.DefaultStmtFlags, sc.TypeFlags())
	require.Equal(t, types.DefaultStmtFlags, sc.TypeFlags())
	require.False(t, sc.InRestrictedSQL)
	require.Empty(t, sc.StmtType)
	require.Equal(t, 0, len(sc.GetWarnings()))
	sc.AppendWarning(errors.NewNoStackError("err2"))
	warnings := sc.GetWarnings()
	require.Equal(t, 1, len(warnings))
	require.Equal(t, contextutil.WarnLevelWarning, warnings[0].Level)
	require.Equal(t, "err2", warnings[0].Err.Error())
	levels = errctx.LevelMap{}
	levels[errctx.ErrGroupDividedByZero] = errctx.LevelWarn
	require.Equal(t, errctx.NewContextWithLevels(levels, sc.EvalWarnAppender()), sc.ErrCtx())
}

func TestResetPreservesReferences(t *testing.T) {
	preservedFields := []string{
		"CTEStorageMap", "LockTableIDs", "TableStats", "RelatedTableIDs", "TblInfo2UnionScan",
		"WarnHandler", "ExtraWarnHandler", "IndexUsageCollector", "mu", "stmtCache", "StaleTSOProvider",
	}
	for _, name := range preservedFields {
		t.Run(name, func(t *testing.T) {
			sc := stmtctx.NewStmtCtx()
			field := reflect.ValueOf(sc).Elem().FieldByName(name)
			require.True(t, field.IsValid(), "unknown StatementContext field %q", name)
			// Use the constructor's reference when it supplies one.
			if field.IsNil() {
				switch field.Kind() {
				case reflect.Map:
					field.Set(reflect.MakeMap(field.Type()))
				case reflect.Pointer:
					field.Set(reflect.New(field.Type().Elem()))
				case reflect.Interface:
					field.Set(reflect.ValueOf(new(int)))
				}
			}
			reference := func() reflect.Value {
				if field.Kind() == reflect.Interface {
					return field.Elem()
				}
				return field
			}
			require.False(t, field.IsNil())
			want := reference().UnsafePointer()
			require.True(t, sc.Reset())
			require.False(t, field.IsNil())
			require.Equal(t, want, reference().UnsafePointer())
		})
	}
}

func TestStmtCtxID(t *testing.T) {
	sc := stmtctx.NewStmtCtx()
	currentID := sc.CtxID()

	cases := []struct {
		fn func() *stmtctx.StatementContext
	}{
		{func() *stmtctx.StatementContext { return stmtctx.NewStmtCtx() }},
		{func() *stmtctx.StatementContext { return stmtctx.NewStmtCtxWithTimeZone(time.Local) }},
		{func() *stmtctx.StatementContext {
			sc.Reset()
			return sc
		}},
	}

	for _, c := range cases {
		ctxID := c.fn().CtxID()
		require.Greater(t, ctxID, currentID)
		currentID = ctxID
	}
}

func TestIssue58600(t *testing.T) {
	sc := stmtctx.NewStmtCtx()
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/sessionctx/stmtctx/afterFoundRowsLocked", func(sc *stmtctx.StatementContext) {
		// no panic when call sc.Reset()
		assert.False(t, sc.Reset())
	})
	sc.FoundRows()
}

func TestErrCtx(t *testing.T) {
	sc := stmtctx.NewStmtCtx()
	// the default errCtx
	err := types.ErrTruncated
	require.Error(t, sc.HandleError(err))
	levels := errctx.LevelMap{}
	levels[errctx.ErrGroupDividedByZero] = errctx.LevelWarn
	require.Equal(t, errctx.NewContextWithLevels(levels, sc.EvalWarnAppender()), sc.ErrCtx())
	levels[errctx.ErrGroupDividedByZero] = errctx.LevelError

	// set error levels
	levels[errctx.ErrGroupAutoIncReadFailed] = errctx.LevelIgnore
	sc.SetErrLevels(levels)
	require.Equal(t, errctx.NewContextWithLevels(levels, sc.EvalWarnAppender()), sc.ErrCtx())

	// reset the types flags will re-initialize the error flag, but keeps the error levels unchanged except for ErrGroupTruncate
	sc.SetTypeFlags(types.DefaultStmtFlags | types.FlagTruncateAsWarning)
	require.NoError(t, sc.HandleError(err))
	levels = errctx.LevelMap{}
	levels[errctx.ErrGroupTruncate] = errctx.LevelWarn
	levels[errctx.ErrGroupAutoIncReadFailed] = errctx.LevelIgnore
	require.Equal(t, errctx.NewContextWithLevels(levels, sc.EvalWarnAppender()), sc.ErrCtx())

	// SetErrLevels will not affect ErrGroupTruncate
	sc.SetErrLevels(errctx.LevelMap{})
	levels = errctx.LevelMap{}
	levels[errctx.ErrGroupTruncate] = errctx.LevelWarn
	require.Equal(t, errctx.NewContextWithLevels(levels, sc.EvalWarnAppender()), sc.ErrCtx())
}

func TestReservedRowIDAlloc(t *testing.T) {
	var reserved stmtctx.ReservedRowIDAlloc
	// no reserved by default
	require.True(t, reserved.Exhausted())
	id, ok := reserved.Consume()
	require.False(t, ok)
	require.Equal(t, int64(0), id)
	// reset some ids
	reserved.Reset(12, 15)
	curBase, curMax := reserved.Current()
	require.Equal(t, int64(12), curBase)
	require.Equal(t, int64(15), curMax)
	require.False(t, reserved.Exhausted())
	id, ok = reserved.Consume()
	require.True(t, ok)
	require.Equal(t, int64(13), id)
	id, ok = reserved.Consume()
	require.True(t, ok)
	require.Equal(t, int64(14), id)
	id, ok = reserved.Consume()
	require.True(t, ok)
	require.Equal(t, int64(15), id)
	// exhausted
	require.True(t, reserved.Exhausted())
	id, ok = reserved.Consume()
	require.False(t, ok)
	require.Equal(t, int64(0), id)
}

func TestUsedStatsInfoForTableWriteToSlowLog(t *testing.T) {
	// pseudo stats: Version=0
	sPseudo := &stmtctx.UsedStatsInfoForTable{
		Name:          "t1",
		Version:       0,
		RealtimeCount: 1000,
		ModifyCount:   100,
	}
	var buf bytes.Buffer
	sPseudo.WriteToSlowLog(&buf)
	out := buf.String()
	// pseudo returns early, so no "[index][column]" part
	require.NotContains(t, out, "][")
	require.Equal(t, "t1:stats_meta_version=pseudo[realtime_count=1000;modify_count=100]", out)

	// real stats: Version != 0
	buf.Reset()
	sReal := &stmtctx.UsedStatsInfoForTable{
		Name:          "orders",
		Version:       5,
		RealtimeCount: 1000000,
		ModifyCount:   500,
	}
	sReal.WriteToSlowLog(&buf)
	out = buf.String()
	require.Equal(t, "orders:stats_meta_version=5[realtime_count=1000000;modify_count=500]", out)

	// real stats with column/index load status
	buf.Reset()
	sWithStatus := &stmtctx.UsedStatsInfoForTable{
		Name:                  "t2",
		Version:               10,
		RealtimeCount:         2000,
		ModifyCount:           0,
		IndexStatsLoadStatus:  map[int64]string{1: "allLoaded"},
		ColumnStatsLoadStatus: map[int64]string{2: "onlyCmsEvicted"},
	}
	sWithStatus.WriteToSlowLog(&buf)
	out = buf.String()
	// TblInfo is nil so column/index names fall back to "ID <id>"; order: [index][column]
	require.Equal(t, "t2:stats_meta_version=10[realtime_count=2000;modify_count=0][ID 1:allLoaded][ID 2:onlyCmsEvicted]", out)
}

func BenchmarkErrCtx(b *testing.B) {
	sc := stmtctx.NewStmtCtx()

	for i := 0; i < b.N; i++ {
		sc.ErrCtx()
	}
}

func TestRedactMaskingDiagnostics(t *testing.T) {
	message := func(err error) string {
		te, ok := errors.Cause(err).(*terror.Error)
		if !ok {
			return "1105 " + err.Error()
		}
		return fmt.Sprintf("%d %s", te.Code(), te.GetMsg())
	}
	plain := errors.New("invalid text: secret")
	cases := []struct {
		err error
		// warning and execErr are the redacted messages of err reported as a
		// warning and as the error of the statement.
		warning, execErr string
	}{
		// The arguments that errno marks for tidb_redact_log.
		{types.ErrTruncatedWrongVal.GenWithStackByArgs("INTEGER", "secret"), "1292 Truncated incorrect INTEGER value: '?'", ""},
		{types.ErrWrongValue.GenWithStackByArgs("datetime", "secret"), "1292 Incorrect datetime value: '?'", ""},
		{kv.ErrKeyExists.FastGenByArgs("secret", "t.c"), "1062 Duplicate entry '?' for key 't.c'", ""},
		// The arguments that only the masking rule treats as data values.
		{types.ErrWrongValueForType.GenWithStackByArgs("string", "secret", "bin_to_uuid"), "1411 Incorrect string value: '?' for function bin_to_uuid", ""},
		// A message that does not follow the template of its code.
		{types.ErrTruncatedWrongVal.GenWithStack("bad %s: %s", "INTEGER", "secret"), "1292 Truncated incorrect ? value: '?'", ""},
		// Plain text keeps what precedes its first data value.
		{dbterror.ClassTiKV.Synthesize(mysql.ErrTruncatedWrongValue, "Truncated incorrect INTEGER value: 'secret'"), "1292 Truncated incorrect INTEGER value: '?'", ""},
		{dbterror.ClassTiKV.Synthesize(mysql.ErrTruncatedWrongValue, "Incorrect datetime value: 'secret'"), "1292 Incorrect datetime value: '?'", ""},
		{dbterror.ClassTiKV.Synthesize(mysql.ErrDupEntry, "Duplicate entry 'secret' for key 't.c'"), "1062 Duplicate entry '?' for key '?'", ""},
		{dbterror.ClassTiKV.Synthesize(mysql.ErrTruncatedWrongValue, "secret"), "1292 Truncated incorrect ? value: '?'", ""},
		// The mark of a transaction error that can be retried is kept.
		{kv.ErrWriteConflict.FastGenByArgs(1, 2, 3, "{tableID=", "1", ", handle=", "secret}", "Optimistic"),
			"9007 Write conflict, txnStartTS=?, conflictStartTS=?, conflictCommitTS=?, key=????, reason=? " + kv.TxnRetryableMark, ""},
		{kv.ErrWriteConflictInTiDB.FastGenByArgs(1), "8005 Write conflict, txnStartTS 1 is stale " + kv.TxnRetryableMark,
			"8005 Write conflict, txnStartTS ? is stale " + kv.TxnRetryableMark},
		{kv.ErrTxnRetryable.FastGenByArgs("secret"), "8022 Error: KV error safe to retry ? " + kv.TxnRetryableMark, ""},
		// Errors without data values.
		{types.ErrDivByZero.GenWithStackByArgs(), "1365 Division by 0", ""},
		{types.ErrDataTooLong.GenWithStackByArgs("c", 1), "1406 Data too long for column 'c' at row 1", ""},
		// Nothing tells whether the arguments of another error are data values,
		// so they are replaced in an execution error, and kept in a warning of
		// the planner.
		{types.ErrInvalidJSONPath.GenWithStackByArgs(3), "3143 Invalid JSON path expression. The error is around character position 3.",
			"3143 Invalid JSON path expression. The error is around character position ?."},
		{types.ErrTooBigScale.GenWithStackByArgs(123456789, "c", 30), "1425 Too big scale 123456789 specified for column 'c'. Maximum is 30.",
			"1425 Too big scale ? specified for column '?'. Maximum is ?."},
		{types.ErrTooBigPrecision.GenWithStackByArgs(123456789, "now", 6), "1426 Too-big precision ? specified for 'now'. Maximum is 6.", ""},
		// Object names can be computed from data by sequence functions.
		{dbterror.ClassSchema.Synthesize(mysql.ErrNoSuchTable, "Table '%s.%s' doesn't exist").GenWithStackByArgs("test", "secret"), "1146 Table 'test.secret' doesn't exist",
			"1146 Table '?.?' doesn't exist"},
		{dbterror.ClassExpression.Synthesize(mysql.ErrTableaccessDenied, "%s command denied to user '%s'@'%s' for table '%s'").GenWithStackByArgs("SELECT", "u", "%", "secret"), "1142 SELECT command denied to user 'u'@'%' for table 'secret'",
			"1142 ? command denied to user '?'@'?' for table '?'"},
		{dbterror.ClassSchema.Synthesize(mysql.ErrNoSuchTable, "Table 'test.secret' doesn't exist"), "1146 Table 'test.secret' doesn't exist",
			"1146 Table '?.?' doesn't exist"},
		{dbterror.ClassExpression.Synthesize(mysql.ErrTableaccessDenied, "SELECT command denied to user 'u'@'%' for table 'secret'"), "1142 SELECT command denied to user 'u'@'%' for table 'secret'",
			"1142 ? command denied to user '?'@'?' for table '?'"},
		// A message formatted by the store is rebuilt from the template of its
		// code unless it is that template.
		{dbterror.ClassTiKV.Synthesize(mysql.ErrDivisionByZero, "Division by 0"), "1365 Division by 0", ""},
		{dbterror.ClassTiKV.Synthesize(mysql.ErrDivisionByZero, "Truncated incorrect DOUBLE value: 'secret'"),
			"1365 Truncated incorrect DOUBLE value: 'secret'", "1365 Division by 0"},
		// Only an execution error without an error code of its own is hidden.
		{plain, "1105 invalid text: secret",
			"1105 the error message is hidden because the statement reads a column masked by a masking policy"},
	}

	sc := stmtctx.NewStmtCtx()
	for _, tc := range cases {
		require.Same(t, tc.err, sc.RedactExecError(tc.err))
		sc.AppendWarning(tc.err)
	}
	for i, w := range sc.GetWarnings() {
		require.Same(t, cases[i].err, w.Err)
	}

	sc.SetWarnings(nil)
	sc.SetRedactDiagnostics()
	require.NoError(t, sc.RedactExecError(nil))
	for _, tc := range cases {
		if tc.execErr == "" {
			tc.execErr = tc.warning
		}
		original := message(tc.err)
		redacted := sc.RedactExecError(tc.err)
		require.Equal(t, tc.execErr, message(redacted))
		// Redacting a redacted diagnostic changes nothing.
		require.Equal(t, tc.execErr, message(sc.RedactExecError(redacted)))
		require.Equal(t, original, message(tc.err))
		require.True(t, terror.ErrorEqual(tc.err, redacted) || tc.err == plain)

		sc.AppendWarning(tc.err)
		sc.AppendNote(redacted)
		sc.AppendWarnings([]contextutil.SQLWarn{{Level: contextutil.WarnLevelWarning, Err: tc.err}})
		warnings := sc.GetWarnings()
		require.Equal(t, tc.warning, message(warnings[len(warnings)-3].Err))
		require.Equal(t, tc.execErr, message(warnings[len(warnings)-2].Err))
		require.Equal(t, tc.warning, message(warnings[len(warnings)-1].Err))
	}
	sc.SetWarnings(sc.GetWarnings())
	require.Len(t, sc.GetWarnings(), 3*len(cases))
	// A warning raised by evaluating a value is redacted like an execution
	// error.
	for _, tc := range cases {
		if tc.execErr == "" {
			tc.execErr = tc.warning
		}
		sc.SetWarnings(nil)
		sc.EvalWarnAppender().AppendWarning(tc.err)
		sc.EvalWarnAppender().AppendNote(tc.err)
		typeCtx := sc.TypeCtx()
		typeCtx.AppendWarning(tc.err)
		for _, w := range sc.GetWarnings() {
			require.Equal(t, tc.execErr, message(w.Err))
		}
	}
	sc.SetWarnings(nil)
	sc.AppendWarning(cases[0].err)
	require.Equal(t, cases[0].warning, message(sc.GetWarnings()[0].Err))

	// The next statement starts without redaction.
	require.True(t, sc.Reset())
	require.False(t, sc.RedactDiagnostics)
	sc.AppendWarning(cases[0].err)
	sc.EvalWarnAppender().AppendWarning(plain)
	require.Same(t, cases[0].err, sc.GetWarnings()[0].Err)
	require.Same(t, plain, sc.GetWarnings()[1].Err)
}
