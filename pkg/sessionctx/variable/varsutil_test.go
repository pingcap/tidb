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

package variable

import (
	"context"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/infoschema/issyncer/mdldef"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
)

func TestTiDBOptOn(t *testing.T) {
	table := []struct {
		val string
		on  bool
	}{
		{"ON", true},
		{"on", true},
		{"On", true},
		{"1", true},
		{"off", false},
		{"No", false},
		{"0", false},
		{"1.1", false},
		{"", false},
	}
	for _, tbl := range table {
		on := TiDBOptOn(tbl.val)
		require.Equal(t, tbl.on, on)
	}
}

func TestNewSessionVars(t *testing.T) {
	vars := NewSessionVars(nil)
	require.Equal(t, vardef.On, vars.EnableRedactLog)
	require.Equal(t, vardef.On, GetSysVar(vardef.TiDBRedactLog).Value)

	require.Same(t, &vars.SQLKiller, vars.KVVars.KillSignalHandler)
	require.Equal(t, vardef.DefIndexJoinBatchSize, vars.IndexJoinBatchSize)
	require.Equal(t, vardef.DefIndexLookupSize, vars.IndexLookupSize)
	require.Equal(t, vardef.ConcurrencyUnset, vars.indexLookupConcurrency)
	require.Equal(t, vardef.ConcurrencyUnset, vars.indexLookupJoinConcurrency)
	require.False(t, vardef.DefTiDBEnableAdaptiveLimitScan)
	require.False(t, vars.EnableAdaptiveLimitScan)
	require.Equal(t, vardef.DefTiDBHashJoinConcurrency, vars.hashJoinConcurrency)
	require.Equal(t, vardef.DefExecutorConcurrency, vars.IndexLookupConcurrency())
	require.Equal(t, vardef.DefExecutorConcurrency, vars.IndexLookupJoinConcurrency())
	require.Equal(t, vardef.DefExecutorConcurrency, vars.HashJoinConcurrency())
	require.Equal(t, vardef.DefTiDBAllowBatchCop, vars.AllowBatchCop)
	require.Equal(t, vardef.ConcurrencyUnset, vars.projectionConcurrency)
	require.Equal(t, vardef.ConcurrencyUnset, vars.hashAggPartialConcurrency)
	require.Equal(t, vardef.ConcurrencyUnset, vars.hashAggFinalConcurrency)
	require.Equal(t, vardef.ConcurrencyUnset, vars.windowConcurrency)
	require.Equal(t, vardef.DefTiDBMergeJoinConcurrency, vars.mergeJoinConcurrency)
	require.Equal(t, vardef.DefTiDBStreamAggConcurrency, vars.streamAggConcurrency)
	require.Equal(t, vardef.DefDistSQLScanConcurrency, vars.distSQLScanConcurrency)
	require.Equal(t, vardef.DefExecutorConcurrency, vars.ProjectionConcurrency())
	require.Equal(t, vardef.DefExecutorConcurrency, vars.HashAggPartialConcurrency())
	require.Equal(t, vardef.DefExecutorConcurrency, vars.HashAggFinalConcurrency())
	require.Equal(t, vardef.DefExecutorConcurrency, vars.WindowConcurrency())
	require.Equal(t, vardef.DefExecutorConcurrency, vars.IndexMergeIntersectionConcurrency())
	require.Equal(t, vardef.DefTiDBMergeJoinConcurrency, vars.MergeJoinConcurrency())
	require.Equal(t, vardef.DefTiDBStreamAggConcurrency, vars.StreamAggConcurrency())
	require.Equal(t, vardef.DefDistSQLScanConcurrency, vars.DistSQLScanConcurrency())
	require.Equal(t, vardef.DefExecutorConcurrency, vars.ExecutorConcurrency)
	require.Equal(t, vardef.DefMaxChunkSize, vars.MaxChunkSize)
	require.Equal(t, vardef.DefDMLBatchSize, vars.DMLBatchSize)
	require.Equal(t, vardef.DefTiDBMLogPurgeBatchSize, vars.MLogPurgeBatchSize)
	require.Equal(t, int64(vardef.DefTiDBMemQuotaApplyCache), vars.MemQuotaApplyCache)
	require.Equal(t, vardef.DefOptWriteRowID, vars.AllowWriteRowID)
	require.Equal(t, vardef.DefTiDBOptJoinReorderThreshold, vars.TiDBOptJoinReorderThreshold)
	require.Equal(t, vardef.DefTiDBUseFastAnalyze, vars.EnableFastAnalyze)
	require.Equal(t, vardef.DefTiDBFoundInPlanCache, vars.FoundInPlanCache)
	require.Equal(t, vardef.DefTiDBFoundInBinding, vars.FoundInBinding)
	require.Equal(t, vardef.DefTiDBAllowAutoRandExplicitInsert, vars.AllowAutoRandExplicitInsert)
	require.Equal(t, int64(vardef.DefTiDBShardAllocateStep), vars.ShardAllocateStep)
	require.Equal(t, vardef.DefTiDBAnalyzeVersion, vars.AnalyzeVersion)
	require.Equal(t, vardef.DefCTEMaxRecursionDepth, vars.CTEMaxRecursionDepth)
	require.Equal(t, int64(vardef.DefTiDBTmpTableMaxSize), vars.TMPTableSize)
	require.Equal(t, vardef.DefOptEnableAlternativeLogicalPlans, vars.EnableAlternativeLogicalPlans)
	require.Equal(t, vardef.DefTiDBEnableSharedLockUpgrade, vars.EnableSharedLockUpgrade)

	assertFieldsGreaterThanZero(t, reflect.ValueOf(vars.MemQuota))
	assertFieldsGreaterThanZero(t, reflect.ValueOf(vars.BatchSize))

	t.Run("read-only tracking waits for transaction replacement", func(t *testing.T) {
		vars := NewSessionVars(nil)
		vars.TxnCtxMu.Lock()
		done := make(chan struct{})
		go func() {
			vars.GetRelatedTableForReadOnly()
			close(done)
		}()
		select {
		case <-done:
			vars.TxnCtxMu.Unlock()
			t.Fatal("transaction tracking accessed TxnCtx without its mutex")
		case <-time.After(50 * time.Millisecond):
		}
		vars.TxnCtx = &TransactionContext{}
		vars.TxnCtxMu.Unlock()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("tracking did not resume after transaction replacement")
		}
		require.NotNil(t, vars.TxnCtx.relatedTableForReadOnly)
	})

	t.Run("read-only tracking during transaction replacement", func(t *testing.T) {
		vars := NewSessionVars(nil)
		done := make(chan struct{}, 2)
		go func() {
			defer func() { done <- struct{}{} }()
			for range 1000 {
				vars.TxnCtxMu.Lock()
				vars.TxnCtx = &TransactionContext{}
				vars.TxnCtxMu.Unlock()
			}
		}()
		go func() {
			defer func() { done <- struct{}{} }()
			for range 1000 {
				vars.GetRelatedTableForReadOnly().Store(int64(1), "test")
			}
		}()
		<-done
		<-done
	})

	// MDL cleanup must not discard the independent read-only tracking set,
	// while ending the transaction must discard it.
	vars.GetRelatedTableForReadOnly().Store(int64(1), "test")
	vars.ClearRelatedTableForMDL()
	_, tracked := vars.GetRelatedTableForReadOnly().Load(int64(1))
	require.True(t, tracked)
	vars.TxnCtx.Cleanup()
	_, tracked = vars.GetRelatedTableForReadOnly().Load(int64(1))
	require.False(t, tracked)
}

func assertFieldsGreaterThanZero(t *testing.T, val reflect.Value) {
	for i := range val.NumField() {
		fieldVal := val.Field(i)
		require.Greater(t, fieldVal.Int(), int64(0))
	}
}

func TestVarsutil(t *testing.T) {
	v := NewSessionVars(nil)
	v.GlobalVarsAccessor = NewMockGlobalAccessor4Tests()

	err := v.SetSystemVar("autocommit", "1")
	require.NoError(t, err)
	val, err := v.GetSessionOrGlobalSystemVar(context.Background(), "autocommit")
	require.NoError(t, err)
	require.Equal(t, "ON", val)
	require.NotNil(t, v.SetSystemVar("autocommit", ""))

	// 0 converts to OFF
	err = v.SetSystemVar("foreign_key_checks", "0")
	require.NoError(t, err)
	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), "foreign_key_checks")
	require.NoError(t, err)
	require.Equal(t, "OFF", val)

	err = v.SetSystemVar("foreign_key_checks", "1")
	require.NoError(t, err)
	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), "foreign_key_checks")
	require.NoError(t, err)
	require.Equal(t, "ON", val)

	err = v.SetSystemVar("sql_mode", "strict_trans_tables")
	require.NoError(t, err)
	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), "sql_mode")
	require.NoError(t, err)
	require.Equal(t, "STRICT_TRANS_TABLES", val)
	require.True(t, v.SQLMode.HasStrictMode())
	err = v.SetSystemVar("sql_mode", "")
	require.NoError(t, err)
	require.False(t, v.SQLMode.HasStrictMode())

	err = v.SetSystemVar("character_set_connection", "utf8")
	require.NoError(t, err)
	err = v.SetSystemVar("collation_connection", "utf8_general_ci")
	require.NoError(t, err)
	charset, collation := v.GetCharsetInfo()
	require.Equal(t, "utf8", charset)
	require.Equal(t, "utf8_general_ci", collation)

	require.Nil(t, v.SetSystemVar("character_set_results", ""))

	// Test case for time_zone session variable.
	testCases := []struct {
		input        string
		expect       string
		compareValue bool
		diff         time.Duration
		err          error
	}{
		{"Europe/Helsinki", "Europe/Helsinki", true, -2 * time.Hour, nil},
		{"America/New_York", "America/New_York", true, 5 * time.Hour, nil},
		// TODO: Check it out and reopen this case.
		// {"SYSTEM", "Local", false, 0},
		{"+10:00", "", true, -10 * time.Hour, nil},
		{"-6:00", "", true, 6 * time.Hour, nil},
		{"+14:00", "", true, -14 * time.Hour, nil},
		{"-12:59", "", true, 12*time.Hour + 59*time.Minute, nil},
		{"+14:01", "", false, -14 * time.Hour, ErrUnknownTimeZone.GenWithStackByArgs("+14:01")},
		{"-13:00", "", false, 13 * time.Hour, ErrUnknownTimeZone.GenWithStackByArgs("-13:00")},
	}
	for _, tc := range testCases {
		err = v.SetSystemVar(vardef.TimeZone, tc.input)
		if tc.err != nil {
			require.Error(t, err)
			continue
		}

		require.NoError(t, err)
		require.Equal(t, tc.expect, v.TimeZone.String())
		if tc.compareValue {
			err = v.SetSystemVar(vardef.TimeZone, tc.input)
			require.NoError(t, err)
			t1 := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
			t2 := time.Date(2000, 1, 1, 0, 0, 0, 0, v.TimeZone)
			require.Equal(t, tc.diff, t2.Sub(t1))
		}
	}
	err = v.SetSystemVar(vardef.TimeZone, "6:00")
	require.Error(t, err)
	require.True(t, terror.ErrorEqual(err, ErrUnknownTimeZone))

	// Test case for sql mode.
	for str, mode := range mysql.Str2SQLMode {
		err = v.SetSystemVar("sql_mode", str)
		require.NoError(t, err)
		if modeParts, exists := mysql.CombinationSQLMode[str]; exists {
			for _, part := range modeParts {
				mode |= mysql.Str2SQLMode[part]
			}
		}
		require.Equal(t, mode, v.SQLMode)
	}

	// Combined sql_mode
	err = v.SetSystemVar("sql_mode", "REAL_AS_FLOAT,ANSI_QUOTES")
	require.NoError(t, err)
	require.Equal(t, mysql.ModeRealAsFloat|mysql.ModeANSIQuotes, v.SQLMode)

	// Test case for tidb_batch_insert.
	require.False(t, v.BatchInsert)
	err = v.SetSystemVar(vardef.TiDBBatchInsert, "1")
	require.NoError(t, err)
	require.True(t, v.BatchInsert)

	require.False(t, v.EnableAlternativeLogicalPlans)
	err = v.SetSystemVar(vardef.TiDBOptEnableAlternativeLogicalPlans, "1")
	require.NoError(t, err)
	require.True(t, v.EnableAlternativeLogicalPlans)

	require.Equal(t, 32, v.InitChunkSize)
	require.Equal(t, 1024, v.MaxChunkSize)
	err = v.SetSystemVar(vardef.TiDBMaxChunkSize, "2")
	require.NoError(t, err) // converts to min value
	err = v.SetSystemVar(vardef.TiDBInitChunkSize, "1024")
	require.NoError(t, err) // converts to max value

	// Test case for TiDBConfig session variable.
	err = v.SetSystemVar(vardef.TiDBConfig, "abc")
	require.True(t, terror.ErrorEqual(err, ErrIncorrectScope))
	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBConfig)
	require.NoError(t, err)
	jsonConfig, err := config.GetJSONConfig()
	require.NoError(t, err)
	require.Equal(t, jsonConfig, val)

	require.Equal(t, vardef.DefTiDBOptimizerSelectivityLevel, v.OptimizerSelectivityLevel)
	err = v.SetSystemVar(vardef.TiDBOptimizerSelectivityLevel, "1")
	require.NoError(t, err)
	require.Equal(t, 1, v.OptimizerSelectivityLevel)

	require.Equal(t, vardef.DefTiDBOptIndexPruneThreshold, v.OptIndexPruneThreshold)
	err = v.SetSystemVar(vardef.TiDBOptIndexPruneThreshold, "1")
	require.NoError(t, err)
	require.Equal(t, 1, v.OptIndexPruneThreshold)

	require.Equal(t, vardef.DefTiDBEnableOuterJoinReorder, v.EnableOuterJoinReorder)
	err = v.SetSystemVar(vardef.TiDBOptimizerEnableOuterJoinReorder, "OFF")
	require.NoError(t, err)
	require.Equal(t, false, v.EnableOuterJoinReorder)
	err = v.SetSystemVar(vardef.TiDBOptimizerEnableOuterJoinReorder, "ON")
	require.NoError(t, err)
	require.Equal(t, true, v.EnableOuterJoinReorder)

	require.Equal(t, vardef.DefTiDBOptimizerEnableNewOFGB, v.OptimizerEnableNewOnlyFullGroupByCheck)
	err = v.SetSystemVar(vardef.TiDBOptimizerEnableNewOnlyFullGroupByCheck, "off")
	require.NoError(t, err)
	require.Equal(t, false, v.OptimizerEnableNewOnlyFullGroupByCheck)

	err = v.SetSystemVar(vardef.TiDBRetryLimit, "3")
	require.NoError(t, err)
	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBRetryLimit)
	require.NoError(t, err)
	require.Equal(t, "3", val)
	require.Equal(t, int64(3), v.RetryLimit)

	require.Equal(t, vardef.DefTiDBOptJoinReorderThreshold, v.TiDBOptJoinReorderThreshold)
	err = v.SetSystemVar(vardef.TiDBOptJoinReorderThreshold, "5")
	require.NoError(t, err)
	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBOptJoinReorderThreshold)
	require.NoError(t, err)
	require.Equal(t, "5", val)
	require.Equal(t, 5, v.TiDBOptJoinReorderThreshold)

	require.Equal(t, vardef.DefTiDBOptEnableAdvancedJoinReorder, v.TiDBOptEnableAdvancedJoinReorder)
	err = v.SetSystemVar(vardef.TiDBOptEnableAdvancedJoinReorder, "OFF")
	require.NoError(t, err)
	require.Equal(t, false, v.TiDBOptEnableAdvancedJoinReorder)
	err = v.SetSystemVar(vardef.TiDBOptEnableAdvancedJoinReorder, "ON")
	require.NoError(t, err)
	require.Equal(t, true, v.TiDBOptEnableAdvancedJoinReorder)

	err = v.SetSystemVar(vardef.TiDBLowResolutionTSO, "1")
	require.NoError(t, err)
	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBLowResolutionTSO)
	require.NoError(t, err)
	require.Equal(t, "ON", val)
	require.True(t, v.lowResolutionTSO)
	err = v.SetSystemVar(vardef.TiDBLowResolutionTSO, "0")
	require.NoError(t, err)
	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBLowResolutionTSO)
	require.NoError(t, err)
	require.Equal(t, "OFF", val)
	require.False(t, v.lowResolutionTSO)

	require.Equal(t, 0.9, v.CorrelationThreshold)
	err = v.SetSystemVar(vardef.TiDBOptCorrelationThreshold, "0")
	require.NoError(t, err)
	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBOptCorrelationThreshold)
	require.NoError(t, err)
	require.Equal(t, "0", val)
	require.Equal(t, float64(0), v.CorrelationThreshold)

	require.Equal(t, 3.0, v.GetCPUFactor())
	err = v.SetSystemVar(vardef.TiDBOptCPUFactor, "5.0")
	require.NoError(t, err)
	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBOptCPUFactor)
	require.NoError(t, err)
	require.Equal(t, "5.0", val)
	require.Equal(t, 5.0, v.GetCPUFactor())

	require.Equal(t, 3.0, v.GetCopCPUFactor())
	err = v.SetSystemVar(vardef.TiDBOptCopCPUFactor, "5.0")
	require.NoError(t, err)
	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBOptCopCPUFactor)
	require.NoError(t, err)
	require.Equal(t, "5.0", val)
	require.Equal(t, 5.0, v.GetCopCPUFactor())

	require.Equal(t, 24.0, v.CopTiFlashConcurrencyFactor)
	err = v.SetSystemVar(vardef.TiDBOptTiFlashConcurrencyFactor, "5.0")
	require.NoError(t, err)
	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBOptTiFlashConcurrencyFactor)
	require.NoError(t, err)
	require.Equal(t, "5.0", val)
	require.Equal(t, 5.0, v.GetCopCPUFactor())

	require.Equal(t, 1.0, v.GetNetworkFactor(nil))
	err = v.SetSystemVar(vardef.TiDBOptNetworkFactor, "3.0")
	require.NoError(t, err)
	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBOptNetworkFactor)
	require.NoError(t, err)
	require.Equal(t, "3.0", val)
	require.Equal(t, 3.0, v.GetNetworkFactor(nil))

	require.Equal(t, 1.5, v.GetScanFactor(nil))
	err = v.SetSystemVar(vardef.TiDBOptScanFactor, "3.0")
	require.NoError(t, err)
	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBOptScanFactor)
	require.NoError(t, err)
	require.Equal(t, "3.0", val)
	require.Equal(t, 3.0, v.GetScanFactor(nil))

	require.Equal(t, 3.0, v.GetDescScanFactor(nil))
	err = v.SetSystemVar(vardef.TiDBOptDescScanFactor, "5.0")
	require.NoError(t, err)
	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBOptDescScanFactor)
	require.NoError(t, err)
	require.Equal(t, "5.0", val)
	require.Equal(t, 5.0, v.GetDescScanFactor(nil))

	require.Equal(t, 20.0, v.GetSeekFactor(nil))
	err = v.SetSystemVar(vardef.TiDBOptSeekFactor, "50.0")
	require.NoError(t, err)
	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBOptSeekFactor)
	require.NoError(t, err)
	require.Equal(t, "50.0", val)
	require.Equal(t, 50.0, v.GetSeekFactor(nil))

	require.Equal(t, 0.001, v.GetMemoryFactor())
	err = v.SetSystemVar(vardef.TiDBOptMemoryFactor, "1.0")
	require.NoError(t, err)
	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBOptMemoryFactor)
	require.NoError(t, err)
	require.Equal(t, "1.0", val)
	require.Equal(t, 1.0, v.GetMemoryFactor())

	require.Equal(t, 1.5, v.GetDiskFactor())
	err = v.SetSystemVar(vardef.TiDBOptDiskFactor, "1.1")
	require.NoError(t, err)
	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBOptDiskFactor)
	require.NoError(t, err)
	require.Equal(t, "1.1", val)
	require.Equal(t, 1.1, v.GetDiskFactor())

	require.Equal(t, 3.0, v.GetConcurrencyFactor())
	err = v.SetSystemVar(vardef.TiDBOptConcurrencyFactor, "5.0")
	require.NoError(t, err)
	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBOptConcurrencyFactor)
	require.NoError(t, err)
	require.Equal(t, "5.0", val)
	require.Equal(t, 5.0, v.GetConcurrencyFactor())

	err = v.SetSystemVar(vardef.TiDBReplicaRead, "follower")
	if kerneltype.IsNextGen() {
		require.Error(t, err)
		require.True(t, ErrNotSupportedInNextGen.Equal(err))
	} else {
		require.NoError(t, err)
		val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBReplicaRead)
		require.NoError(t, err)
		require.Equal(t, "follower", val)
		require.Equal(t, kv.ReplicaReadFollower, v.replicaRead)
	}
	err = v.SetSystemVar(vardef.TiDBReplicaRead, "leader")
	require.NoError(t, err)
	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBReplicaRead)
	require.NoError(t, err)
	require.Equal(t, "leader", val)
	require.Equal(t, kv.ReplicaReadLeader, v.replicaRead)
	err = v.SetSystemVar(vardef.TiDBReplicaRead, "leader-and-follower")
	if kerneltype.IsNextGen() {
		require.Error(t, err)
		require.True(t, ErrNotSupportedInNextGen.Equal(err))
	} else {
		require.NoError(t, err)
		val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBReplicaRead)
		require.NoError(t, err)
		require.Equal(t, "leader-and-follower", val)
		require.Equal(t, kv.ReplicaReadMixed, v.replicaRead)
	}

	for _, c := range []struct {
		a string
		b string
	}{
		// test 0,1 for old true/false value
		{"1", "ON"},
		{"0", "OFF"},
		{"oN", "ON"},
		{"OfF", "OFF"},
		{"marker", "MARKER"},
		{"2", "MARKER"},
	} {
		err = v.GlobalVarsAccessor.SetGlobalSysVar(context.TODO(), vardef.TiDBRedactLog, c.a)
		require.NoError(t, err)
		val, err = v.GlobalVarsAccessor.GetGlobalSysVar(vardef.TiDBRedactLog)
		require.NoError(t, err)
		require.Equal(t, c.b, val)
	}

	err = v.SetSystemVar(vardef.TiDBFoundInPlanCache, "1")
	require.Error(t, err)
	require.Regexp(t, "]Variable 'last_plan_from_cache' is a read only variable$", err.Error())

	err = v.SetSystemVar(vardef.TiDBFoundInBinding, "1")
	require.Error(t, err)
	require.Regexp(t, "]Variable 'last_plan_from_binding' is a read only variable$", err.Error())

	err = v.SetSystemVar("UnknownVariable", "on")
	require.Error(t, err)
	require.Regexp(t, "]Unknown system variable 'UnknownVariable'$", err.Error())

	// reset warnings
	v.StmtCtx.TruncateWarnings(0)
	require.Len(t, v.StmtCtx.GetWarnings(), 0)

	err = v.SetSystemVar(vardef.TiDBAnalyzeVersion, "4")
	require.NoError(t, err) // converts to max value
	warn := v.StmtCtx.GetWarnings()[0]
	require.Error(t, warn.Err)
	require.Contains(t, warn.Err.Error(), "Truncated incorrect tidb_analyze_version value")

	err = v.SetSystemVar(vardef.TiDBTableCacheLease, "123")
	require.Error(t, err)
	require.Regexp(t, "'tidb_table_cache_lease' is a GLOBAL variable and should be set with SET GLOBAL", err.Error())

	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBMinPagingSize)
	require.NoError(t, err)
	require.Equal(t, strconv.Itoa(vardef.DefMinPagingSize), val)

	err = v.SetSystemVar(vardef.TiDBMinPagingSize, "123")
	require.NoError(t, err)
	require.Equal(t, v.MinPagingSize, 123)

	val, err = v.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBMaxPagingSize)
	require.NoError(t, err)
	require.Equal(t, strconv.Itoa(vardef.DefMaxPagingSize), val)

	err = v.SetSystemVar(vardef.TiDBMaxPagingSize, "456")
	require.NoError(t, err)
	require.Equal(t, v.MaxPagingSize, 456)

	err = v.SetSystemVar(vardef.TiDBMaxPagingSize, "45678")
	require.NoError(t, err)
	require.Equal(t, v.MaxPagingSize, 45678)
}

func TestValidate(t *testing.T) {
	v := NewSessionVars(nil)
	v.GlobalVarsAccessor = NewMockGlobalAccessor4Tests()
	v.TimeZone = time.UTC

	testCases := []struct {
		key   string
		value string
		error bool
	}{
		{vardef.TiDBAutoAnalyzeStartTime, "15:04", false},
		{vardef.TiDBAutoAnalyzeStartTime, "15:04 -0700", false},
		{vardef.DelayKeyWrite, "ON", false},
		{vardef.DelayKeyWrite, "OFF", false},
		{vardef.DelayKeyWrite, "ALL", false},
		{vardef.DelayKeyWrite, "3", true},
		{vardef.ForeignKeyChecks, "3", true},
		{vardef.MaxSpRecursionDepth, "256", false},
		{vardef.SessionTrackGtids, "OFF", false},
		{vardef.SessionTrackGtids, "OWN_GTID", false},
		{vardef.SessionTrackGtids, "ALL_GTIDS", false},
		{vardef.SessionTrackGtids, "ON", true},
		{vardef.EnforceGtidConsistency, "OFF", false},
		{vardef.EnforceGtidConsistency, "ON", false},
		{vardef.EnforceGtidConsistency, "WARN", false},
		{vardef.SecureAuth, "1", false},
		{vardef.SecureAuth, "3", true},
		{vardef.MyISAMUseMmap, "ON", false},
		{vardef.MyISAMUseMmap, "OFF", false},
		{vardef.TiDBOptCorrelationExpFactor, "a", true},
		{vardef.TiDBOptCorrelationExpFactor, "-10", false},
		{vardef.TiDBOptCorrelationThreshold, "a", true},
		{vardef.TiDBOptCorrelationThreshold, "-2", false},
		{vardef.TiDBOptCPUFactor, "a", true},
		{vardef.TiDBOptCPUFactor, "-2", false},
		{vardef.TiDBOptTiFlashConcurrencyFactor, "-2", false},
		{vardef.TiDBOptCopCPUFactor, "a", true},
		{vardef.TiDBOptCopCPUFactor, "-2", false},
		{vardef.TiDBOptNetworkFactor, "a", true},
		{vardef.TiDBOptNetworkFactor, "-2", false},
		{vardef.TiDBOptScanFactor, "a", true},
		{vardef.TiDBOptScanFactor, "-2", false},
		{vardef.TiDBOptDescScanFactor, "a", true},
		{vardef.TiDBOptDescScanFactor, "-2", false},
		{vardef.TiDBOptSeekFactor, "a", true},
		{vardef.TiDBOptSeekFactor, "-2", false},
		{vardef.TiDBOptMemoryFactor, "a", true},
		{vardef.TiDBOptMemoryFactor, "-2", false},
		{vardef.TiDBOptDiskFactor, "a", true},
		{vardef.TiDBOptDiskFactor, "-2", false},
		{vardef.TiDBOptConcurrencyFactor, "a", true},
		{vardef.TiDBOptConcurrencyFactor, "-2", false},
		{vardef.TxnIsolation, "READ-UNCOMMITTED", true},
		{vardef.TiDBInitChunkSize, "a", true},
		{vardef.TiDBInitChunkSize, "-1", false},
		{vardef.TiDBMaxChunkSize, "a", true},
		{vardef.TiDBMaxChunkSize, "-1", false},
		{vardef.TiDBOptJoinReorderThreshold, "a", true},
		{vardef.TiDBOptJoinReorderThreshold, "-1", false},
		{vardef.TiDBReplicaRead, "invalid", true},
		{vardef.TiDBTxnMode, "invalid", true},
		{vardef.TiDBTxnMode, "pessimistic", false},
		{vardef.TiDBTxnMode, "optimistic", false},
		{vardef.TiDBTxnMode, "", false},
		{vardef.TiDBShardAllocateStep, "ad", true},
		{vardef.TiDBShardAllocateStep, "-123", false},
		{vardef.TiDBShardAllocateStep, "128", false},
		{vardef.TiDBAllowFallbackToTiKV, "", false},
		{vardef.TiDBAllowFallbackToTiKV, "tiflash", false},
		{vardef.TiDBAllowFallbackToTiKV, "  tiflash  ", false},
		{vardef.TiDBAllowFallbackToTiKV, "tikv", true},
		{vardef.TiDBAllowFallbackToTiKV, "tidb", true},
		{vardef.TiDBAllowFallbackToTiKV, "tiflash,tikv,tidb", true},
		{vardef.TiDBMLogPurgeMinRate, "0", true},
		{vardef.TiDBMLogPurgeMinRate, "1", false},
		{vardef.TiDBMLogPurgeRateBudgetRatio, "0", true},
		{vardef.TiDBMLogPurgeRateBudgetRatio, "0.5", false},
		{vardef.TiDBMLogPurgeRateBudgetRatio, "1.1", true},
		{vardef.TiDBMLogPurgeDeleteTiFlashThreads, "-1", true},
		{vardef.TiDBMLogPurgeDeleteTiFlashThreads, "0", false},
		{vardef.TiDBMLogPurgeDeleteTiFlashThreads, "1", false},
	}

	for _, tc := range testCases {
		t.Run(tc.key, func(t *testing.T) {
			_, err := GetSysVar(tc.key).Validate(v, tc.value, vardef.ScopeGlobal)
			if tc.error {
				require.Errorf(t, err, "%v got err=%v", tc, err)
			} else {
				require.NoErrorf(t, err, "%v got err=%v", tc, err)
			}
		})
	}

	// Test session scoped vars.
	testCases = []struct {
		key   string
		value string
		error bool
	}{
		{vardef.TiDBIsolationReadEngines, "", true},
		{vardef.TiDBIsolationReadEngines, "tikv", false},
		{vardef.TiDBIsolationReadEngines, "TiKV,tiflash", false},
		{vardef.TiDBIsolationReadEngines, "   tikv,   tiflash  ", false},
		{vardef.TiDBMLogPurgeMinRate, "0", true},
		{vardef.TiDBMLogPurgeMinRate, "1", false},
		{vardef.TiDBMLogPurgeRateBudgetRatio, "0", true},
		{vardef.TiDBMLogPurgeRateBudgetRatio, "0.5", false},
		{vardef.TiDBMLogPurgeRateBudgetRatio, "1.1", true},
		{vardef.TiDBMLogPurgeDeleteTiFlashThreads, "-1", true},
		{vardef.TiDBMLogPurgeDeleteTiFlashThreads, "0", false},
		{vardef.TiDBMLogPurgeDeleteTiFlashThreads, "1", false},
	}

	for _, tc := range testCases {
		t.Run(tc.key, func(t *testing.T) {
			_, err := GetSysVar(tc.key).Validate(v, tc.value, vardef.ScopeSession)
			if tc.error {
				require.Errorf(t, err, "%v got err=%v", tc, err)
			} else {
				require.NoErrorf(t, err, "%v got err=%v", tc, err)
			}
		})
	}
}

func TestValidateStmtSummary(t *testing.T) {
	v := NewSessionVars(nil)
	v.GlobalVarsAccessor = NewMockGlobalAccessor4Tests()
	v.TimeZone = time.UTC

	testCases := []struct {
		key   string
		value string
		error bool
	}{
		{vardef.TiDBEnableStmtSummary, "", true},
		{vardef.TiDBStmtSummaryInternalQuery, "", true},
		{vardef.TiDBStmtSummaryRefreshInterval, "", true},
		{vardef.TiDBStmtSummaryRefreshInterval, "0", false},
		{vardef.TiDBStmtSummaryRefreshInterval, "99999999999", false},
		{vardef.TiDBStmtSummaryHistorySize, "", true},
		{vardef.TiDBStmtSummaryHistorySize, "0", false},
		{vardef.TiDBStmtSummaryHistorySize, "-1", false},
		{vardef.TiDBStmtSummaryHistorySize, "99999999", false},
		{vardef.TiDBStmtSummaryMaxStmtCount, "", true},
		{vardef.TiDBStmtSummaryMaxStmtCount, "0", false},
		{vardef.TiDBStmtSummaryMaxStmtCount, "99999999", false},
		{vardef.TiDBStmtSummaryMaxSQLLength, "", true},
		{vardef.TiDBStmtSummaryMaxSQLLength, "0", false},
		{vardef.TiDBStmtSummaryMaxSQLLength, "-1", false},
		{vardef.TiDBStmtSummaryMaxSQLLength, "99999999999", false},
	}

	for _, tc := range testCases {
		t.Run(tc.key, func(t *testing.T) {
			_, err := GetSysVar(tc.key).Validate(v, tc.value, vardef.ScopeGlobal)
			if tc.error {
				require.Errorf(t, err, "%v got err=%v", tc, err)
			} else {
				require.NoErrorf(t, err, "%v got err=%v", tc, err)
			}
		})
	}
}

func TestConcurrencyVariables(t *testing.T) {
	vars := NewSessionVars(nil)
	vars.GlobalVarsAccessor = NewMockGlobalAccessor4Tests()

	wdConcurrency := 2
	require.Equal(t, vardef.ConcurrencyUnset, vars.windowConcurrency)
	require.Equal(t, vardef.DefExecutorConcurrency, vars.WindowConcurrency())
	err := vars.SetSystemVar(vardef.TiDBWindowConcurrency, strconv.Itoa(wdConcurrency))
	require.NoError(t, err)
	require.Equal(t, wdConcurrency, vars.windowConcurrency)
	require.Equal(t, wdConcurrency, vars.WindowConcurrency())

	mjConcurrency := 2
	require.Equal(t, vardef.DefTiDBMergeJoinConcurrency, vars.mergeJoinConcurrency)
	require.Equal(t, vardef.DefTiDBMergeJoinConcurrency, vars.MergeJoinConcurrency())
	err = vars.SetSystemVar(vardef.TiDBMergeJoinConcurrency, strconv.Itoa(mjConcurrency))
	require.NoError(t, err)
	require.Equal(t, mjConcurrency, vars.mergeJoinConcurrency)
	require.Equal(t, mjConcurrency, vars.MergeJoinConcurrency())

	saConcurrency := 2
	require.Equal(t, vardef.DefTiDBStreamAggConcurrency, vars.streamAggConcurrency)
	require.Equal(t, vardef.DefTiDBStreamAggConcurrency, vars.StreamAggConcurrency())
	err = vars.SetSystemVar(vardef.TiDBStreamAggConcurrency, strconv.Itoa(saConcurrency))
	require.NoError(t, err)
	require.Equal(t, saConcurrency, vars.streamAggConcurrency)
	require.Equal(t, saConcurrency, vars.StreamAggConcurrency())

	require.Equal(t, vardef.ConcurrencyUnset, vars.indexLookupConcurrency)
	require.Equal(t, vardef.DefExecutorConcurrency, vars.IndexLookupConcurrency())
	exeConcurrency := vardef.DefExecutorConcurrency + 1
	err = vars.SetSystemVar(vardef.TiDBExecutorConcurrency, strconv.Itoa(exeConcurrency))
	require.NoError(t, err)
	require.Equal(t, vardef.ConcurrencyUnset, vars.indexLookupConcurrency)
	require.Equal(t, exeConcurrency, vars.IndexLookupConcurrency())
	require.Equal(t, wdConcurrency, vars.WindowConcurrency())
	require.Equal(t, mjConcurrency, vars.MergeJoinConcurrency())
	require.Equal(t, saConcurrency, vars.StreamAggConcurrency())
}

func TestHelperFuncs(t *testing.T) {
	require.Equal(t, "ON", int32ToBoolStr(1))
	require.Equal(t, "OFF", int32ToBoolStr(0))

	require.Equal(t, vardef.ClusteredIndexDefModeOn, vardef.TiDBOptEnableClustered("ON"))
	require.Equal(t, vardef.ClusteredIndexDefModeOff, vardef.TiDBOptEnableClustered("OFF"))
	require.Equal(t, vardef.ClusteredIndexDefModeIntOnly, vardef.TiDBOptEnableClustered("bogus")) // default

	require.Equal(t, 1234, tidbOptPositiveInt32("1234", 5))
	require.Equal(t, 5, tidbOptPositiveInt32("-1234", 5))
	require.Equal(t, 5, tidbOptPositiveInt32("bogus", 5))

	require.Equal(t, 1234, TidbOptInt("1234", 5))
	require.Equal(t, -1234, TidbOptInt("-1234", 5))
	require.Equal(t, 5, TidbOptInt("bogus", 5))
}

func TestSessionStatesSystemVar(t *testing.T) {
	t.Run("snapshot readback", func(t *testing.T) {
		vars := NewSessionVars(nil)
		require.NoError(t, vars.SetSystemVar(vardef.TimeZone, "+08:00"))
		const snapshot = "2020-01-02 03:04:05.123456"
		require.NoError(t, vars.SetSystemVar(vardef.TiDBSnapshot, snapshot))
		value, keep, err := vars.GetSessionStatesSystemVar(vardef.TiDBSnapshot)
		require.NoError(t, err)
		require.True(t, keep)
		require.Equal(t, snapshot, value)
	})
	t.Run("ambiguous read timestamp", func(t *testing.T) {
		vars := NewSessionVars(nil)
		require.NoError(t, vars.SetSystemVar(vardef.TimeZone, "+00:00"))
		// This is the second occurrence of 01:30 during the DST rollback.
		require.NoError(t, vars.SetSystemVar(vardef.TiDBTxnReadTS, "2020-11-01 06:30:00"))
		require.NoError(t, vars.SetSystemVar(vardef.TimeZone, "America/New_York"))
		_, _, err := vars.GetSessionStatesSystemVar(vardef.TiDBTxnReadTS)
		require.ErrorContains(t, err, "tx_read_ts cannot be represented")
	})
	t.Run("read timestamps", func(t *testing.T) {
		for _, tt := range []struct {
			name string
			sets [][2]string
		}{
			{"snapshot timezone changed", [][2]string{{vardef.TiDBSnapshot, "2020-01-02 03:04:05.123456"}, {vardef.TimeZone, "+00:00"}}},
			{"numeric snapshot", [][2]string{{vardef.TiDBSnapshot, "420000000000000123"}}},
			{"read timestamp timezone changed", [][2]string{{vardef.TiDBTxnReadTS, "2020-01-02 03:04:05.123456"}, {vardef.TimeZone, "+00:00"}}},
		} {
			t.Run(tt.name, func(t *testing.T) {
				source := NewSessionVars(nil)
				require.NoError(t, source.SetSystemVar(vardef.TimeZone, "+08:00"))
				for _, setting := range tt.sets {
					require.NoError(t, source.SetSystemVar(setting[0], setting[1]))
				}
				states := make(map[string]string)
				for _, name := range []string{vardef.TimeZone, vardef.TiDBSnapshot, vardef.TiDBTxnReadTS} {
					value, keep, err := source.GetSessionStatesSystemVar(name)
					require.NoError(t, err)
					if keep {
						states[name] = value
					}
				}
				if source.SnapshotTS != 0 {
					require.Equal(t, strconv.FormatUint(source.SnapshotTS, 10), states[vardef.TiDBSnapshot])
				} else {
					require.Empty(t, states[vardef.TiDBSnapshot])
				}
				if source.TxnReadTS.PeakTxnReadTS() == 0 {
					require.Empty(t, states[vardef.TiDBTxnReadTS])
				}
				for range 20 {
					dest := NewSessionVars(nil)
					require.NoError(t, dest.SetSystemVar(vardef.TimeZone, "-07:00"))
					for _, name := range OrderByDependency(states) {
						require.NoError(t, dest.SetSystemVar(name, states[name]))
					}
					require.Equal(t, source.SnapshotTS, dest.SnapshotTS)
					require.Equal(t, source.TxnReadTS.PeakTxnReadTS(), dest.TxnReadTS.PeakTxnReadTS())
				}
			})
		}
	})
	vars := NewSessionVars(nil)
	err := vars.SetSystemVar("autocommit", "1")
	require.NoError(t, err)
	val, keep, err := vars.GetSessionStatesSystemVar("autocommit")
	require.NoError(t, err)
	require.Equal(t, "ON", val)
	require.Equal(t, true, keep)
	_, keep, err = vars.GetSessionStatesSystemVar(vardef.Timestamp)
	require.NoError(t, err)
	require.Equal(t, false, keep)
	err = vars.SetSystemVar(vardef.MaxAllowedPacket, "1024")
	require.NoError(t, err)
	val, keep, err = vars.GetSessionStatesSystemVar(vardef.MaxAllowedPacket)
	require.NoError(t, err)
	require.Equal(t, "1024", val)
	require.Equal(t, true, keep)
}

func TestOnOffHelpers(t *testing.T) {
	require.Equal(t, "ON", trueFalseToOnOff("TRUE"))
	require.Equal(t, "ON", trueFalseToOnOff("TRue"))
	require.Equal(t, "ON", trueFalseToOnOff("true"))
	require.Equal(t, "OFF", trueFalseToOnOff("FALSE"))
	require.Equal(t, "OFF", trueFalseToOnOff("False"))
	require.Equal(t, "OFF", trueFalseToOnOff("false"))
	require.Equal(t, "other", trueFalseToOnOff("other"))
	require.Equal(t, "true", OnOffToTrueFalse("ON"))
	require.Equal(t, "true", OnOffToTrueFalse("on"))
	require.Equal(t, "true", OnOffToTrueFalse("On"))
	require.Equal(t, "false", OnOffToTrueFalse("OFF"))
	require.Equal(t, "false", OnOffToTrueFalse("Off"))
	require.Equal(t, "false", OnOffToTrueFalse("off"))
	require.Equal(t, "other", OnOffToTrueFalse("other"))
}

func TestAssertionLevel(t *testing.T) {
	require.Equal(t, AssertionLevelStrict, tidbOptAssertionLevel(vardef.AssertionStrictStr))
	require.Equal(t, AssertionLevelOff, tidbOptAssertionLevel(vardef.AssertionOffStr))
	require.Equal(t, AssertionLevelFast, tidbOptAssertionLevel(vardef.AssertionFastStr))
	require.Equal(t, AssertionLevelOff, tidbOptAssertionLevel("bogus"))
}

// TestRemoveLockDDLJobsForInternalSession verifies that transactions on internal
// sessions participate in MDL. Before the fix RemoveLockDDLJobs returned early for
// `InRestrictedSQL` sessions, so such transactions never blocked a DDL job.
func TestRemoveLockDDLJobsForInternalSession(t *testing.T) {
	sv := NewSessionVars(nil)
	sv.TxnCtx.StartTS = oracle.GoTimeToTS(time.Now())
	sv.InRestrictedSQL = true
	sv.TxnCtx.SetRequestSource(true, kv.InternalTxnTTL)

	newJobs := func() map[int64]*mdldef.JobMDL {
		return map[int64]*mdldef.JobMDL{
			1: {Ver: 20, TableIDs: map[int64]struct{}{100: {}}},
		}
	}

	sv.GetRelatedTableForMDL().Store(int64(100), int64(10))
	jobs := newJobs()
	RemoveLockDDLJobs(sv, jobs, false)
	require.Empty(t, jobs, "an internal session holding an older schema version must block the DDL job")

	sv.ClearRelatedTableForMDL()
	sv.GetRelatedTableForMDL().Store(int64(100), int64(30))
	jobs = newJobs()
	RemoveLockDDLJobs(sv, jobs, false)
	require.Len(t, jobs, 1, "a newer schema version must not block the DDL job")

	t.Run("concurrent RemoveLockDDLJobs and Cleanup", func(t *testing.T) {
		const iterations = 200
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range iterations {
				RemoveLockDDLJobs(sv, newJobs(), false)
			}
		}()
		for range iterations {
			sv.TxnCtx.SetRequestSource(true, kv.InternalTxnTTL)
			sv.GetRelatedTableForMDL().Store(int64(100), int64(10))
			sv.TxnCtx.Cleanup()
		}
		wg.Wait()
	})
}

func TestSchemaDeltaCheckTableIDs(t *testing.T) {
	sv := NewSessionVars(nil)
	require.Nil(t, sv.GetSkippedMDLTableIDs())

	sv.TxnCtx.CouldRetry = true
	sv.RecordSkippedMDL(&model.TableInfo{
		ID: 10,
		Partition: &model.PartitionInfo{
			Enable: true,
			Definitions: []model.PartitionDefinition{
				{ID: 11},
				{ID: 12},
			},
		},
	}, false)
	require.ElementsMatch(t, []int64{10, 11, 12}, sv.GetSkippedMDLTableIDs())
	require.False(t, sv.HasReadOnlySkippedMDL())
	require.True(t, sv.TxnCtx.CouldRetry)

	sv.TxnCtx.SetRequestSource(true, kv.InternalTxnTTL)
	sv.RecordSkippedMDL(&model.TableInfo{ID: 10}, true)
	// A subsequent non-readonly record must keep the read-only marker sticky.
	sv.RecordSkippedMDL(&model.TableInfo{ID: 10}, false)
	require.True(t, sv.HasReadOnlySkippedMDL())
	require.False(t, sv.TxnCtx.CouldRetry)

	sv.TxnCtxMu.Lock()
	sv.TxnCtx.Cleanup()
	require.Nil(t, sv.GetSkippedMDLTableIDs())
	require.False(t, sv.HasReadOnlySkippedMDL())
	sv.TxnCtxMu.Unlock()
	require.False(t, sv.TxnCtx.mdlRequestSource.RequestSourceInternal)
	require.Empty(t, sv.TxnCtx.mdlRequestSource.RequestSourceType)
}

func TestLazyStmtText(t *testing.T) {
	var nilLazy *LazyStmtText
	require.Equal(t, "", nilLazy.String())

	formatCalled := 0
	lazy := LazyStmtText{
		Format: func(in string) string {
			formatCalled++
			return "[fmt]" + in
		},
	}

	lazy.SetText("select `c` from `sbtest17` where `id` = ?")
	require.Equal(t, "select `c` from `sbtest17` where `id` = ?", lazy.String())
	require.Zero(t, formatCalled)

	// Empty string via SetText must still count as set and must not trigger lazy eval.
	lazy.SetText("")
	require.Equal(t, "", lazy.String())
	require.Zero(t, formatCalled)

	var params PlanCacheParamList
	params.Append(types.NewIntDatum(42))
	lazy.Update(errors.RedactLogDisable, "select * from t where id = ?", &params)
	require.Equal(t, "[fmt]select * from t where id = ? [arguments: 42]", lazy.String())
	require.Equal(t, 1, formatCalled)
	// Cached on second call
	require.Equal(t, "[fmt]select * from t where id = ? [arguments: 42]", lazy.String())
	require.Equal(t, 1, formatCalled)

	lazy.Update(errors.RedactLogMarker, "select * from t where id = ?", &params)
	require.Equal(t, "[fmt]‹select * from t where id = ? [arguments: 42]›", lazy.String())
	require.Equal(t, 2, formatCalled)

	sql := "select `c` from `sbtest17` where `id` = ?"
	allocs := testing.AllocsPerRun(1000, func() {
		lazy.SetText(sql)
	})
	require.Zero(t, allocs)
}

func BenchmarkLazyStmtTextSetText(b *testing.B) {
	var lazy LazyStmtText
	sql := "select `c` from `sbtest17` where `id` = ?"
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		lazy.SetText(sql)
	}
}
