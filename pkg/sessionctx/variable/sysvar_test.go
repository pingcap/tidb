// Copyright 2015 PingCAP, Inc.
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
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/executor/join/joinversion"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/util/gctuner"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/timeutil"
	"github.com/pingcap/tidb/pkg/util/traceevent"
	"github.com/stretchr/testify/require"
)

func TestSQLSelectLimit(t *testing.T) {
	sv := GetSysVar(vardef.SQLSelectLimit)
	vars := NewSessionVars(nil)
	val, err := sv.Validate(vars, "-10", vardef.ScopeSession)
	require.NoError(t, err) // it has autoconvert out of range.
	require.Equal(t, "0", val)

	val, err = sv.Validate(vars, "9999", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "9999", val)

	require.Nil(t, sv.SetSessionFromHook(vars, "9999")) // sets
	require.Equal(t, uint64(9999), vars.SelectLimit)
}

func TestTiDBOptEnableSkipScan(t *testing.T) {
	sv := GetSysVar(vardef.TiDBOptEnableSkipScan)
	vars := NewSessionVars(nil)

	require.Equal(t, vardef.ScopeGlobal|vardef.ScopeSession, sv.Scope)
	require.Equal(t, vardef.Off, sv.Value)
	require.True(t, sv.IsHintUpdatableVerified)
	require.NoError(t, sv.SetSessionFromHook(vars, vardef.On))
	require.True(t, vars.GetEnableSkipScan())
	require.NoError(t, sv.SetSessionFromHook(vars, vardef.Off))
	require.False(t, vars.GetEnableSkipScan())
}

func TestPagingSizeBytesGlobal(t *testing.T) {
	original := vardef.PagingSizeBytes.Load()
	t.Cleanup(func() { vardef.PagingSizeBytes.Store(original) })

	sv := GetSysVar(vardef.TiDBPagingSizeBytes)
	require.Equal(t, vardef.ScopeGlobal, sv.Scope)
	require.True(t, sv.SkipInit())
	require.False(t, sv.IsHintUpdatableVerified)
	vars := NewSessionVars(nil)
	ctx := context.Background()
	for _, value := range []string{"4194304", "0", strconv.FormatInt(math.MaxInt64, 10)} {
		normalized, err := sv.Validate(vars, value, vardef.ScopeGlobal)
		require.NoError(t, err)
		require.Equal(t, value, normalized)
		require.NoError(t, sv.SetGlobalFromHook(ctx, vars, normalized, false))
		global, err := vars.GetGlobalSystemVar(ctx, sv.Name)
		require.NoError(t, err)
		require.Equal(t, value, global)
		unqualified, err := vars.GetSessionOrGlobalSystemVar(ctx, sv.Name)
		require.NoError(t, err)
		require.Equal(t, value, unqualified)
	}

	require.Error(t, vars.SetSystemVar(sv.Name, "0"))
	_, err := sv.Validate(vars, "invalid", vardef.ScopeGlobal)
	require.Error(t, err)
}

func TestSQLModeVar(t *testing.T) {
	sv := GetSysVar(vardef.SQLModeVar)
	vars := NewSessionVars(nil)
	val, err := sv.Validate(vars, "strict_trans_tabLES  ", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "STRICT_TRANS_TABLES", val)

	_, err = sv.Validate(vars, "strict_trans_tabLES,nonsense_option", vardef.ScopeSession)
	require.Equal(t, "ERROR 1231 (42000): Variable 'sql_mode' can't be set to the value of 'NONSENSE_OPTION'", err.Error())

	val, err = sv.Validate(vars, "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION", val)

	require.Nil(t, sv.SetSessionFromHook(vars, val)) // sets to strict from above
	require.True(t, vars.SQLMode.HasStrictMode())

	sqlMode, err := mysql.GetSQLMode(val)
	require.NoError(t, err)
	require.Equal(t, sqlMode, vars.SQLMode)

	// Set it to non strict.
	val, err = sv.Validate(vars, "ERROR_FOR_DIVISION_BY_ZERO,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "ERROR_FOR_DIVISION_BY_ZERO,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION", val)

	require.Nil(t, sv.SetSessionFromHook(vars, val)) // sets to non-strict from above
	require.False(t, vars.SQLMode.HasStrictMode())
	sqlMode, err = mysql.GetSQLMode(val)
	require.NoError(t, err)
	require.Equal(t, sqlMode, vars.SQLMode)
}

func TestCloudStorageAllowedEndpoints(t *testing.T) {
	vars := NewSessionVars(nil)
	sv := GetSysVar(vardef.TiDBCloudStorageAllowedEndpoints)
	require.Equal(t, vardef.ScopeGlobal, sv.Scope)
	require.Empty(t, sv.Value)
	_, err := sv.Validate(vars, "*.example.com", vardef.ScopeSession)
	require.ErrorIs(t, err, errGlobalVariable)

	for _, tc := range []struct{ value, want string }{
		{"", ""},
		{"*", "*"},
		{" DB-TC ", "db-tc"},
		{"db-tc, *.Svc.Cluster.Local", "db-tc,*.svc.cluster.local"},
		{"example.com, * ,foo.example", "example.com,*,foo.example"},
		{"Storage.Example.COM, *.Private.Example,127.0.0.1,::1", "storage.example.com,*.private.example,127.0.0.1,::1"},
	} {
		value, err := sv.Validate(vars, tc.value, vardef.ScopeGlobal)
		require.NoError(t, err)
		require.Equal(t, tc.want, value)
	}
	for _, value := range []string{
		"**", "*.com", "*.local", "*.db-tc", "*.*.example.com", "*.bad..com", "*.127.0.0.1", "*.example.com:443",
		"-db", "db-", "db_tc", "123", "db-tc:9000",
		"*.example.com/path", "example.com,", ",example.com", "*,bad..example",
		"https://user:secret-value@example.com", "fe80::1%en0",
	} {
		_, err := sv.Validate(vars, value, vardef.ScopeGlobal)
		require.ErrorIs(t, err, ErrWrongValueForVar, value)
		require.NotContains(t, err.Error(), "secret-value")
	}
}

func TestTiDBTraceEventSysVar(t *testing.T) {
	t.Cleanup(func() {
		if fr := traceevent.GetFlightRecorder(); fr != nil {
			fr.Close()
		}
	})

	vars := NewSessionVars(nil)
	sv := GetSysVar(vardef.TiDBTraceEvent)

	if kerneltype.IsClassic() {
		err := sv.SetGlobal(context.Background(), vars, `{"enabled_categories": ["*"], "dump_trigger": {"type": "sampling", "sampling": 1}}`)
		require.Error(t, err)
		return
	}

	err := sv.SetGlobal(context.Background(), vars, `{"enabled_categories": ["*"], "dump_trigger": {"type": "sampling", "sampling": 1}}`)
	require.NoError(t, err)
	var config traceevent.FlightRecorderConfig
	config.EnabledCategories = []string{"*"}
	config.DumpTrigger.Type = "sampling"
	config.DumpTrigger.Sampling = 1
	require.Equal(t, traceevent.GetFlightRecorder().Config, &config)

	config.DumpTrigger.Sampling = 10
	config.EnabledCategories = []string{"general"}
	require.NoError(t, sv.SetGlobal(context.Background(), vars, `{"enabled_categories": ["general"], "dump_trigger": {"type": "sampling", "sampling": 10}}`))
	require.Equal(t, traceevent.GetFlightRecorder().Config, &config)

	require.NoError(t, sv.SetGlobal(context.Background(), vars, ""))
	require.Nil(t, traceevent.GetFlightRecorder())
}

func TestMaxExecutionTime(t *testing.T) {
	sv := GetSysVar(vardef.MaxExecutionTime)
	vars := NewSessionVars(nil)

	val, err := sv.Validate(vars, "-10", vardef.ScopeSession)
	require.NoError(t, err) // it has autoconvert out of range.
	require.Equal(t, "0", val)

	val, err = sv.Validate(vars, "99999", vardef.ScopeSession)
	require.NoError(t, err) // it has autoconvert out of range.
	require.Equal(t, "99999", val)

	require.Nil(t, sv.SetSessionFromHook(vars, "99999")) // sets
	require.Equal(t, uint64(99999), vars.MaxExecutionTime)
}

func TestDMLMaxExecutionTime(t *testing.T) {
	sv := GetSysVar(vardef.TiDBDMLMaxExecutionTime)
	require.NotNil(t, sv)
	require.Equal(t, vardef.ScopeGlobal|vardef.ScopeSession, sv.Scope)
	require.Equal(t, "0", sv.Value)
	require.True(t, sv.IsHintUpdatableVerified)

	vars := NewSessionVars(nil)
	val, err := sv.Validate(vars, "-10", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "0", val)

	val, err = sv.Validate(vars, "99999", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "99999", val)
	require.NoError(t, sv.SetSessionFromHook(vars, val))
	require.Equal(t, uint64(99999), vars.DMLMaxExecutionTime)
}

func TestTiDBMaxKeysRead(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("tidb_max_keys_read is not supported in NextGen, see TestTiDBMaxKeysReadInNextGen")
	}
	sv := GetSysVar(vardef.TiDBMaxKeysRead)
	require.NotNil(t, sv)
	vars := NewSessionVars(nil)

	// Negative values should be clipped to 0.
	val, err := sv.Validate(vars, "-1", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "0", val)

	// Zero is valid (unlimited).
	val, err = sv.Validate(vars, "0", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "0", val)

	// Positive values are accepted.
	val, err = sv.Validate(vars, "1000", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "1000", val)

	// SetSession sets MaxKeysRead.
	require.Nil(t, sv.SetSessionFromHook(vars, "500"))
	require.Equal(t, uint64(500), vars.MaxKeysRead)

	// IsHintUpdatableVerified must be true.
	require.True(t, sv.IsHintUpdatableVerified)
}

func TestTxnFileSysVars(t *testing.T) {
	vars := NewSessionVars(nil)

	t.Run("defaults and session propagation", func(t *testing.T) {
		enableTxnFile := GetSysVar("tidb_enable_txn_file")
		require.NotNil(t, enableTxnFile)
		require.Equal(t, vardef.ScopeGlobal|vardef.ScopeSession, enableTxnFile.Scope)
		require.Equal(t, vardef.Off, enableTxnFile.Value)

		val, err := enableTxnFile.Validate(vars, vardef.Off, vardef.ScopeSession)
		require.NoError(t, err)
		require.NoError(t, enableTxnFile.SetSessionFromHook(vars, val))
		require.True(t, vars.KVVars.DisableTxnFile)

		val, err = enableTxnFile.Validate(vars, vardef.On, vardef.ScopeSession)
		require.NoError(t, err)
		require.NoError(t, enableTxnFile.SetSessionFromHook(vars, val))
		require.False(t, vars.KVVars.DisableTxnFile)

		minMutationSize := GetSysVar(vardef.TiDBTxnFileMinMutationSize)
		require.NotNil(t, minMutationSize)
		require.Equal(t, vardef.ScopeGlobal|vardef.ScopeSession, minMutationSize.Scope)
		require.Equal(t, "0", minMutationSize.Value)
		require.Zero(t, vars.KVVars.TxnFileMinMutationSize)

		val, err = minMutationSize.Validate(vars, strconv.FormatUint(uint64(vardef.MinTiDBTxnFileMinMutationSize), 10), vardef.ScopeSession)
		require.NoError(t, err)
		require.NoError(t, minMutationSize.SetSessionFromHook(vars, val))
		require.Equal(t, uint64(vardef.MinTiDBTxnFileMinMutationSize), vars.KVVars.TxnFileMinMutationSize)
	})

	t.Run("rejects nonzero sizes below 1 MiB", func(t *testing.T) {
		minMutationSize := GetSysVar(vardef.TiDBTxnFileMinMutationSize)
		for _, val := range []string{"1", strconv.FormatUint(vardef.MinTiDBTxnFileMinMutationSize-1, 10)} {
			_, err := minMutationSize.Validate(vars, val, vardef.ScopeSession)
			require.Error(t, err)
		}

		val, err := minMutationSize.Validate(vars, "0", vardef.ScopeSession)
		require.NoError(t, err)
		require.Equal(t, "0", val)
	})

	t.Run("rejected size preserves previous value", func(t *testing.T) {
		minMutationSize := GetSysVar(vardef.TiDBTxnFileMinMutationSize)
		validSize := uint64(vardef.MinTiDBTxnFileMinMutationSize * 2)
		val, err := minMutationSize.Validate(vars, strconv.FormatUint(validSize, 10), vardef.ScopeSession)
		require.NoError(t, err)
		require.NoError(t, minMutationSize.SetSessionFromHook(vars, val))

		_, err = minMutationSize.Validate(vars, "1", vardef.ScopeSession)
		require.Error(t, err)
		require.Equal(t, validSize, vars.KVVars.TxnFileMinMutationSize)
	})
}

func TestGetMaxKeysRead(t *testing.T) {
	vars := NewSessionVars(nil)
	vars.MaxKeysRead = 100

	// Outside SELECT statement: returns 0.
	vars.StmtCtx.InSelectStmt = false
	require.Equal(t, uint64(0), vars.GetMaxKeysRead())

	// Inside SELECT statement: returns configured value.
	vars.StmtCtx.InSelectStmt = true
	require.Equal(t, uint64(100), vars.GetMaxKeysRead())

	// Zero means unlimited regardless of context.
	vars.MaxKeysRead = 0
	require.Equal(t, uint64(0), vars.GetMaxKeysRead())
}

func TestTiFlashMaxBytes(t *testing.T) {
	varNames := []string{vardef.TiDBMaxBytesBeforeTiFlashExternalJoin, vardef.TiDBMaxBytesBeforeTiFlashExternalGroupBy, vardef.TiDBMaxBytesBeforeTiFlashExternalSort}
	for index, varName := range varNames {
		sv := GetSysVar(varName)
		vars := NewSessionVars(nil)
		val, err := sv.Validate(vars, "-10", vardef.ScopeSession)
		require.NoError(t, err) // it has autoconvert out of range.
		require.Equal(t, "-1", val)
		val, err = sv.Validate(vars, "-10", vardef.ScopeGlobal)
		require.NoError(t, err) // it has autoconvert out of range.
		require.Equal(t, "-1", val)
		val, err = sv.Validate(vars, "100", vardef.ScopeSession)
		require.NoError(t, err)
		require.Equal(t, "100", val)

		_, err = sv.Validate(vars, strconv.FormatUint(uint64(math.MaxInt64)+1, 10), vardef.ScopeSession)
		// can not autoconvert because the input is out of the range of Int64
		require.Error(t, err)

		require.Nil(t, sv.SetSessionFromHook(vars, "10000")) // sets
		switch index {
		case 0:
			require.Equal(t, int64(10000), vars.TiFlashMaxBytesBeforeExternalJoin)
		case 1:
			require.Equal(t, int64(10000), vars.TiFlashMaxBytesBeforeExternalGroupBy)
		case 2:
			require.Equal(t, int64(10000), vars.TiFlashMaxBytesBeforeExternalSort)
		}
	}
}

func TestTiFlashMemQuotaQueryPerNode(t *testing.T) {
	// test TiFlash query memory threshold
	sv := GetSysVar(vardef.TiFlashMemQuotaQueryPerNode)
	vars := NewSessionVars(nil)
	val, err := sv.Validate(vars, "-10", vardef.ScopeSession)
	require.NoError(t, err) // it has been auto converted if out of range
	require.Equal(t, "-1", val)
	val, err = sv.Validate(vars, "-10", vardef.ScopeGlobal)
	require.NoError(t, err) // it has been auto converted if out of range
	require.Equal(t, "-1", val)
	val, err = sv.Validate(vars, "100", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "100", val)
	_, err = sv.Validate(vars, strconv.FormatUint(uint64(math.MaxInt64)+1, 10), vardef.ScopeSession)
	// can not autoconvert because the input is out of the range of Int64
	require.Error(t, err)
	require.Nil(t, sv.SetSessionFromHook(vars, "10000")) // sets
	require.Equal(t, int64(10000), vars.TiFlashMaxQueryMemoryPerNode)
}

func TestTiFlashQuerySpillRatio(t *testing.T) {
	// test TiFlash auto spill ratio
	sv := GetSysVar(vardef.TiFlashQuerySpillRatio)
	vars := NewSessionVars(nil)
	val, err := sv.Validate(vars, "-10", vardef.ScopeSession)
	require.NoError(t, err) // it has been auto converted if out of range
	require.Equal(t, "0", val)
	val, err = sv.Validate(vars, "-10", vardef.ScopeGlobal)
	require.NoError(t, err) // it has been auto converted if out of range
	require.Equal(t, "0", val)
	_, err = sv.Validate(vars, "100", vardef.ScopeSession)
	require.Error(t, err)
	_, err = sv.Validate(vars, "0.9", vardef.ScopeSession)
	require.Error(t, err)
	val, err = sv.Validate(vars, "0.85", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "0.85", val)
	require.Nil(t, sv.SetSessionFromHook(vars, "0.75")) // sets
	require.Equal(t, 0.75, vars.TiFlashQuerySpillRatio)
}

func TestTiDBTTLJobEnableSetGlobalUpdatesLocalWithoutExternalWorkload(t *testing.T) {
	vars := NewSessionVars(nil)
	sv := GetSysVar(vardef.TiDBTTLJobEnable)
	require.NotNil(t, sv)

	originalEnable := vardef.EnableTTLJob.Load()
	originalHook := UpdateExternalWorkloadTTLJobEnable
	t.Cleanup(func() {
		vardef.EnableTTLJob.Store(originalEnable)
		UpdateExternalWorkloadTTLJobEnable = originalHook
	})

	vardef.EnableTTLJob.Store(false)
	boom := fmt.Errorf("boom")
	UpdateExternalWorkloadTTLJobEnable = func(context.Context, bool) error {
		return boom
	}
	require.NoError(t, sv.SetGlobal(context.Background(), vars, vardef.On))
	require.True(t, vardef.EnableTTLJob.Load())
}

func TestTiFlashHashJoinVersion(t *testing.T) {
	vars := NewSessionVars(nil)
	sv := GetSysVar(vardef.TiFlashHashJoinVersion)
	// set error value
	_, err := sv.Validation(vars, "invalid", "invalid", vardef.ScopeSession)
	require.NotNil(t, err)
	// set valid value
	_, err = sv.Validation(vars, "legacy", "legacy", vardef.ScopeSession)
	require.NoError(t, err)
	_, err = sv.Validation(vars, "optimized", "optimized", vardef.ScopeSession)
	require.NoError(t, err)
	_, err = sv.Validation(vars, "Legacy", "Legacy", vardef.ScopeSession)
	require.NoError(t, err)
	_, err = sv.Validation(vars, "Optimized", "Optimized", vardef.ScopeSession)
	require.NoError(t, err)
	_, err = sv.Validation(vars, "LegaCy", "LegaCy", vardef.ScopeSession)
	require.NoError(t, err)
	_, err = sv.Validation(vars, "OptimiZed", "OptimiZed", vardef.ScopeSession)
	require.NoError(t, err)
}

func TestCollationServer(t *testing.T) {
	sv := GetSysVar(vardef.CollationServer)
	vars := NewSessionVars(nil)

	val, err := sv.Validate(vars, "LATIN1_bin", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "latin1_bin", val) // test normalization

	_, err = sv.Validate(vars, "BOGUSCOLLation", vardef.ScopeSession)
	require.Equal(t, "[ddl:1273]Unknown collation: 'BOGUSCOLLation'", err.Error())

	require.Nil(t, sv.SetSessionFromHook(vars, "latin1_bin"))
	require.Equal(t, "latin1", vars.systems[vardef.CharacterSetServer]) // check it also changes charset.

	require.Nil(t, sv.SetSessionFromHook(vars, "utf8mb4_bin"))
	require.Equal(t, "utf8mb4", vars.systems[vardef.CharacterSetServer]) // check it also changes charset.
}

func TestDefaultCollationForUTF8MB4(t *testing.T) {
	sv := GetSysVar(vardef.DefaultCollationForUTF8MB4)
	vars := NewSessionVars(nil)

	// test normalization
	val, err := sv.Validate(vars, "utf8mb4_BIN", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "utf8mb4_bin", val)
	warn := vars.StmtCtx.GetWarnings()[0].Err
	require.Equal(t, "[variable:1681]Updating 'default_collation_for_utf8mb4' is deprecated. It will be made read-only in a future release.", warn.Error())
	val, err = sv.Validate(vars, "utf8mb4_GENeral_CI", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, "utf8mb4_general_ci", val)
	warn = vars.StmtCtx.GetWarnings()[0].Err
	require.Equal(t, "[variable:1681]Updating 'default_collation_for_utf8mb4' is deprecated. It will be made read-only in a future release.", warn.Error())
	val, err = sv.Validate(vars, "utf8mb4_0900_AI_CI", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "utf8mb4_0900_ai_ci", val)
	warn = vars.StmtCtx.GetWarnings()[0].Err
	require.Equal(t, "[variable:1681]Updating 'default_collation_for_utf8mb4' is deprecated. It will be made read-only in a future release.", warn.Error())
	// test set variable failed
	_, err = sv.Validate(vars, "LATIN1_bin", vardef.ScopeSession)
	require.EqualError(t, err, ErrInvalidDefaultUTF8MB4Collation.GenWithStackByArgs("latin1_bin").Error())
}

func TestTimeZone(t *testing.T) {
	sv := GetSysVar(vardef.TimeZone)
	vars := NewSessionVars(nil)

	// TiDB uses the Golang TZ library, so TZs are case-sensitive.
	// Unfortunately this is not strictly MySQL compatible. i.e.
	// This should not fail:
	// val, err := sv.Validate(vars, "America/EDMONTON", ScopeSession)
	// See: https://github.com/pingcap/tidb/issues/8087

	val, err := sv.Validate(vars, "America/Edmonton", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "America/Edmonton", val)

	val, err = sv.Validate(vars, "+10:00", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "+10:00", val)

	val, err = sv.Validate(vars, "UTC", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "UTC", val)

	val, err = sv.Validate(vars, "+00:00", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "+00:00", val)

	require.Nil(t, sv.SetSessionFromHook(vars, "UTC")) // sets
	tz, err := timeutil.ParseTimeZone("UTC")
	require.NoError(t, err)
	require.Equal(t, tz, vars.TimeZone)
}

func TestTxnIsolation(t *testing.T) {
	sv := GetSysVar(vardef.TxnIsolation)
	vars := NewSessionVars(nil)

	_, err := sv.Validate(vars, "on", vardef.ScopeSession)
	require.Equal(t, "[variable:1231]Variable 'tx_isolation' can't be set to the value of 'on'", err.Error())

	val, err := sv.Validate(vars, "read-COMMitted", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "READ-COMMITTED", val)

	_, err = sv.Validate(vars, "Serializable", vardef.ScopeSession)
	require.Equal(t, "[variable:8048]The isolation level 'SERIALIZABLE' is not supported. Set tidb_skip_isolation_level_check=1 to skip this error", err.Error())

	_, err = sv.Validate(vars, "read-uncommitted", vardef.ScopeSession)
	require.Equal(t, "[variable:8048]The isolation level 'READ-UNCOMMITTED' is not supported. Set tidb_skip_isolation_level_check=1 to skip this error", err.Error())

	// Enable global skip isolation check doesn't affect current session
	require.Nil(t, GetSysVar(vardef.TiDBSkipIsolationLevelCheck).SetGlobalFromHook(context.Background(), vars, "ON", true))
	_, err = sv.Validate(vars, "Serializable", vardef.ScopeSession)
	require.Equal(t, "[variable:8048]The isolation level 'SERIALIZABLE' is not supported. Set tidb_skip_isolation_level_check=1 to skip this error", err.Error())

	// Enable session skip isolation check
	require.Nil(t, GetSysVar(vardef.TiDBSkipIsolationLevelCheck).SetSessionFromHook(vars, "ON"))

	val, err = sv.Validate(vars, "Serializable", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "SERIALIZABLE", val)

	// Init TiDBSkipIsolationLevelCheck like what loadCommonGlobalVariables does
	vars = NewSessionVars(nil)
	require.NoError(t, vars.SetSystemVarWithRelaxedValidation(vardef.TiDBSkipIsolationLevelCheck, "1"))
	val, err = sv.Validate(vars, "Serializable", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "SERIALIZABLE", val)
}

func TestTiDBMultiStatementMode(t *testing.T) {
	sv := GetSysVar(vardef.TiDBMultiStatementMode)
	vars := NewSessionVars(nil)

	val, err := sv.Validate(vars, "on", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "ON", val)
	require.Nil(t, sv.SetSessionFromHook(vars, val))
	require.Equal(t, 1, vars.MultiStatementMode)

	val, err = sv.Validate(vars, "0", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "OFF", val)
	require.Nil(t, sv.SetSessionFromHook(vars, val))
	require.Equal(t, 0, vars.MultiStatementMode)

	val, err = sv.Validate(vars, "Warn", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "WARN", val)
	require.Nil(t, sv.SetSessionFromHook(vars, val))
	require.Equal(t, 2, vars.MultiStatementMode)
}

func TestReadOnlyNoop(t *testing.T) {
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock
	noopFuncs := GetSysVar(vardef.TiDBEnableNoopFuncs)

	// For session scope
	for _, name := range []string{vardef.TxReadOnly, vardef.TransactionReadOnly} {
		sv := GetSysVar(name)
		val, err := sv.Validate(vars, "on", vardef.ScopeSession)
		require.Equal(t, "[variable:1235]function READ ONLY has only noop implementation in tidb now, use tidb_enable_noop_functions to enable these functions", err.Error())
		require.Equal(t, "OFF", val)

		require.NoError(t, noopFuncs.SetSessionFromHook(vars, "ON"))
		_, err = sv.Validate(vars, "on", vardef.ScopeSession)
		require.NoError(t, err)
		require.NoError(t, noopFuncs.SetSessionFromHook(vars, "OFF")) // restore default.
	}

	// For global scope
	for _, name := range []string{vardef.TxReadOnly, vardef.TransactionReadOnly, vardef.OfflineMode, vardef.SuperReadOnly, vardef.ReadOnly} {
		sv := GetSysVar(name)
		val, err := sv.Validate(vars, "on", vardef.ScopeGlobal)
		if name == vardef.OfflineMode {
			require.Equal(t, "[variable:1235]function OFFLINE MODE has only noop implementation in tidb now, use tidb_enable_noop_functions to enable these functions", err.Error())
		} else {
			require.Equal(t, "[variable:1235]function READ ONLY has only noop implementation in tidb now, use tidb_enable_noop_functions to enable these functions", err.Error())
		}
		require.Equal(t, "OFF", val)
		require.NoError(t, vars.GlobalVarsAccessor.SetGlobalSysVar(context.Background(), vardef.TiDBEnableNoopFuncs, "ON"))
		_, err = sv.Validate(vars, "on", vardef.ScopeGlobal)
		require.NoError(t, err)
		require.NoError(t, vars.GlobalVarsAccessor.SetGlobalSysVar(context.Background(), vardef.TiDBEnableNoopFuncs, "OFF"))
	}
}

func TestSkipInit(t *testing.T) {
	sv := SysVar{Scope: vardef.ScopeGlobal, Name: "skipinit1", Value: vardef.On, Type: vardef.TypeBool}
	require.True(t, sv.SkipInit())

	sv = SysVar{Scope: vardef.ScopeGlobal | vardef.ScopeSession, Name: "skipinit1", Value: vardef.On, Type: vardef.TypeBool}
	require.False(t, sv.SkipInit())

	sv = SysVar{Scope: vardef.ScopeSession, Name: "skipinit1", Value: vardef.On, Type: vardef.TypeBool}
	require.False(t, sv.SkipInit())

	sv = SysVar{Scope: vardef.ScopeSession, Name: "skipinit1", Value: vardef.On, Type: vardef.TypeBool, skipInit: true}
	require.True(t, sv.SkipInit())
}

func TestSessionGetterFuncs(t *testing.T) {
	vars := NewSessionVars(nil)
	val, err := vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBCurrentTS)
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("%d", vars.TxnCtx.StartTS), val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBLastTxnInfo)
	require.NoError(t, err)
	require.Equal(t, vars.LastTxnInfo, val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBLastQueryInfo)
	require.NoError(t, err)
	info, err := json.Marshal(vars.LastQueryInfo)
	require.NoError(t, err)
	require.Equal(t, string(info), val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBFoundInPlanCache)
	require.NoError(t, err)
	require.Equal(t, BoolToOnOff(vars.PrevFoundInPlanCache), val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBFoundInBinding)
	require.NoError(t, err)
	require.Equal(t, BoolToOnOff(vars.PrevFoundInBinding), val)
}

func TestInstanceScopedVars(t *testing.T) {
	vars := NewSessionVars(nil)
	val, err := vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBGeneralLog)
	require.NoError(t, err)
	require.Equal(t, BoolToOnOff(vardef.ProcessGeneralLog.Load()), val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBPProfSQLCPU)
	require.NoError(t, err)
	expected := "0"
	if vardef.EnablePProfSQLCPU.Load() {
		expected = "1"
	}
	require.Equal(t, expected, val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBExpensiveQueryTimeThreshold)
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("%d", atomic.LoadUint64(&vardef.ExpensiveQueryTimeThreshold)), val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBExpensiveTxnTimeThreshold)
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("%d", atomic.LoadUint64(&vardef.ExpensiveTxnTimeThreshold)), val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBMemoryUsageAlarmRatio)
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("%g", vardef.MemoryUsageAlarmRatio.Load()), val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBMemoryUsageAlarmKeepRecordNum)
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("%d", vardef.MemoryUsageAlarmKeepRecordNum.Load()), val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBForcePriority)
	require.NoError(t, err)
	require.Equal(t, mysql.Priority2Str[mysql.PriorityEnum(atomic.LoadInt32(&vardef.ForcePriority))], val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBDDLSlowOprThreshold)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatUint(uint64(atomic.LoadUint32(&vardef.DDLSlowOprThreshold)), 10), val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.PluginDir)
	require.NoError(t, err)
	require.Equal(t, config.GetGlobalConfig().Instance.PluginDir, val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.PluginLoad)
	require.NoError(t, err)
	require.Equal(t, config.GetGlobalConfig().Instance.PluginLoad, val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBSlowLogThreshold)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatUint(atomic.LoadUint64(&config.GetGlobalConfig().Instance.SlowThreshold), 10), val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBRecordPlanInSlowLog)
	require.NoError(t, err)
	enabled := atomic.LoadUint32(&config.GetGlobalConfig().Instance.RecordPlanInSlowLog) == 1
	require.Equal(t, BoolToOnOff(enabled), val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBEnableSlowLog)
	require.NoError(t, err)
	require.Equal(t, BoolToOnOff(config.GetGlobalConfig().Instance.EnableSlowLog.Load()), val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBCheckMb4ValueInUTF8)
	require.NoError(t, err)
	require.Equal(t, BoolToOnOff(config.GetGlobalConfig().Instance.CheckMb4ValueInUTF8.Load()), val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBEnableCollectExecutionInfo)
	require.NoError(t, err)
	require.Equal(t, BoolToOnOff(config.GetGlobalConfig().Instance.EnableCollectExecutionInfo.Load()), val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBConfig)
	require.NoError(t, err)
	expected, err = config.GetJSONConfig()
	require.NoError(t, err)
	require.Equal(t, expected, val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBLogFileMaxDays)
	require.NoError(t, err)
	require.Equal(t, fmt.Sprint(vardef.GlobalLogMaxDays.Load()), val)

	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBRCReadCheckTS)
	require.NoError(t, err)
	require.Equal(t, BoolToOnOff(vardef.EnableRCReadCheckTS.Load()), val)
}

func TestSecureAuth(t *testing.T) {
	sv := GetSysVar(vardef.SecureAuth)
	vars := NewSessionVars(nil)
	_, err := sv.Validate(vars, "OFF", vardef.ScopeGlobal)
	require.Equal(t, "[variable:1231]Variable 'secure_auth' can't be set to the value of 'OFF'", err.Error())
	val, err := sv.Validate(vars, "ON", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, "ON", val)
}

func TestTiDBReplicaRead(t *testing.T) {
	sv := GetSysVar(vardef.TiDBReplicaRead)
	vars := NewSessionVars(nil)
	val, err := sv.Validate(vars, "follower", vardef.ScopeGlobal)
	if kerneltype.IsNextGen() {
		require.Error(t, err)
		require.True(t, ErrNotSupportedInNextGen.Equal(err))
		require.Equal(t, "leader", val)
	} else {
		require.Equal(t, val, "follower")
		require.NoError(t, err)
	}
}

func TestSQLAutoIsNull(t *testing.T) {
	svSQL, svNoop := GetSysVar(vardef.SQLAutoIsNull), GetSysVar(vardef.TiDBEnableNoopFuncs)
	vars := NewSessionVars(nil)
	vars.GlobalVarsAccessor = NewMockGlobalAccessor4Tests()
	_, err := svSQL.Validate(vars, "ON", vardef.ScopeSession)
	require.True(t, terror.ErrorEqual(err, ErrFunctionsNoopImpl))
	// change tidb_enable_noop_functions to 1, it will success
	require.NoError(t, svNoop.SetSessionFromHook(vars, "ON"))
	_, err = svSQL.Validate(vars, "ON", vardef.ScopeSession)
	require.NoError(t, err)
	require.NoError(t, svSQL.SetSessionFromHook(vars, "ON"))
	res, ok := vars.GetSystemVar(vardef.SQLAutoIsNull)
	require.True(t, ok)
	require.Equal(t, "ON", res)
	// restore tidb_enable_noop_functions to 0 failed, as sql_auto_is_null is 1
	_, err = svNoop.Validate(vars, "OFF", vardef.ScopeSession)
	require.True(t, terror.ErrorEqual(err, errValueNotSupportedWhen))
	// after set sql_auto_is_null to 0, restore success
	require.NoError(t, svSQL.SetSessionFromHook(vars, "OFF"))
	require.NoError(t, svNoop.SetSessionFromHook(vars, "OFF"))

	// Only test validate as MockGlobalAccessor do not support SetGlobalSysVar
	_, err = svSQL.Validate(vars, "ON", vardef.ScopeGlobal)
	require.True(t, terror.ErrorEqual(err, ErrFunctionsNoopImpl))
}

func TestLastInsertID(t *testing.T) {
	vars := NewSessionVars(nil)
	val, err := vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.LastInsertID)
	require.NoError(t, err)
	require.Equal(t, val, "0")

	vars.StmtCtx.PrevLastInsertID = 21
	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.LastInsertID)
	require.NoError(t, err)
	require.Equal(t, val, "21")

	vars.StmtCtx.PrevLastInsertID = 9223372036854775809
	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.LastInsertID)
	require.NoError(t, err)
	require.Equal(t, val, "9223372036854775809")

	f := GetSysVar("last_insert_id")
	d, valType, flag := f.GetNativeValType(val)
	require.Equal(t, valType, mysql.TypeLonglong)
	require.Equal(t, flag, mysql.BinaryFlag|mysql.UnsignedFlag)
	require.Equal(t, d.GetUint64(), uint64(9223372036854775809))
}

func TestTimestamp(t *testing.T) {
	vars := NewSessionVars(nil)
	val, err := vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.Timestamp)
	require.NoError(t, err)
	require.NotEqual(t, "", val)

	vars.systems[vardef.Timestamp] = "10"
	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.Timestamp)
	require.NoError(t, err)
	require.Equal(t, "10", val)

	vars.systems[vardef.Timestamp] = "0" // set to default
	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.Timestamp)
	require.NoError(t, err)
	require.NotEqual(t, "", val)
	require.NotEqual(t, "10", val)

	// Test validating a value that less than the minimum one.
	sv := GetSysVar(vardef.Timestamp)
	_, err = sv.Validate(vars, "-5", vardef.ScopeSession)
	require.NoError(t, err)
	warn := vars.StmtCtx.GetWarnings()[0].Err
	require.Equal(t, "[variable:1292]Truncated incorrect timestamp value: '-5'", warn.Error())

	// Test validating values that larger than the maximum one.
	_, err = sv.Validate(vars, "3147483698", vardef.ScopeSession)
	require.Equal(t, "[variable:1231]Variable 'timestamp' can't be set to the value of '3147483698'", err.Error())

	_, err = sv.Validate(vars, "2147483648", vardef.ScopeSession)
	require.Equal(t, "[variable:1231]Variable 'timestamp' can't be set to the value of '2147483648'", err.Error())

	// Test validating the maximum value.
	_, err = sv.Validate(vars, "2147483647", vardef.ScopeSession)
	require.NoError(t, err)
}

func TestIdentity(t *testing.T) {
	vars := NewSessionVars(nil)
	val, err := vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.Identity)
	require.NoError(t, err)
	require.Equal(t, val, "0")

	vars.StmtCtx.PrevLastInsertID = 21
	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.Identity)
	require.NoError(t, err)
	require.Equal(t, val, "21")
}

func TestLcTimeNamesReadOnly(t *testing.T) {
	sv := GetSysVar("lc_time_names")
	vars := NewSessionVars(nil)
	vars.GlobalVarsAccessor = NewMockGlobalAccessor4Tests()
	_, err := sv.Validate(vars, "newvalue", vardef.ScopeGlobal)
	require.Error(t, err)
}

func TestLcMessages(t *testing.T) {
	sv := GetSysVar("lc_messages")
	vars := NewSessionVars(nil)
	vars.GlobalVarsAccessor = NewMockGlobalAccessor4Tests()
	_, err := sv.Validate(vars, "zh_CN", vardef.ScopeGlobal)
	require.NoError(t, err)
	err = sv.SetSessionFromHook(vars, "zh_CN")
	require.NoError(t, err)
	val, err := vars.GetSessionOrGlobalSystemVar(context.Background(), "lc_messages")
	require.NoError(t, err)
	require.Equal(t, val, "zh_CN")
}

func TestDDLWorkers(t *testing.T) {
	svWorkerCount, svBatchSize := GetSysVar(vardef.TiDBDDLReorgWorkerCount), GetSysVar(vardef.TiDBDDLReorgBatchSize)
	vars := NewSessionVars(nil)
	vars.GlobalVarsAccessor = NewMockGlobalAccessor4Tests()

	val, err := svWorkerCount.Validate(vars, "-100", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, val, "1") // converts it to min value
	val, err = svWorkerCount.Validate(vars, "1234", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, val, "256") // converts it to max value
	val, err = svWorkerCount.Validate(vars, "100", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, val, "100") // unchanged

	val, err = svBatchSize.Validate(vars, "10", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, val, fmt.Sprint(vardef.MinDDLReorgBatchSize)) // converts it to min value
	val, err = svBatchSize.Validate(vars, "999999", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, val, fmt.Sprint(vardef.MaxDDLReorgBatchSize)) // converts it to max value
	val, err = svBatchSize.Validate(vars, "100", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, val, "100") // unchanged
}

func TestDefaultCharsetAndCollation(t *testing.T) {
	vars := NewSessionVars(nil)
	val, err := vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.CharacterSetConnection)
	require.NoError(t, err)
	require.Equal(t, val, mysql.DefaultCharset)
	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.CollationConnection)
	require.NoError(t, err)
	require.Equal(t, val, mysql.DefaultCollationName)
}

func TestIndexMergeSwitcher(t *testing.T) {
	vars := NewSessionVars(nil)
	vars.GlobalVarsAccessor = NewMockGlobalAccessor4Tests()
	val, err := vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBEnableIndexMerge)
	require.NoError(t, err)
	require.Equal(t, vardef.DefTiDBEnableIndexMerge, true)
	require.Equal(t, BoolToOnOff(vardef.DefTiDBEnableIndexMerge), val)
}

func TestNetBufferLength(t *testing.T) {
	netBufferLength := GetSysVar(vardef.NetBufferLength)
	vars := NewSessionVars(nil)
	vars.GlobalVarsAccessor = NewMockGlobalAccessor4Tests()

	val, err := netBufferLength.Validate(vars, "1", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, "1024", val) // converts it to min value
	val, err = netBufferLength.Validate(vars, "10485760", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, "1048576", val) // converts it to max value
	val, err = netBufferLength.Validate(vars, "524288", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, "524288", val) // unchanged
}

func TestTiDBBatchPendingTiFlashCount(t *testing.T) {
	sv := GetSysVar(vardef.TiDBBatchPendingTiFlashCount)
	vars := NewSessionVars(nil)
	val, err := sv.Validate(vars, "-10", vardef.ScopeSession)
	require.NoError(t, err) // it has autoconvert out of range.
	require.Equal(t, "0", val)

	val, err = sv.Validate(vars, "9999", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "9999", val)

	_, err = sv.Validate(vars, "1.5", vardef.ScopeSession)
	require.Error(t, err)
	require.EqualError(t, err, "[variable:1232]Incorrect argument type to variable 'tidb_batch_pending_tiflash_count'")
}

func TestTiDBMemQuotaQuery(t *testing.T) {
	sv := GetSysVar(vardef.TiDBMemQuotaQuery)
	vars := NewSessionVars(nil)

	memory.SetupGlobalMemArbitratorForTest(t.TempDir())
	defer memory.CleanupGlobalMemArbitratorForTest()
	memory.SetGlobalMemArbitratorWorkMode(memory.ArbitratorModeDisableName)
	require.Equal(t, "-2", sv.Value)
	oldLimit := memory.ServerMemoryLimit.Load()
	memory.ServerMemoryLimit.Store(8 << 30)
	defer memory.ServerMemoryLimit.Store(oldLimit)

	require.False(t, memory.UsingGlobalMemArbitration())
	require.NoError(t, vars.SetSystemVar(vardef.TiDBMemQuotaQuery, "-2"))
	require.Equal(t, int64(vardef.DefTiDBMemQuotaQuery), vars.MemQuotaQuery)
	require.Equal(t, int64(vardef.DefTiDBMemQuotaQuery), vars.MemTracker.GetBytesLimit())
	require.True(t, memory.SetGlobalMemArbitratorWorkMode(memory.ArbitratorModePriorityName))
	require.True(t, memory.UsingGlobalMemArbitration())
	require.NoError(t, vars.SetSystemVar(vardef.TiDBMemQuotaQuery, "-2"))
	require.Equal(t, int64(4<<30), vars.MemQuotaQuery)
	require.Equal(t, int64(4<<30), vars.MemTracker.GetBytesLimit())
	value, ok := vars.GetSystemVar(vardef.TiDBMemQuotaQuery)
	require.True(t, ok)
	require.Equal(t, "-2", value)

	memory.ServerMemoryLimit.Store(12 << 30)
	require.Equal(t, int64(4<<30), vars.MemQuotaQuery)
	require.NoError(t, vars.SetSystemVar(vardef.TiDBMemQuotaQuery, "-2"))
	require.Equal(t, int64(6<<30), vars.MemQuotaQuery)
	for _, tc := range []struct {
		limit uint64
		quota int64
	}{{0, 0}, {512 << 20, 1 << 30}, {2 << 30, 1 << 30}} {
		memory.ServerMemoryLimit.Store(tc.limit)
		require.NoError(t, vars.SetSystemVar(vardef.TiDBMemQuotaQuery, "-2"))
		require.Equal(t, tc.quota, vars.MemQuotaQuery)
	}
	for _, val := range []string{"0", "-1", "1024", "1073741824"} {
		require.NoError(t, vars.SetSystemVar(vardef.TiDBMemQuotaQuery, val))
		expected, err := strconv.ParseInt(val, 10, 64)
		require.NoError(t, err)
		require.Equal(t, expected, vars.MemQuotaQuery)
	}

	for _, scope := range []vardef.ScopeFlag{vardef.ScopeGlobal, vardef.ScopeSession} {
		newVal := 32 * 1024 * 1024
		val, err := sv.Validate(vars, fmt.Sprintf("%d", newVal), scope)
		require.Equal(t, val, "33554432")
		require.NoError(t, err)

		// min value out of range
		newVal = -3
		expected := -2
		val, err = sv.Validate(vars, fmt.Sprintf("%d", newVal), scope)
		// expected to truncate
		require.Equal(t, val, fmt.Sprintf("%d", expected))
		require.NoError(t, err)
	}
}

func TestTiDBQueryLogMaxLen(t *testing.T) {
	sv := GetSysVar(vardef.TiDBQueryLogMaxLen)
	vars := NewSessionVars(nil)

	newVal := 32 * 1024 * 1024
	val, err := sv.Validate(vars, fmt.Sprintf("%d", newVal), vardef.ScopeGlobal)
	require.Equal(t, val, "33554432")
	require.NoError(t, err)

	// out of range
	newVal = 1073741825
	expected := 1073741824
	val, err = sv.Validate(vars, fmt.Sprintf("%d", newVal), vardef.ScopeGlobal)
	// expected to truncate
	require.Equal(t, val, fmt.Sprintf("%d", expected))
	require.NoError(t, err)

	// min value out of range
	newVal = -2
	expected = 0
	val, err = sv.Validate(vars, fmt.Sprintf("%d", newVal), vardef.ScopeGlobal)
	// expected to set to min value
	require.Equal(t, val, fmt.Sprintf("%d", expected))
	require.NoError(t, err)
}

func TestTiDBCommitterConcurrency(t *testing.T) {
	sv := GetSysVar(vardef.TiDBCommitterConcurrency)
	vars := NewSessionVars(nil)

	newVal := 1024
	val, err := sv.Validate(vars, fmt.Sprintf("%d", newVal), vardef.ScopeGlobal)
	require.Equal(t, val, "1024")
	require.NoError(t, err)

	// out of range
	newVal = 10001
	expected := 10000
	val, err = sv.Validate(vars, fmt.Sprintf("%d", newVal), vardef.ScopeGlobal)
	// expected to truncate
	require.Equal(t, val, fmt.Sprintf("%d", expected))
	require.NoError(t, err)

	// min value out of range
	newVal = 0
	expected = 1
	val, err = sv.Validate(vars, fmt.Sprintf("%d", newVal), vardef.ScopeGlobal)
	// expected to set to min value
	require.Equal(t, val, fmt.Sprintf("%d", expected))
	require.NoError(t, err)
}

func TestTiDBDDLFlashbackConcurrency(t *testing.T) {
	sv := GetSysVar(vardef.TiDBDDLFlashbackConcurrency)
	vars := NewSessionVars(nil)

	newVal := 128
	val, err := sv.Validate(vars, fmt.Sprintf("%d", newVal), vardef.ScopeGlobal)
	require.Equal(t, val, "128")
	require.NoError(t, err)

	// out of range
	newVal = vardef.MaxConfigurableConcurrency + 1
	expected := vardef.MaxConfigurableConcurrency
	val, err = sv.Validate(vars, fmt.Sprintf("%d", newVal), vardef.ScopeGlobal)
	// expected to truncate
	require.Equal(t, val, fmt.Sprintf("%d", expected))
	require.NoError(t, err)

	// min value out of range
	newVal = 0
	expected = 1
	val, err = sv.Validate(vars, fmt.Sprintf("%d", newVal), vardef.ScopeGlobal)
	// expected to set to min value
	require.Equal(t, val, fmt.Sprintf("%d", expected))
	require.NoError(t, err)
}

func TestDefaultMemoryDebugModeValue(t *testing.T) {
	vars := NewSessionVars(nil)
	val, err := vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBMemoryDebugModeMinHeapInUse)
	require.NoError(t, err)
	require.Equal(t, val, "0")
	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBMemoryDebugModeAlarmRatio)
	require.NoError(t, err)
	require.Equal(t, val, "0")
}

func TestSetTIDBDistributeReorg(t *testing.T) {
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock

	// Set to on
	err := mock.SetGlobalSysVar(context.Background(), vardef.TiDBEnableDistTask, vardef.On)
	require.NoError(t, err)
	val, err := mock.GetGlobalSysVar(vardef.TiDBEnableDistTask)
	require.NoError(t, err)
	require.Equal(t, vardef.On, val)

	// Set to off
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBEnableDistTask, vardef.Off)
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBEnableDistTask)
	require.NoError(t, err)
	require.Equal(t, vardef.Off, val)
}

func TestDefaultPartitionPruneMode(t *testing.T) {
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock
	val, err := vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBPartitionPruneMode)
	require.NoError(t, err)
	require.Equal(t, "dynamic", val)
	require.Equal(t, "dynamic", vardef.DefTiDBPartitionPruneMode)
}

func TestSetTIDBFastDDL(t *testing.T) {
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock
	fastDDL := GetSysVar(vardef.TiDBDDLEnableFastReorg)

	// Default true
	require.Equal(t, fastDDL.Value, vardef.On)

	// Set to On
	err := mock.SetGlobalSysVar(context.Background(), vardef.TiDBDDLEnableFastReorg, vardef.On)
	require.NoError(t, err)
	val, err1 := mock.GetGlobalSysVar(vardef.TiDBDDLEnableFastReorg)
	require.NoError(t, err1)
	require.Equal(t, vardef.On, val)

	// Set to off
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBDDLEnableFastReorg, vardef.Off)
	require.NoError(t, err)
	val, err1 = mock.GetGlobalSysVar(vardef.TiDBDDLEnableFastReorg)
	require.NoError(t, err1)
	require.Equal(t, vardef.Off, val)
}

func TestSetTIDBDiskQuota(t *testing.T) {
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock
	diskQuota := GetSysVar(vardef.TiDBDDLDiskQuota)
	var (
		gb  int64 = 1024 * 1024 * 1024
		pb  int64 = 1024 * 1024 * 1024 * 1024 * 1024
		err error
		val string
	)
	// Default 100 GB
	require.Equal(t, diskQuota.Value, strconv.FormatInt(100*gb, 10))

	// MinValue is 100 GB, set to 50 Gb is not allowed
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBDDLDiskQuota, strconv.FormatInt(50*gb, 10))
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBDDLDiskQuota)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatInt(100*gb, 10), val)

	// Set to 100 GB
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBDDLDiskQuota, strconv.FormatInt(100*gb, 10))
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBDDLDiskQuota)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatInt(100*gb, 10), val)

	// Set to 200 GB
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBDDLDiskQuota, strconv.FormatInt(200*gb, 10))
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBDDLDiskQuota)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatInt(200*gb, 10), val)

	// Set to 1 Pb
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBDDLDiskQuota, strconv.FormatInt(pb, 10))
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBDDLDiskQuota)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatInt(pb, 10), val)

	// MaxValue is 1 PB, set to 2 Pb is not allowed, it will set back to 1 PB max allowed value.
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBDDLDiskQuota, strconv.FormatInt(2*pb, 10))
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBDDLDiskQuota)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatInt(pb, 10), val)
}

func TestTiDBServerMemoryLimit(t *testing.T) {
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock
	var (
		mb  uint64 = 1 << 20
		err error
		val string
	)
	// Test tidb_server_memory_limit
	serverMemoryLimit := GetSysVar(vardef.TiDBServerMemoryLimit)
	// Check default value
	require.Equal(t, serverMemoryLimit.Value, vardef.DefTiDBServerMemoryLimit)

	// MinValue is 512 MB
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimit, strconv.FormatUint(100*mb, 10))
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimit)
	require.NoError(t, err)
	require.Equal(t, "512MB", val)

	// Test Close
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimit, strconv.FormatUint(0, 10))
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimit)
	require.NoError(t, err)
	require.Equal(t, "0", val)

	// Test MaxValue
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimit, strconv.FormatUint(math.MaxUint64, 10))
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimit)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatUint(math.MaxUint64, 10), val)

	// Test Normal Value
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimit, strconv.FormatUint(1024*mb, 10))
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimit)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatUint(1024*mb, 10), val)

	// Test tidb_server_memory_limit_sess_min_size
	serverMemoryLimitSessMinSize := GetSysVar(vardef.TiDBServerMemoryLimitSessMinSize)
	// Check default value
	require.Equal(t, serverMemoryLimitSessMinSize.Value, strconv.FormatUint(vardef.DefTiDBServerMemoryLimitSessMinSize, 10))

	// MinValue is 128 Bytes
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimitSessMinSize, strconv.FormatUint(100, 10))
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimitSessMinSize)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatUint(128, 10), val)

	// Test Close
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimitSessMinSize, strconv.FormatUint(0, 10))
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimitSessMinSize)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatUint(0, 10), val)

	// Test MaxValue
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimitSessMinSize, strconv.FormatUint(math.MaxUint64, 10))
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimitSessMinSize)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatUint(math.MaxUint64, 10), val)

	// Test Normal Value
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimitSessMinSize, strconv.FormatUint(200*mb, 10))
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimitSessMinSize)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatUint(200*mb, 10), val)
}

func TestTiDBServerMemoryLimit2(t *testing.T) {
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock
	var (
		err error
		val string
	)
	// Test tidb_server_memory_limit
	serverMemoryLimit := GetSysVar(vardef.TiDBServerMemoryLimit)
	// Check default value
	require.Equal(t, serverMemoryLimit.Value, vardef.DefTiDBServerMemoryLimit)

	total := memory.GetMemTotalIgnoreErr()
	if total > 0 {
		// Can use percentage format when TiDB can obtain physical memory
		// Test Percentage Format
		err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimit, "1%")
		require.NoError(t, err)
		val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimit)
		require.NoError(t, err)
		if total/100 > uint64(512<<20) {
			require.Equal(t, memory.ServerMemoryLimit.Load(), total/100)
			require.Equal(t, "1%", val)
		} else {
			require.Equal(t, memory.ServerMemoryLimit.Load(), uint64(512<<20))
			require.Equal(t, "512MB", val)
		}

		err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimit, "0%")
		require.Error(t, err)
		err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimit, "100%")
		require.Error(t, err)

		err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimit, "75%")
		require.NoError(t, err)
		val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimit)
		require.NoError(t, err)
		require.Equal(t, "75%", val)
		require.Equal(t, memory.ServerMemoryLimit.Load(), total*75/100)
	}
	// Test can't obtain physical memory
	require.Nil(t, failpoint.Enable("github.com/pingcap/tidb/pkg/util/memory/GetMemTotalError", `return(true)`))
	require.Error(t, mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimit, "75%"))
	require.Nil(t, failpoint.Disable("github.com/pingcap/tidb/pkg/util/memory/GetMemTotalError"))

	// Test byteSize format
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimit, "1234")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimit)
	require.NoError(t, err)
	require.Equal(t, memory.ServerMemoryLimit.Load(), uint64(512<<20))
	require.Equal(t, "512MB", val)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimit, "1234567890123")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimit)
	require.NoError(t, err)
	require.Equal(t, memory.ServerMemoryLimit.Load(), uint64(1234567890123))
	require.Equal(t, "1234567890123", val)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimit, "10KB")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimit)
	require.NoError(t, err)
	require.Equal(t, memory.ServerMemoryLimit.Load(), uint64(512<<20))
	require.Equal(t, "512MB", val)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimit, "12345678KB")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimit)
	require.NoError(t, err)
	require.Equal(t, memory.ServerMemoryLimit.Load(), uint64(12345678<<10))
	require.Equal(t, "12345678KB", val)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimit, "10MB")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimit)
	require.NoError(t, err)
	require.Equal(t, memory.ServerMemoryLimit.Load(), uint64(512<<20))
	require.Equal(t, "512MB", val)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimit, "700MB")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimit)
	require.NoError(t, err)
	require.Equal(t, memory.ServerMemoryLimit.Load(), uint64(700<<20))
	require.Equal(t, "700MB", val)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimit, "20GB")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimit)
	require.NoError(t, err)
	require.Equal(t, memory.ServerMemoryLimit.Load(), uint64(20<<30))
	require.Equal(t, "20GB", val)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimit, "2TB")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimit)
	require.NoError(t, err)
	require.Equal(t, memory.ServerMemoryLimit.Load(), uint64(2<<40))
	require.Equal(t, "2TB", val)

	// Test error
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimit, "123aaa123")
	require.Error(t, err)
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimit, "700MBaa")
	require.Error(t, err)
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimit, "a700MB")
	require.Error(t, err)
}

func TestTiDBServerMemoryLimitSessMinSize(t *testing.T) {
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock

	var (
		err error
		val string
	)

	serverMemroyLimitSessMinSize := GetSysVar(vardef.TiDBServerMemoryLimitSessMinSize)
	// Check default value
	require.Equal(t, serverMemroyLimitSessMinSize.Value, strconv.FormatInt(vardef.DefTiDBServerMemoryLimitSessMinSize, 10))

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimitSessMinSize, "123456")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimitSessMinSize)
	require.NoError(t, err)
	require.Equal(t, memory.ServerMemoryLimitSessMinSize.Load(), uint64(123456))
	require.Equal(t, "123456", val)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimitSessMinSize, "100")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimitSessMinSize)
	require.NoError(t, err)
	require.Equal(t, memory.ServerMemoryLimitSessMinSize.Load(), uint64(128))
	require.Equal(t, "128", val)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimitSessMinSize, "123MB")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimitSessMinSize)
	require.NoError(t, err)
	require.Equal(t, memory.ServerMemoryLimitSessMinSize.Load(), uint64(123<<20))
	require.Equal(t, "128974848", val)
}

func TestTiDBServerMemoryLimitGCTrigger(t *testing.T) {
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock

	var (
		err error
		val string
	)

	serverMemroyLimitGCTrigger := GetSysVar(vardef.TiDBServerMemoryLimitGCTrigger)
	// Check default value
	require.Equal(t, serverMemroyLimitGCTrigger.Value, strconv.FormatFloat(vardef.DefTiDBServerMemoryLimitGCTrigger, 'f', -1, 64))
	defer func() {
		err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimitGCTrigger, strconv.FormatFloat(vardef.DefTiDBServerMemoryLimitGCTrigger, 'f', -1, 64))
		require.NoError(t, err)
	}()

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimitGCTrigger, "0.8")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimitGCTrigger)
	require.NoError(t, err)
	require.Equal(t, gctuner.GlobalMemoryLimitTuner.GetPercentage(), 0.8)
	require.Equal(t, "0.8", val)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimitGCTrigger, "90%")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBServerMemoryLimitGCTrigger)
	require.NoError(t, err)
	require.Equal(t, gctuner.GlobalMemoryLimitTuner.GetPercentage(), 0.9)
	require.Equal(t, "0.9", val)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimitGCTrigger, "100%")
	require.Error(t, err)
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimitGCTrigger, "101%")
	require.Error(t, err)
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimitGCTrigger, "99%")
	require.NoError(t, err)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBGOGCTunerThreshold, "0.4")
	require.NoError(t, err)
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimitGCTrigger, "49%")
	require.Error(t, err)
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBServerMemoryLimitGCTrigger, "51%")
	require.NoError(t, err)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBGOGCTunerMaxValue, "50")
	require.Error(t, err)
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBGOGCTunerMinValue, "200")
	require.NoError(t, err)
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBGOGCTunerMinValue, "1000")
	require.Error(t, err)
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBGOGCTunerMinValue, "100")
	require.NoError(t, err)
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBGOGCTunerMaxValue, "200")
	require.NoError(t, err)
}

func TestSetAggPushDownGlobally(t *testing.T) {
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock

	val, err := mock.GetGlobalSysVar(vardef.TiDBOptAggPushDown)
	require.NoError(t, err)
	require.Equal(t, "OFF", val)
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBOptAggPushDown, "ON")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBOptAggPushDown)
	require.NoError(t, err)
	require.Equal(t, "ON", val)
}

func TestSetDeriveTopNGlobally(t *testing.T) {
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock

	val, err := mock.GetGlobalSysVar(vardef.TiDBOptDeriveTopN)
	require.NoError(t, err)
	require.Equal(t, "OFF", val)
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBOptDeriveTopN, "ON")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBOptDeriveTopN)
	require.NoError(t, err)
	require.Equal(t, "ON", val)
}

func TestSetJobScheduleWindow(t *testing.T) {
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock

	// default value
	val, err := mock.GetGlobalSysVar(vardef.TiDBTTLJobScheduleWindowStartTime)
	require.NoError(t, err)
	require.Equal(t, "00:00 +0000", val)

	// set and get variable in UTC
	vars.TimeZone = time.UTC
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBTTLJobScheduleWindowStartTime, "16:11")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBTTLJobScheduleWindowStartTime)
	require.NoError(t, err)
	require.Equal(t, "16:11 +0000", val)

	// set variable in UTC, get it in Asia/Shanghai
	vars.TimeZone = time.UTC
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBTTLJobScheduleWindowStartTime, "16:11")
	require.NoError(t, err)
	vars.TimeZone, err = time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBTTLJobScheduleWindowStartTime)
	require.NoError(t, err)
	require.Equal(t, "16:11 +0000", val)

	// set variable in Asia/Shanghai, get it it UTC
	vars.TimeZone, err = time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBTTLJobScheduleWindowStartTime, "16:11")
	require.NoError(t, err)
	vars.TimeZone = time.UTC
	val, err = mock.GetGlobalSysVar(vardef.TiDBTTLJobScheduleWindowStartTime)
	require.NoError(t, err)
	require.Equal(t, "16:11 +0800", val)
}

func TestTiDBIgnoreInlistPlanDigest(t *testing.T) {
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock
	initValue, err := mock.GetGlobalSysVar(vardef.TiDBIgnoreInlistPlanDigest)
	require.NoError(t, err)
	require.Equal(t, initValue, vardef.On)
	// Set to On(init at start)
	err1 := mock.SetGlobalSysVar(context.Background(), vardef.TiDBIgnoreInlistPlanDigest, vardef.On)
	require.NoError(t, err1)
	NewVal, err2 := mock.GetGlobalSysVar(vardef.TiDBIgnoreInlistPlanDigest)
	require.NoError(t, err2)
	require.Equal(t, NewVal, vardef.On)
}

func TestTiDBEnableResourceControl(t *testing.T) {
	// setup the hooks for test
	// NOTE: the default system variable is true but the switch is false
	// It is initialized at the first call of `rebuildSysVarCache`
	enable := false
	EnableGlobalResourceControlFunc = func() { enable = true }
	DisableGlobalResourceControlFunc = func() { enable = false }
	setGlobalResourceControlFunc := func(enable bool) {
		if enable {
			EnableGlobalResourceControlFunc()
		} else {
			DisableGlobalResourceControlFunc()
		}
	}
	SetGlobalResourceControl.Store(&setGlobalResourceControlFunc)
	// Reset the switch. It may be set by other tests.
	vardef.EnableResourceControl.Store(false)

	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock
	resourceControlEnabled := GetSysVar(vardef.TiDBEnableResourceControl)

	// Default true
	require.Equal(t, resourceControlEnabled.Value, vardef.On)
	require.Equal(t, enable, false)

	// Set to On(init at start)
	err := mock.SetGlobalSysVar(context.Background(), vardef.TiDBEnableResourceControl, vardef.On)
	require.NoError(t, err)
	val, err1 := mock.GetGlobalSysVar(vardef.TiDBEnableResourceControl)
	require.NoError(t, err1)
	require.Equal(t, vardef.On, val)
	require.Equal(t, enable, true)

	// Set to Off
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBEnableResourceControl, vardef.Off)
	require.NoError(t, err)
	val, err1 = mock.GetGlobalSysVar(vardef.TiDBEnableResourceControl)
	require.NoError(t, err1)
	require.Equal(t, vardef.Off, val)
	require.Equal(t, enable, false)

	// Set to On again
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBEnableResourceControl, vardef.On)
	require.NoError(t, err)
	val, err1 = mock.GetGlobalSysVar(vardef.TiDBEnableResourceControl)
	require.NoError(t, err1)
	require.Equal(t, vardef.On, val)
	require.Equal(t, enable, true)
}

func TestTiDBResourceControlStrictMode(t *testing.T) {
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock
	resourceControlStrictMode := GetSysVar(vardef.TiDBResourceControlStrictMode)

	// Default true
	require.Equal(t, resourceControlStrictMode.Value, vardef.On)
	require.Equal(t, vardef.EnableResourceControlStrictMode.Load(), true)

	// Set to Off
	err := mock.SetGlobalSysVar(context.Background(), vardef.TiDBResourceControlStrictMode, vardef.Off)
	require.NoError(t, err)
	val, err1 := mock.GetGlobalSysVar(vardef.TiDBResourceControlStrictMode)
	require.NoError(t, err1)
	require.Equal(t, vardef.Off, val)

	// Set to On again
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBResourceControlStrictMode, vardef.On)
	require.NoError(t, err)
	val, err1 = mock.GetGlobalSysVar(vardef.TiDBResourceControlStrictMode)
	require.NoError(t, err1)
	require.Equal(t, vardef.On, val)
}

func TestTiDBEnableRowLevelChecksum(t *testing.T) {
	ctx := context.Background()
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock

	// default to false
	val, err := mock.GetGlobalSysVar(vardef.TiDBEnableRowLevelChecksum)
	require.NoError(t, err)
	require.Equal(t, vardef.Off, val)

	// enable
	err = mock.SetGlobalSysVar(ctx, vardef.TiDBEnableRowLevelChecksum, vardef.On)
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBEnableRowLevelChecksum)
	require.NoError(t, err)
	require.Equal(t, vardef.On, val)

	// disable
	err = mock.SetGlobalSysVar(ctx, vardef.TiDBEnableRowLevelChecksum, vardef.Off)
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBEnableRowLevelChecksum)
	require.NoError(t, err)
	require.Equal(t, vardef.Off, val)
}

func TestTiDBAutoAnalyzeRatio(t *testing.T) {
	ctx := context.Background()
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock

	// default to 0.5
	val, err := mock.GetGlobalSysVar(vardef.TiDBAutoAnalyzeRatio)
	require.NoError(t, err)
	require.Equal(t, "0.5", val)

	// set to 0.1
	err = mock.SetGlobalSysVar(ctx, vardef.TiDBAutoAnalyzeRatio, "0.1")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBAutoAnalyzeRatio)
	require.NoError(t, err)
	require.Equal(t, "0.1", val)

	// set to 1.1
	err = mock.SetGlobalSysVar(ctx, vardef.TiDBAutoAnalyzeRatio, "1.1")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBAutoAnalyzeRatio)
	require.NoError(t, err)
	require.Equal(t, "1.1", val)

	// set to 0
	err = mock.SetGlobalSysVar(ctx, vardef.TiDBAutoAnalyzeRatio, "0")
	require.Error(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBAutoAnalyzeRatio)
	require.NoError(t, err)
	require.Equal(t, "1.1", val)

	// set to 0.0000000001
	err = mock.SetGlobalSysVar(ctx, vardef.TiDBAutoAnalyzeRatio, "0.0000000001")
	require.Error(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBAutoAnalyzeRatio)
	require.NoError(t, err)
	require.Equal(t, "1.1", val)

	// set to 0.00001
	err = mock.SetGlobalSysVar(ctx, vardef.TiDBAutoAnalyzeRatio, "0.00001")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBAutoAnalyzeRatio)
	require.NoError(t, err)
	require.Equal(t, "0.00001", val)

	// set to 0.000009999
	err = mock.SetGlobalSysVar(ctx, vardef.TiDBAutoAnalyzeRatio, "0.000009999")
	require.Error(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBAutoAnalyzeRatio)
	require.NoError(t, err)
	require.Equal(t, "0.00001", val)
}

func TestTiDBTiFlashReplicaRead(t *testing.T) {
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock
	tidbTiFlashReplicaRead := GetSysVar(vardef.TiFlashReplicaRead)
	// Check default value
	require.Equal(t, vardef.DefTiFlashReplicaRead, tidbTiFlashReplicaRead.Value)

	err := mock.SetGlobalSysVar(context.Background(), vardef.TiFlashReplicaRead, "all_replicas")
	require.NoError(t, err)
	val, err := mock.GetGlobalSysVar(vardef.TiFlashReplicaRead)
	require.NoError(t, err)
	require.Equal(t, "all_replicas", val)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiFlashReplicaRead, "closest_adaptive")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiFlashReplicaRead)
	require.NoError(t, err)
	require.Equal(t, "closest_adaptive", val)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiFlashReplicaRead, "closest_replicas")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiFlashReplicaRead)
	require.NoError(t, err)
	require.Equal(t, "closest_replicas", val)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiFlashReplicaRead, vardef.DefTiFlashReplicaRead)
	require.NoError(t, err)
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiFlashReplicaRead, "random")
	require.Error(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiFlashReplicaRead)
	require.NoError(t, err)
	require.Equal(t, vardef.DefTiFlashReplicaRead, val)
}

func TestGlobalSystemVariableInitialValue(t *testing.T) {
	vars := []struct {
		name    string
		val     string
		initVal string
	}{
		{
			vardef.TiDBTxnMode,
			vardef.DefTiDBTxnMode,
			"pessimistic",
		},
		{
			vardef.TiDBEnableAsyncCommit,
			BoolToOnOff(vardef.DefTiDBEnableAsyncCommit),
			BoolToOnOff(vardef.DefTiDBEnableAsyncCommit),
		},
		{
			vardef.TiDBEnable1PC,
			BoolToOnOff(vardef.DefTiDBEnable1PC),
			BoolToOnOff(vardef.DefTiDBEnable1PC),
		},
		{
			vardef.TiDBMemOOMAction,
			vardef.DefTiDBMemOOMAction,
			vardef.OOMActionLog,
		},
		{
			vardef.TiDBEnableAutoAnalyze,
			BoolToOnOff(vardef.DefTiDBEnableAutoAnalyze),
			vardef.Off,
		},
		{
			vardef.TiDBRedactLog,
			vardef.On,
			vardef.Off,
		},
		{
			vardef.TiDBEnableAdaptiveLimitScan,
			BoolToOnOff(vardef.DefTiDBEnableAdaptiveLimitScan),
			vardef.On,
		},
		{vardef.TiDBAnalyzeSampledNDVThreshold, "0", "100000000"},
		{
			vardef.TiDBRowFormatVersion,
			strconv.Itoa(vardef.DefTiDBRowFormatV1),
			strconv.Itoa(vardef.DefTiDBRowFormatV2),
		},
		{
			vardef.TiDBTxnAssertionLevel,
			vardef.DefTiDBTxnAssertionLevel,
			func() string {
				if kerneltype.IsNextGen() {
					return vardef.AssertionStrictStr
				}
				return vardef.AssertionFastStr
			}(),
		},
		{
			vardef.TiDBEnableMutationChecker,
			BoolToOnOff(vardef.DefTiDBEnableMutationChecker),
			vardef.On,
		},
		{
			vardef.TiDBPessimisticTransactionFairLocking,
			BoolToOnOff(vardef.DefTiDBPessimisticTransactionFairLocking),
			func() string {
				if kerneltype.IsNextGen() {
					return vardef.Off
				}
				return vardef.On
			}(),
		},
	}
	for _, v := range vars {
		initVal := GlobalSystemVariableInitialValue(v.name, v.val)
		require.Equal(t, v.initVal, initVal, v.name)
	}
}

func TestTiDBForeignKeyCheckInSharedLockGate(t *testing.T) {
	ctx := context.Background()
	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Experimental.AllowEnableForeignKeyCheckInSharedLock = false
	})

	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock

	if !kerneltype.IsNextGen() {
		for _, val := range []string{vardef.On, "1"} {
			require.NoError(t, vars.SetSystemVar(vardef.TiDBForeignKeyCheckInSharedLock, val), val)
			require.True(t, vars.ForeignKeyCheckInSharedLock)
			sessionVal, err := vars.GetSessionOrGlobalSystemVar(ctx, vardef.TiDBForeignKeyCheckInSharedLock)
			require.NoError(t, err)
			require.Equal(t, vardef.On, sessionVal)
			require.NoError(t, vars.SetSystemVar(vardef.TiDBForeignKeyCheckInSharedLock, vardef.Off))
		}

		for _, val := range []string{vardef.On, "1"} {
			require.NoError(t, mock.SetGlobalSysVar(ctx, vardef.TiDBForeignKeyCheckInSharedLock, val), val)
			globalVal, err := vars.GetGlobalSystemVar(ctx, vardef.TiDBForeignKeyCheckInSharedLock)
			require.NoError(t, err)
			require.Equal(t, vardef.On, globalVal)
			require.NoError(t, mock.SetGlobalSysVar(ctx, vardef.TiDBForeignKeyCheckInSharedLock, vardef.Off))
		}
		return
	}

	for _, val := range []string{vardef.On, "1"} {
		err := vars.SetSystemVar(vardef.TiDBForeignKeyCheckInSharedLock, val)
		require.Error(t, err, val)
		require.True(t, ErrWrongValueForVar.Equal(err), err)
		require.False(t, vars.ForeignKeyCheckInSharedLock)
		sessionVal, err := vars.GetSessionOrGlobalSystemVar(ctx, vardef.TiDBForeignKeyCheckInSharedLock)
		require.NoError(t, err)
		require.Equal(t, vardef.Off, sessionVal)
	}

	require.NoError(t, vars.SetSystemVar(vardef.TiDBForeignKeyCheckInSharedLock, vardef.Off))
	require.False(t, vars.ForeignKeyCheckInSharedLock)

	for _, val := range []string{vardef.On, "1"} {
		err := mock.SetGlobalSysVar(ctx, vardef.TiDBForeignKeyCheckInSharedLock, val)
		require.Error(t, err, val)
		require.True(t, ErrWrongValueForVar.Equal(err), err)
		rawGlobalVal, err := mock.GetGlobalSysVar(vardef.TiDBForeignKeyCheckInSharedLock)
		require.NoError(t, err)
		require.Equal(t, vardef.Off, rawGlobalVal)
	}

	require.NoError(t, mock.SetGlobalSysVar(ctx, vardef.TiDBForeignKeyCheckInSharedLock, vardef.Off))
	rawGlobalVal, err := mock.GetGlobalSysVar(vardef.TiDBForeignKeyCheckInSharedLock)
	require.NoError(t, err)
	require.Equal(t, vardef.Off, rawGlobalVal)

	require.NoError(t, mock.SetGlobalSysVarOnly(ctx, vardef.TiDBForeignKeyCheckInSharedLock, vardef.On, true))
	globalVal, err := vars.GetGlobalSystemVar(ctx, vardef.TiDBForeignKeyCheckInSharedLock)
	require.NoError(t, err)
	require.Equal(t, vardef.On, globalVal)

	fallbackVars := NewSessionVars(nil)
	fallbackMock := NewMockGlobalAccessor4Tests()
	fallbackMock.SessionVars = fallbackVars
	fallbackVars.GlobalVarsAccessor = fallbackMock
	require.NoError(t, fallbackMock.SetGlobalSysVarOnly(ctx, vardef.TiDBForeignKeyCheckInSharedLock, vardef.On, true))
	sessionVal, err := fallbackVars.GetSessionOrGlobalSystemVar(ctx, vardef.TiDBForeignKeyCheckInSharedLock)
	require.NoError(t, err)
	require.Equal(t, vardef.On, sessionVal)
	require.False(t, fallbackVars.ForeignKeyCheckInSharedLock)

	initVars := NewSessionVars(nil)
	require.NoError(t, initVars.SetSystemVarWithRelaxedValidation(vardef.TiDBForeignKeyCheckInSharedLock, vardef.On))
	require.True(t, initVars.ForeignKeyCheckInSharedLock)
	sessionVal, err = initVars.GetSessionOrGlobalSystemVar(ctx, vardef.TiDBForeignKeyCheckInSharedLock)
	require.NoError(t, err)
	require.Equal(t, vardef.On, sessionVal)

	config.UpdateGlobal(func(conf *config.Config) {
		conf.Experimental.AllowEnableForeignKeyCheckInSharedLock = true
	})

	enabledVars := NewSessionVars(nil)
	enabledMock := NewMockGlobalAccessor4Tests()
	enabledMock.SessionVars = enabledVars
	enabledVars.GlobalVarsAccessor = enabledMock
	for _, val := range []string{vardef.On, "1"} {
		require.NoError(t, enabledVars.SetSystemVar(vardef.TiDBForeignKeyCheckInSharedLock, val), val)
		require.True(t, enabledVars.ForeignKeyCheckInSharedLock)
		sessionVal, err = enabledVars.GetSessionOrGlobalSystemVar(ctx, vardef.TiDBForeignKeyCheckInSharedLock)
		require.NoError(t, err)
		require.Equal(t, vardef.On, sessionVal)
		require.NoError(t, enabledVars.SetSystemVar(vardef.TiDBForeignKeyCheckInSharedLock, vardef.Off))
	}

	for _, val := range []string{vardef.On, "1"} {
		require.NoError(t, enabledMock.SetGlobalSysVar(ctx, vardef.TiDBForeignKeyCheckInSharedLock, val), val)
		globalVal, err = enabledVars.GetGlobalSystemVar(ctx, vardef.TiDBForeignKeyCheckInSharedLock)
		require.NoError(t, err)
		require.Equal(t, vardef.On, globalVal)
		require.NoError(t, enabledMock.SetGlobalSysVar(ctx, vardef.TiDBForeignKeyCheckInSharedLock, vardef.Off))
	}

	require.NoError(t, enabledMock.SetGlobalSysVarOnly(ctx, vardef.TiDBForeignKeyCheckInSharedLock, vardef.On, true))
	rawGlobalVal, err = enabledMock.GetGlobalSysVar(vardef.TiDBForeignKeyCheckInSharedLock)
	require.NoError(t, err)
	require.Equal(t, vardef.On, rawGlobalVal)
	enabledInitVars := NewSessionVars(nil)
	require.NoError(t, enabledInitVars.SetSystemVarWithRelaxedValidation(vardef.TiDBForeignKeyCheckInSharedLock, rawGlobalVal))
	require.True(t, enabledInitVars.ForeignKeyCheckInSharedLock)
	sessionVal, err = enabledInitVars.GetSessionOrGlobalSystemVar(ctx, vardef.TiDBForeignKeyCheckInSharedLock)
	require.NoError(t, err)
	require.Equal(t, vardef.On, sessionVal)
}

func TestSelectForSharePersistedMode(t *testing.T) {
	vars := NewSessionVars(nil)
	err := vars.SetSystemVar(vardef.TiDBEnableSelectForShare, vardef.On)
	if kerneltype.IsNextGen() {
		require.True(t, ErrWrongValueForVar.Equal(err), err)
	} else {
		require.NoError(t, err)
	}
	require.NoError(t, vars.SetSystemVarWithRelaxedValidation(vardef.TiDBEnableSelectForShare, vardef.On))
	require.Equal(t, !kerneltype.IsNextGen(), vars.EnableSelectForShare)
}

func TestTiDBEnableSharedLockUpgradeGate(t *testing.T) {
	ctx := context.Background()
	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Experimental.AllowEnableForeignKeyCheckInSharedLock = false
	})

	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock

	if !kerneltype.IsNextGen() {
		for _, val := range []string{vardef.On, "1"} {
			err := vars.SetSystemVar(vardef.TiDBEnableSharedLockUpgrade, val)
			require.Error(t, err, val)
			require.True(t, ErrWrongValueForVar.Equal(err), err)
			require.Contains(t, err.Error(), "value of '"+val+"'", err)
			require.False(t, vars.EnableSharedLockUpgrade)
			sessionVal, err := vars.GetSessionOrGlobalSystemVar(
				ctx, vardef.TiDBEnableSharedLockUpgrade,
			)
			require.NoError(t, err)
			require.Equal(t, vardef.Off, sessionVal)
		}
		require.NoError(t, vars.SetSystemVar(
			vardef.TiDBEnableSharedLockUpgrade, vardef.Off,
		))
		require.False(t, vars.EnableSharedLockUpgrade)

		for _, val := range []string{vardef.On, "1"} {
			err := mock.SetGlobalSysVar(
				ctx, vardef.TiDBEnableSharedLockUpgrade, val,
			)
			require.Error(t, err, val)
			require.True(t, ErrWrongValueForVar.Equal(err), err)
			require.Contains(t, err.Error(), "value of '"+val+"'", err)
			rawGlobalVal, err := mock.GetGlobalSysVar(
				vardef.TiDBEnableSharedLockUpgrade,
			)
			require.NoError(t, err)
			require.Equal(t, vardef.Off, rawGlobalVal)
		}
		require.NoError(t, mock.SetGlobalSysVar(
			ctx, vardef.TiDBEnableSharedLockUpgrade, vardef.Off,
		))
		return
	}

	for _, val := range []string{vardef.On, "1"} {
		require.NoError(t, vars.SetSystemVar(
			vardef.TiDBEnableSharedLockUpgrade, val,
		), val)
		require.True(t, vars.EnableSharedLockUpgrade)
		sessionVal, err := vars.GetSessionOrGlobalSystemVar(
			ctx, vardef.TiDBEnableSharedLockUpgrade,
		)
		require.NoError(t, err)
		require.Equal(t, vardef.On, sessionVal)
		require.NoError(t, vars.SetSystemVar(
			vardef.TiDBEnableSharedLockUpgrade, vardef.Off,
		))
	}

	for _, val := range []string{vardef.On, "1"} {
		require.NoError(t, mock.SetGlobalSysVar(
			ctx, vardef.TiDBEnableSharedLockUpgrade, val,
		), val)
		globalVal, err := vars.GetGlobalSystemVar(
			ctx, vardef.TiDBEnableSharedLockUpgrade,
		)
		require.NoError(t, err)
		require.Equal(t, vardef.On, globalVal)
		require.NoError(t, mock.SetGlobalSysVar(
			ctx, vardef.TiDBEnableSharedLockUpgrade, vardef.Off,
		))
	}
}

func TestTiDBOptTxnAutoRetry(t *testing.T) {
	sv := GetSysVar(vardef.TiDBDisableTxnAutoRetry)
	vars := NewSessionVars(nil)

	for _, scope := range []vardef.ScopeFlag{vardef.ScopeSession, vardef.ScopeGlobal} {
		val, err := sv.Validate(vars, "OFF", scope)
		require.NoError(t, err)
		require.Equal(t, "ON", val)
		warn := vars.StmtCtx.GetWarnings()[0].Err
		require.Equal(t, "[variable:1287]'OFF' is deprecated and will be removed in a future release. Please use ON instead", warn.Error())
	}
}

func TestTiDBLowResTSOUpdateInterval(t *testing.T) {
	sv := GetSysVar(vardef.TiDBLowResolutionTSOUpdateInterval)
	vars := NewSessionVars(nil)

	// Too low, will get raised to the min value
	val, err := sv.Validate(vars, "0", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatInt(GetSysVar(vardef.TiDBLowResolutionTSOUpdateInterval).MinValue, 10), val)
	warn := vars.StmtCtx.GetWarnings()[0].Err
	require.Equal(t, "[variable:1292]Truncated incorrect tidb_low_resolution_tso_update_interval value: '0'", warn.Error())

	// Too high, will get lowered to the max value
	val, err = sv.Validate(vars, "100000", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatUint(GetSysVar(vardef.TiDBLowResolutionTSOUpdateInterval).MaxValue, 10), val)
	warn = vars.StmtCtx.GetWarnings()[1].Err
	require.Equal(t, "[variable:1292]Truncated incorrect tidb_low_resolution_tso_update_interval value: '100000'", warn.Error())

	// valid
	val, err = sv.Validate(vars, "1000", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, "1000", val)
}

func TestTiDBSchemaCacheSize(t *testing.T) {
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock
	var (
		mb       uint64 = 1 << 20
		err      error
		val      string
		maxValue uint64 = math.MaxInt64
	)
	// Test tidb_schema_cache_size
	schemaCacheSize := GetSysVar(vardef.TiDBSchemaCacheSize)
	// Check default value
	require.Equal(t, schemaCacheSize.Value, strconv.Itoa(vardef.DefTiDBSchemaCacheSize))

	// MinValue is 64 MB
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBSchemaCacheSize, strconv.FormatUint(63*mb, 10))
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBSchemaCacheSize)
	require.NoError(t, err)
	require.Equal(t, "64MB", val)

	// MaxValue is 9223372036854775807
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBSchemaCacheSize, strconv.FormatUint(maxValue, 10))
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBSchemaCacheSize)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatUint(maxValue, 10), val)

	// test MinValue-1
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBSchemaCacheSize, strconv.FormatUint(64*mb-1, 10))
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBSchemaCacheSize)
	require.NoError(t, err)
	require.Equal(t, "64MB", val)

	// test MaxValue+1
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBSchemaCacheSize, strconv.FormatUint(maxValue+1, 10))
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBSchemaCacheSize)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatUint(maxValue, 10), val)

	// Test Normal Value
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBSchemaCacheSize, strconv.FormatUint(1024*mb, 10))
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBSchemaCacheSize)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatUint(1024*mb, 10), val)

	// Test Close
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBSchemaCacheSize, strconv.FormatUint(0, 10))
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBSchemaCacheSize)
	require.NoError(t, err)
	require.Equal(t, "0", val)

	// Test byteSize format
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBSchemaCacheSize, "1234567890123")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBSchemaCacheSize)
	require.NoError(t, err)
	require.Equal(t, vardef.SchemaCacheSize.Load(), uint64(1234567890123))
	require.Equal(t, "1234567890123", val)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBSchemaCacheSize, "10KB")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBSchemaCacheSize)
	require.NoError(t, err)
	require.Equal(t, vardef.SchemaCacheSize.Load(), uint64(64<<20))
	require.Equal(t, "64MB", val)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBSchemaCacheSize, "12345678KB")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBSchemaCacheSize)
	require.NoError(t, err)
	require.Equal(t, vardef.SchemaCacheSize.Load(), uint64(12345678<<10))
	require.Equal(t, "12345678KB", val)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBSchemaCacheSize, "700MB")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBSchemaCacheSize)
	require.NoError(t, err)
	require.Equal(t, vardef.SchemaCacheSize.Load(), uint64(700<<20))
	require.Equal(t, "700MB", val)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBSchemaCacheSize, "20GB")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBSchemaCacheSize)
	require.NoError(t, err)
	require.Equal(t, vardef.SchemaCacheSize.Load(), uint64(20<<30))
	require.Equal(t, "20GB", val)

	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBSchemaCacheSize, "2TB")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBSchemaCacheSize)
	require.NoError(t, err)
	require.Equal(t, vardef.SchemaCacheSize.Load(), uint64(2<<40))
	require.Equal(t, "2TB", val)

	// Test error
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBSchemaCacheSize, "123aaa123")
	require.Error(t, err)
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBSchemaCacheSize, "700MBaa")
	require.Error(t, err)
	err = mock.SetGlobalSysVar(context.Background(), vardef.TiDBSchemaCacheSize, "a700MB")
	require.Error(t, err)
}

func TestTiDBCircuitBreakerPDMetadataErrorRateThresholdRatio(t *testing.T) {
	sv := GetSysVar(vardef.TiDBCircuitBreakerPDMetadataErrorRateThresholdRatio)
	vars := NewSessionVars(nil)

	// Too low, will get raised to the min value
	val, err := sv.Validate(vars, "-1", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatInt(GetSysVar(vardef.TiDBCircuitBreakerPDMetadataErrorRateThresholdRatio).MinValue, 10), val)
	warn := vars.StmtCtx.GetWarnings()[0].Err
	require.Equal(t, "[variable:1292]Truncated incorrect tidb_cb_pd_metadata_error_rate_threshold_ratio value: '-1'", warn.Error())

	// Too high, will get lowered to the max value
	val, err = sv.Validate(vars, "1.1", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatUint(GetSysVar(vardef.TiDBCircuitBreakerPDMetadataErrorRateThresholdRatio).MaxValue, 10), val)
	warn = vars.StmtCtx.GetWarnings()[1].Err
	require.Equal(t, "[variable:1292]Truncated incorrect tidb_cb_pd_metadata_error_rate_threshold_ratio value: '1.1'", warn.Error())

	// valid
	val, err = sv.Validate(vars, "0.9", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, "0.9", val)

	val, err = sv.Validate(vars, "0.0", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, "0.0", val)
}

func TestEnableWindowFunction(t *testing.T) {
	vars := NewSessionVars(nil)
	require.Equal(t, vars.EnableWindowFunction, vardef.DefEnableWindowFunction)
	require.NoError(t, vars.SetSystemVar(vardef.TiDBEnableWindowFunction, "on"))
	require.Equal(t, vars.EnableWindowFunction, true)
	require.NoError(t, vars.SetSystemVar(vardef.TiDBEnableWindowFunction, "0"))
	require.Equal(t, vars.EnableWindowFunction, false)
	require.NoError(t, vars.SetSystemVar(vardef.TiDBEnableWindowFunction, "1"))
	require.Equal(t, vars.EnableWindowFunction, true)
}

func TestTiDBHashJoinVersion(t *testing.T) {
	vars := NewSessionVars(nil)
	// test the default value
	require.Equal(t, joinversion.IsOptimizedVersion(vardef.DefTiDBHashJoinVersion), vars.UseHashJoinV2)
	sv := GetSysVar(vardef.TiDBHashJoinVersion)
	// set error value
	_, err := sv.Validation(vars, "invalid", "invalid", vardef.ScopeSession)
	require.NotNil(t, err)
	// set valid value
	_, err = sv.Validation(vars, "legacy", "legacy", vardef.ScopeSession)
	require.NoError(t, err)
	_, err = sv.Validation(vars, "optimized", "optimized", vardef.ScopeSession)
	require.NoError(t, err)
	_, err = sv.Validation(vars, "Legacy", "Legacy", vardef.ScopeSession)
	require.NoError(t, err)
	_, err = sv.Validation(vars, "Optimized", "Optimized", vardef.ScopeSession)
	require.NoError(t, err)
	_, err = sv.Validation(vars, "LegaCy", "LegaCy", vardef.ScopeSession)
	require.NoError(t, err)
	_, err = sv.Validation(vars, "OptimiZed", "OptimiZed", vardef.ScopeSession)
	require.NoError(t, err)
}

func TestTiDBEnableFullOuterJoin(t *testing.T) {
	vars := NewSessionVars(nil)
	require.Equal(t, vardef.DefTiDBEnableFullOuterJoin, vars.EnableFullOuterJoin)
	require.NoError(t, vars.SetSystemVar(vardef.TiDBEnableFullOuterJoin, "on"))
	require.True(t, vars.EnableFullOuterJoin)
	require.NoError(t, vars.SetSystemVar(vardef.TiDBEnableFullOuterJoin, "0"))
	require.False(t, vars.EnableFullOuterJoin)
	require.NoError(t, vars.SetSystemVar(vardef.TiDBEnableFullOuterJoin, "1"))
	require.True(t, vars.EnableFullOuterJoin)
}

func TestTiDBMViewEnable(t *testing.T) {
	vars := NewSessionVars(nil)
	require.Equal(t, vardef.DefTiDBMViewEnable, vars.EnableMView)
	require.NoError(t, vars.SetSystemVar(vardef.TiDBMViewEnable, "on"))
	require.True(t, vars.EnableMView)
	require.NoError(t, vars.SetSystemVar(vardef.TiDBMViewEnable, "off"))
	require.False(t, vars.EnableMView)
}

func TestTiDBAutoAnalyzeConcurrencyValidation(t *testing.T) {
	vars := NewSessionVars(nil)
	sysVar := GetSysVar(vardef.TiDBAutoAnalyzeConcurrency)
	require.NotNil(t, sysVar)
	require.Equal(t, "3", sysVar.Value)

	tests := []struct {
		name        string
		autoAnalyze bool
		input       string
		expectError bool
	}{
		{
			name:        "Auto analyze disabled",
			autoAnalyze: false,
			input:       "10",
			expectError: true,
		},
		// Last so it ends as its defaults
		{
			name:        "Auto analyze enabled, valid input",
			autoAnalyze: true,
			input:       "10",
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vardef.RunAutoAnalyze.Store(tt.autoAnalyze)

			_, err := sysVar.Validate(vars, tt.input, vardef.ScopeGlobal)
			if tt.expectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestTiDBAnalyzeDefaultBucketAndTopNOptions(t *testing.T) {
	ctx := context.Background()
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock

	origBuckets := vardef.AnalyzeDefaultNumBuckets.Load()
	origTopN := vardef.AnalyzeDefaultNumTopN.Load()
	defer func() {
		vardef.AnalyzeDefaultNumBuckets.Store(origBuckets)
		vardef.AnalyzeDefaultNumTopN.Store(origTopN)
	}()

	bucketsVar := GetSysVar(vardef.TiDBAnalyzeDefaultNumBuckets)
	require.NotNil(t, bucketsVar)
	require.NoError(t, bucketsVar.SetGlobalFromHook(ctx, vars, "100", false))
	require.Equal(t, uint64(100), vardef.AnalyzeDefaultNumBuckets.Load())

	val, err := bucketsVar.GetGlobal(ctx, vars)
	require.NoError(t, err)
	require.Equal(t, "100", val)

	// Unsigned sysvar validation normalizes out-of-range values to the configured
	// boundary instead of returning an error.
	val, err = bucketsVar.Validate(vars, "0", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatInt(vardef.MinTiDBAnalyzeDefaultNumBuckets, 10), val)

	val, err = bucketsVar.Validate(vars, "100001", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatUint(vardef.MaxTiDBAnalyzeDefaultNumBuckets, 10), val)

	topNVar := GetSysVar(vardef.TiDBAnalyzeDefaultNumTopN)
	require.NotNil(t, topNVar)
	require.NoError(t, topNVar.SetGlobalFromHook(ctx, vars, "50", false))
	require.Equal(t, uint64(50), vardef.AnalyzeDefaultNumTopN.Load())

	val, err = topNVar.GetGlobal(ctx, vars)
	require.NoError(t, err)
	require.Equal(t, "50", val)

	val, err = topNVar.Validate(vars, "0", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatInt(vardef.MinTiDBAnalyzeDefaultNumTopN, 10), val)

	val, err = topNVar.Validate(vars, "100001", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatUint(vardef.MaxTiDBAnalyzeDefaultNumTopN, 10), val)
}

func TestTiDBAnalyzeStoreBatchSize(t *testing.T) {
	vars := NewSessionVars(nil)
	require.Equal(t, vardef.DefTiDBAnalyzeStoreBatchSize, vars.AnalyzeStoreBatchSize)

	sysVar := GetSysVar(vardef.TiDBAnalyzeStoreBatchSize)
	require.NotNil(t, sysVar)
	require.True(t, sysVar.HasGlobalScope())
	require.True(t, sysVar.HasSessionScope())
	require.Equal(t, strconv.Itoa(vardef.DefTiDBAnalyzeStoreBatchSize), sysVar.Value)

	require.NoError(t, vars.SetSystemVar(vardef.TiDBAnalyzeStoreBatchSize, "0"))
	require.Zero(t, vars.AnalyzeStoreBatchSize)

	require.NoError(t, vars.SetSystemVar(vardef.TiDBAnalyzeStoreBatchSize, strconv.FormatUint(vardef.MaxTiDBAnalyzeStoreBatchSize+1, 10)))
	require.Equal(t, int(vardef.MaxTiDBAnalyzeStoreBatchSize), vars.AnalyzeStoreBatchSize)
}

func TestTiDBOptSelectivityFactor(t *testing.T) {
	ctx := context.Background()
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock
	val, err := vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBOptSelectivityFactor)
	require.NoError(t, err)
	require.NotEqual(t, 0.8, val)

	// set valid value
	require.NoError(t, vars.SetSystemVar(vardef.TiDBOptSelectivityFactor, "0.7"))
	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBOptSelectivityFactor)
	require.NoError(t, err)
	require.NotEqual(t, 0.7, val)

	// set invalid value
	err = mock.SetGlobalSysVar(ctx, vardef.TiDBOptSelectivityFactor, "1.1")
	require.NoError(t, err)
	_, err = mock.GetGlobalSysVar(vardef.TiDBOptSelectivityFactor)
	require.NoError(t, err)
	warn := vars.StmtCtx.GetWarnings()[0].Err
	require.Equal(t, "[variable:1292]Truncated incorrect tidb_opt_selectivity_factor value: '1.1'", warn.Error())
}

func TestSynonyms(t *testing.T) {
	sysVar := GetSysVar(vardef.TxnIsolation)
	require.NotNil(t, sysVar)

	vars := NewSessionVars(nil)

	// It does not permit SERIALIZABLE by default.
	_, err := sysVar.Validate(vars, "SERIALIZABLE", vardef.ScopeSession)
	require.Error(t, err)
	require.Equal(t, "[variable:8048]The isolation level 'SERIALIZABLE' is not supported. Set tidb_skip_isolation_level_check=1 to skip this error", err.Error())

	// Enable Skip isolation check
	require.Nil(t, GetSysVar(vardef.TiDBSkipIsolationLevelCheck).SetSessionFromHook(vars, "ON"))

	// Serializable is now permitted.
	_, err = sysVar.Validate(vars, "SERIALIZABLE", vardef.ScopeSession)
	require.NoError(t, err)

	// Currently TiDB returns a warning because of SERIALIZABLE, but in future
	// it may also return a warning because TxnIsolation is deprecated.

	warn := vars.StmtCtx.GetWarnings()[0].Err
	require.Equal(t, "[variable:8048]The isolation level 'SERIALIZABLE' is not supported. Set tidb_skip_isolation_level_check=1 to skip this error", warn.Error())

	require.Nil(t, sysVar.SetSessionFromHook(vars, "SERIALIZABLE"))

	// When we set TxnIsolation, it also updates TransactionIsolation.
	require.Equal(t, "SERIALIZABLE", vars.systems[vardef.TxnIsolation])
	require.Equal(t, vars.systems[vardef.TxnIsolation], vars.systems[vardef.TransactionIsolation])
}

func TestScope(t *testing.T) {
	sv := SysVar{Scope: vardef.ScopeGlobal | vardef.ScopeSession, Name: "mynewsysvar", Value: vardef.On, Type: vardef.TypeEnum, PossibleValues: []string{"OFF", "ON", "AUTO"}}
	require.True(t, sv.HasSessionScope())
	require.True(t, sv.HasGlobalScope())
	require.False(t, sv.HasInstanceScope())
	require.False(t, sv.HasNoneScope())

	sv = SysVar{Scope: vardef.ScopeGlobal, Name: "mynewsysvar", Value: vardef.On, Type: vardef.TypeEnum, PossibleValues: []string{"OFF", "ON", "AUTO"}}
	require.False(t, sv.HasSessionScope())
	require.True(t, sv.HasGlobalScope())
	require.False(t, sv.HasInstanceScope())
	require.False(t, sv.HasNoneScope())

	sv = SysVar{Scope: vardef.ScopeSession, Name: "mynewsysvar", Value: vardef.On, Type: vardef.TypeEnum, PossibleValues: []string{"OFF", "ON", "AUTO"}}
	require.True(t, sv.HasSessionScope())
	require.False(t, sv.HasGlobalScope())
	require.False(t, sv.HasInstanceScope())
	require.False(t, sv.HasNoneScope())

	sv = SysVar{Scope: vardef.ScopeNone, Name: "mynewsysvar", Value: vardef.On, Type: vardef.TypeEnum, PossibleValues: []string{"OFF", "ON", "AUTO"}}
	require.False(t, sv.HasSessionScope())
	require.False(t, sv.HasGlobalScope())
	require.False(t, sv.HasInstanceScope())
	require.True(t, sv.HasNoneScope())

	sv = SysVar{Scope: vardef.ScopeInstance, Name: "mynewsysvar", Value: vardef.On, Type: vardef.TypeEnum, PossibleValues: []string{"OFF", "ON", "AUTO"}}
	require.False(t, sv.HasSessionScope())
	require.False(t, sv.HasGlobalScope())
	require.True(t, sv.HasInstanceScope())
	require.False(t, sv.HasNoneScope())

	sv = SysVar{Scope: vardef.ScopeSession, Name: "mynewsysvar", Value: vardef.On, Type: vardef.TypeEnum, PossibleValues: []string{"OFF", "ON", "AUTO"}}
	require.Error(t, sv.validateScope(vardef.ScopeGlobal))
}

// TestSkipInitIsUsed ensures that no new variables are added with skipInit: true.
// This feature is deprecated, and if you need to run code to differentiate between init and "SET" (rare),
// you can instead check if s.StmtCtx.StmtType == "Set".
// The reason it is deprecated is that the behavior is typically wrong:
// it means session settings won't inherit from global and don't apply until you first set
// them in each session. This is a very weird behavior.
// See: https://github.com/pingcap/tidb/issues/35051
func TestSkipInitIsUsed(t *testing.T) {
	for _, sv := range GetSysVars() {
		if sv.skipInit {
			// skipInit only ever applied to session scope, so if anyone is setting it on
			// a variable without session, that doesn't make sense.
			require.True(t, sv.HasSessionScope(), fmt.Sprintf("skipInit has no effect on a variable without session scope: %s", sv.Name))
			// Since SetSession is the "init function" there is no init function to skip.
			require.NotNil(t, sv.SetSession, fmt.Sprintf("skipInit has no effect on variables without an init (setsession) func: %s", sv.Name))
			// Skipinit has no use on noop funcs, since noop funcs always skipinit.
			require.False(t, sv.IsNoop, fmt.Sprintf("skipInit has no effect on noop variables: %s", sv.Name))

			// Test for variables that have a default of "0" or "OFF"
			// If it is session-only scoped there is likely no bug now.
			// If it is also global-scoped, then there is a bug as soon as the global changes.
			if !(sv.Name == vardef.RandSeed1 || sv.Name == vardef.RandSeed2) {
				// The bug is because the tests might not realize the SetSession func was not called on init,
				// because it would initialize some session field to the empty value anyway.
				require.NotEqual(t, "0", sv.Value, fmt.Sprintf("default value is zero: %s", sv.Name))
				require.NotEqual(t, "OFF", sv.Value, fmt.Sprintf("default value is OFF: %s", sv.Name))
			}

			// Many of these variables might allow skipInit to be removed,
			// they need to be checked first. The purpose of this test is to make
			// sure we don't introduce any new variables with skipInit, which seems
			// to be a problem.
			switch sv.Name {
			case vardef.TiDBSnapshot,
				vardef.TiDBEnableChunkRPC,
				vardef.TxnIsolationOneShot,
				vardef.TiDBDDLReorgPriority,
				vardef.TiDBSlowQueryFile,
				vardef.TiDBWaitSplitRegionFinish,
				vardef.TiDBWaitSplitRegionTimeout,
				vardef.TiDBMetricSchemaStep,
				vardef.TiDBMetricSchemaRangeDuration,
				vardef.RandSeed1,
				vardef.RandSeed2,
				vardef.CollationDatabase,
				vardef.CollationConnection,
				vardef.CharsetDatabase,
				vardef.CharacterSetConnection,
				vardef.CharacterSetServer,
				vardef.TiDBOptTiFlashConcurrencyFactor,
				vardef.TiDBOptSeekFactor:
				continue
			}
			require.Equal(t, false, sv.skipInit, fmt.Sprintf("skipInit should not be set on new system variables. variable %s is in violation", sv.Name))
		}
	}
}

func TestSysVarCacheValues(t *testing.T) {
	RegisterSysVar(&SysVar{Scope: vardef.ScopeGlobal | vardef.ScopeSession, Name: "test_cache_session_var", Value: "a"})
	RegisterSysVar(&SysVar{Scope: vardef.ScopeGlobal, Name: "test_cache_global_var", Value: "b"})
	RegisterSysVar(&SysVar{Scope: vardef.ScopeGlobal, Name: "test_cache_config_var", Value: "c", IsInitedFromConfig: true})
	defer func() {
		UnregisterSysVar("test_cache_session_var")
		UnregisterSysVar("test_cache_global_var")
		UnregisterSysVar("test_cache_config_var")
	}()

	session, global := SysVarCacheValues(map[string]string{
		"test_cache_session_var": "x",
		"test_cache_global_var":  "y",
		"test_cache_config_var":  "z",
	})
	require.Equal(t, "x", session["test_cache_session_var"])
	require.Equal(t, "x", global["test_cache_session_var"])
	require.NotContains(t, session, "test_cache_global_var")
	require.Equal(t, "y", global["test_cache_global_var"])
	require.Equal(t, "c", global["test_cache_config_var"])
	require.Equal(t, vardef.On, session[vardef.TiDBRedactLog])
	require.Equal(t, vardef.On, global[vardef.TiDBRedactLog])
	for _, value := range []string{vardef.Off, vardef.Marker} {
		session, global = SysVarCacheValues(map[string]string{vardef.TiDBRedactLog: value})
		require.Equal(t, value, session[vardef.TiDBRedactLog])
		require.Equal(t, value, global[vardef.TiDBRedactLog])
	}
}

func TestMVServiceGlobalSysVars(t *testing.T) {
	mock := NewMockGlobalAccessor4Tests()
	for _, tt := range []struct{ name, value string }{
		{vardef.TiDBMViewTaskMax, "0"},
		{vardef.TiDBMViewTaskRefreshRatio, "0.6"},
		{vardef.TiDBMViewTaskThresholdCPU, "0.8"},
		{vardef.TiDBMViewTaskThresholdMemory, "0.8"},
		{vardef.TiDBMViewRefreshHistTime, "168"},
		{vardef.TiDBMLogPurgeHistTime, "168"},
		{vardef.TiDBMLogAutoAnalyzeRatio, "10"},
	} {
		sysVar := GetSysVar(tt.name)
		require.Equal(t, vardef.ScopeGlobal, sysVar.Scope, tt.name)
		require.False(t, sysVar.IsSensitive, tt.name)
		value, err := mock.GetGlobalSysVar(tt.name)
		require.NoError(t, err)
		require.Equal(t, tt.value, value, tt.name)
	}

	oldTaskMax := SetMVServiceTaskMaxConcurrency.Load()
	oldRefreshRatio := SetMVServiceRefreshTaskConcurrencyRatio.Load()
	oldCPU := SetMVServiceTaskThresholdCPU.Load()
	oldMemory := SetMVServiceTaskThresholdMemory.Load()
	oldRefreshHist := SetMVServiceMViewRefreshHistRetention.Load()
	oldPurgeHist := SetMVServiceMLogPurgeHistRetention.Load()
	defer func() {
		SetMVServiceTaskMaxConcurrency.Store(oldTaskMax)
		SetMVServiceRefreshTaskConcurrencyRatio.Store(oldRefreshRatio)
		SetMVServiceTaskThresholdCPU.Store(oldCPU)
		SetMVServiceTaskThresholdMemory.Store(oldMemory)
		SetMVServiceMViewRefreshHistRetention.Store(oldRefreshHist)
		SetMVServiceMLogPurgeHistRetention.Store(oldPurgeHist)
	}()

	gotTaskMax := -1
	gotRefreshRatio := -1.0
	gotCPU := -1.0
	gotMemory := -1.0
	var gotRefreshHist time.Duration
	var gotPurgeHist time.Duration

	taskMaxFn := func(v int) { gotTaskMax = v }
	refreshRatioFn := func(v float64) { gotRefreshRatio = v }
	cpuFn := func(v float64) { gotCPU = v }
	memoryFn := func(v float64) { gotMemory = v }
	refreshHistFn := func(v time.Duration) { gotRefreshHist = v }
	purgeHistFn := func(v time.Duration) { gotPurgeHist = v }
	SetMVServiceTaskMaxConcurrency.Store(&taskMaxFn)
	SetMVServiceRefreshTaskConcurrencyRatio.Store(&refreshRatioFn)
	SetMVServiceTaskThresholdCPU.Store(&cpuFn)
	SetMVServiceTaskThresholdMemory.Store(&memoryFn)
	SetMVServiceMViewRefreshHistRetention.Store(&refreshHistFn)
	SetMVServiceMLogPurgeHistRetention.Store(&purgeHistFn)

	require.NoError(t, mock.SetGlobalSysVar(context.Background(), vardef.TiDBMViewTaskMax, "0"))
	require.Equal(t, 0, gotTaskMax)
	require.NoError(t, mock.SetGlobalSysVar(context.Background(), vardef.TiDBMViewTaskMax, "257"))
	require.Equal(t, 256, gotTaskMax)

	require.NoError(t, mock.SetGlobalSysVar(context.Background(), vardef.TiDBMViewTaskRefreshRatio, "0.6"))
	require.Equal(t, 0.6, gotRefreshRatio)
	require.Error(t, mock.SetGlobalSysVar(context.Background(), vardef.TiDBMViewTaskRefreshRatio, "1"))
	require.Error(t, mock.SetGlobalSysVar(context.Background(), vardef.TiDBMViewTaskRefreshRatio, "0"))
	require.Equal(t, 0.6, gotRefreshRatio)

	require.NoError(t, mock.SetGlobalSysVar(context.Background(), vardef.TiDBMViewTaskThresholdCPU, "0.7"))
	require.Equal(t, 0.7, gotCPU)

	require.NoError(t, mock.SetGlobalSysVar(context.Background(), vardef.TiDBMViewTaskThresholdMemory, "0.6"))
	require.Equal(t, 0.6, gotMemory)

	require.NoError(t, mock.SetGlobalSysVar(context.Background(), vardef.TiDBMViewRefreshHistTime, "24"))
	require.Equal(t, 24*time.Hour, gotRefreshHist)

	require.NoError(t, mock.SetGlobalSysVar(context.Background(), vardef.TiDBMLogPurgeHistTime, "48"))
	require.Equal(t, 48*time.Hour, gotPurgeHist)
	require.NoError(t, mock.SetGlobalSysVar(context.Background(), vardef.TiDBMViewRefreshHistTime, "0"))
	require.Equal(t, time.Hour, gotRefreshHist)
	require.NoError(t, mock.SetGlobalSysVar(context.Background(), vardef.TiDBMLogPurgeHistTime, "8761"))
	require.Equal(t, 8760*time.Hour, gotPurgeHist)
}

func TestMVServiceFloatSysVarsRejectNaN(t *testing.T) {
	ctx := context.Background()
	for _, tt := range []struct {
		name   string
		setter interface {
			Load() *func(float64)
			Store(*func(float64))
		}
	}{
		{vardef.TiDBMViewTaskRefreshRatio, &SetMVServiceRefreshTaskConcurrencyRatio},
		{vardef.TiDBMViewTaskThresholdCPU, &SetMVServiceTaskThresholdCPU},
		{vardef.TiDBMViewTaskThresholdMemory, &SetMVServiceTaskThresholdMemory},
		{vardef.TiDBMLogAutoAnalyzeRatio, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mock := NewMockGlobalAccessor4Tests()
			calls := 0
			if tt.setter != nil {
				old := tt.setter.Load()
				t.Cleanup(func() { tt.setter.Store(old) })
				setter := func(float64) { calls++ }
				tt.setter.Store(&setter)
			}

			require.NoError(t, mock.SetGlobalSysVar(ctx, tt.name, "0.5"))
			previousCalls := calls
			for _, value := range []string{"NaN", "nan", "NAN"} {
				require.ErrorContains(t, mock.SetGlobalSysVar(ctx, tt.name, value), tt.name)
				stored, err := mock.GetGlobalSysVar(tt.name)
				require.NoError(t, err)
				require.Equal(t, "0.5", stored)
				require.Equal(t, previousCalls, calls, "invalid value must not invoke the callback")
			}
		})
	}
}

func TestTiDBMLogAutoAnalyzeRatio(t *testing.T) {
	ctx := context.Background()
	vars := NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock

	val, err := mock.GetGlobalSysVar(vardef.TiDBMLogAutoAnalyzeRatio)
	require.NoError(t, err)
	require.Equal(t, "10", val)

	err = mock.SetGlobalSysVar(ctx, vardef.TiDBMLogAutoAnalyzeRatio, "20")
	require.NoError(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBMLogAutoAnalyzeRatio)
	require.NoError(t, err)
	require.Equal(t, "20", val)

	err = mock.SetGlobalSysVar(ctx, vardef.TiDBMLogAutoAnalyzeRatio, "0")
	require.Error(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBMLogAutoAnalyzeRatio)
	require.NoError(t, err)
	require.Equal(t, "20", val)

	err = mock.SetGlobalSysVar(ctx, vardef.TiDBMLogAutoAnalyzeRatio, "0.000009999")
	require.Error(t, err)
	val, err = mock.GetGlobalSysVar(vardef.TiDBMLogAutoAnalyzeRatio)
	require.NoError(t, err)
	require.Equal(t, "20", val)
}

func TestRemovedFeatureVarsWarn(t *testing.T) {
	// Variables of removed features are kept as no-op variables for compatibility
	// and warn on a value that had an effect before.
	for _, name := range []string{vardef.TiDBEnableHistoricalStats, vardef.TiDBEnableHistoricalStatsForCapture} {
		sv := GetSysVar(name)
		vars := NewSessionVars(nil)
		val, err := sv.Validate(vars, "ON", vardef.ScopeGlobal)
		require.NoError(t, err)
		require.Equal(t, "ON", val)
		warns := vars.StmtCtx.GetWarnings()
		require.Len(t, warns, 1)
		require.Contains(t, warns[0].Err.Error(), "the historical statistics feature has been removed")

		// Turning the switch off must not warn.
		vars = NewSessionVars(nil)
		val, err = sv.Validate(vars, "OFF", vardef.ScopeGlobal)
		require.NoError(t, err)
		require.Equal(t, "OFF", val)
		require.Len(t, vars.StmtCtx.GetWarnings(), 0)
	}

	// No retention value has an effect, because TiDB no longer deletes the legacy rows.
	sv := GetSysVar(vardef.TiDBHistoricalStatsDuration)
	vars := NewSessionVars(nil)
	val, err := sv.Validate(vars, "24h", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, "24h0m0s", val)
	warns := vars.StmtCtx.GetWarnings()
	require.Len(t, warns, 1)
	require.Contains(t, warns[0].Err.Error(), "the historical statistics feature has been removed")

	// The value is always ON, because TiDB now always merges asynchronously. Only OFF warns.
	sv = GetSysVar(vardef.TiDBEnableAsyncMergeGlobalStats)
	vars = NewSessionVars(nil)
	val, err = sv.Validate(vars, "OFF", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "ON", val)
	warns = vars.StmtCtx.GetWarnings()
	require.Len(t, warns, 1)
	require.Contains(t, warns[0].Err.Error(), "global statistics are always merged asynchronously")
	vars = NewSessionVars(nil)
	val, err = sv.Validate(vars, "ON", vardef.ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "ON", val)
	require.Len(t, vars.StmtCtx.GetWarnings(), 0)

	// upgradeToVer177 persisted OFF on upgraded clusters, without Validation.
	vars = NewSessionVars(nil)
	mock := NewMockGlobalAccessor4Tests()
	mock.SessionVars = vars
	vars.GlobalVarsAccessor = mock
	require.NoError(t, mock.SetGlobalSysVarOnly(context.Background(), vardef.TiDBEnableAsyncMergeGlobalStats, vardef.Off, false))
	val, err = vars.GetGlobalSystemVar(context.Background(), vardef.TiDBEnableAsyncMergeGlobalStats)
	require.NoError(t, err)
	require.Equal(t, "ON", val)
	val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBEnableAsyncMergeGlobalStats)
	require.NoError(t, err)
	require.Equal(t, "ON", val)
}

type failingGlobalVarAccessor struct {
	*MockGlobalAccessor
	failName string
	failErr  error
}

func (f *failingGlobalVarAccessor) GetGlobalSysVar(name string) (string, error) {
	if name == f.failName {
		return "", f.failErr
	}
	return f.MockGlobalAccessor.GetGlobalSysVar(name)
}

func TestGetSessionOrGlobalSystemVarReadOnlyConcurrent(t *testing.T) {
	const (
		globalSessionVar = vardef.TiDBOptSeekFactor
		sessionOnlyVar   = vardef.TiDBDDLReorgPriority
	)
	expectedVars := NewSessionVars(nil)
	expectedVars.GlobalVarsAccessor = NewMockGlobalAccessor()
	expected := make(map[string]string)
	var names []string
	for _, sv := range GetSysVars() {
		if sv.HasSessionScope() && sv.GetSession == nil {
			names = append(names, sv.Name)
			val, err := expectedVars.GetSessionOrGlobalSystemVar(context.Background(), sv.Name)
			require.NoError(t, err)
			expected[sv.Name] = val
		}
	}
	require.NotEmpty(t, names)
	require.Contains(t, expected, globalSessionVar)
	require.Contains(t, expected, sessionOnlyVar)

	const branches = 8
	for range 10 {
		vars := NewSessionVars(nil)
		vars.GlobalVarsAccessor = NewMockGlobalAccessor()

		errCh := make(chan error, branches)
		var wg sync.WaitGroup
		start := make(chan struct{})
		for b := range branches {
			wg.Add(1)
			go func(reverse bool) {
				defer wg.Done()
				<-start
				for i := range names {
					idx := i
					if reverse {
						idx = len(names) - 1 - i
					}
					name := names[idx]
					val, err := vars.GetSessionOrGlobalSystemVarReadOnly(context.Background(), name)
					if err != nil {
						errCh <- fmt.Errorf("var %s: %w", name, err)
						return
					}
					if val != expected[name] {
						errCh <- fmt.Errorf("var %s: got %q, want %q", name, val, expected[name])
						return
					}
					_, _ = vars.GetSystemVar(name)
					_, _ = vars.GetCharsetInfo()
				}
			}(b%2 == 1)
		}
		close(start)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			require.NoError(t, err)
		}

		_, ok := vars.GetSystemVar(globalSessionVar)
		require.False(t, ok)
		_, ok = vars.GetSystemVar(sessionOnlyVar)
		require.False(t, ok)
	}

	t.Run("GetSessionOrGlobalSystemVarStillPopulates", func(t *testing.T) {
		vars := NewSessionVars(nil)
		vars.GlobalVarsAccessor = NewMockGlobalAccessor()
		val, err := vars.GetSessionOrGlobalSystemVar(context.Background(), globalSessionVar)
		require.NoError(t, err)
		require.Equal(t, expected[globalSessionVar], val)
		got, ok := vars.GetSystemVar(globalSessionVar)
		require.True(t, ok)
		require.Equal(t, val, got)

		val, err = vars.GetSessionOrGlobalSystemVar(context.Background(), sessionOnlyVar)
		require.NoError(t, err)
		require.Equal(t, expected[sessionOnlyVar], val)
		got, ok = vars.GetSystemVar(sessionOnlyVar)
		require.True(t, ok)
		require.Equal(t, val, got)
	})

	t.Run("GlobalSysVarErrorFallback", func(t *testing.T) {
		vars := NewSessionVars(nil)
		vars.GlobalVarsAccessor = &failingGlobalVarAccessor{
			MockGlobalAccessor: NewMockGlobalAccessor(),
			failName:           globalSessionVar,
			failErr:            fmt.Errorf("mock global error"),
		}
		_, err := vars.GetSessionOrGlobalSystemVar(context.Background(), globalSessionVar)
		require.EqualError(t, err, "sysvar has not yet loaded")
		_, err = vars.GetSessionOrGlobalSystemVarReadOnly(context.Background(), globalSessionVar)
		require.EqualError(t, err, "sysvar has not yet loaded")
	})
}
