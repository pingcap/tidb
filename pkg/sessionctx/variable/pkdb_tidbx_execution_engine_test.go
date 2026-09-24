// Copyright 2026 PingCAP, Inc.

package variable

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/stretchr/testify/require"
)

// TestTiDBXExecutionEngineSysVar pins the descriptor of the persistent execution
// owner. The name is asserted literally because it is part of the contract shared
// with the Rust descriptor and the SQL Dispatcher handoff attribute, not an
// internal detail.
func TestTiDBXExecutionEngineSysVar(t *testing.T) {
	sv := GetSysVar(TiDBXExecutionEngine)
	require.NotNil(t, sv)
	require.Equal(t, "tidbx_execution_engine", sv.Name)
	require.Equal(t, ScopeGlobal|ScopeSession, sv.Scope)
	require.Equal(t, TypeStr, sv.Type)
	require.Equal(t, "auto", sv.Value)
	require.Equal(t, DefTiDBXExecutionEngine, sv.Value)
	require.Equal(t, []string{"v1", "v2", "auto"}, TiDBXExecutionEngines)
	require.True(t, sv.HasGlobalScope())
	require.True(t, sv.HasSessionScope())
	// The refusal is the SetSession hook, so the descriptor must not be ReadOnly
	// (that would refuse `SET GLOBAL` too) nor Noop.
	require.False(t, sv.ReadOnly)
	require.False(t, sv.IsNoop)
	require.NotNil(t, sv.SetSession)
	// Session birth must not run the hook, only a `SET SESSION` statement does.
	require.True(t, sv.SkipInit())
}

// TestTiDBXExecutionEngineGlobalHalfIsWritable locks the accepted owner values. The
// whitelist is the same one the Rust descriptor enforces, and the stored value is
// normalized to lower case so that Go and Rust persist one identical value.
func TestTiDBXExecutionEngineGlobalHalfIsWritable(t *testing.T) {
	sv := GetSysVar(TiDBXExecutionEngine)
	require.NotNil(t, sv)
	vars := NewSessionVars(nil)
	for _, value := range TiDBXExecutionEngines {
		normalized, err := sv.Validate(vars, value, ScopeGlobal)
		require.NoError(t, err, value)
		require.Equal(t, value, normalized, value)
	}
	for input, expected := range map[string]string{"V1": "v1", "V2": "v2", "Auto": "auto"} {
		normalized, err := sv.Validate(vars, input, ScopeGlobal)
		require.NoError(t, err, input)
		require.Equal(t, expected, normalized, input)
	}
	// Anything else is rejected before it can reach mysql.global_variables.
	for _, value := range []string{"bogus", "", "v3", " v1", "v1 ", "auto,auto"} {
		_, err := sv.Validate(vars, value, ScopeGlobal)
		require.True(t, ErrWrongValueForVar.Equal(err), value)
	}
}

func TestTiDBXExecutionEngineDisabledNormalizesGlobalWritesToV1(t *testing.T) {
	originalConfig := config.GetGlobalConfig()
	disabledConfig := *originalConfig
	disabledConfig.TiDBX.Enable = false
	config.StoreGlobalConfig(&disabledConfig)
	t.Cleanup(func() { config.StoreGlobalConfig(originalConfig) })

	sv := GetSysVar(TiDBXExecutionEngine)
	require.NotNil(t, sv)
	vars := NewSessionVars(nil)
	for _, value := range []string{"v2", "auto"} {
		normalized, err := sv.Validate(vars, value, ScopeGlobal)
		require.NoError(t, err, value)
		require.Equal(t, "v1", normalized, value)
		warnings := vars.StmtCtx.GetWarnings()
		require.Len(t, warnings, 1)
		require.Equal(t, "tidbx is disabled; execution engine is set to v1", warnings[0].Err.Error())
		vars.StmtCtx.SetWarnings(nil)
	}

	normalized, err := sv.Validate(vars, "v1", ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, "v1", normalized)
	require.Empty(t, vars.StmtCtx.GetWarnings())

	normalized, err = sv.Validate(vars, "v2", ScopeSession)
	require.NoError(t, err)
	require.Equal(t, "v2", normalized)
	require.Empty(t, vars.StmtCtx.GetWarnings())
}

// TestTiDBXExecutionEngineSessionHalfIsReadOnly pins the session half: readable, never
// writable. This is the Go half of the shared contract, and it mirrors the Rust tests
// `tidbx_execution_engine_session_half_is_read_only` and
// `tidbx_execution_engine_session_half_reads_the_handshake_snapshot` in
// crates/tidb-sessionctx/src/variable/session.rs.
func TestTiDBXExecutionEngineSessionHalfIsReadOnly(t *testing.T) {
	sv := GetSysVar(TiDBXExecutionEngine)
	require.NotNil(t, sv)
	vars := NewSessionVars(nil)
	vars.GlobalVarsAccessor = NewMockGlobalAccessor4Tests()
	require.NoError(t, vars.GlobalVarsAccessor.SetGlobalSysVar(context.Background(), TiDBXExecutionEngine, "v1"))

	// Reading the session half resolves to the persisted GLOBAL owner.
	value, err := vars.GetSessionOrGlobalSystemVar(context.Background(), TiDBXExecutionEngine)
	require.NoError(t, err)
	require.Equal(t, "v1", value)

	// The value domain is shared with the global half, so scope validation still
	// accepts it in session scope. The upstream TestDefaultValuesAreSettable invariant
	// requires exactly that for a session scoped non-read-only sysvar.
	for _, engine := range TiDBXExecutionEngines {
		normalized, err := sv.Validate(vars, engine, ScopeSession)
		require.NoError(t, err, engine)
		require.Equal(t, engine, normalized, engine)
	}
	_, err = sv.Validate(vars, "bogus", ScopeSession)
	require.True(t, ErrWrongValueForVar.Equal(err), err)

	// A `SET SESSION` reaches the descriptor the way the executor does it:
	// SessionVars.SetSystemVar validates and then calls the SetSession hook, which is
	// the refusal. The code and the wording are the ones the Rust peer returns.
	for _, input := range []string{"v2", "v1", sv.Value} {
		err = vars.SetSystemVar(TiDBXExecutionEngine, input)
		require.True(t, ErrIncorrectScope.Equal(err), "%s: %v", input, err)
		require.Contains(t, err.Error(), "[variable:1238]")
		require.Contains(t, err.Error(), "read only")
	}

	// Nothing was written, so the session half still reads the persisted owner and a
	// refused `SET SESSION` cannot move the value a routing decision reads.
	value, err = vars.GetSessionOrGlobalSystemVar(context.Background(), TiDBXExecutionEngine)
	require.NoError(t, err)
	require.Equal(t, "v1", value)
}
