// Copyright 2026 PingCAP, Inc.

package variable

import (
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
)

// TiDBXExecutionEngines are the execution owners accepted by
// TiDBXExecutionEngine. They mirror the Rust `Validation::TidbxExecutionEngine`
// whitelist: a value is matched case-insensitively and is stored in its canonical
// lower case form.
var TiDBXExecutionEngines = []string{"v1", "v2", "auto"}

// SetTiDBXExecutionEngine records the trusted Dispatcher's connection owner.
// SQL session writes remain read-only; GLOBAL writes affect only new connections.
func (s *SessionVars) SetTiDBXExecutionEngine(engine string) {
	s.systems[TiDBXExecutionEngine] = engine
}

// tidbxExecutionEngineSysVar is the persistent execution owner used by the
// connections that are created after the write. `SET GLOBAL` validates the value,
// stores it in `mysql.global_variables` and reuses the existing sysvar cache
// notification, so no extra propagation path is introduced and Go and Rust peers
// observe the same value through the mechanisms they already use.
//
// Only the GLOBAL half is writable, the session half is readable. That is the same
// contract as the Rust descriptor (`SCOPE_GLOBAL_SESSION` plus
// `SysVar::with_session_read_only` in crates/tidb-vardef/src/sysvar.rs): `SET SESSION`
// is refused with the `read only` scope error, `SET GLOBAL` succeeds, and the session
// half reads back the owner the connection is running with.
//
// The SysVar framework has no single switch for that shape, so the two mechanisms it
// does offer are combined here:
//
//   - `skipInit` keeps the descriptor out of the session sysvar cache, which is the
//     table session birth copies through `SetSystemVarWithRelaxedValidation` ->
//     `SetSessionFromHook` (pkg/session/session.go). Without it the `SetSession` hook
//     below would abort session creation instead of rejecting a statement. Every
//     `TestSkipInitIsUsed` requirement for a `skipInit` descriptor holds - session
//     scope, a `SetSession` function, `IsNoop == false`, a non-zero default - and the
//     variable is registered in that test's allowlist.
//   - the `SetSession` hook rejects the write, so `SET SESSION` fails with the same
//     `read only` scope error and the same code (1238) as the Rust peer.
//
// `ReadOnly` cannot express this: `validateScope` rejects every scope for a read-only
// descriptor, which would kill `SET GLOBAL` too. Neither can `Validation` reject
// session scope: it also runs with the descriptor default at session birth, and the
// upstream `TestDefaultValuesAreSettable` invariant requires the default of every
// session scoped non-read-only sysvar to validate in session scope.
//
// The session half stays readable on every surface. For a session that has not read
// the variable yet, `GetSessionOrGlobalSystemVar` falls through to the persisted
// GLOBAL value, so `SELECT @@SESSION.tidbx_execution_engine`,
// `SELECT @@tidbx_execution_engine`, `SHOW SESSION VARIABLES` and
// `information_schema.SESSION_VARIABLES` all report it. On a Go-owned (`v1` handoff)
// connection the server records v1 in the session cache when it installs the
// authenticated session context. This also covers aliases and expressions that
// do not use the dispatcher's canonical-query shortcut. `SET SESSION` remains
// read-only on every connection.
//
// The `fusion` gated `pkdb_sysvar.go` is the home of the FFI dependent variables;
// this one has no FFI dependency and therefore lives in its own file so that the
// SQL dispatcher and its tests behave identically in every build.
var tidbxExecutionEngineSysVar = &SysVar{
	Scope: ScopeGlobal | ScopeSession,
	Name:  TiDBXExecutionEngine,
	Value: DefTiDBXExecutionEngine,
	Type:  TypeStr,
	Validation: func(vars *SessionVars, normalizedValue string, originalValue string, scope ScopeFlag) (string, error) {
		for _, engine := range TiDBXExecutionEngines {
			if strings.EqualFold(normalizedValue, engine) {
				if scope == ScopeGlobal && !config.GetGlobalConfig().TiDBX.Enable && engine != "v1" {
					vars.StmtCtx.AppendWarning(errors.NewNoStackError("tidbx is disabled; execution engine is set to v1"))
					return "v1", nil
				}
				return engine, nil
			}
		}
		return normalizedValue, ErrWrongValueForVar.GenWithStackByArgs(TiDBXExecutionEngine, originalValue)
	},
	skipInit: true,
	SetSession: func(*SessionVars, string) error {
		return ErrIncorrectScope.FastGenByArgs(TiDBXExecutionEngine, "read only")
	},
}

func init() {
	defaultSysVars = append(defaultSysVars, tidbxExecutionEngineSysVar)
}
