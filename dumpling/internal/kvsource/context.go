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

package kvsource

import (
	"context"
	"fmt"
	"iter"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	distsqlctx "github.com/pingcap/tidb/pkg/distsql/context"
	"github.com/pingcap/tidb/pkg/domain/sqlsvrapi"
	"github.com/pingcap/tidb/pkg/expression/exprctx"
	"github.com/pingcap/tidb/pkg/expression/sessionexpr"
	"github.com/pingcap/tidb/pkg/extension"
	infoschema "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/infoschema/validatorapi"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/planctx"
	"github.com/pingcap/tidb/pkg/session/cursor"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/sessionstates"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/statistics/handle/usage/indexusage"
	"github.com/pingcap/tidb/pkg/table/tblctx"
	rangerctx "github.com/pingcap/tidb/pkg/util/ranger/context"
	"github.com/pingcap/tidb/pkg/util/sli"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/pingcap/tidb/pkg/util/topsql/stmtstats"
	"github.com/tikv/client-go/v2/oracle"
)

// offlineContext supplies session state for schema rendering and row decoding.
// Storage, SQL execution, and other session services are unavailable; unsupported
// methods panic so new dependencies cannot silently change offline export behavior.
type offlineContext struct {
	sessionVars *variable.SessionVars
	exprCtx     *sessionexpr.ExprContext
}

var _ sessionctx.Context = (*offlineContext)(nil)

type offlineContextPurpose uint8

const (
	offlineRowDecode offlineContextPurpose = iota
	offlineShowCreate
)

// SessionParams holds validated settings for offline rendering and decoding. Its zero value uses the export defaults.
type SessionParams struct {
	values map[string]string
	names  []string

	SQLMode       mysql.SQLMode
	TimeZone      string
	ResultCharset string
}

// NewSessionParams validates explicit dump-service session parameters before any scan starts.
func NewSessionParams(input map[string]any) (SessionParams, error) {
	if len(input) == 0 {
		return SessionParams{}, nil
	}
	params := SessionParams{values: make(map[string]string, len(input))}
	for name, value := range input {
		name = strings.ToLower(name)
		switch name {
		case vardef.TiDBSnapshot, vardef.TiDBTxnReadTS, vardef.TiDBReadStaleness,
			vardef.TiDBEnableExternalTSRead, vardef.TiDBLowResolutionTSO, vardef.TiDBReadConsistency:
			return SessionParams{}, errors.Errorf("session variable %s is unavailable with --dump-service because the service owns the snapshot", name)
		case vardef.SQLSelectLimit, vardef.AutoCommit, vardef.TiDBTxnMode, vardef.TransactionIsolation,
			vardef.TxnIsolation, vardef.TransactionReadOnly, vardef.TxReadOnly, vardef.TxnIsolationOneShot, vardef.TiDBMemQuotaQuery:
			return SessionParams{}, errors.Errorf("session variable %s is unavailable with --dump-service because it requires SQL execution", name)
		}
		var text string
		switch value := value.(type) {
		case nil:
		case bool:
			text = variable.BoolToOnOff(value)
		default:
			text = fmt.Sprint(value)
		}
		if previous, exists := params.values[name]; exists && previous != text {
			return SessionParams{}, errors.Errorf("conflicting values for session variable %s", name)
		}
		params.values[name] = text
	}
	params.names = variable.OrderByDependency(params.values)
	for _, name := range params.names {
		if sv := variable.GetSysVar(name); sv != nil {
			for _, alias := range sv.Aliases {
				if value, exists := params.values[alias]; exists && value != params.values[name] {
					return SessionParams{}, errors.Errorf("conflicting values for session variables %s and %s", name, alias)
				}
			}
		}
	}
	schema, err := newOfflineContext(offlineShowCreate, params)
	if err != nil {
		return SessionParams{}, err
	}
	row, err := newOfflineContext(offlineRowDecode, params)
	if err != nil {
		return SessionParams{}, err
	}
	params.SQLMode = schema.sessionVars.SQLMode
	if zone, specified := row.sessionVars.GetSystemVar(vardef.TimeZone); specified {
		params.TimeZone = zone
		if zone == "" {
			params.TimeZone = "+00:00"
		}
	}
	params.ResultCharset = resultCharset(row.sessionVars)
	return params, nil
}

func resultCharset(vars *variable.SessionVars) string {
	if value, ok := vars.GetSystemVar(vardef.CharacterSetResults); ok {
		return value
	}
	return mysql.DefaultCharset
}

func newOfflineContext(purpose offlineContextPurpose, params SessionParams) (*offlineContext, error) {
	vars := variable.NewSessionVars(nil)
	vars.TimeZone = time.UTC
	switch purpose {
	case offlineRowDecode:
		// Preserve the row decoder's connection collation from the charset setter.
		if err := vars.SetSystemVar(vardef.CharacterSetConnection, mysql.DefaultCharset); err != nil {
			panic(err)
		}
	case offlineShowCreate:
		if err := vars.SetSystemVar(vardef.SQLModeVar, mysql.DefaultSQLMode); err != nil {
			panic(err)
		}
	}
	var connectionCharset string
	for _, name := range params.names {
		if err := vars.SetSystemVar(name, params.values[name]); err != nil {
			if sv := variable.GetSysVar(name); sv != nil && sv.IsSensitive {
				return nil, errors.Errorf("invalid dump-service session variable %s", name)
			}
			return nil, errors.Annotatef(err, "set dump-service session variable %s", name)
		}
		if name == vardef.CharacterSetConnection {
			connectionCharset, _ = vars.GetCharsetInfo()
		}
	}
	if actualCharset, _ := vars.GetCharsetInfo(); connectionCharset != "" && actualCharset != connectionCharset {
		return nil, errors.New("dump-service character_set_connection and collation_connection must use the same character set")
	}
	vars.StmtCtx.SetTimeZone(vars.Location())
	if purpose == offlineShowCreate {
		// Match SHOW conversion semantics in executor.ResetContextOfStmt.
		vars.StmtCtx.SetTypeFlags(vars.StmtCtx.TypeFlags().
			WithIgnoreTruncateErr(true).
			WithIgnoreZeroInDate(true).
			WithIgnoreInvalidDateErr(vars.SQLMode.HasAllowInvalidDatesMode()).
			WithSkipUTF8Check(vars.SkipUTF8Check).
			WithSkipSACIICheck(vars.SkipASCIICheck).
			WithSkipUTF8MB4Check(!config.GetGlobalConfig().Instance.CheckMb4ValueInUTF8.Load()))
	} else if len(params.names) > 0 {
		vars.StmtCtx.SetTypeFlags(vars.StmtCtx.TypeFlags().
			WithIgnoreInvalidDateErr(vars.SQLMode.HasAllowInvalidDatesMode()).
			WithSkipUTF8Check(vars.SkipUTF8Check).
			WithSkipSACIICheck(vars.SkipASCIICheck))
	}
	ctx := &offlineContext{sessionVars: vars}
	ctx.exprCtx = sessionexpr.NewExprContext(ctx)
	return ctx, nil
}

func (c *offlineContext) GetSessionVars() *variable.SessionVars { return c.sessionVars }
func (c *offlineContext) GetExprCtx() exprctx.ExprContext       { return c.exprCtx }

func (*offlineContext) CheckCanMigrateStates() error { panic("unimplemented") }

func (*offlineContext) EncodeStates(context.Context, *sessionstates.SessionStates) error {
	panic("unimplemented")
}

func (*offlineContext) DecodeStates(context.Context, *sessionstates.SessionStates) error {
	panic("unimplemented")
}

func (*offlineContext) RollbackTxn(context.Context) { panic("unimplemented") }

func (*offlineContext) CommitTxn(context.Context) error { panic("unimplemented") }

func (*offlineContext) GetSchemaValidator() validatorapi.Validator { panic("unimplemented") }

func (*offlineContext) GetSQLServer() sqlsvrapi.Server { panic("unimplemented") }

func (*offlineContext) GetTableCtx() tblctx.MutateContext { panic("unimplemented") }

func (*offlineContext) GetPlanCtx() planctx.PlanContext { panic("unimplemented") }

func (*offlineContext) GetDistSQLCtx() *distsqlctx.DistSQLContext { panic("unimplemented") }

func (*offlineContext) RefreshTxnCtx(context.Context) error { panic("unimplemented") }

func (*offlineContext) GetSessionPlanCache() sessionctx.SessionPlanCache { panic("unimplemented") }

func (*offlineContext) StmtCommit(context.Context) { panic("unimplemented") }

func (*offlineContext) StmtRollback(context.Context, bool) { panic("unimplemented") }

func (*offlineContext) IsDDLOwner() bool { panic("unimplemented") }

func (*offlineContext) PrepareTSFuture(context.Context, oracle.Future, string) error {
	panic("unimplemented")
}

func (*offlineContext) GetPreparedTxnFuture() sessionctx.TxnFuture { panic("unimplemented") }

func (*offlineContext) GetTxnWriteThroughputSLI() *sli.TxnWriteThroughputSLI { panic("unimplemented") }

func (*offlineContext) GetBuiltinFunctionUsage() map[string]uint32 { panic("unimplemented") }

func (*offlineContext) GetStmtStats() *stmtstats.StatementStats { panic("unimplemented") }

func (*offlineContext) ShowProcess() *sessmgr.ProcessInfo { panic("unimplemented") }

func (*offlineContext) GetAdvisoryLock(string, int64) error { panic("unimplemented") }

func (*offlineContext) IsUsedAdvisoryLock(string) uint64 { panic("unimplemented") }

func (*offlineContext) ReleaseAdvisoryLock(string) bool { panic("unimplemented") }

func (*offlineContext) ReleaseAllAdvisoryLocks() int { panic("unimplemented") }

func (*offlineContext) GetExtensions() *extension.SessionExtensions { panic("unimplemented") }

func (*offlineContext) InSandBoxMode() bool { panic("unimplemented") }

func (*offlineContext) EnableSandBoxMode() { panic("unimplemented") }

func (*offlineContext) DisableSandBoxMode() { panic("unimplemented") }

func (*offlineContext) ReportUsageStats() { panic("unimplemented") }

func (*offlineContext) NewStmtIndexUsageCollector() *indexusage.StmtIndexUsageCollector {
	panic("unimplemented")
}

func (*offlineContext) GetCursorTracker() cursor.Tracker { panic("unimplemented") }

func (*offlineContext) GetCommitWaitGroup() *sync.WaitGroup { panic("unimplemented") }

func (*offlineContext) GetTraceCtx() context.Context { panic("unimplemented") }

func (*offlineContext) GetStore() kv.Storage { panic("unimplemented") }

// GetInfoSchema returns nil because offline schema rendering has no live InfoSchema.
func (*offlineContext) GetInfoSchema() infoschema.MetaOnlyInfoSchema { return nil }

func (*offlineContext) GetLatestInfoSchema() infoschema.MetaOnlyInfoSchema { panic("unimplemented") }

func (*offlineContext) GetLatestISWithoutSessExt() infoschema.MetaOnlyInfoSchema {
	panic("unimplemented")
}

func (*offlineContext) GetClient() kv.Client { panic("unimplemented") }

func (*offlineContext) GetMPPClient() kv.MPPClient { panic("unimplemented") }

func (*offlineContext) GetSessionManager() sessmgr.Manager { panic("unimplemented") }

func (*offlineContext) GetSQLExecutor() sqlexec.SQLExecutor { panic("unimplemented") }

func (*offlineContext) GetRestrictedSQLExecutor() sqlexec.RestrictedSQLExecutor {
	panic("unimplemented")
}

func (*offlineContext) GetRangerCtx() *rangerctx.RangerContext { panic("unimplemented") }

func (*offlineContext) GetBuildPBCtx() *planctx.BuildPBContext { panic("unimplemented") }

func (*offlineContext) IsCrossKS() bool { panic("unimplemented") }

func (*offlineContext) UpdateColStatsUsage(iter.Seq[model.TableItemID]) { panic("unimplemented") }

func (*offlineContext) Txn(bool) (kv.Transaction, error) { panic("unimplemented") }

func (*offlineContext) HasDirtyContent(int64) bool { panic("unimplemented") }

func (*offlineContext) BuiltinFunctionUsageInc(string) { panic("unimplemented") }

func (*offlineContext) CheckTableLocked(int64) (bool, ast.TableLockType) { panic("unimplemented") }

func (*offlineContext) GetAllTableLocks() []model.TableLockTpInfo { panic("unimplemented") }

func (*offlineContext) HasLockedTables() bool { panic("unimplemented") }

func (*offlineContext) AddTableLock([]model.TableLockTpInfo) { panic("unimplemented") }

func (*offlineContext) ReleaseTableLocks([]model.TableLockTpInfo) { panic("unimplemented") }

func (*offlineContext) ReleaseTableLockByTableIDs([]int64) { panic("unimplemented") }

func (*offlineContext) ReleaseAllTableLocks() { panic("unimplemented") }

func (*offlineContext) SetValue(fmt.Stringer, any) { panic("unimplemented") }

func (*offlineContext) Value(fmt.Stringer) any { panic("unimplemented") }

func (*offlineContext) ClearValue(fmt.Stringer) { panic("unimplemented") }

func (*offlineContext) GetDomain() any { panic("unimplemented") }
