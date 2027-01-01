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

package executor

import (
	"context"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/extworkload"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/plugin"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/table/temptable"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	disttaskutil "github.com/pingcap/tidb/pkg/util/disttask"
	"github.com/pingcap/tidb/pkg/util/gcutil"
	"github.com/pingcap/tidb/pkg/util/logutil"
	semv1 "github.com/pingcap/tidb/pkg/util/sem"
	sem "github.com/pingcap/tidb/pkg/util/sem/compat"
	semv2 "github.com/pingcap/tidb/pkg/util/sem/v2"
	"github.com/tikv/client-go/v2/oracle/oracles"
	pd "github.com/tikv/pd/client"
	"go.uber.org/zap"
)

// SetExecutor executes set statement.
type SetExecutor struct {
	exec.BaseExecutor

	vars []*expression.VarAssignment
	done bool
}

// Next implements the Executor Next interface.
func (e *SetExecutor) Next(ctx context.Context, req *chunk.Chunk) error {
	req.Reset()
	if e.done {
		return nil
	}
	e.done = true
	sctx := e.Ctx()
	sessionVars := sctx.GetSessionVars()
	for _, v := range e.vars {
		// Variable is case insensitive, we use lower case.
		if v.Name == ast.SetNames || v.Name == ast.SetCharset {
			// This is set charset stmt.
			if v.IsDefault {
				err := e.setCharset(mysql.DefaultCharset, "", v.Name == ast.SetNames)
				if err != nil {
					return err
				}
				continue
			}
			dt, err := v.Expr.(*expression.Constant).Eval(sctx.GetExprCtx().GetEvalCtx(), chunk.Row{})
			if err != nil {
				return err
			}
			cs := dt.GetString()
			var co string
			if v.ExtendValue != nil {
				co = v.ExtendValue.Value.GetString()
			}
			err = e.setCharset(cs, co, v.Name == ast.SetNames)
			if err != nil {
				return err
			}
			continue
		}
		name := strings.ToLower(v.Name)
		if !v.IsSystem {
			// Set user variable.
			value, err := v.Expr.Eval(sctx.GetExprCtx().GetEvalCtx(), chunk.Row{})
			if err != nil {
				return err
			}
			if value.IsNull() {
				sessionVars.UnsetUserVar(name)
			} else {
				// Store a copy, as getVarValue does for system variables: a
				// value from a subquery points into a chunk that the session
				// reuses for later statements.
				var stored types.Datum
				value.Copy(&stored)
				sessionVars.SetUserVarVal(name, stored)
				sessionVars.SetUserVarType(name, v.Expr.GetType(sctx.GetExprCtx().GetEvalCtx()))
			}
			continue
		}

		if err := e.setSysVariable(ctx, name, v); err != nil {
			return err
		}
	}
	return nil
}

func (e *SetExecutor) setSysVariable(ctx context.Context, name string, v *expression.VarAssignment) error {
	sessionVars := e.Ctx().GetSessionVars()
	sysVar := variable.GetSysVar(name)
	if sysVar == nil {
		if variable.IsRemovedSysVar(name) {
			return nil // removed vars permit parse-but-ignore
		}
		return variable.ErrUnknownSystemVar.GenWithStackByArgs(name)
	}

	if err := checkSetSysVarPrivilege(e.Ctx(), v.Name, sysVar, v.IsGlobal); err != nil {
		return err
	}

	if sysVar.IsNoop && !vardef.EnableNoopVariables.Load() {
		// The variable is a noop. For compatibility we allow it to still
		// be changed, but we append a warning since users might be expecting
		// something that's not going to happen.
		sessionVars.StmtCtx.AppendWarning(exeerrors.ErrSettingNoopVariable.FastGenByArgs(sysVar.Name))
	}
	if sysVar.HasInstanceScope() && !v.IsGlobal && sessionVars.EnableLegacyInstanceScope {
		// The planner checks explicit SET INSTANCE, but the implicit instance write is only known here.
		pm := privilege.GetPrivilegeManager(e.Ctx())
		if !v.IsInstance && pm != nil && !pm.RequestDynamicVerification(sessionVars.ActiveRoles, "SYSTEM_VARIABLES_ADMIN", false) {
			return plannererrors.ErrSpecificAccessDenied.GenWithStackByArgs("SUPER or SYSTEM_VARIABLES_ADMIN")
		}
		// For backward compatibility we will change the v.IsInstance to true,
		// and append a warning saying this will not be supported in future.
		v.IsInstance = true
		sessionVars.StmtCtx.AppendWarning(exeerrors.ErrInstanceScope.FastGenByArgs(sysVar.Name))
	}

	if v.IsGlobal || v.IsInstance {
		valStr, err := e.getVarValue(ctx, v, sysVar)
		if err != nil {
			return err
		}
		if v.IsGlobal {
			// Check the evaluated URI before storage validation can open a server file.
			if name == vardef.TiDBCloudStorageURI {
				if err := e.checkCloudStorageURIPrivilege(valStr); err != nil {
					return err
				}
			}
			err = sessionVars.GlobalVarsAccessor.SetGlobalSysVar(ctx, name, valStr)
			if err != nil {
				return err
			}
		} else if v.IsInstance {
			err = sessionVars.GlobalVarsAccessor.SetInstanceSysVar(ctx, name, valStr)
			if err != nil {
				return err
			}
		}
		err = plugin.ForeachPlugin(plugin.Audit, func(p *plugin.Plugin) error {
			auditPlugin := plugin.DeclareAuditManifest(p.Manifest)
			if auditPlugin.OnGlobalVariableEvent != nil {
				auditPlugin.OnGlobalVariableEvent(
					context.Background(),
					e.Ctx().GetSessionVars(),
					name,
					redactSysVarValue(name, valStr),
				)
			}
			return nil
		})
		showValStr := redactSysVarValue(name, valStr)
		logstr := "set global var"
		if v.IsInstance {
			logstr = "set instance var"
		}
		logutil.BgLogger().Info(logstr, zap.Uint64("conn", sessionVars.ConnectionID), zap.String("name", name), zap.String("val", showValStr))
		if v.IsGlobal && name == vardef.TiDBGCLifetime {
			notifyExternalWorkloadGCLifeTime(ctx, e.Ctx(), showValStr)
		}
		if name == vardef.TiDBServiceScope {
			dom := domain.GetDomain(e.Ctx())
			// SetInstanceSysVar has already updated vardef.ServiceScope in the sysvar hook.
			// Read it here so InitMetaSession uses the latest canonical (case-insensitive) value.
			serviceScope := vardef.ServiceScope.Load()
			serverID := disttaskutil.GenerateSubtaskExecID(ctx, dom.DDL().GetID())
			taskMgr, err := storage.GetTaskManager()
			if err != nil {
				return err
			}
			return taskMgr.WithNewSession(func(se sessionctx.Context) error {
				return taskMgr.InitMetaSession(ctx, se, serverID, serviceScope)
			})
		}
		return err
	}
	// Set session variable
	valStr, err := e.getVarValue(ctx, v, nil)
	if err != nil {
		return err
	}
	getSnapshotTSByName := func() uint64 {
		if name == vardef.TiDBSnapshot {
			return sessionVars.SnapshotTS
		} else if name == vardef.TiDBTxnReadTS {
			return sessionVars.TxnReadTS.PeakTxnReadTS()
		}
		return 0
	}
	oldSnapshotTS := getSnapshotTSByName()
	fallbackOldSnapshotTS := func() {
		if name == vardef.TiDBSnapshot {
			sessionVars.SnapshotTS = oldSnapshotTS
		} else if name == vardef.TiDBTxnReadTS {
			sessionVars.TxnReadTS.SetTxnReadTS(oldSnapshotTS)
		}
	}
	if sessionVars.InTxn() {
		if name == vardef.TxnIsolationOneShot ||
			name == vardef.TiDBTxnReadTS {
			return errors.Trace(exeerrors.ErrCantChangeTxCharacteristics)
		}
		if name == vardef.TiDBSnapshot && sessionVars.TxnCtx.IsStaleness {
			return errors.Trace(exeerrors.ErrCantChangeTxCharacteristics)
		}
	}
	err = sessionVars.SetSystemVar(name, valStr)
	if err != nil {
		return err
	}
	newSnapshotTS := getSnapshotTSByName()
	newSnapshotIsSet := newSnapshotTS > 0 && newSnapshotTS != oldSnapshotTS
	if newSnapshotIsSet {
		isStaleRead := name == vardef.TiDBTxnReadTS
		var ctxForReadTsValidator context.Context
		if !isStaleRead {
			ctxForReadTsValidator = context.WithValue(ctx, oracles.ValidateReadTSForTidbSnapshot{}, struct{}{})
		} else {
			ctxForReadTsValidator = ctx
		}
		err = sessionctx.ValidateSnapshotReadTS(ctxForReadTsValidator, e.Ctx().GetStore(), newSnapshotTS, isStaleRead)
		if name != vardef.TiDBTxnReadTS {
			// Also check gc safe point for snapshot read.
			// We don't check snapshot with gc safe point for read_ts
			// Client-go will automatically check the snapshotTS with gc safe point. It's unnecessary to check gc safe point during set executor.
			if err == nil {
				err = gcutil.ValidateSnapshot(e.Ctx(), newSnapshotTS)
			}
		}
		if err != nil {
			fallbackOldSnapshotTS()
			return err
		}
	}

	err = e.loadSnapshotInfoSchemaIfNeeded(name, newSnapshotTS)
	if err != nil {
		fallbackOldSnapshotTS()
		return err
	}
	// Clients are often noisy in setting session variables such as
	// autocommit, timezone, etc
	logutil.BgLogger().Debug("set session var", zap.Uint64("conn", sessionVars.ConnectionID), zap.String("name", name), zap.String("val", valStr))
	return nil
}

func (e *SetExecutor) checkCloudStorageURIPrivilege(uri string) error {
	u, err := objstore.ParseRawURL(uri)
	if err != nil || !objstore.UsesCredentialsFile(u) {
		// Leave malformed URIs to the normal storage validator.
		return nil
	}
	if semv1.IsEnabled() {
		return plannererrors.ErrNotSupportedWithSem.GenWithStackByArgs("SET GLOBAL tidb_cloud_storage_uri with credentials-file")
	}
	pm := privilege.GetPrivilegeManager(e.Ctx())
	if pm != nil && !pm.RequestVerification(e.Ctx().GetSessionVars().ActiveRoles, "", "", "", mysql.FilePriv) {
		return plannererrors.ErrSpecificAccessDenied.GenWithStackByArgs("FILE")
	}
	return nil
}

// checkSetSysVarPrivilege checks the privileges that the system variable itself requires.
func checkSetSysVarPrivilege(sctx sessionctx.Context, name string, sysVar *variable.SysVar, isGlobal bool) error {
	activeRoles := sctx.GetSessionVars().ActiveRoles
	if sysVar.RequireDynamicPrivileges != nil {
		semEnabled := sem.IsEnabled()
		pm := privilege.GetPrivilegeManager(sctx)
		privs := sysVar.RequireDynamicPrivileges(isGlobal, semEnabled)
		if pm != nil {
			for _, priv := range privs {
				if !pm.RequestDynamicVerification(activeRoles, priv, false) {
					msg := priv
					if !semEnabled {
						msg = "SUPER or " + msg
					}
					return plannererrors.ErrSpecificAccessDenied.GenWithStackByArgs(msg)
				}
			}
		}
	}

	// Check read-only system variables and the cloud storage endpoint allowlist in SEM mode.
	if semv2.IsEnabled() && (semv2.IsReadOnlyVariable(name) || sysVar.Name == vardef.TiDBCloudStorageAllowedEndpoints) {
		// Internal sessions (for example the sessions of the TTL job manager)
		// have no privilege manager bound. They must not be blocked here, and
		// the missing manager must not be dereferenced.
		pm := privilege.GetPrivilegeManager(sctx)
		if pm != nil && !pm.RequestDynamicVerification(activeRoles, "RESTRICTED_VARIABLES_ADMIN", false) {
			return plannererrors.ErrSpecificAccessDenied.GenWithStackByArgs("RESTRICTED_VARIABLES_ADMIN")
		}
	}
	return nil
}

func redactSysVarValue(name, value string) string {
	switch strings.ToLower(name) {
	case vardef.TiDBCloudStorageURI:
		return ast.RedactURL(value)
	case vardef.TiDBExpEmbedJinaAIAPIKey,
		vardef.TiDBExpEmbedOpenAIAPIKey,
		vardef.TiDBExpEmbedCohereAPIKey,
		vardef.TiDBExpEmbedHuggingFaceAPIKey,
		vardef.TiDBExpEmbedNvidiaNIMAPIKey,
		vardef.TiDBExpEmbedGeminiAPIKey:
		return redactAPIKey(value)
	default:
		return value
	}
}

func redactAPIKey(value string) string {
	if value == "" {
		return ""
	}
	return "******"
}

func notifyExternalWorkloadGCLifeTime(ctx context.Context, sctx sessionctx.Context, setValue string) {
	mgr := extworkload.GetManagerFromStore(sctx.GetStore())
	if !extworkload.IsEnabled(mgr) || !pd.IsKeyspaceUsingKeyspaceLevelGC(mgr.Meta()) {
		return
	}

	gcLifeTimeVal, err := variable.GetSysVar(vardef.TiDBGCLifetime).GetGlobalFromHook(ctx, sctx.GetSessionVars())
	if err != nil {
		logutil.BgLogger().Warn("failed to load effective external workload GC life time",
			zap.String("name", vardef.TiDBGCLifetime),
			zap.String("val", setValue),
			zap.Error(err))
		return
	}
	gcLifeTime, err := time.ParseDuration(gcLifeTimeVal)
	if err != nil {
		logutil.BgLogger().Warn("failed to parse effective external workload GC life time",
			zap.String("name", vardef.TiDBGCLifetime),
			zap.String("val", gcLifeTimeVal),
			zap.Error(err))
		return
	}
	if err := mgr.UpdateGCLifeTime(ctx, gcLifeTime); err != nil {
		logutil.BgLogger().Warn("failed to update external workload GC life time",
			zap.String("name", vardef.TiDBGCLifetime),
			zap.String("val", gcLifeTimeVal),
			zap.Error(err))
	}
}

func (e *SetExecutor) setCharset(cs, co string, isSetName bool) error {
	var err error
	sessionVars := e.Ctx().GetSessionVars()
	if co == "" {
		if cs == mysql.UTF8MB4Charset {
			co = sessionVars.DefaultCollationForUTF8MB4
		} else if co, err = charset.GetDefaultCollation(cs); err != nil {
			return err
		}
	} else {
		var coll *charset.Collation
		if coll, err = collate.GetCollationByName(co); err != nil {
			return err
		}
		if coll.CharsetName != cs {
			return charset.ErrCollationCharsetMismatch.GenWithStackByArgs(coll.Name, cs)
		}
	}
	if isSetName {
		for _, v := range vardef.SetNamesVariables {
			if err = sessionVars.SetSystemVar(v, cs); err != nil {
				return errors.Trace(err)
			}
		}
		return errors.Trace(sessionVars.SetSystemVar(vardef.CollationConnection, co))
	}
	// Set charset statement, see also https://dev.mysql.com/doc/refman/8.0/en/set-character-set.html.
	for _, v := range vardef.SetCharsetVariables {
		if err = sessionVars.SetSystemVar(v, cs); err != nil {
			return errors.Trace(err)
		}
	}
	csDB, err := sessionVars.GlobalVarsAccessor.GetGlobalSysVar(vardef.CharsetDatabase)
	if err != nil {
		return err
	}
	coDB, err := sessionVars.GlobalVarsAccessor.GetGlobalSysVar(vardef.CollationDatabase)
	if err != nil {
		return err
	}
	err = sessionVars.SetSystemVar(vardef.CharacterSetConnection, csDB)
	if err != nil {
		return errors.Trace(err)
	}
	return errors.Trace(sessionVars.SetSystemVar(vardef.CollationConnection, coDB))
}

func (e *SetExecutor) getVarValue(ctx context.Context, v *expression.VarAssignment, sysVar *variable.SysVar) (value string, err error) {
	if v.IsDefault {
		// To set a SESSION variable to the GLOBAL value or a GLOBAL value
		// to the compiled-in MySQL default value, use the DEFAULT keyword.
		// See http://dev.mysql.com/doc/refman/5.7/en/set-statement.html
		if sysVar != nil {
			defVal := variable.GlobalSystemVariableInitialValue(sysVar.Name, sysVar.Value)
			return defVal, nil
		}
		return e.Ctx().GetSessionVars().GetGlobalSystemVar(ctx, v.Name)
	}
	nativeVal, err := v.Expr.Eval(e.Ctx().GetExprCtx().GetEvalCtx(), chunk.Row{})
	if err != nil || nativeVal.IsNull() {
		return "", err
	}

	value, err = nativeVal.ToString()
	if err != nil {
		return "", err
	}

	// We need to clone the string because the value is constructed by `hack.String` in Datum which reuses the under layer `[]byte`
	// instead of allocating some new spaces. The `[]byte` in Datum will be reused in `chunk.Chunk` by different statements in session.
	// If we do not clone the value, the system variable will have a risk to be modified by other statements.
	return strings.Clone(value), nil
}

func (e *SetExecutor) loadSnapshotInfoSchemaIfNeeded(name string, snapshotTS uint64) error {
	if name != vardef.TiDBSnapshot && name != vardef.TiDBTxnReadTS {
		return nil
	}
	return LoadSnapshotInfoSchemaIfNeeded(e.Ctx(), snapshotTS)
}

// LoadSnapshotInfoSchemaIfNeeded loads the historical schema for snapshotTS.
// A zero timestamp clears the session's snapshot schema.
func LoadSnapshotInfoSchemaIfNeeded(sctx sessionctx.Context, snapshotTS uint64) error {
	vars := sctx.GetSessionVars()
	if snapshotTS == 0 {
		vars.SnapshotInfoschema = nil
		return nil
	}
	logutil.BgLogger().Info("load snapshot info schema",
		zap.Uint64("conn", vars.ConnectionID),
		zap.Uint64("SnapshotTS", snapshotTS))
	dom := domain.GetDomain(sctx)
	snapInfo, err := dom.GetHistoricalInfoSchema(snapshotTS)
	if err != nil {
		return err
	}

	vars.SnapshotInfoschema = temptable.AttachLocalTemporaryTableInfoSchema(sctx, snapInfo)
	return nil
}
