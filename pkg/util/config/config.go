// Copyright 2025 PingCAP, Inc.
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

package config

import (
	"fmt"
	"io"
	"strings"

	"github.com/BurntSushi/toml"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/logutil"
	sem "github.com/pingcap/tidb/pkg/util/sem/compat"
	semv2 "github.com/pingcap/tidb/pkg/util/sem/v2"
	"go.uber.org/zap"
)

var ignoredSystemVariablesForPlanReplayerLoad = map[string]struct{}{
	vardef.InnodbLockWaitTimeout: {}, // It is unnecessary to load this variable for plan replayer.
	// The following variables override the read timestamp of the loading session.
	// They do not affect the plan, but they make the load itself fail (DDL is
	// rejected under tidb_low_resolution_tso / tidb_snapshot) or make the loaded
	// schema invisible to the stale infoschema the session would read afterwards.
	vardef.TiDBLowResolutionTSO: {},
	vardef.TiDBSnapshot:         {},
	vardef.TiDBReadStaleness:    {},
}

// CheckSetVariablePrivileges applies the execution-time checks shared by SET and plan replay.
func CheckSetVariablePrivileges(ctx sessionctx.Context, sysVar *variable.SysVar, global bool) error {
	if sysVar.RequireDynamicPrivileges != nil {
		semEnabled := sem.IsEnabled()
		pm := privilege.GetPrivilegeManager(ctx)
		privs := sysVar.RequireDynamicPrivileges(global, semEnabled)
		if pm != nil {
			for _, priv := range privs {
				if !pm.RequestDynamicVerification(ctx.GetSessionVars().ActiveRoles, priv, false) {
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
	if semv2.IsEnabled() && (semv2.IsReadOnlyVariable(sysVar.Name) || sysVar.Name == vardef.TiDBCloudStorageAllowedEndpoints) {
		// Internal sessions (for example the sessions of the TTL job manager)
		// have no privilege manager bound. They must not be blocked here, and
		// the missing manager must not be dereferenced.
		pm := privilege.GetPrivilegeManager(ctx)
		if pm != nil && !pm.RequestDynamicVerification(ctx.GetSessionVars().ActiveRoles, "RESTRICTED_VARIABLES_ADMIN", false) {
			return plannererrors.ErrSpecificAccessDenied.GenWithStackByArgs("RESTRICTED_VARIABLES_ADMIN")
		}
	}

	return nil
}

// CheckReplayVariablePrivileges also covers the hidden-variable check normally done by the planner.
func CheckReplayVariablePrivileges(ctx sessionctx.Context, sysVar *variable.SysVar, global bool) error {
	pm := privilege.GetPrivilegeManager(ctx)
	if pm == nil {
		return plannererrors.ErrPrivilegeCheckFail.GenWithStackByArgs("PLAN REPLAYER LOAD")
	}
	if kerneltype.IsNextGen() && vardef.IsReadOnlyVarInNextGen(sysVar.Name) {
		return variable.ErrNotSupportedInNextGen.GenWithStackByArgs("setting " + sysVar.Name)
	}
	if sem.IsEnabled() && sem.IsInvisibleSysVar(sysVar.Name) {
		if !pm.RequestDynamicVerification(ctx.GetSessionVars().ActiveRoles, "RESTRICTED_VARIABLES_ADMIN", false) {
			return plannererrors.ErrSpecificAccessDenied.GenWithStackByArgs("RESTRICTED_VARIABLES_ADMIN")
		}
	}
	return CheckSetVariablePrivileges(ctx, sysVar, global)
}

// LoadConfigForPlanReplayerLoad loads system variables from a toml reader. it is only for plan replayer and test.
func LoadConfigForPlanReplayerLoad(ctx sessionctx.Context, v io.ReadCloser) (unLoadVars []string, err error) {
	varMap := make(map[string]string)

	_, err = toml.NewDecoder(v).Decode(&varMap)
	if err != nil {
		return nil, errors.AddStack(err)
	}
	unLoadVars = make([]string, 0)
	vars := ctx.GetSessionVars()
	for name, value := range varMap {
		name = strings.ToLower(name)
		if _, ok := ignoredSystemVariablesForPlanReplayerLoad[name]; ok {
			logutil.BgLogger().Warn(fmt.Sprintf("ignore set variable %s:%s", name, value), zap.Error(err))
			continue
		}
		sysVar := variable.GetSysVar(name)
		if sysVar == nil {
			unLoadVars = append(unLoadVars, name)
			logutil.BgLogger().Warn(fmt.Sprintf("skip set variable %s:%s", name, value), zap.Error(err))
			continue
		}
		if err := CheckReplayVariablePrivileges(ctx, sysVar, false); err != nil {
			unLoadVars = append(unLoadVars, name)
			continue
		}
		sVal, err := sysVar.Validate(vars, value, vardef.ScopeSession)
		if err != nil {
			unLoadVars = append(unLoadVars, name)
			logutil.BgLogger().Warn(fmt.Sprintf("skip variable %s:%s", name, value), zap.Error(err))
			continue
		}
		err = vars.SetSystemVar(name, sVal)
		if err != nil {
			unLoadVars = append(unLoadVars, name)
			logutil.BgLogger().Warn(fmt.Sprintf("skip set variable %s:%s", name, value), zap.Error(err))
			continue
		}
	}
	return unLoadVars, nil
}
