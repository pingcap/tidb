// Copyright 2018 PingCAP, Inc.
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
	"encoding/json"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/statistics/handle/util"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
)

var _ exec.Executor = &LoadStatsExec{}

// LoadStatsExec represents a load statistic executor.
type LoadStatsExec struct {
	exec.BaseExecutor
	info *LoadStatsInfo
}

// LoadStatsInfo saves the information of loading statistic operation.
type LoadStatsInfo struct {
	Path string
	Ctx  sessionctx.Context
}

// loadStatsVarKeyType is a dummy type to avoid naming collision in context.
type loadStatsVarKeyType int

// String defines a Stringer function for debugging and pretty printing.
func (loadStatsVarKeyType) String() string {
	return "load_stats_var"
}

// LoadStatsVarKey is a variable key for load statistic.
const LoadStatsVarKey loadStatsVarKeyType = 0

// Next implements the Executor Next interface.
func (e *LoadStatsExec) Next(_ context.Context, req *chunk.Chunk) error {
	req.GrowAndReset(e.MaxChunkSize())
	if len(e.info.Path) == 0 {
		return errors.New("Load Stats: file path is empty")
	}
	val := e.Ctx().Value(LoadStatsVarKey)
	if val != nil {
		e.Ctx().SetValue(LoadStatsVarKey, nil)
		return errors.New("Load Stats: previous load stats option isn't closed normally")
	}
	e.Ctx().SetValue(LoadStatsVarKey, e.info)
	return nil
}

// Close implements the Executor Close interface.
func (*LoadStatsExec) Close() error {
	return nil
}

// Open implements the Executor Open interface.
func (*LoadStatsExec) Open(context.Context) error {
	return nil
}

// Update updates the stats of the corresponding table according to the data.
func (e *LoadStatsInfo) Update(data []byte) error {
	jsonTbl := &util.JSONTable{}
	if err := json.Unmarshal(data, jsonTbl); err != nil {
		return errors.Trace(err)
	}
	return loadStatsFromJSONTable(e.Ctx, jsonTbl)
}

// loadStatsFromJSONTable checks the privileges on the table and loads its statistics.
func loadStatsFromJSONTable(sctx sessionctx.Context, jsonTbl *util.JSONTable) error {
	// Check the `jsonTbl` in cases where the stats file with `null`.
	if jsonTbl.TableName == "" && jsonTbl.Version == 0 {
		return nil
	}
	if err := checkLoadStatsPrivilege(sctx, jsonTbl.DatabaseName, jsonTbl.TableName); err != nil {
		return err
	}
	do := domain.GetDomain(sctx)
	h := do.StatsHandle()
	if h == nil {
		return errors.New("Load Stats: handle is nil")
	}
<<<<<<< HEAD
	return h.LoadStatsFromJSON(context.Background(), e.Ctx.GetInfoSchema().(infoschema.InfoSchema), jsonTbl, 0)
=======
	return h.Storage().LoadStatsFromJSON(context.Background(), sctx.GetInfoSchema().(infoschema.InfoSchema), jsonTbl, 0)
}

// checkLoadStatsPrivilege requires the INSERT and SELECT privileges on the table, the same as ANALYZE TABLE.
// The planner cannot do this check, because only the file contains the table name.
func checkLoadStatsPrivilege(sctx sessionctx.Context, dbName, tableName string) error {
	vars := sctx.GetSessionVars()
	pm := privilege.GetPrivilegeManager(sctx)
	if pm == nil {
		return nil
	}
	for _, priv := range []mysql.PrivilegeType{mysql.InsertPriv, mysql.SelectPriv} {
		if !pm.RequestVerification(vars.ActiveRoles, dbName, tableName, "", priv) {
			return plannererrors.ErrTableaccessDenied.GenWithStackByArgs(
				strings.ToUpper(priv.String()), vars.User.AuthUsername, vars.User.AuthHostname, tableName)
		}
	}
	return nil
>>>>>>> 02f6d830ae2 (planner, executor, domain: check privileges for optimizer and statistics statements (#75479))
}
