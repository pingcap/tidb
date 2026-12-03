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

package autoanalyze

import (
	"context"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/domain/sqlsvrapi"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	tidbmeta "github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/session/syssession"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/statistics"
	statsanalyze "github.com/pingcap/tidb/pkg/statistics/handle/analyze"
	statstypes "github.com/pingcap/tidb/pkg/statistics/handle/types"
	statsutil "github.com/pingcap/tidb/pkg/statistics/handle/util"
)

// dispatcherJobRecorder stores the dispatcher's process ID in the analyze jobs, not the local one,
// because KILL can reach the dispatcher but not this next-gen DXF service node.
type dispatcherJobRecorder struct {
	statstypes.AnalyzeJobRecorder
	procID uint64
}

// InsertAnalyzeJob implements types.AnalyzeJobRecorder.
func (r dispatcherJobRecorder) InsertAnalyzeJob(job *statistics.AnalyzeJob, instance string, _ uint64) error {
	// TODO: instance is the address of this service node, and users see it in SHOW ANALYZE STATUS.
	// Hide it there when SEM is on, as TIDB_SERVERS_INFO does.
	return r.AnalyzeJobRecorder.InsertAnalyzeJob(job, instance, r.procID)
}

func runCrossKeyspace(
	ctx context.Context,
	runtime sqlsvrapi.Runtime,
	localDom *domain.Domain,
	meta *TaskMeta,
) error {
	const stmtSessionPoolSize = 1024
	// Keep sessions configured for this statement out of the shared runtime pool.
	pool := syssession.NewAdvancedSessionPoolFromPool(stmtSessionPoolSize, runtime.SysSessionPool())
	defer pool.Close()
	localHandle := localDom.StatsHandle()
	statsHandle := statsanalyze.NewHandleWithoutCache(pool, localHandle.Pool(), localHandle)
	statsHandle.AnalyzeJobRecorder = dispatcherJobRecorder{AnalyzeJobRecorder: statsHandle.AnalyzeJobRecorder, procID: meta.ProcessID}

	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnStatsForegroundPriority)
	return statsutil.CallWithSCtx(pool, func(sctx sessionctx.Context) error {
		is, err := tableInfoSchema(sctx, meta.DBID, meta.TableID)
		if err != nil {
			return err
		}
		vars := sctx.GetSessionVars()
		// The session loads only system tables, so give it the schema of the table. SnapshotTS stays 0,
		// so the statement reads data as ANALYZE on a TiDB node of the keyspace does.
		vars.SnapshotInfoschema = is
		defer func() { vars.SnapshotInfoschema = nil }()
		restore := domain.BindAnalyzeStatsHandle(sctx, statsHandle)
		defer restore()
		return runAnalyze(ctx, sctx, localHandle.ProcIDs(), localDom.SysProcTracker(), meta)
	})
}

func tableInfoSchema(sctx sessionctx.Context, dbID, tableID int64) (infoschema.InfoSchema, error) {
	store := sctx.GetStore()
	ver, err := store.CurrentVersion(kv.GlobalTxnScope)
	if err != nil {
		return nil, errors.Trace(err)
	}
	m := tidbmeta.NewReader(store.GetSnapshot(ver))
	// GetTable also fails if the database does not exist.
	tbl, err := m.GetTable(dbID, tableID)
	if err != nil {
		return nil, errors.Trace(err)
	}
	if tbl == nil {
		return nil, errors.Errorf("table %d of database %d doesn't exist", tableID, dbID)
	}
	db, err := m.GetDatabase(dbID)
	if err != nil {
		return nil, errors.Trace(err)
	}
	schemaVersion, err := m.GetSchemaVersion()
	if err != nil {
		return nil, errors.Trace(err)
	}
	parent := sctx.GetLatestInfoSchema().(infoschema.InfoSchema)
	return infoschema.BuildForTables(parent, schemaVersion, ver.Ver, infoschema.TableWithDB{DB: db, Table: tbl})
}
