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

package importinto

import (
	"context"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain/sqlsvrapi"
	"github.com/pingcap/tidb/pkg/dxf/importinto/taskinfo"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/store/helper"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/engine"
)

var errColumnarSyncPending = errors.New("waiting for columnar replica synchronization")

func managesImportReplica(m *taskinfo.TaskMeta) bool {
	p := &m.Plan
	if !kerneltype.IsNextGen() || !p.IsGlobalSort() || p.TableInfo == nil || p.TableInfo.TiFlashReplica == nil || p.TableInfo.TiFlashReplica.Count == 0 {
		return false
	}
	if p.ColumnarStoreType == "" {
		// Tasks submitted before the store type was persisted.
		return config.GetGlobalConfig().CSE.IsColumnarStoreEnabled()
	}
	cse := config.CSE{ColumnarStoreType: p.ColumnarStoreType}
	return cse.IsColumnarStoreEnabled()
}

func importModeTarget(m *taskinfo.TaskMeta, mode model.TableMode) model.AlterTableModeTarget {
	return model.AlterTableModeTarget{
		SchemaID:    m.Plan.DBID,
		SchemaName:  ast.NewCIStr(m.Plan.DBName),
		TableID:     m.Plan.TableInfo.ID,
		TableName:   m.Plan.TableInfo.Name,
		TargetMode:  mode,
		ImportJobID: m.JobID,
	}
}

// suspendImportReplica must complete before any write subtask is dispatched.
// Read the durable marker on each retry, including after a scheduler failover.
func (sch *importScheduler) suspendImportReplica(ctx context.Context, m *taskinfo.TaskMeta) error {
	if !managesImportReplica(m) {
		return nil
	}
	// Bound the time a stalled schema sync can hold the table in import mode.
	if sch.columnarSyncDeadline.IsZero() {
		sch.columnarSyncDeadline = time.Now().Add(10 * time.Minute)
	} else if time.Now().After(sch.columnarSyncDeadline) {
		return errors.Errorf("columnar synchronization timed out for table %d", m.Plan.TableInfo.ID)
	}
	store := sch.TaskRuntime.Store()
	var tbl *model.TableInfo
	ctx = kv.WithInternalSourceType(ctx, kv.InternalDistTask)
	err := kv.RunInNewTxn(ctx, store, false, func(_ context.Context, txn kv.Transaction) error {
		var err error
		tbl, err = meta.NewReader(txn).GetTable(m.Plan.DBID, m.Plan.TableInfo.ID)
		return err
	})
	if err != nil {
		return err
	}
	if tbl == nil {
		return infoschema.ErrTableNotExists.GenWithStackByArgs(m.Plan.DBName, m.Plan.TableInfo.Name.O)
	}
	if strings.Contains(tbl.Comment, "columnar_engine") {
		return errors.New("cannot suspend columnar storage enabled by the columnar_engine table comment")
	}
	if saved := tbl.SuspendedTiFlashReplica; saved == nil {
		if tbl.TiFlashReplica == nil || tbl.TiFlashReplica.Count == 0 {
			return errors.Errorf("TiFlash replica of table %d changed before import", tbl.ID)
		}
		// A zero ready count can also mean the initial empty-table build is
		// still running. Let that build finish before requesting its removal.
		if err := checkColumnarStatus(ctx, store, tbl, true); err != nil {
			return err
		}
		if err := sch.TaskRuntime.AlterTableMode(ctx, importModeTarget(m, model.TableModeImport)); err != nil {
			return err
		}
	} else if saved.JobID != m.JobID {
		return errors.Errorf("table %d is being imported by job %d", tbl.ID, saved.JobID)
	}
	// CSE asynchronously reads the latest table schema. Restoring too early
	// could coalesce both DDLs and leave the original replica in place.
	return checkColumnarStatus(ctx, store, tbl, false)
}

func restoreImportReplica(ctx context.Context, runtime sqlsvrapi.Runtime, m *taskinfo.TaskMeta) error {
	if !managesImportReplica(m) {
		return nil
	}
	err := runtime.AlterTableMode(ctx, importModeTarget(m, model.TableModeNormal))
	if infoschema.ErrTableNotExists.Equal(err) || infoschema.ErrDatabaseNotExists.Equal(err) {
		return nil
	}
	return err
}

// checkColumnarStatus requires positive coverage of each physical table. Return
// control to DXF between observations so cancellation can interrupt the wait.
func checkColumnarStatus(ctx context.Context, store kv.Storage, tbl *model.TableInfo, wantReady bool) error {
	pdStore, ok := store.(kv.StorageWithPD)
	if !ok || pdStore.GetPDHTTPClient() == nil {
		return errors.New("cannot check columnar replicas without a PD HTTP client")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	stores, err := pdStore.GetPDHTTPClient().GetStores(ctx)
	if err != nil {
		return err
	}
	keyspaceID := store.GetCodec().GetKeyspaceID()
	check := func(ctx context.Context, id int64) error {
		var ready, total uint
		for _, s := range stores.Stores {
			if s.Store.StateName == "Tombstone" || engine.IsTiFlashHTTPResp(&s.Store) {
				continue
			}
			status, err := helper.CollectColumnarStatusWithCtx(ctx, s.Store.StatusAddress, keyspaceID, id, nil)
			if err != nil {
				return err
			}
			if status.Ready > status.Total {
				return errors.Errorf("invalid columnar status for table %d: %d ready, %d total", id, status.Ready, status.Total)
			}
			ready += status.Ready
			total += status.Total
		}
		if total == 0 || (wantReady && ready != total) || (!wantReady && ready != 0) {
			return errors.Annotatef(errColumnarSyncPending, "table %d has %d/%d ready regions, want ready=%t", id, ready, total, wantReady)
		}
		return nil
	}
	pi := tbl.GetPartitionInfo()
	if pi == nil {
		return check(ctx, tbl.ID)
	}
	group, groupCtx := util.NewErrorGroupWithRecoverWithCtx(ctx)
	group.SetLimit(8)
	for _, part := range pi.Definitions {
		if groupCtx.Err() != nil {
			break
		}
		group.Go(func() error { return check(groupCtx, part.ID) })
	}
	if err := group.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}
