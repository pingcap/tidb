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
	goerrors "errors"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain/sqlsvrapi"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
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

// Legacy plans lack a store type. A previous scheduler may have suspended the
// replica using a different local configuration, so consult the marker first.
func managesImportReplica(m *taskinfo.TaskMeta) bool {
	p := &m.Plan
	if !kerneltype.IsNextGen() || !p.IsGlobalSort() || p.TableInfo == nil || p.TableInfo.ID == 0 || m.JobID == 0 {
		return false
	}
	cse := config.CSE{ColumnarStoreType: p.ColumnarStoreType}
	return p.ColumnarStoreType == "" || cse.IsColumnarStoreEnabled()
}

func importModeTarget(m *taskinfo.TaskMeta, mode model.TableMode) model.AlterTableModeTarget {
	return model.AlterTableModeTarget{
		SchemaID:          m.Plan.DBID,
		SchemaName:        ast.NewCIStr(m.Plan.DBName),
		TableID:           m.Plan.TableInfo.ID,
		TableName:         m.Plan.TableInfo.Name,
		TargetMode:        mode,
		ImportJobID:       m.JobID,
		ReplicaGeneration: m.Plan.TableInfo.TiFlashReplicaGeneration,
	}
}

func readImportTable(ctx context.Context, store kv.Storage, m *taskinfo.TaskMeta) (*model.TableInfo, error) {
	var tbl *model.TableInfo
	ctx = kv.WithInternalSourceType(ctx, kv.InternalDistTask)
	err := kv.RunInNewTxn(ctx, store, false, func(_ context.Context, txn kv.Transaction) error {
		var err error
		tbl, err = meta.NewReader(txn).GetTable(m.Plan.DBID, m.Plan.TableInfo.ID)
		return err
	})
	if err == nil && tbl == nil {
		err = infoschema.ErrTableNotExists.GenWithStackByArgs(m.Plan.DBName, m.Plan.TableInfo.Name.O)
	}
	return tbl, err
}

// suspendImportReplica must complete before any write subtask is dispatched.
func (sch *importScheduler) suspendImportReplica(ctx context.Context, m *taskinfo.TaskMeta) error {
	if !managesImportReplica(m) {
		return nil
	}
	now := time.Now()
	if sch.columnarSyncDeadline.IsZero() {
		sch.columnarSyncDeadline = now.Add(10 * time.Minute)
	}
	if !now.Before(sch.columnarSyncDeadline) {
		return errors.Errorf("columnar synchronization timed out for table %d", m.Plan.TableInfo.ID)
	}
	if now.Before(sch.nextColumnarCheck) {
		return errColumnarSyncPending
	}
	ctx, cancel := context.WithDeadline(ctx, sch.columnarSyncDeadline)
	defer cancel()
	// A DDL history wait or a large scan can span many DXF ticks. The scheduler
	// loop cannot refresh its task state until this call returns.
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				task, err := sch.GetTaskMgr().GetTaskBaseByID(ctx, sch.GetTask().ID)
				if err == nil && task.State != proto.TaskStateRunning {
					cancel()
					return
				}
			}
		}
	}()
	err := sch.syncImportReplica(ctx, m)
	cancel()
	<-done
	if goerrors.Is(err, errColumnarSyncPending) {
		sch.columnarCheckInterval = min(max(time.Second, 2*sch.columnarCheckInterval), 10*time.Second)
		sch.nextColumnarCheck = time.Now().Add(sch.columnarCheckInterval)
	}
	return err
}

func (sch *importScheduler) syncImportReplica(ctx context.Context, m *taskinfo.TaskMeta) error {
	store := sch.TaskRuntime.Store()
	tbl, err := readImportTable(ctx, store, m)
	if err != nil {
		return err
	}
	if saved := tbl.SuspendedTiFlashReplica; saved == nil {
		if m.Plan.ColumnarStoreType == "" && !config.GetGlobalConfig().CSE.IsColumnarStoreEnabled() {
			return nil
		}
		if tbl.TiFlashReplica == nil || tbl.TiFlashReplica.Count == 0 {
			return nil
		}
		// A zero ready count can also mean the initial empty-table build is
		// still running. Let that build finish before requesting its removal.
		if err := checkColumnarStatus(ctx, store, tbl, true); err != nil {
			return err
		}
		if err := sch.TaskRuntime.AlterTableMode(ctx, importModeTarget(m, model.TableModeImport)); err != nil {
			return err
		}
		// A pre-upgrade owner can acknowledge a mode change without suspending
		// the replica. Never dispatch based solely on the DDL's return value.
		tbl, err = readImportTable(ctx, store, m)
		if err != nil {
			return err
		}
	}
	if tbl.SuspendedTiFlashReplica == nil || tbl.SuspendedTiFlashReplica.JobID != m.JobID ||
		tbl.Mode != model.TableModeImport || tbl.TiFlashReplica != nil {
		return errors.Errorf("DDL owner did not suspend TiFlash for import job %d on table %d", m.JobID, tbl.ID)
	}
	// CSE asynchronously reads the latest table schema. Restoring too early
	// could coalesce both DDLs and leave the original replica in place.
	return checkColumnarStatus(ctx, store, tbl, false)
}

func restoreImportReplica(ctx context.Context, runtime sqlsvrapi.Runtime, m *taskinfo.TaskMeta) error {
	if !managesImportReplica(m) {
		return nil
	}
	tbl, err := readImportTable(ctx, runtime.Store(), m)
	if err == nil {
		// Avoid issuing a DDL for tables with no replica to suspend. For a
		// configured replica even an early cancellation must fence late DDLs.
		if tbl.SuspendedTiFlashReplica == nil && tbl.TiFlashReplica == nil && m.Plan.TableInfo.TiFlashReplica == nil {
			return nil
		}
		err = runtime.AlterTableMode(ctx, importModeTarget(m, model.TableModeNormal))
	}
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
	pdCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	stores, err := pdStore.GetPDHTTPClient().GetStores(pdCtx)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.Annotatef(errColumnarSyncPending, "getting PD stores: %v", err)
	}
	keyspaceID := store.GetCodec().GetKeyspaceID()
	check := func(ctx context.Context, id int64) error {
		var covered bool
		for _, s := range stores.Stores {
			if s.Store.StateName == "Tombstone" || engine.IsTiFlashHTTPResp(&s.Store) {
				continue
			}
			// Bound each request separately. All partitions share the remaining
			// synchronization deadline, regardless of the number of stores.
			reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			status, err := helper.CollectColumnarStatusWithCtx(reqCtx, s.Store.StatusAddress, keyspaceID, id, nil)
			cancel()
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if goerrors.Is(err, helper.ErrColumnarStatusUnavailable) || goerrors.Is(err, context.DeadlineExceeded) {
					return errors.Annotatef(errColumnarSyncPending, "checking table %d: %v", id, err)
				}
				return err
			}
			if !status.HasRegionCounts {
				return errors.Annotatef(errColumnarSyncPending, "missing ready or total for table %d", id)
			}
			if status.Ready > status.Total {
				return errors.Errorf("invalid columnar status for table %d: %d ready, %d total", id, status.Ready, status.Total)
			}
			covered = covered || status.Total != 0
			if (wantReady && status.Ready != status.Total) || (!wantReady && status.Ready != 0) {
				return errors.Annotatef(errColumnarSyncPending, "table %d has %d/%d ready regions, want ready=%t", id, status.Ready, status.Total, wantReady)
			}
		}
		if !covered {
			return errors.Annotatef(errColumnarSyncPending, "no regions reported for table %d", id)
		}
		return nil
	}
	pi := tbl.GetPartitionInfo()
	if pi == nil {
		return check(ctx, tbl.ID)
	}
	group, groupCtx := util.NewErrorGroupWithRecoverWithCtx(ctx)
	group.SetLimit(8)
	for _, partitions := range [][]model.PartitionDefinition{pi.Definitions, pi.AddingDefinitions} {
		for _, part := range partitions {
			if groupCtx.Err() != nil {
				break
			}
			group.Go(func() error { return check(groupCtx, part.ID) })
		}
	}
	if err := group.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}
