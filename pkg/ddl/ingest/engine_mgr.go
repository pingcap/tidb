// Copyright 2022 PingCAP, Inc.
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

package ingest

import (
	"context"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	"github.com/pingcap/tidb/pkg/lightning/backend/remote"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// RemoteTaskOwnerStore durably returns owner bindings for remote task IDs.
type RemoteTaskOwnerStore interface {
	RemoteTaskOwner(taskID string) (string, error)
}

// Register implements BackendCtx.
func (bc *litBackendCtx) Register(indexIDs []int64, uniques []bool, tbl table.Table) ([]Engine, error) {
	ret := make([]Engine, 0, len(indexIDs))

	for _, indexID := range indexIDs {
		en, ok := bc.engines[indexID]
		if !ok {
			continue
		}
		ret = append(ret, en)
	}
	if l := len(ret); l > 0 {
		if l != len(indexIDs) {
			return nil, errors.Errorf(
				"engines index ID number mismatch: job ID %d, required number of index IDs: %d, actual number of engines: %d",
				bc.jobID, len(indexIDs), l,
			)
		}
		return ret, nil
	}

	bc.memRoot.RefreshConsumption()
	numIdx := int64(len(indexIDs))
	ok := bc.memRoot.CheckConsume(numIdx * structSizeEngineInfo)
	if !ok {
		return nil, genEngineAllocMemFailedErr(bc.ctx, bc.memRoot, bc.jobID, indexIDs)
	}

	mgr := backend.MakeEngineManager(bc.backend)
	openedEngines := make(map[int64]*engineInfo, numIdx)
	registered := false
	defer func() {
		if registered {
			return
		}
		for _, e := range openedEngines {
			e.Close(true)
		}
	}()
	tableID := tbl.Meta().ID

	for i, indexID := range indexIDs {
		cfg := generateLocalEngineConfig(bc.GetImportTS(), tableID, bc.jobID, indexID)
		if idxInfo := model.FindIndexInfoByID(tbl.Meta().Indices, indexID); idxInfo != nil && idxInfo.IsSPFreshIndex() {
			if _, ok := bc.backend.(*remote.Backend); !ok {
				return nil, errors.New("SPFresh index ingest requires remote backend")
			}
			if len(idxInfo.Columns) != 1 {
				return nil, errors.Errorf("spfresh vector index should have exactly 1 column, got %d", len(idxInfo.Columns))
			}
			colOffset := idxInfo.Columns[0].Offset
			if colOffset < 0 || colOffset >= len(tbl.Meta().Columns) {
				return nil, errors.Errorf("spfresh vector index column offset out of range: %d", colOffset)
			}
			cfg.VectorIndex = idxInfo.VectorInfo
			cfg.VectorColumnID = tbl.Meta().Columns[colOffset].ID
			cfg.BaseSnapshotTS = bc.initTS
			if bc.spfreshReadOrdinalSet {
				if bc.spfreshBuildRoutePlan == nil {
					return nil, errors.New("SPFresh build route plan is not set")
				}
				if err := bc.assignSPFreshBuildRouting(cfg); err != nil {
					return nil, err
				}
			}
		}
		if _, ok := bc.backend.(*remote.Backend); ok && cfg.SPFreshBuildRouting == nil {
			if err := bc.assignRemoteTaskOwner(cfg); err != nil {
				return nil, err
			}
		}
		openedEngine, err := mgr.OpenEngine(bc.ctx, cfg, tbl.Meta().Name.L, int32(indexID))
		if err != nil {
			logutil.Logger(bc.ctx).Warn(LitErrCreateEngineFail,
				zap.Int64("job ID", bc.jobID),
				zap.Int64("index ID", indexID),
				zap.Error(err))

			return nil, errors.Trace(err)
		}

		openedEngines[indexID] = newEngineInfo(
			bc.ctx,
			bc.jobID,
			indexID,
			uniques[i],
			cfg,
			openedEngine,
			openedEngine.GetEngineUUID(),
			bc.memRoot,
		)
	}

	for _, indexID := range indexIDs {
		ei := openedEngines[indexID]
		ret = append(ret, ei)
		bc.engines[indexID] = ei
	}
	bc.tbl = tbl
	registered = true

	logutil.Logger(bc.ctx).Info(LitInfoOpenEngine, zap.Int64("job ID", bc.jobID),
		zap.Int64s("index IDs", indexIDs),
		zap.Int64("current memory usage", bc.memRoot.CurrentUsage()),
		zap.Int64("memory limitation", bc.memRoot.MaxMemoryQuota()))
	return ret, nil
}

func (bc *litBackendCtx) assignRemoteTaskOwner(cfg *backend.EngineConfig) error {
	if bc.remoteTaskOwnerStore == nil {
		return errors.New("remote backend requires durable remote task owner store")
	}
	taskID := backend.RemoteTaskID(bc.remoteTaskKeyspaceID, cfg)
	owner, err := bc.remoteTaskOwnerStore.RemoteTaskOwner(taskID)
	if err != nil {
		return err
	}
	cfg.RemoteTaskOwner = owner
	return nil
}

func (bc *litBackendCtx) assignSPFreshBuildRouting(cfg *backend.EngineConfig) error {
	routePlan := bc.spfreshBuildRoutePlan
	if routePlan == nil {
		return errors.New("SPFresh build route plan is not set")
	}
	stats := &backend.SPFreshBuildPutStats{}
	routing, err := backend.NewSPFreshBuildRoutingConfig(
		routePlan,
		bc.spfreshReadOrdinal,
		stats,
	)
	if err != nil {
		return err
	}
	if routePlan.KeyspaceID != bc.remoteTaskKeyspaceID ||
		routePlan.JobID != cfg.TaskID ||
		routePlan.PhysicalTableID != cfg.TableInfo.ID ||
		routePlan.IndexID != int64(cfg.EngineID) ||
		routePlan.BaseSnapshotTS != cfg.BaseSnapshotTS ||
		routing.IndexBuildID != backend.SPFreshIndexBuildID(bc.remoteTaskKeyspaceID, cfg.TaskID, cfg.TableInfo.ID, int64(cfg.EngineID)) {
		return errors.Errorf("SPFresh build route plan %s does not match engine identity", routing.IndexBuildID)
	}
	cfg.SPFreshBuildRouting = routing
	return nil
}

func (bc *litBackendCtx) SPFreshBuildReadSummaryForIndex(indexID int64) (SPFreshBuildReadSummary, bool) {
	if summary, ok := bc.spfreshReadSummaries[indexID]; ok {
		return summary, true
	}
	return bc.spfreshBuildReadSummaryForIndex(indexID)
}

func (bc *litBackendCtx) recordSPFreshBuildReadSummaries() {
	for indexID := range bc.engines {
		summary, ok := bc.spfreshBuildReadSummaryForIndex(indexID)
		if !ok {
			continue
		}
		if bc.spfreshReadSummaries == nil {
			bc.spfreshReadSummaries = make(map[int64]SPFreshBuildReadSummary, 1)
		}
		bc.spfreshReadSummaries[indexID] = summary
	}
}

func (bc *litBackendCtx) spfreshBuildReadSummaryForIndex(indexID int64) (SPFreshBuildReadSummary, bool) {
	ei, ok := bc.engines[indexID]
	if !ok || ei == nil || ei.cfg == nil || ei.cfg.SPFreshBuildRouting == nil {
		return SPFreshBuildReadSummary{}, false
	}
	routing := ei.cfg.SPFreshBuildRouting
	putChunks, putBytes := routing.PutStats.Snapshot()
	return SPFreshBuildReadSummary{
		IndexBuildID:       routing.IndexBuildID,
		ReadSubtaskOrdinal: routing.ReadSubtaskOrdinal,
		KeyspaceID:         bc.remoteTaskKeyspaceID,
		JobID:              ei.cfg.TaskID,
		PhysicalTableID:    ei.cfg.TableInfo.ID,
		IndexID:            int64(ei.cfg.EngineID),
		BaseSnapshotTS:     ei.cfg.BaseSnapshotTS,
		PutChunks:          putChunks,
		PutBytes:           putBytes,
		BuildShards:        routing.AllBuildShardOwners(),
	}, true
}

// UnregisterOpt controls the behavior of backend context unregistering.
type UnregisterOpt int

const (
	// OptCloseEngines only closes engines, it does not clean up sort path data.
	OptCloseEngines UnregisterOpt = 1 << iota
	// OptCleanData cleans up local sort dir data.
	OptCleanData
	// OptCheckDup checks if there is duplicate entry for unique indexes.
	OptCheckDup
)

// FinishAndUnregisterEngines implements BackendCtx.
func (bc *litBackendCtx) FinishAndUnregisterEngines(opt UnregisterOpt) error {
	bc.unregisterMu.Lock()
	defer bc.unregisterMu.Unlock()

	if len(bc.engines) == 0 {
		return nil
	}
	var closeErr error
	for _, ei := range bc.engines {
		ei.Close(opt&OptCleanData != 0)
		if closeErr == nil && ei.closeErr != nil {
			closeErr = ei.closeErr
		}
	}
	if closeErr != nil {
		return errors.Trace(closeErr)
	}
	bc.recordSPFreshBuildReadSummaries()

	if opt&OptCheckDup != 0 {
		for _, ei := range bc.engines {
			if ei.unique {
				err := bc.collectRemoteDuplicateRows(ei.indexID, bc.tbl)
				if err != nil {
					return errors.Trace(err)
				}
				failpoint.Inject("mockCollectRemoteDuplicateRowsFailed", func(_ failpoint.Value) {
					failpoint.Return(context.DeadlineExceeded)
				})
			}
		}
	}

	bc.engines = make(map[int64]*engineInfo, 10)

	return nil
}
