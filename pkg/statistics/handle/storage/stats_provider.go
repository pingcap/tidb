// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package storage

import (
	"context"
	"sync"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/metadef"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/statistics"
	statstypes "github.com/pingcap/tidb/pkg/statistics/handle/types"
	statsutil "github.com/pingcap/tidb/pkg/statistics/handle/util"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// onDemandStatsProvider loads physical table stats on demand from mysql.stats_*
// and caches them (including pseudo fallbacks) for a single-shot scope.
type onDemandStatsProvider struct {
	ctx      context.Context
	sessPool util.DestroyableSessionPool

	mu    sync.Mutex
	cache map[int64]*statistics.Table
}

// NewOnDemandStatsProvider returns a scoped on-demand stats provider.
func NewOnDemandStatsProvider(
	ctx context.Context,
	sessPool util.DestroyableSessionPool,
) statstypes.PhysicalTableStatsGetter {
	return &onDemandStatsProvider{
		ctx:      ctx,
		sessPool: sessPool,
		cache:    make(map[int64]*statistics.Table),
	}
}

// GetPhysicalTableStats implements statstypes.PhysicalTableStatsGetter.
func (p *onDemandStatsProvider) GetPhysicalTableStats(physicalTableID int64, tblInfo *model.TableInfo) *statistics.Table {
	// Skip system/reserved tables to avoid recursive stats queries.
	if metadef.IsReservedID(physicalTableID) || p.ctx.Err() != nil {
		return newPseudoPhysicalTable(physicalTableID, tblInfo)
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if tbl, ok := p.cache[physicalTableID]; ok {
		return tbl
	}

	tbl, err := p.loadFromStorage(physicalTableID, tblInfo)
	if err != nil {
		logutil.BgLogger().Warn("failed to load table stats on demand, fallback to pseudo",
			zap.Int64("physicalTableID", physicalTableID),
			zap.String("table", tblInfo.Name.O),
			zap.Error(err))
	}
	if tbl == nil || err != nil {
		tbl = newPseudoPhysicalTable(physicalTableID, tblInfo)
	}
	p.cache[physicalTableID] = tbl
	return tbl
}

func newPseudoPhysicalTable(physicalTableID int64, tblInfo *model.TableInfo) *statistics.Table {
	tbl := statistics.PseudoTable(tblInfo, false, true)
	tbl.PhysicalID = physicalTableID
	return tbl
}

func (p *onDemandStatsProvider) loadFromStorage(
	physicalTableID int64,
	tblInfo *model.TableInfo,
) (_ *statistics.Table, err error) {
	res, err := p.sessPool.Get()
	if err != nil {
		return nil, err
	}
	auxSCtx := res.(sessionctx.Context)
	defer func() {
		auxSCtx.RollbackTxn(statsutil.StatsCtx)
		if err == nil {
			p.sessPool.Put(res)
		} else {
			p.sessPool.Destroy(res)
		}
	}()

	execCtx := kv.WithInternalSourceType(p.ctx, kv.InternalTxnStatsForegroundPriority)
	if _, _, err = statsutil.ExecRowsWithCtx(execCtx, auxSCtx, "BEGIN"); err != nil {
		return nil, err
	}

	// Fetch version/snapshot in the same txn so tables without histograms still report IsAnalyzed().
	metaRows, _, err := statsutil.ExecRowsWithCtx(
		execCtx, auxSCtx,
		"select version, snapshot from mysql.stats_meta where table_id = %?",
		physicalTableID,
	)
	if err != nil {
		return nil, err
	}
	if len(metaRows) == 0 {
		return nil, nil
	}
	version := metaRows[0].GetUint64(0)
	snapshot := metaRows[0].GetUint64(1)

	// loadAll=false with lease=0 loads histograms/TopN/CMSketch while skipping stats_fm_sketch.
	tbl, err := TableStatsFromStorage(auxSCtx, 0, tblInfo, physicalTableID, false, 0, nil)
	if err != nil {
		return nil, err
	}
	if tbl != nil {
		tbl.Version = version
		if tbl.LastAnalyzeVersion == 0 && snapshot != 0 {
			tbl.LastAnalyzeVersion = snapshot
		}
	}
	return tbl, nil
}
