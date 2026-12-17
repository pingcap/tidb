// Copyright 2023 PingCAP, Inc.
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

package storage

import (
	"context"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/statistics/asyncload"
	statslogutil "github.com/pingcap/tidb/pkg/statistics/handle/logutil"
	statstypes "github.com/pingcap/tidb/pkg/statistics/handle/types"
	"github.com/pingcap/tidb/pkg/statistics/handle/util"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/tikv/client-go/v2/oracle"
	"go.uber.org/zap"
)

// StatsMetaCountAndModifyCount reads count and modify_count for the given table from mysql.stats_meta.
func StatsMetaCountAndModifyCount(
	ctx context.Context,
	sctx sessionctx.Context,
	tableID int64,
) (count, modifyCount int64, isNull bool, err error) {
	return statsMetaCountAndModifyCount(ctx, sctx, tableID, false)
}

// StatsMetaCountAndModifyCountForUpdate reads count and modify_count for the given table from mysql.stats_meta with lock.
func StatsMetaCountAndModifyCountForUpdate(
	ctx context.Context,
	sctx sessionctx.Context,
	tableID int64,
) (count, modifyCount int64, isNull bool, err error) {
	return statsMetaCountAndModifyCount(ctx, sctx, tableID, true)
}

func statsMetaCountAndModifyCount(
	ctx context.Context,
	sctx sessionctx.Context,
	tableID int64,
	forUpdate bool,
) (count, modifyCount int64, isNull bool, err error) {
	sql := "select count, modify_count from mysql.stats_meta where table_id = %?"
	if forUpdate {
		sql += " for update"
	}
	rows, _, err := util.ExecRowsWithCtx(ctx, sctx, sql, tableID)
	if err != nil {
		return 0, 0, false, err
	}
	if len(rows) == 0 {
		return 0, 0, true, nil
	}
	count = int64(rows[0].GetUint64(0))
	modifyCount = rows[0].GetInt64(1)
	return count, modifyCount, false, nil
}

// HistMetaFromStorageWithHighPriority reads the meta info of the histogram from the storage.
func HistMetaFromStorageWithHighPriority(sctx sessionctx.Context, item *model.TableItemID, possibleColInfo *model.ColumnInfo) (*statistics.Histogram, int64, error) {
	return histMetaFromStorage(util.StatsCtx, sctx, item, possibleColInfo, 0, kv.PriorityHigh)
}

func histMetaFromStorage(
	ctx context.Context,
	sctx sessionctx.Context,
	item *model.TableItemID,
	possibleColInfo *model.ColumnInfo,
	snapshot uint64,
	priority int,
) (*statistics.Histogram, int64, error) {
	isIndex := 0
	var tp *types.FieldType
	if item.IsIndex {
		isIndex = 1
		tp = types.NewFieldType(mysql.TypeBlob)
	} else {
		tp = &possibleColInfo.FieldType
	}
	sql := statsSelectPrefix(priority) + "distinct_count, version, null_count, tot_col_size, stats_ver, correlation from mysql.stats_histograms where table_id = %? and hist_id = %? and is_index = %?"
	rows, _, err := execRowsAtSnapshot(
		ctx, sctx, snapshot, sql, item.TableID, item.ID, isIndex)
	if err != nil {
		return nil, 0, err
	}
	if len(rows) == 0 {
		return nil, 0, nil
	}
	hist := statistics.NewHistogram(item.ID, rows[0].GetInt64(0), rows[0].GetInt64(2), rows[0].GetUint64(1), tp, chunk.InitialCapacity, rows[0].GetInt64(3))
	hist.Correlation = rows[0].GetFloat64(5)
	return hist, rows[0].GetInt64(4), nil
}

// ReadColumnDistributionStats reads one column's metadata, TopN, and Histogram
// from one MVCC snapshot with normal priority. Any read or decoding failure
// aborts the whole read so callers never plan with a partial distribution.
// It does not update the statistics cache.
func ReadColumnDistributionStats(
	ctx context.Context,
	sctx sessionctx.Context,
	physicalTableID int64,
	colInfo *model.ColumnInfo,
) (*statistics.Column, error) {
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnStatsForegroundPriority)
	snapshot, err := sctx.GetStore().GetOracle().GetTimestamp(
		ctx, &oracle.Option{TxnScope: oracle.GlobalTxnScope})
	if err != nil {
		return nil, err
	}

	item := &model.TableItemID{TableID: physicalTableID, ID: colInfo.ID}
	histMeta, statsVer, err := histMetaFromStorage(
		ctx, sctx, item, colInfo, snapshot, kv.PriorityNormal)
	if err != nil {
		return nil, err
	}
	if histMeta == nil {
		return nil, nil
	}
	column := &statistics.Column{
		PhysicalID:        physicalTableID,
		Info:              colInfo,
		Histogram:         *histMeta,
		StatsVer:          statsVer,
		StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
	}
	if histMeta.NullCount < 0 {
		return nil, errors.Errorf(
			"negative null count %d for physical table %d, column %s(%d)",
			histMeta.NullCount, physicalTableID, colInfo.Name.O, colInfo.ID)
	}
	if statsVer != statistics.Version2 {
		return column, nil
	}

	histogramParams := histogramLoadParams{
		tableID:     physicalTableID,
		histID:      colInfo.ID,
		tp:          &colInfo.FieldType,
		ndv:         histMeta.NDV,
		isIndex:     false,
		version:     histMeta.LastUpdateVersion,
		nullCount:   column.NullCount,
		totColSize:  histMeta.TotColSize,
		correlation: histMeta.Correlation,
		priority:    kv.PriorityNormal,
		snapshot:    snapshot,
	}
	topN, err := topNFromStorageWithParams(
		ctx, sctx, topNLoadParams{
			tableID:  physicalTableID,
			isIndex:  false,
			histID:   colInfo.ID,
			priority: kv.PriorityNormal,
			snapshot: snapshot,
		})
	if err != nil {
		return nil, errors.Trace(err)
	}
	column.TopN = topN

	histogram, err := histogramFromStorageWithParams(ctx, sctx, histogramParams)
	if err != nil {
		return nil, errors.Trace(err)
	}
	if histogram != nil {
		column.Histogram = *histogram
	}
	return column, nil
}

// HistogramFromStorageWithPriority wraps the HistogramFromStorage with the given kv.Priority.
// Sync load and async load will use high priority to get data.
func HistogramFromStorageWithPriority(
	sctx sessionctx.Context,
	tableID int64,
	colID int64,
	tp *types.FieldType,
	distinct int64,
	isIndex int,
	ver uint64,
	nullCount int64,
	totColSize int64,
	corr float64,
	priority int,
) (*statistics.Histogram, error) {
	return histogramFromStorageWithParams(util.StatsCtx, sctx, histogramLoadParams{
		tableID:     tableID,
		histID:      colID,
		tp:          tp,
		ndv:         distinct,
		isIndex:     isIndex == 1,
		version:     ver,
		nullCount:   nullCount,
		totColSize:  totColSize,
		correlation: corr,
		priority:    priority,
	})
}

type histogramLoadParams struct {
	tp          *types.FieldType
	tableID     int64
	histID      int64
	ndv         int64
	isIndex     bool
	version     uint64
	nullCount   int64
	totColSize  int64
	correlation float64
	priority    int
	snapshot    uint64
}

func histogramFromStorageWithParams(
	ctx context.Context,
	sctx sessionctx.Context,
	params histogramLoadParams,
) (*statistics.Histogram, error) {
	failpoint.InjectCall(
		"beforeHistogramFromStorageWithParams",
		params.tableID, params.isIndex, params.histID)
	sql := statsSelectPrefix(params.priority) + "count, repeats, lower_bound, upper_bound, ndv from mysql.stats_buckets where table_id = %? and is_index = %? and hist_id = %? order by bucket_id"
	rows, fields, err := execRowsAtSnapshot(
		ctx, sctx, params.snapshot, sql, params.tableID, params.isIndex, params.histID)
	if err != nil {
		return nil, errors.Trace(err)
	}
	bucketSize := len(rows)
	tp := params.tp
	hg := statistics.NewHistogram(
		params.histID, params.ndv, params.nullCount, params.version,
		tp, bucketSize, params.totColSize)
	hg.Correlation = params.correlation
	totalCount := int64(0)
	for i := range bucketSize {
		count := rows[i].GetInt64(0)
		repeats := rows[i].GetInt64(1)
		var upperBound, lowerBound types.Datum
		if params.isIndex {
			lowerBound = rows[i].GetDatum(2, &fields[2].Column.FieldType)
			upperBound = rows[i].GetDatum(3, &fields[3].Column.FieldType)
		} else {
			d := rows[i].GetDatum(2, &fields[2].Column.FieldType)
			// For new collation data, when storing the bounds of the histogram, we store the collate key instead of the
			// original value.
			// But there's additional conversion logic for new collation data, and the collate key might be longer than
			// the FieldType.flen.
			// If we use the original FieldType here, there might be errors like "Invalid utf8mb4 character string"
			// or "Data too long".
			// So we change it to TypeBlob to bypass those logics here.
			if tp.EvalType() == types.ETString && tp.GetType() != mysql.TypeEnum && tp.GetType() != mysql.TypeSet {
				tp = types.NewFieldType(mysql.TypeBlob)
			}
			lowerBound, err = convertBoundFromBlob(statistics.UTCWithAllowInvalidDateCtx, d, tp)
			if err != nil {
				return nil, errors.Trace(err)
			}
			d = rows[i].GetDatum(3, &fields[3].Column.FieldType)
			upperBound, err = convertBoundFromBlob(statistics.UTCWithAllowInvalidDateCtx, d, tp)
			if err != nil {
				return nil, errors.Trace(err)
			}
		}
		totalCount += count
		hg.AppendBucketWithNDV(&lowerBound, &upperBound, totalCount, repeats, rows[i].GetInt64(4))
	}
	hg.PreCalculateScalar()
	return hg, nil
}

// CMSketchAndTopNFromStorageWithHighPriority reads CMSketch and TopN from storage.
func CMSketchAndTopNFromStorageWithHighPriority(sctx sessionctx.Context, tblID int64, isIndex, histID, statsVer int64) (_ *statistics.CMSketch, _ *statistics.TopN, err error) {
	topNRows, _, err := util.ExecRows(sctx, "select HIGH_PRIORITY value, count from mysql.stats_top_n where table_id = %? and is_index = %? and hist_id = %?", tblID, isIndex, histID)
	if err != nil {
		return nil, nil, err
	}
	// If we are on version higher than 1. Don't read Count-Min Sketch.
	if statsVer > statistics.Version1 {
		return statistics.DecodeCMSketchAndTopN(nil, topNRows)
	}
	rows, _, err := util.ExecRows(sctx, "select cm_sketch from mysql.stats_histograms where table_id = %? and is_index = %? and hist_id = %?", tblID, isIndex, histID)
	if err != nil {
		return nil, nil, err
	}
	if len(rows) == 0 {
		return statistics.DecodeCMSketchAndTopN(nil, topNRows)
	}
	return statistics.DecodeCMSketchAndTopN(rows[0].GetBytes(0), topNRows)
}

// TopNFromStorage reads TopN from storage
func TopNFromStorage(sctx sessionctx.Context, tblID int64, isIndex int, histID int64) (_ *statistics.TopN, err error) {
	return topNFromStorageWithParams(util.StatsCtx, sctx, topNLoadParams{
		tableID:  tblID,
		isIndex:  isIndex == 1,
		histID:   histID,
		priority: kv.PriorityHigh,
	})
}

type topNLoadParams struct {
	tableID  int64
	isIndex  bool
	histID   int64
	priority int
	snapshot uint64
}

func topNFromStorageWithParams(
	ctx context.Context,
	sctx sessionctx.Context,
	params topNLoadParams,
) (_ *statistics.TopN, err error) {
	failpoint.InjectCall(
		"beforeTopNFromStorageWithParams",
		params.tableID, params.isIndex, params.histID, params.priority)
	query := statsSelectPrefix(params.priority) + "value, count from mysql.stats_top_n where table_id = %? and is_index = %? and hist_id = %?"
	rows, _, err := execRowsAtSnapshot(
		ctx, sctx, params.snapshot, query, params.tableID, params.isIndex, params.histID)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return statistics.DecodeTopN(rows), nil
}

func statsSelectPrefix(priority int) string {
	switch priority {
	case kv.PriorityHigh:
		return "select high_priority "
	case kv.PriorityLow:
		return "select low_priority "
	default:
		return "select "
	}
}

func execRowsAtSnapshot(
	ctx context.Context,
	sctx sessionctx.Context,
	snapshot uint64,
	sql string,
	args ...any,
) ([]chunk.Row, []*resolve.ResultField, error) {
	if snapshot == 0 {
		return util.ExecRowsWithCtx(ctx, sctx, sql, args...)
	}
	return util.ExecWithOptsWithCtx(ctx, sctx, []sqlexec.OptionFuncAlias{
		sqlexec.ExecOptionWithSnapshot(snapshot),
		sqlexec.ExecOptionUseCurSession,
	}, sql, args...)
}

// FMSketchFromStorage reads FMSketch from storage
func FMSketchFromStorage(sctx sessionctx.Context, tblID int64, isIndex, histID int64) (_ *statistics.FMSketch, err error) {
	rows, _, err := util.ExecRows(sctx, "select value from mysql.stats_fm_sketch where table_id = %? and is_index = %? and hist_id = %?", tblID, isIndex, histID)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return statistics.DecodeFMSketch(rows[0].GetBytes(0))
}

// CheckSkipPartition checks if we can skip loading the partition.
func CheckSkipPartition(sctx sessionctx.Context, tblID int64, isIndex int) error {
	rows, _, err := util.ExecRows(sctx, "select distinct_count from mysql.stats_histograms where table_id =%? and is_index = %?", tblID, isIndex)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return types.ErrPartitionStatsMissing
	}
	return nil
}

// CheckSkipColumnPartiion checks if we can skip loading the partition.
func CheckSkipColumnPartiion(sctx sessionctx.Context, tblID int64, isIndex int, histsID int64) error {
	rows, _, err := util.ExecRows(sctx, "select distinct_count from mysql.stats_histograms where table_id = %? and is_index = %? and hist_id = %?", tblID, isIndex, histsID)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return types.ErrPartitionColumnStatsMissing
	}
	return nil
}

func indexStatsFromStorage(sctx sessionctx.Context, row chunk.Row, table *statistics.Table, tableInfo *model.TableInfo, loadAll bool, lease time.Duration, tracker *memory.Tracker) error {
	histID := row.GetInt64(2)
	distinct := row.GetInt64(3)
	histVer := row.GetUint64(4)
	nullCount := row.GetInt64(5)
	statsVer := row.GetInt64(7)
	idx := table.GetIdx(histID)

	// All the objects in the table share the same stats version.
	// Update here before processing, so it's set even if we return early.
	if statsVer != statistics.Version0 {
		table.StatsVer = int(statsVer)
		table.LastAnalyzeVersion = max(table.LastAnalyzeVersion, histVer)
	}

	for _, idxInfo := range tableInfo.Indices {
		if histID != idxInfo.ID {
			continue
		}
		table.ColAndIdxExistenceMap.InsertIndex(idxInfo.ID, statsVer != statistics.Version0)
		// We will not load buckets, topn and cmsketch if:
		// 1. lease > 0, and:
		// 2. the index doesn't have any of buckets, topn, cmsketch in memory before, and:
		// 3. loadAll is false.
		// 4. lite-init-stats is true(remove the condition when lite init stats is GA).
		notNeedLoad := lease > 0 &&
			(idx == nil || ((!idx.IsStatsInitialized() || idx.IsAllEvicted()) && idx.LastUpdateVersion < histVer)) &&
			!loadAll &&
			config.GetGlobalConfig().Performance.LiteInitStats
		if notNeedLoad {
			// If we don't have this index in memory, skip it.
			if idx == nil {
				return nil
			}
			idx = &statistics.Index{
				Histogram:  *statistics.NewHistogram(histID, distinct, nullCount, histVer, types.NewFieldType(mysql.TypeBlob), 0, 0),
				StatsVer:   statsVer,
				Info:       idxInfo,
				PhysicalID: table.PhysicalID,
			}
			if idx.IsAnalyzed() {
				idx.StatsLoadedStatus = statistics.NewStatsAllEvictedStatus()
			}
			break
		}
		if idx == nil || idx.LastUpdateVersion < histVer || loadAll {
			hg, err := HistogramFromStorageWithPriority(sctx, table.PhysicalID, histID, types.NewFieldType(mysql.TypeBlob), distinct, 1, histVer, nullCount, 0, 0, kv.PriorityNormal)
			if err != nil {
				return errors.Trace(err)
			}
			cms, topN, err := CMSketchAndTopNFromStorageWithHighPriority(sctx, table.PhysicalID, 1, idxInfo.ID, statsVer)
			if err != nil {
				return errors.Trace(err)
			}
			var fmSketch *statistics.FMSketch
			if loadAll {
				// FMSketch is only used when merging partition stats into global stats. When merging partition stats into global stats,
				// we load all the statistics, i.e., loadAll is true.
				fmSketch, err = FMSketchFromStorage(sctx, table.PhysicalID, 1, histID)
				if err != nil {
					return errors.Trace(err)
				}
			}
			idx = &statistics.Index{
				Histogram:  *hg,
				CMSketch:   cms,
				TopN:       topN,
				FMSketch:   fmSketch,
				Info:       idxInfo,
				StatsVer:   statsVer,
				PhysicalID: table.PhysicalID,
			}
			if statsVer != statistics.Version0 {
				idx.StatsLoadedStatus = statistics.NewStatsFullLoadStatus()
			}
		}
		break
	}
	if idx != nil {
		if tracker != nil {
			tracker.Consume(idx.MemoryUsage().TotalMemoryUsage())
		}
		table.SetIdx(histID, idx)
	} else {
		logutil.BgLogger().Debug("we cannot find index id in table info. It may be deleted.", zap.Int64("indexID", histID), zap.String("table", tableInfo.Name.O))
	}
	return nil
}

func columnStatsFromStorage(sctx sessionctx.Context, row chunk.Row, table *statistics.Table, tableInfo *model.TableInfo, loadAll bool, lease time.Duration, tracker *memory.Tracker) error {
	histID := row.GetInt64(2)
	distinct := row.GetInt64(3)
	histVer := row.GetUint64(4)
	nullCount := row.GetInt64(5)
	totColSize := row.GetInt64(6)
	statsVer := row.GetInt64(7)
	correlation := row.GetFloat64(8)
	col := table.GetCol(histID)

	// All the objects in the table share the same stats version.
	// Update here before processing, so it's set even if we return early.
	if statsVer != statistics.Version0 {
		table.StatsVer = int(statsVer)
		table.LastAnalyzeVersion = max(table.LastAnalyzeVersion, histVer)
	}

	for _, colInfo := range tableInfo.Columns {
		if histID != colInfo.ID {
			continue
		}

		// Column stats can be synthesized when adding a column with default values, which keeps statsVer at 0 but
		// still records NDV/null counts, so mark them as existing whenever any value is present.
		table.ColAndIdxExistenceMap.InsertCol(histID, statistics.IsColumnAnalyzedOrSynthesized(statsVer, distinct, nullCount))
		isHandle := tableInfo.PKIsHandle && mysql.HasPriKeyFlag(colInfo.GetFlag())
		// We will not load buckets, topn and cmsketch if:
		// 1. lease > 0, and:
		// 2. this column is not handle or lite-init-stats is true(remove the condition when lite init stats is GA), and:
		// 3. the column doesn't have any of buckets, topn, cmsketch in memory before, and:
		// 4. loadAll is false.
		//
		// Here is the explanation of the condition `!col.IsStatsInitialized() || col.IsAllEvicted()`.
		// For one column:
		// 1. If there is no stats for it in the storage(i.e., analyze has never been executed before), then its stats status
		//    would be `!col.IsStatsInitialized()`. In this case we should go the `notNeedLoad` path.
		// 2. If there exists stats for it in the storage but its stats status is `col.IsAllEvicted()`, there are two
		//    sub cases for this case. One is that the column stats have never been used/needed by the optimizer so they have
		//    never been loaded. The other is that the column stats were loaded and then evicted. For the both sub cases,
		//    we should go the `notNeedLoad` path.
		// 3. If some parts(Histogram/TopN/CMSketch) of stats for it exist in TiDB memory currently, we choose to load all of
		//    its new stats once we find stats version is updated.
		notNeedLoad := lease > 0 &&
			(!isHandle || config.GetGlobalConfig().Performance.LiteInitStats) &&
			(col == nil || ((!col.IsStatsInitialized() || col.IsAllEvicted()) && col.LastUpdateVersion < histVer)) &&
			!loadAll
		if notNeedLoad {
			// If we don't have the column in memory currently, just skip it.
			if col == nil {
				return nil
			}
			col = &statistics.Column{
				PhysicalID: table.PhysicalID,
				Histogram:  *statistics.NewHistogram(histID, distinct, nullCount, histVer, &colInfo.FieldType, 0, totColSize),
				Info:       colInfo,
				IsHandle:   tableInfo.PKIsHandle && mysql.HasPriKeyFlag(colInfo.GetFlag()),
				StatsVer:   statsVer,
			}
			if col.StatsAvailable() {
				col.StatsLoadedStatus = statistics.NewStatsAllEvictedStatus()
			}
			col.Histogram.Correlation = correlation
			break
		}
		if col == nil || col.LastUpdateVersion < histVer || loadAll {
			hg, err := HistogramFromStorageWithPriority(sctx, table.PhysicalID, histID, &colInfo.FieldType, distinct, 0, histVer, nullCount, totColSize, correlation, kv.PriorityNormal)
			if err != nil {
				return errors.Trace(err)
			}
			cms, topN, err := CMSketchAndTopNFromStorageWithHighPriority(sctx, table.PhysicalID, 0, colInfo.ID, statsVer)
			if err != nil {
				return errors.Trace(err)
			}
			var fmSketch *statistics.FMSketch
			if loadAll {
				// FMSketch is only used when merging partition stats into global stats. When merging partition stats into global stats,
				// we load all the statistics, i.e., loadAll is true.
				fmSketch, err = FMSketchFromStorage(sctx, table.PhysicalID, 0, histID)
				if err != nil {
					return errors.Trace(err)
				}
			}
			col = &statistics.Column{
				PhysicalID: table.PhysicalID,
				Histogram:  *hg,
				Info:       colInfo,
				CMSketch:   cms,
				TopN:       topN,
				FMSketch:   fmSketch,
				IsHandle:   tableInfo.PKIsHandle && mysql.HasPriKeyFlag(colInfo.GetFlag()),
				StatsVer:   statsVer,
			}
			if col.StatsAvailable() {
				col.StatsLoadedStatus = statistics.NewStatsFullLoadStatus()
			}
			break
		}
		if col.TotColSize != totColSize {
			newCol := *col
			newCol.TotColSize = totColSize
			col = &newCol
		}
		break
	}
	if col != nil {
		if tracker != nil {
			tracker.Consume(col.MemoryUsage().TotalMemoryUsage())
		}
		table.SetCol(col.ID, col)
	} else {
		// If we didn't find a Column or Index in tableInfo, we won't load the histogram for it.
		// But don't worry, next lease the ddl will be updated, and we will load a same table for two times to
		// avoid error.
		logutil.BgLogger().Debug("we cannot find column in table info now. It may be deleted", zap.Int64("colID", histID), zap.String("table", tableInfo.Name.O))
	}
	return nil
}

// TableStatsFromStorage loads table stats info from storage.
func TableStatsFromStorage(sctx sessionctx.Context, snapshot uint64, tableInfo *model.TableInfo, tableID int64, loadAll bool, lease time.Duration, table *statistics.Table) (_ *statistics.Table, err error) {
	tracker := memory.NewTracker(memory.LabelForAnalyzeMemory, -1)
	tracker.AttachTo(sctx.GetSessionVars().MemTracker)
	defer tracker.Detach()

	// Delay copying until we know what needs to be modified
	needsCopy := true

	// If table stats is pseudo, we also need to copy it, since we will use the column stats when
	// the average error rate of it is small.
	if table == nil || snapshot > 0 {
		histColl := *statistics.NewHistColl(tableID, 0, 0, 4, 4)
		table = &statistics.Table{
			HistColl:              histColl,
			ColAndIdxExistenceMap: statistics.NewColAndIndexExistenceMap(len(tableInfo.Columns), len(tableInfo.Indices)),
		}
		needsCopy = false
	}

	realtimeCount, modifyCount, isNull, err := StatsMetaCountAndModifyCount(util.StatsCtx, sctx, tableID)
	if err != nil || isNull {
		return nil, err
	}

	rows, _, err := util.ExecRows(sctx, "select table_id, is_index, hist_id, distinct_count, version, null_count, tot_col_size, stats_ver, correlation from mysql.stats_histograms where table_id = %?", tableID)
	if err != nil {
		return nil, err
	}

	if needsCopy {
		if len(rows) == 0 {
			// Only metadata update needed
			table = table.CopyAs(statistics.MetaOnly)
		} else {
			// Indexes and Columns maps potentially get updated
			table = table.CopyAs(statistics.BothMapsWritable)
		}
	}

	// Update metadata
	table.Pseudo = false
	table.ModifyCount = modifyCount
	table.RealtimeCount = realtimeCount

	// Early return if no histogram data to process
	if len(rows) == 0 {
		return table, nil
	}
	for _, row := range rows {
		if err := sctx.GetSessionVars().SQLKiller.HandleSignal(); err != nil {
			return nil, err
		}
		if row.GetInt64(1) > 0 {
			err = indexStatsFromStorage(sctx, row, table, tableInfo, loadAll, lease, tracker)
		} else {
			err = columnStatsFromStorage(sctx, row, table, tableInfo, loadAll, lease, tracker)
		}
		if err != nil {
			return nil, err
		}
	}
	// If DROP STATS executes, we need to reset the stats version to 0.
	// Only reset if we actually have columns/indices in the table. If all stats were skipped
	// due to lazy loading, we should keep the StatsVer that was set from the storage row.
	if statistics.IsAnalyzed(int64(table.StatsVer)) {
		hasStats := false
		allZero := true
		table.ForEachColumnImmutable(func(_ int64, c *statistics.Column) bool {
			hasStats = true
			if statistics.IsAnalyzed(c.StatsVer) {
				allZero = false
				return true
			}
			return false
		})
		table.ForEachIndexImmutable(func(_ int64, idx *statistics.Index) bool {
			hasStats = true
			if statistics.IsAnalyzed(idx.StatsVer) {
				allZero = false
				return true
			}
			return false
		})
		// Only reset if we have stats in memory and they're all Version0.
		// If all stats were skipped due to lazy loading, keep the StatsVer from storage.
		if hasStats && allZero {
			table.StatsVer = statistics.Version0
		}
	}
	return table, nil
}

// LoadHistogram will load histogram from storage.
func LoadHistogram(sctx sessionctx.Context, tableID int64, isIndex int, histID int64, tableInfo *model.TableInfo) (*statistics.Histogram, error) {
	row, _, err := util.ExecRows(sctx, "select distinct_count, version, null_count, tot_col_size, stats_ver, flag, correlation from mysql.stats_histograms where table_id = %? and is_index = %? and hist_id = %?", tableID, isIndex, histID)
	if err != nil || len(row) == 0 {
		return nil, err
	}
	distinct := row[0].GetInt64(0)
	histVer := row[0].GetUint64(1)
	nullCount := row[0].GetInt64(2)
	var totColSize int64
	var corr float64
	var tp types.FieldType
	if isIndex == 0 {
		totColSize = row[0].GetInt64(3)
		corr = row[0].GetFloat64(6)
		for _, colInfo := range tableInfo.Columns {
			if histID != colInfo.ID {
				continue
			}
			tp = colInfo.FieldType
			break
		}
		return HistogramFromStorageWithPriority(sctx, tableID, histID, &tp, distinct, isIndex, histVer, nullCount, totColSize, corr, kv.PriorityNormal)
	}
	return HistogramFromStorageWithPriority(sctx, tableID, histID, types.NewFieldType(mysql.TypeBlob), distinct, isIndex, histVer, nullCount, 0, 0, kv.PriorityNormal)
}

// LoadNeededHistograms will load histograms for those needed columns/indices.
func LoadNeededHistograms(sctx sessionctx.Context, is infoschema.InfoSchema, statsCache StatsCache, tables util.TableInfoGetter) (err error) {
	items := asyncload.AsyncLoadHistogramNeededItems.AllItems()
	for _, item := range items {
		if !item.IsIndex {
			err = loadNeededColumnHistograms(sctx, statsCache, tables, item.TableItemID, item.FullLoad)
		} else {
			// Index is always full load.
			err = loadNeededIndexHistograms(sctx, is, statsCache, tables, item.TableItemID)
		}
		if err != nil {
			statslogutil.StatsSampleLogger().Error("load needed histogram failed",
				zap.Error(err),
				zap.Int64("tableID", item.TableID),
				zap.Int64("histID", item.ID),
				zap.Bool("isIndex", item.IsIndex),
				zap.Bool("IsSyncLoadFailed", item.IsSyncLoadFailed),
				zap.Bool("fullLoad", item.FullLoad),
			)
			intest.Assert(false, "load needed histogram failed")
			return errors.Trace(err)
		}
	}
	return nil
}

// CleanFakeItemsForShowHistInFlights cleans the invalid inserted items.
func CleanFakeItemsForShowHistInFlights(statsCache statstypes.StatsCacheGetter) int {
	items := asyncload.AsyncLoadHistogramNeededItems.AllItems()
	reallyNeeded := 0
	for _, item := range items {
		tbl, ok := statsCache.Get(item.TableID)
		if !ok {
			asyncload.AsyncLoadHistogramNeededItems.Delete(item.TableItemID)
			continue
		}
		loadNeeded := false
		if item.IsIndex {
			_, loadNeeded = tbl.IndexIsLoadNeeded(item.ID)
		} else {
			var analyzed bool
			_, loadNeeded, analyzed = tbl.ColumnIsLoadNeeded(item.ID, item.FullLoad)
			loadNeeded = loadNeeded && analyzed
		}
		if !loadNeeded {
			asyncload.AsyncLoadHistogramNeededItems.Delete(item.TableItemID)
			continue
		}
		reallyNeeded++
	}
	return reallyNeeded
}

func loadNeededColumnHistograms(sctx sessionctx.Context, statsCache StatsCache, tables util.TableInfoGetter, col model.TableItemID, fullLoad bool) (err error) {
	// Regardless of whether the load is successful or not, we must remove the item from the async load list.
	// The principle is to load the histogram for each column at most once in async load, as we already have a retry mechanism in the sync load.
	defer asyncload.AsyncLoadHistogramNeededItems.Delete(col)
	// Internal pseudo columns (for example, _tidb_rowid with ID -1) do not have corresponding column metadata/stats.
	// Skip them defensively in case they leak into the async-load queue.
	if col.ID <= 0 {
		return nil
	}
	statsTbl, ok := statsCache.Get(col.TableID)
	if !ok {
		// This could happen when the table is dropped after the async load is triggered.
		statslogutil.StatsSampleLogger().Info(
			"Table statistics item not found, possibly due to table being dropped",
			zap.Int64("tableID", col.TableID),
			zap.Int64("columnID", col.ID),
		)
		return nil
	}
	// When lite-init-stats is disabled, we cannot store the column info in the ColAndIdxExistenceMap.
	// Because we don't want to access all table information when init stats.
	// Therefore, we need to get the column info from the domain on demand.
	is := sctx.GetLatestInfoSchema().(infoschema.InfoSchema)
	tbl, ok := tables.TableInfoByID(is, col.TableID)
	if !ok {
		// This could happen when the table is dropped after the async load is triggered.
		statslogutil.StatsSampleLogger().Info(
			"Table information not found, possibly due to table being dropped",
			zap.Int64("tableID", col.TableID),
			zap.Int64("columnID", col.ID),
		)
		return nil
	}
	tblInfo := tbl.Meta()
	colInfo := tblInfo.GetColumnByID(col.ID)
	if colInfo == nil {
		// This could happen when the column is dropped after the async load is triggered.
		statslogutil.StatsSampleLogger().Info(
			"Column information not found, possibly due to column being dropped",
			zap.Int64("tableID", col.TableID),
			zap.Int64("columnID", col.ID),
		)
		return nil
	}

	_, loadNeeded, analyzed := statsTbl.ColumnIsLoadNeeded(col.ID, true)
	if !loadNeeded || !analyzed {
		// If this column is not analyzed yet and we don't have it in memory.
		// We create a fake one for the pseudo estimation.
		// Otherwise, it will trigger the sync/async load again, even if the column has not been analyzed.
		if loadNeeded && !analyzed {
			fakeCol := statistics.EmptyColumn(tblInfo.ID, tblInfo.PKIsHandle, colInfo)
			statsTbl = statsTbl.CopyAs(statistics.ColumnMapWritable)
			statsTbl.SetCol(col.ID, fakeCol)
			statsCache.UpdateStatsCache(statstypes.CacheUpdate{
				Updated: []*statistics.Table{statsTbl},
			})
		}
		return nil
	}

	hg, statsVer, err := HistMetaFromStorageWithHighPriority(sctx, &col, colInfo)
	if hg == nil || err != nil {
		if hg == nil {
			statslogutil.StatsSampleLogger().Warn(
				"Histogram not found, possibly due to DDL event is not handled, please consider analyze the table",
				zap.Int64("tableID", col.TableID),
				zap.Int64("columnID", col.ID),
			)
		}
		return err
	}
	var (
		cms  *statistics.CMSketch
		topN *statistics.TopN
	)
	if fullLoad {
		hg, err = HistogramFromStorageWithPriority(sctx, col.TableID, col.ID, &colInfo.FieldType, hg.NDV, 0, hg.LastUpdateVersion, hg.NullCount, hg.TotColSize, hg.Correlation, kv.PriorityHigh)
		if err != nil {
			return errors.Trace(err)
		}
		cms, topN, err = CMSketchAndTopNFromStorageWithHighPriority(sctx, col.TableID, 0, col.ID, statsVer)
		if err != nil {
			return errors.Trace(err)
		}
	}

	colHist := &statistics.Column{
		PhysicalID: col.TableID,
		Histogram:  *hg,
		Info:       colInfo,
		CMSketch:   cms,
		TopN:       topN,
		IsHandle:   tblInfo.PKIsHandle && mysql.HasPriKeyFlag(colInfo.GetFlag()),
		StatsVer:   statsVer,
	}
	// Reload the latest stats cache, otherwise the `updateStatsCache` may fail with high probability, because functions
	// like `GetPartitionStats` called in `fmSketchFromStorage` would have modified the stats cache already.
	statsTbl, ok = statsCache.Get(col.TableID)
	if !ok {
		// This could happen when the table is dropped after the async load is triggered.
		statslogutil.StatsSampleLogger().Info(
			"Table statistics item not found, possibly due to table being dropped",
			zap.Int64("tableID", col.TableID),
			zap.Int64("columnID", col.ID),
		)
		return nil
	}
	statsTbl = statsTbl.CopyAs(statistics.ColumnMapWritable)
	if colHist.StatsAvailable() {
		if fullLoad {
			colHist.StatsLoadedStatus = statistics.NewStatsFullLoadStatus()
		} else {
			colHist.StatsLoadedStatus = statistics.NewStatsAllEvictedStatus()
		}
		if statsVer != statistics.Version0 {
			statsTbl.LastAnalyzeVersion = max(statsTbl.LastAnalyzeVersion, colHist.LastUpdateVersion)
			statsTbl.StatsVer = int(statsVer)
		}
	}
	statsTbl.SetCol(col.ID, colHist)
	statsCache.UpdateStatsCache(statstypes.CacheUpdate{
		Updated: []*statistics.Table{statsTbl},
	})
	if col.IsSyncLoadFailed {
		statslogutil.StatsLogger().Warn("Column histogram loaded asynchronously after sync load failure",
			zap.Int64("tableID", colHist.PhysicalID),
			zap.Int64("columnID", colHist.Info.ID),
			zap.String("columnName", colHist.Info.Name.O))
	}
	return nil
}

// loadNeededIndexHistograms loads the necessary index histograms.
// It is similar to loadNeededColumnHistograms, but for index.
func loadNeededIndexHistograms(sctx sessionctx.Context, is infoschema.InfoSchema, statsCache StatsCache, tables util.TableInfoGetter, idx model.TableItemID) (err error) {
	// Regardless of whether the load is successful or not, we must remove the item from the async load list.
	// The principle is to load the histogram for each index at most once in async load, as we already have a retry mechanism in the sync load.
	defer asyncload.AsyncLoadHistogramNeededItems.Delete(idx)

	tbl, ok := statsCache.Get(idx.TableID)
	if !ok {
		// This could happen when the table is dropped after the async load is triggered.
		statslogutil.StatsSampleLogger().Info(
			"Table statistics item not found, possibly due to table being dropped",
			zap.Int64("tableID", idx.TableID),
			zap.Int64("indexID", idx.ID),
		)
		return nil
	}
	_, loadNeeded := tbl.IndexIsLoadNeeded(idx.ID)
	if !loadNeeded {
		return nil
	}
	hgMeta, statsVer, err := HistMetaFromStorageWithHighPriority(sctx, &idx, nil)
	if hgMeta == nil || err != nil {
		if hgMeta == nil {
			statslogutil.StatsLogger().Warn(
				"Histogram not found, possibly due to DDL event is not handled, please consider analyze the table",
				zap.Int64("tableID", idx.TableID),
				zap.Int64("indexID", idx.ID),
			)
		}
		return err
	}
	tblInfo, ok := tables.TableInfoByID(is, idx.TableID)
	if !ok {
		// This could happen when the table is dropped after the async load is triggered.
		statslogutil.StatsSampleLogger().Info(
			"Table information not found, possibly due to table being dropped",
			zap.Int64("tableID", idx.TableID),
			zap.Int64("indexID", idx.ID),
		)
		return nil
	}
	idxInfo := tblInfo.Meta().FindIndexByID(idx.ID)
	if idxInfo == nil {
		// This could happen when the index is dropped after the async load is triggered.
		statslogutil.StatsSampleLogger().Info(
			"Index information not found, possibly due to index being dropped",
			zap.Int64("tableID", idx.TableID),
			zap.Int64("indexID", idx.ID),
		)
		return nil
	}
	hg, err := HistogramFromStorageWithPriority(sctx, idx.TableID, idx.ID, types.NewFieldType(mysql.TypeBlob), hgMeta.NDV, 1, hgMeta.LastUpdateVersion, hgMeta.NullCount, hgMeta.TotColSize, hgMeta.Correlation, kv.PriorityHigh)
	if err != nil {
		return errors.Trace(err)
	}
	cms, topN, err := CMSketchAndTopNFromStorageWithHighPriority(sctx, idx.TableID, 1, idx.ID, statsVer)
	if err != nil {
		return errors.Trace(err)
	}
	idxHist := &statistics.Index{
		Histogram:         *hg,
		CMSketch:          cms,
		TopN:              topN,
		Info:              idxInfo,
		StatsVer:          statsVer,
		PhysicalID:        idx.TableID,
		StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
	}

	tbl, ok = statsCache.Get(idx.TableID)
	if !ok {
		// This could happen when the table is dropped after the async load is triggered.
		statslogutil.StatsSampleLogger().Info(
			"Table statistics item not found, possibly due to table being dropped",
			zap.Int64("tableID", idx.TableID),
			zap.Int64("indexID", idx.ID),
		)
		return nil
	}
	tbl = tbl.CopyAs(statistics.IndexMapWritable)
	if statistics.IsAnalyzed(idxHist.StatsVer) {
		tbl.StatsVer = int(idxHist.StatsVer)
		tbl.LastAnalyzeVersion = max(tbl.LastAnalyzeVersion, idxHist.LastUpdateVersion)
	}
	tbl.SetIdx(idx.ID, idxHist)
	statsCache.UpdateStatsCache(statstypes.CacheUpdate{
		Updated: []*statistics.Table{tbl},
	})
	if idx.IsSyncLoadFailed {
		statslogutil.StatsLogger().Warn("Index histogram loaded asynchronously after sync load failure",
			zap.Int64("tableID", idx.TableID),
			zap.Int64("indexID", idxHist.Info.ID),
			zap.String("indexName", idxHist.Info.Name.O))
	}
	return nil
}

// StatsMetaByTableIDFromStorage gets the stats meta of a table from storage.
func StatsMetaByTableIDFromStorage(sctx sessionctx.Context, tableID int64, snapshot uint64) (version uint64, modifyCount, count int64, err error) {
	rows, _, err := execRowsAtSnapshot(
		util.StatsCtx, sctx, snapshot,
		"SELECT version, modify_count, count from mysql.stats_meta where table_id = %? order by version", tableID)
	if err != nil || len(rows) == 0 {
		return
	}
	version = rows[0].GetUint64(0)
	modifyCount = rows[0].GetInt64(1)
	count = rows[0].GetInt64(2)
	return
}

// convertBoundFromBlob reads the bound from blob. The `blob` is read from the `mysql.stats_buckets` table.
// The `convertBoundFromBlob(convertBoundToBlob(a))` should be equal to `a`.
// TODO: add a test to make sure that this assumption is correct.
func convertBoundFromBlob(ctx types.Context, blob types.Datum, tp *types.FieldType) (types.Datum, error) {
	// For `BIT` type, when converting to `BLOB`, it's formated as an integer (when it's possible). Therefore, we should try to
	// parse it as an integer first.
	if tp.GetType() == mysql.TypeBit {
		var ret types.Datum

		// The implementation of converting BIT to BLOB will try to format it as an integer first. Theoretically, it should
		// always be able to format the integer because the `BIT` length is limited to 64. Therefore, this err should never
		// happen.
		uintValue, err := strconv.ParseUint(string(blob.GetBytes()), 10, 64)
		intest.AssertNoError(err)
		if err != nil {
			// Fail to parse, return the original blob as BIT directly.
			ret.SetBinaryLiteral(types.BinaryLiteral(blob.GetBytes()))
			return ret, nil
		}

		// part of the code is copied from `(*Datum).convertToMysqlBit`.
		if tp.GetFlen() < 64 && uintValue >= 1<<(uint64(tp.GetFlen())) {
			logutil.BgLogger().Warn("bound in stats exceeds the bit length", zap.Uint64("bound", uintValue), zap.Int("flen", tp.GetFlen()))
			err = types.ErrDataTooLong.GenWithStack("Data Too Long, field len %d", tp.GetFlen())
			intest.Assert(false, "bound in stats exceeds the bit length")
			uintValue = (1 << (uint64(tp.GetFlen()))) - 1
		}
		byteSize := (tp.GetFlen() + 7) >> 3
		ret.SetMysqlBit(types.NewBinaryLiteralFromUint(uintValue, byteSize))
		return ret, errors.Trace(err)
	}
	return blob.ConvertTo(ctx, tp)
}

const defaultStatsBatchPartitionLimit = 256

var statsBatchPartitionLimit atomic.Int64

func getStatsBatchPartitionLimit() int {
	if limit := int(statsBatchPartitionLimit.Load()); limit > 0 {
		return limit
	}
	return defaultStatsBatchPartitionLimit
}

// SetStatsBatchPartitionLimitForTest overrides the per-query partition batch
// size in tests and returns a function that restores the previous value.
func SetStatsBatchPartitionLimitForTest(limit int) func() {
	if limit <= 0 {
		return func() {}
	}
	old := statsBatchPartitionLimit.Swap(int64(limit))
	return func() {
		statsBatchPartitionLimit.Store(old)
	}
}

func formatInt64List(ids []int64) string {
	var b strings.Builder
	b.Grow(len(ids) * 16)
	for i, id := range ids {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatInt(id, 10))
	}
	return b.String()
}

func dedupTableIDs(tableIDs []int64) []int64 {
	if len(tableIDs) <= 1 {
		return tableIDs
	}
	seen := make(map[int64]struct{}, len(tableIDs))
	for i, id := range tableIDs {
		if _, dup := seen[id]; dup {
			out := make([]int64, 0, len(tableIDs)-1)
			out = append(out, tableIDs[:i]...)
			for _, rest := range tableIDs[i+1:] {
				if _, dup := seen[rest]; !dup {
					seen[rest] = struct{}{}
					out = append(out, rest)
				}
			}
			return out
		}
		seen[id] = struct{}{}
	}
	return tableIDs
}

func boolToSQLIndex(isIndex bool) int {
	if isIndex {
		return 1
	}
	return 0
}

// CurrentStatsSnapshot allocates a global MVCC read timestamp so multi-query
// statistics reads observe one consistent point-in-time snapshot. When the
// session is already inside an explicit transaction or has no backing store,
// it returns 0 so callers use the session's current transaction context.
func CurrentStatsSnapshot(ctx context.Context, sctx sessionctx.Context) (uint64, error) {
	if sctx.GetSessionVars().InTxn() {
		return 0, nil
	}
	store := sctx.GetStore()
	if store == nil {
		return 0, nil
	}
	return store.GetOracle().GetTimestamp(ctx, &oracle.Option{TxnScope: oracle.GlobalTxnScope})
}

// partitionHistMeta holds per-(partition, hist_id) metadata loaded from mysql.stats_histograms.
type partitionHistMeta struct {
	DistinctCount int64
	Version       uint64
	NullCount     int64
	TotColSize    int64
	Correlation   float64
}

// PartitionHistPresence records which partitions and (partition, hist_id) pairs
// exist in mysql.stats_histograms.
type PartitionHistPresence struct {
	HasAny   map[int64]struct{}
	Existing map[[2]int64]struct{}
}

// StatsMetaCountAndModifyCountBatch sums count and modify_count across unique
// tableIDs from mysql.stats_meta.
func StatsMetaCountAndModifyCountBatch(
	ctx context.Context,
	sctx sessionctx.Context,
	tableIDs []int64,
) (totalCount, totalModifyCount int64, err error) {
	tableIDs = dedupTableIDs(tableIDs)
	batchLimit := getStatsBatchPartitionLimit()
	for start := 0; start < len(tableIDs); start += batchLimit {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		end := min(start+batchLimit, len(tableIDs))
		sql := "select count, modify_count from mysql.stats_meta where table_id in (" + formatInt64List(tableIDs[start:end]) + ")"
		rows, _, err := util.ExecRowsWithCtx(ctx, sctx, sql)
		if err != nil {
			return 0, 0, err
		}
		for _, row := range rows {
			totalCount += int64(row.GetUint64(0))
			totalModifyCount += row.GetInt64(1)
		}
	}
	return totalCount, totalModifyCount, nil
}

// PartitionHistPresenceBatch loads the set of existing partitions and
// (table_id, hist_id) pairs for unique tableIDs and isIndex from mysql.stats_histograms.
func PartitionHistPresenceBatch(
	ctx context.Context,
	sctx sessionctx.Context,
	tableIDs []int64,
	isIndex bool,
) (PartitionHistPresence, error) {
	tableIDs = dedupTableIDs(tableIDs)
	p := PartitionHistPresence{
		HasAny:   make(map[int64]struct{}, len(tableIDs)),
		Existing: make(map[[2]int64]struct{}, len(tableIDs)*4),
	}
	sqlIsIndex := boolToSQLIndex(isIndex)
	batchLimit := getStatsBatchPartitionLimit()
	for start := 0; start < len(tableIDs); start += batchLimit {
		if err := ctx.Err(); err != nil {
			return PartitionHistPresence{}, err
		}
		end := min(start+batchLimit, len(tableIDs))
		sql := "select table_id, hist_id from mysql.stats_histograms where table_id in (" +
			formatInt64List(tableIDs[start:end]) + ") and is_index = %?"
		rows, _, err := util.ExecRowsWithCtx(ctx, sctx, sql, sqlIsIndex)
		if err != nil {
			return PartitionHistPresence{}, err
		}
		for _, row := range rows {
			tid := row.GetInt64(0)
			hid := row.GetInt64(1)
			p.HasAny[tid] = struct{}{}
			p.Existing[[2]int64{tid, hid}] = struct{}{}
		}
	}
	return p, nil
}

// FMSketchBatchFromStorage streams FMSketches for unique tableIDs for one
// (isIndex, histID) in bounded chunks, invoking onChunk once per chunk so
// callers do not retain all partitions' sketches simultaneously.
func FMSketchBatchFromStorage(
	ctx context.Context,
	sctx sessionctx.Context,
	tableIDs []int64,
	isIndex bool,
	histID int64,
	onChunk func(chunkPartIDs []int64, fmByPart map[int64]*statistics.FMSketch) error,
) error {
	tableIDs = dedupTableIDs(tableIDs)
	sqlIsIndex := boolToSQLIndex(isIndex)
	batchLimit := getStatsBatchPartitionLimit()
	for start := 0; start < len(tableIDs); start += batchLimit {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := min(start+batchLimit, len(tableIDs))
		chunkIDs := tableIDs[start:end]
		sql := "select table_id, value from mysql.stats_fm_sketch where table_id in (" +
			formatInt64List(chunkIDs) + ") and is_index = %? and hist_id = %?"
		rows, _, err := util.ExecRowsWithCtx(ctx, sctx, sql, sqlIsIndex, histID)
		if err != nil {
			return err
		}
		fmByPart := make(map[int64]*statistics.FMSketch, len(rows))
		for _, row := range rows {
			fms, err := statistics.DecodeFMSketch(row.GetBytes(1))
			if err != nil {
				return err
			}
			fmByPart[row.GetInt64(0)] = fms
		}
		if err := onChunk(chunkIDs, fmByPart); err != nil {
			return err
		}
	}
	return nil
}

// LoadHistogramsBatch loads Histograms from mysql.stats_histograms and
// mysql.stats_buckets for all unique tableIDs for one (isIndex, histID). When
// snapshot > 0, all metadata and bucket queries read from that MVCC snapshot.
func LoadHistogramsBatch(
	ctx context.Context,
	sctx sessionctx.Context,
	tableIDs []int64,
	isIndex bool,
	histID int64,
	tableInfo *model.TableInfo,
	snapshot uint64,
) (map[int64]*statistics.Histogram, error) {
	tableIDs = dedupTableIDs(tableIDs)
	res := make(map[int64]*statistics.Histogram, len(tableIDs))
	if len(tableIDs) == 0 {
		return res, nil
	}
	var origTp *types.FieldType
	if !isIndex {
		var tp types.FieldType
		for _, colInfo := range tableInfo.Columns {
			if histID == colInfo.ID {
				tp = colInfo.FieldType
				break
			}
		}
		origTp = &tp
	} else {
		origTp = types.NewFieldType(mysql.TypeBlob)
	}
	boundTp := origTp
	if !isIndex && boundTp.EvalType() == types.ETString && boundTp.GetType() != mysql.TypeEnum && boundTp.GetType() != mysql.TypeSet {
		boundTp = types.NewFieldType(mysql.TypeBlob)
	}
	sqlIsIndex := boolToSQLIndex(isIndex)
	newPartHist := func(meta partitionHistMeta, bucketCap int) *statistics.Histogram {
		var totColSize int64
		var corr float64
		if !isIndex {
			totColSize = meta.TotColSize
			corr = meta.Correlation
		}
		hg := statistics.NewHistogram(histID, meta.DistinctCount, meta.NullCount, meta.Version, origTp.Clone(), bucketCap, totColSize)
		hg.Correlation = corr
		return hg
	}

	batchLimit := getStatsBatchPartitionLimit()
	for start := 0; start < len(tableIDs); start += batchLimit {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := min(start+batchLimit, len(tableIDs))
		chunkIDs := tableIDs[start:end]
		idList := formatInt64List(chunkIDs)

		metaSQL := "select table_id, distinct_count, version, null_count, tot_col_size, correlation from mysql.stats_histograms where table_id in (" +
			idList + ") and is_index = %? and hist_id = %?"
		metaRows, _, err := execRowsAtSnapshot(ctx, sctx, snapshot, metaSQL, sqlIsIndex, histID)
		if err != nil {
			return nil, errors.Trace(err)
		}
		metaByPart := make(map[int64]partitionHistMeta, len(metaRows))
		for _, row := range metaRows {
			metaByPart[row.GetInt64(0)] = partitionHistMeta{
				DistinctCount: row.GetInt64(1),
				Version:       row.GetUint64(2),
				NullCount:     row.GetInt64(3),
				TotColSize:    row.GetInt64(4),
				Correlation:   row.GetFloat64(5),
			}
		}

		bucketSQL := "select table_id, count, repeats, lower_bound, upper_bound, ndv from mysql.stats_buckets where table_id in (" +
			idList + ") and is_index = %? and hist_id = %? order by table_id, bucket_id"
		rows, fields, err := execRowsAtSnapshot(ctx, sctx, snapshot, bucketSQL, sqlIsIndex, histID)
		if err != nil {
			return nil, errors.Trace(err)
		}
		totalCounts := make(map[int64]int64, len(chunkIDs))
		for i := range rows {
			tid := rows[i].GetInt64(0)
			hg, exists := res[tid]
			if !exists {
				meta, ok := metaByPart[tid]
				if !ok {
					continue
				}
				runEnd := i + 1
				for runEnd < len(rows) && rows[runEnd].GetInt64(0) == tid {
					runEnd++
				}
				hg = newPartHist(meta, runEnd-i)
				res[tid] = hg
			}
			count := rows[i].GetInt64(1)
			repeats := rows[i].GetInt64(2)
			var lowerBound, upperBound types.Datum
			if isIndex {
				lowerBound = rows[i].GetDatum(3, &fields[3].Column.FieldType)
				upperBound = rows[i].GetDatum(4, &fields[4].Column.FieldType)
			} else {
				d := rows[i].GetDatum(3, &fields[3].Column.FieldType)
				lowerBound, err = convertBoundFromBlob(statistics.UTCWithAllowInvalidDateCtx, d, boundTp)
				if err != nil {
					return nil, errors.Trace(err)
				}
				d = rows[i].GetDatum(4, &fields[4].Column.FieldType)
				upperBound, err = convertBoundFromBlob(statistics.UTCWithAllowInvalidDateCtx, d, boundTp)
				if err != nil {
					return nil, errors.Trace(err)
				}
			}
			totalCounts[tid] += count
			hg.AppendBucketWithNDV(&lowerBound, &upperBound, totalCounts[tid], repeats, rows[i].GetInt64(5))
		}
		for _, tid := range chunkIDs {
			hg, exists := res[tid]
			if !exists {
				meta, ok := metaByPart[tid]
				if !ok {
					continue
				}
				hg = newPartHist(meta, 0)
				res[tid] = hg
			}
			hg.PreCalculateScalar()
		}
	}
	return res, nil
}

// TopNBatchFromStorage loads TopN entries from mysql.stats_top_n for all
// unique tableIDs for one (isIndex, histID). When snapshot > 0, all queries
// read from that MVCC snapshot.
func TopNBatchFromStorage(
	ctx context.Context,
	sctx sessionctx.Context,
	tableIDs []int64,
	isIndex bool,
	histID int64,
	snapshot uint64,
) (map[int64]*statistics.TopN, error) {
	failpoint.InjectCall("beforeTopNBatchFromStorage", histID, isIndex, snapshot)
	tableIDs = dedupTableIDs(tableIDs)
	res := make(map[int64]*statistics.TopN, len(tableIDs))
	if len(tableIDs) == 0 {
		return res, nil
	}
	sqlIsIndex := boolToSQLIndex(isIndex)
	batchLimit := getStatsBatchPartitionLimit()
	for start := 0; start < len(tableIDs); start += batchLimit {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := min(start+batchLimit, len(tableIDs))
		chunkIDs := tableIDs[start:end]
		query := statsSelectPrefix(kv.PriorityHigh) + "table_id, value, count from mysql.stats_top_n where table_id in (" +
			formatInt64List(chunkIDs) + ") and is_index = %? and hist_id = %?"
		rows, _, err := execRowsAtSnapshot(ctx, sctx, snapshot, query, sqlIsIndex, histID)
		if err != nil {
			return nil, err
		}
		initCap := min(100, max(4, len(rows)/len(chunkIDs)))
		for _, row := range rows {
			tid := row.GetInt64(0)
			topN := res[tid]
			if topN == nil {
				topN = statistics.NewTopN(initCap)
				res[tid] = topN
			}
			val := row.GetBytes(1)
			data := make([]byte, len(val))
			copy(data, val)
			topN.AppendTopN(data, row.GetUint64(2))
		}
	}
	for _, topN := range res {
		topN.Sort()
	}
	return res, nil
}
