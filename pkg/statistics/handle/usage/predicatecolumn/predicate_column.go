// Copyright 2024 PingCAP, Inc.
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

package predicatecolumn

import (
	"fmt"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx"
	statstypes "github.com/pingcap/tidb/pkg/statistics/handle/types"
	utilstats "github.com/pingcap/tidb/pkg/statistics/handle/util"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/intest"
)

// loadColumnStatsUsage is a helper function to load column stats usage information from disk.
func loadColumnStatsUsage(sctx sessionctx.Context, loc *time.Location, query string, args ...any) (map[model.TableItemID]statstypes.ColStatsTimeInfo, error) {
	rows, _, err := utilstats.ExecRows(sctx, query, args...)
	if err != nil {
		return nil, errors.Trace(err)
	}
	colStatsMap := make(map[model.TableItemID]statstypes.ColStatsTimeInfo, len(rows))
	for _, row := range rows {
		if row.IsNull(0) || row.IsNull(1) {
			continue
		}
		tblColID := model.TableItemID{TableID: row.GetInt64(0), ID: row.GetInt64(1), IsIndex: false}
		var statsUsage statstypes.ColStatsTimeInfo
		if !row.IsNull(2) {
			gt, err := row.GetTime(2).GoTime(time.UTC)
			if err != nil {
				return nil, errors.Trace(err)
			}
			t := types.NewTime(types.FromGoTime(gt.In(loc)), mysql.TypeTimestamp, types.DefaultFsp)
			statsUsage.LastUsedAt = &t
		}
		if !row.IsNull(3) {
			gt, err := row.GetTime(3).GoTime(time.UTC)
			if err != nil {
				return nil, errors.Trace(err)
			}
			t := types.NewTime(types.FromGoTime(gt.In(loc)), mysql.TypeTimestamp, types.DefaultFsp)
			statsUsage.LastAnalyzedAt = &t
		}
		colStatsMap[tblColID] = statsUsage
	}
	return colStatsMap, nil
}

// LoadColumnStatsUsage loads column stats usage information from disk.
func LoadColumnStatsUsage(sctx sessionctx.Context, loc *time.Location) (map[model.TableItemID]statstypes.ColStatsTimeInfo, error) {
	query := "SELECT table_id, column_id, CONVERT_TZ(last_used_at, @@TIME_ZONE, '+00:00'), CONVERT_TZ(last_analyzed_at, @@TIME_ZONE, '+00:00') FROM mysql.column_stats_usage"
	return loadColumnStatsUsage(sctx, loc, query)
}

// LoadColumnStatsUsageForTable loads column stats usage information for a specific table from disk.
func LoadColumnStatsUsageForTable(sctx sessionctx.Context, loc *time.Location, tableID int64) (map[model.TableItemID]statstypes.ColStatsTimeInfo, error) {
	query := "SELECT table_id, column_id, CONVERT_TZ(last_used_at, @@TIME_ZONE, '+00:00'), CONVERT_TZ(last_analyzed_at, @@TIME_ZONE, '+00:00') FROM mysql.column_stats_usage WHERE table_id = %?"
	return loadColumnStatsUsage(sctx, loc, query, tableID)
}

// GetPredicateColumns returns IDs of predicate columns, which are the columns whose stats are used(needed) when generating query plans.
func GetPredicateColumns(sctx sessionctx.Context, tblInfo *model.TableInfo) ([]int64, error) {
	intest.Assert(tblInfo != nil, "tblInfo should not be nil")
	// Each time we retrieve the predicate columns, we also attempt to remove any column stats usage information whose column is dropped.
	err := cleanupDroppedColumnStatsUsage(sctx, tblInfo)
	if err != nil {
		return nil, errors.Trace(err)
	}
	rows, _, err := utilstats.ExecRows(
		sctx,
		"SELECT column_id, CONVERT_TZ(last_used_at, @@TIME_ZONE, '+00:00') FROM mysql.column_stats_usage WHERE table_id = %? AND last_used_at IS NOT NULL",
		tblInfo.ID,
	)
	if err != nil {
		return nil, errors.Trace(err)
	}
	columnIDs := make([]int64, 0, len(rows))
	for _, row := range rows {
		// Usually, it should not be NULL.
		// This only happens when the last_used_at is not a valid time.
		if row.IsNull(1) {
			continue
		}
		colID := row.GetInt64(0)
		// A column that tblInfo does not have, such as one added after tblInfo was read, keeps
		// its usage for a later ANALYZE.
		if tblInfo.GetColumnByID(colID) == nil {
			continue
		}
		columnIDs = append(columnIDs, colID)
	}
	return columnIDs, nil
}

// cleanupDroppedColumnStatsUsage deletes the column stats usage information whose column is dropped.
func cleanupDroppedColumnStatsUsage(sctx sessionctx.Context, tblInfo *model.TableInfo) error {
	tableID := tblInfo.ID
	allColumns := tblInfo.Columns
	// Due to SQL limitations, column IDs must be converted to strings for proper escaping in the query :(
	columnIDs := make([]string, 0, len(allColumns))
	for _, col := range allColumns {
		columnIDs = append(columnIDs, fmt.Sprintf("%d", col.ID))
	}

	// Delete the column stats usage information whose column is dropped. A column added after
	// tblInfo was read has an ID above MaxColumnID, so its usage stays.
	_, _, err := utilstats.ExecRows(
		sctx,
		"DELETE FROM mysql.column_stats_usage WHERE table_id = %? AND column_id <= %? AND column_id NOT IN (%?)",
		tableID,
		tblInfo.MaxColumnID,
		columnIDs,
	)

	return err
}

// SaveColumnStatsUsageForTable saves column stats usage information for a specific table to disk.
func SaveColumnStatsUsageForTable(
	sctx sessionctx.Context,
	colStatsUsage map[model.TableItemID]statstypes.ColStatsTimeInfo,
) error {
	for colID, statsUsage := range colStatsUsage {
		lastUsedAt := "NULL"
		if statsUsage.LastUsedAt != nil {
			lastUsedAt = statsUsage.LastUsedAt.String()
		}
		lastAnalyzedAt := "NULL"
		if statsUsage.LastAnalyzedAt != nil {
			lastAnalyzedAt = statsUsage.LastAnalyzedAt.String()
		}
		_, _, err := utilstats.ExecRows(
			sctx,
			"REPLACE INTO mysql.column_stats_usage (table_id, column_id, last_used_at, last_analyzed_at) VALUES (%?, %?, CONVERT_TZ(%?, '+00:00', @@TIME_ZONE), CONVERT_TZ(%?, '+00:00', @@TIME_ZONE))",
			colID.TableID, colID.ID, lastUsedAt, lastAnalyzedAt,
		)
		if err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}
