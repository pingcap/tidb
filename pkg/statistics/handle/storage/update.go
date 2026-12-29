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
	"fmt"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	statsutil "github.com/pingcap/tidb/pkg/statistics/handle/util"
)

// UpdateStatsVersion will set statistics version to the newest TS, then
// tidb-server will reload automatic.
func UpdateStatsVersion(ctx context.Context, sctx sessionctx.Context) error {
	startTS, err := statsutil.GetStartTS(sctx)
	if err != nil {
		return errors.Trace(err)
	}
	if _, err = statsutil.ExecWithCtx(
		ctx, sctx, "update mysql.stats_meta set version = %?", startTS,
	); err != nil {
		return err
	}
	if _, err = statsutil.ExecWithCtx(
		ctx, sctx, "update mysql.stats_histograms set version = %?", startTS,
	); err != nil {
		return err
	}
	return nil
}

// DeltaUpdate is the delta update for stats meta.
type DeltaUpdate struct {
	Delta    variable.TableDelta
	TableID  int64
	IsLocked bool
}

// NewDeltaUpdate creates a new DeltaUpdate.
func NewDeltaUpdate(tableID int64, delta variable.TableDelta, isLocked bool) *DeltaUpdate {
	return &DeltaUpdate{
		Delta:    delta,
		TableID:  tableID,
		IsLocked: isLocked,
	}
}

const (
	// StatsMetaLockBucketWidth is the number of consecutive table IDs that share one bucket lock key.
	// Wider buckets make dumps of unrelated tables wait for each other, and narrower ones make a dump
	// lock more keys. 128 did well for both in a test with up to 300 TiDB nodes.
	StatsMetaLockBucketWidth = 128
	// statsMetaLockBucketBase puts the bucket keys below all real table IDs, which are positive,
	// so that no bucket key is a real row and all bucket keys are next to each other in one region.
	statsMetaLockBucketBase = -(int64(1) << 50)
)

// LockStatsMetaBuckets locks one key in mysql.stats_meta for each bucket of table IDs in tableIDs.
// Stats delta dumps take these locks before row locks, so dumps of the same tables wait for each
// other with no row locks held and cannot deadlock on rows in different regions.
// Note: Make sure call this function in a pessimistic transaction.
func LockStatsMetaBuckets(ctx context.Context, sctx sessionctx.Context, tableIDs ...int64) error {
	if len(tableIDs) == 0 {
		return nil
	}
	seen := make(map[int64]struct{}, len(tableIDs))
	keys := make([]string, 0, len(tableIDs))
	for _, id := range tableIDs {
		key := statsMetaLockBucketBase - id/StatsMetaLockBucketWidth
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		keys = append(keys, fmt.Sprintf("%d", key))
	}
	_, _, err := statsutil.ExecRowsWithCtx(ctx, sctx, fmt.Sprintf(
		"select table_id from mysql.stats_meta where table_id in (%s) for update", strings.Join(keys, ",")))
	return err
}

// UpdateStatsMeta updates the stats meta for multiple tables.
// It uses the INSERT INTO ... ON DUPLICATE KEY UPDATE syntax to fill the missing records.
// Note: Make sure call this function in a transaction.
func UpdateStatsMeta(
	ctx context.Context,
	sctx sessionctx.Context,
	startTS uint64,
	updates ...*DeltaUpdate,
) (err error) {
	if len(updates) == 0 {
		return nil
	}

	// Separate locked and unlocked updates
	// In most cases, the number of locked tables is small.
	lockedTableIDs := make([]string, 0, 20)
	lockedValues := make([]string, 0, 20)
	// In most cases, the number of unlocked tables is large.
	unlockedTableIDs := make([]string, 0, len(updates))
	unlockedPosValues := make([]string, 0, max(len(updates)/2, 1))
	unlockedNegValues := make([]string, 0, max(len(updates)/2, 1))
	cacheInvalidateIDs := make([]int64, 0, len(updates))

	for _, update := range updates {
		if update.IsLocked {
			lockedTableIDs = append(lockedTableIDs, fmt.Sprintf("%d", update.TableID))
			lockedValues = append(lockedValues, fmt.Sprintf("(%d, %d, %d, %d)",
				startTS, update.TableID, update.Delta.Count, update.Delta.Delta))
		} else {
			unlockedTableIDs = append(unlockedTableIDs, fmt.Sprintf("%d", update.TableID))
			if update.Delta.Delta < 0 {
				unlockedNegValues = append(unlockedNegValues, fmt.Sprintf("(%d, %d, %d, %d)",
					startTS, update.TableID, update.Delta.Count, -update.Delta.Delta))
			} else {
				unlockedPosValues = append(unlockedPosValues, fmt.Sprintf("(%d, %d, %d, %d)",
					startTS, update.TableID, update.Delta.Count, update.Delta.Delta))
			}
			cacheInvalidateIDs = append(cacheInvalidateIDs, update.TableID)
		}
	}

	// Lock the stats_meta and stats_table_locked tables using SELECT FOR UPDATE to prevent write conflicts.
	// This ensures that we acquire the necessary locks before attempting to update the tables, reducing the likelihood
	// of encountering lock conflicts during the update process.
	lockedTableIDsStr := strings.Join(lockedTableIDs, ",")
	if lockedTableIDsStr != "" {
		if err = execAndCloseRecordSet(ctx, sctx, fmt.Sprintf("select * from mysql.stats_table_locked where table_id in (%s) for update", lockedTableIDsStr)); err != nil {
			return err
		}
	}

	unlockedTableIDsStr := strings.Join(unlockedTableIDs, ",")
	if unlockedTableIDsStr != "" {
		if err = execAndCloseRecordSet(ctx, sctx, fmt.Sprintf("select * from mysql.stats_meta where table_id in (%s) for update", unlockedTableIDsStr)); err != nil {
			return err
		}
	}
	// Execute locked updates
	if len(lockedValues) > 0 {
		sql := fmt.Sprintf("insert into mysql.stats_table_locked (version, table_id, modify_count, count) values %s "+
			"on duplicate key update version = values(version), modify_count = modify_count + values(modify_count), "+
			"count = count + values(count)", strings.Join(lockedValues, ","))
		if _, err = statsutil.ExecWithCtx(ctx, sctx, sql); err != nil {
			return err
		}
	}

	// Execute unlocked updates with positive delta
	if len(unlockedPosValues) > 0 {
		sql := fmt.Sprintf("insert into mysql.stats_meta (version, table_id, modify_count, count) values %s "+
			"on duplicate key update version = values(version), modify_count = modify_count + values(modify_count), "+
			"count = count + values(count)", strings.Join(unlockedPosValues, ","))
		if _, err = statsutil.ExecWithCtx(ctx, sctx, sql); err != nil {
			return err
		}
	}

	// Execute unlocked updates with negative delta
	if len(unlockedNegValues) > 0 {
		sql := fmt.Sprintf("insert into mysql.stats_meta (version, table_id, modify_count, count) values %s "+
			"on duplicate key update version = values(version), modify_count = modify_count + values(modify_count), "+
			"count = if(count > values(count), count - values(count), 0)", strings.Join(unlockedNegValues, ","))
		if _, err = statsutil.ExecWithCtx(ctx, sctx, sql); err != nil {
			return err
		}
	}

	return nil
}

// execAndCloseRecordSet executes a statement whose rows are not needed, such as a lock read.
// The statement reaches the slow log and the execution duration metrics only when its RecordSet is closed.
func execAndCloseRecordSet(ctx context.Context, sctx sessionctx.Context, sql string) error {
	rs, err := statsutil.ExecWithCtx(ctx, sctx, sql)
	if err != nil {
		return err
	}
	if rs != nil {
		return rs.Close()
	}
	return nil
}

var changeGlobalStatsTables = []string{
	"stats_meta", "stats_top_n", "stats_fm_sketch", "stats_buckets",
	"stats_histograms", "column_stats_usage",
}

// ChangeGlobalStatsID changes the table ID in global-stats to the new table ID.
func ChangeGlobalStatsID(
	ctx context.Context,
	sctx sessionctx.Context,
	from, to int64,
) error {
	for _, table := range changeGlobalStatsTables {
		_, err := statsutil.ExecWithCtx(
			ctx, sctx,
			"update mysql."+table+" set table_id = %? where table_id = %?",
			to, from,
		)
		if err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}

// UpdateStatsMetaVerAndLastHistUpdateVer updates the version to the newest TS for a table.
func UpdateStatsMetaVerAndLastHistUpdateVer(
	ctx context.Context,
	sctx sessionctx.Context,
	physicalID int64,
) (uint64, error) {
	return updateStatsMetaVersion(ctx, sctx, true, physicalID)
}

// UpdateStatsMetaVer updates the version to the newest TS for the tables.
// It keeps last_stats_histograms_version, so the stats cache does not reload the column and index stats.
func UpdateStatsMetaVer(
	ctx context.Context,
	sctx sessionctx.Context,
	physicalIDs ...int64,
) (uint64, error) {
	return updateStatsMetaVersion(ctx, sctx, false, physicalIDs...)
}

func updateStatsMetaVersion(
	ctx context.Context,
	sctx sessionctx.Context,
	updateHistVersion bool,
	physicalIDs ...int64,
) (uint64, error) {
	startTS, err := statsutil.GetStartTS(sctx)
	if err != nil {
		return 0, errors.Trace(err)
	}
	ids := make([]string, 0, len(physicalIDs))
	for _, id := range physicalIDs {
		ids = append(ids, fmt.Sprintf("%d", id))
	}
	sql := "update mysql.stats_meta set version = %?"
	args := []any{startTS}
	if updateHistVersion {
		sql += ", last_stats_histograms_version = %?"
		args = append(args, startTS)
	}
	sql += fmt.Sprintf(" where table_id in (%s)", strings.Join(ids, ","))
	if _, err = statsutil.ExecWithCtx(ctx, sctx, sql, args...); err != nil {
		return 0, errors.Trace(err)
	}
	return startTS, nil
}
