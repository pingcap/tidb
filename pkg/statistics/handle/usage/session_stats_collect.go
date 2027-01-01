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

package usage

import (
	"cmp"
	"iter"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/metadef"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/session/syssession"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	statslogutil "github.com/pingcap/tidb/pkg/statistics/handle/logutil"
	"github.com/pingcap/tidb/pkg/statistics/handle/storage"
	utilstats "github.com/pingcap/tidb/pkg/statistics/handle/util"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/sqlescape"
	"go.uber.org/zap"
)

var (
	// DumpStatsDeltaRatio is the lower bound of `Modify Count / Table Count` for stats delta to be dumped.
	DumpStatsDeltaRatio = 1 / 10000.0
	// dumpStatsMaxDuration is the max duration since last update.
	dumpStatsMaxDuration = 1 * time.Hour

	// colStatsUsageLastUsedThrottleInterval is the minimum interval to update last_used_at when it already exists (non-NULL).
	// This throttles frequent timestamp-only updates while allowing immediate NULL-to-value transitions.
	colStatsUsageLastUsedThrottleInterval = 12 * time.Hour

	// batchInsertSize is the batch size used by internal SQL to insert values to stats usage table.
	batchInsertSize = 2048
)

// TimeCostRecorderForTest can collect per-batch timings when provided in tests.
type TimeCostRecorderForTest interface {
	Record(duration time.Duration)
}

// needDumpStatsDelta checks whether to dump stats delta.
// 1. If the table doesn't exist or is a mem table or system table, then return false.
// 2. If forceDump is true, then return true.
// 3. If the stats delta haven't been dumped in the past hour, then return true.
// 4. If the table stats is pseudo or empty or `Modify Count / Table Count` exceeds the threshold.
func (s *Tracker) needDumpStatsDelta(snapshotTableInfoGetter *utilstats.SnapshotTableInfoGetter, forceDump bool, id int64, item variable.TableDelta, currentTime time.Time) bool {
	tableItem, ok := snapshotTableInfoGetter.TableItemByID(id)
	if !ok {
		return false
	}
	if metadef.IsMemOrSysDB(tableItem.DBName.L) {
		return false
	}
	if forceDump {
		return true
	}
	intest.Assert(!item.InitTime.IsZero(), "InitTime should be initialized before evaluating dump conditions")
	if currentTime.Sub(item.InitTime) > dumpStatsMaxDuration {
		// Dump the stats to kv at least once per hour to make sure the stats can be updated when there are only few modifications.
		return true
	}
	// use GetNonPseudoPhysicalTableStats to avoid creating pseudo tables and dropping instantly
	statsTable, found := s.tableStats.GetNonPseudoPhysicalTableStats(id)
	if !found || statsTable == nil || statsTable.RealtimeCount == 0 ||
		float64(item.Count)/float64(statsTable.RealtimeCount) > DumpStatsDeltaRatio {
		// Dump the stats when there are many modifications.
		return true
	}
	return false
}

const (
	dumpDeltaBatchSize = 100_000
	tooSlowThreshold   = 20 * time.Second
)

// DumpStatsDeltaToKV sweeps the whole list and updates the global map, then dumps the selected table deltas to KV.
// If forceDump is false, it dumps only eligible table deltas: ones that have not been dumped for a while,
// or whose stats are missing/empty, or whose `Modify Count / Table Count` exceeds the ratio threshold.
// If tableIDs is empty, it dumps every table that held in map to KV.
// If forceDump is true, it first waits until the other running dumps of these tables have finished,
// because the deltas that they took are not in KV before that.
func (s *Tracker) DumpStatsDeltaToKV(forceDump bool, tableIDs ...int64) error {
	defer util.Recover(metrics.LabelStats, "DumpStatsDeltaToKV", nil, false)
	start := time.Now()
	defer func() {
		dur := time.Since(start)
		metrics.StatsDeltaUpdateHistogram.Observe(dur.Seconds())
	}()

	s.sessionStats.SweepSessionStatsList()
	if dur := time.Since(start); dur > tooSlowThreshold {
		statslogutil.StatsSampleLogger().Warn("Sweeping session list is too slow",
			zap.Duration("duration", dur))
	}

	deltaMap := s.sessionStats.takeDeltaForDump(tableIDs, forceDump)
	// Sort table IDs to ensure a consistent dump order to reduce the chance of deadlock.
	tableIDs = slices.Sorted(maps.Keys(deltaMap))
	defer s.sessionStats.finishDump(tableIDs, deltaMap)

	// Dump stats delta in batches.
	for i := 0; i < len(tableIDs); i += dumpDeltaBatchSize {
		end := min(i+dumpDeltaBatchSize, len(tableIDs))

		batchTableIDs := tableIDs[i:end]
		var batchUpdates []*storage.DeltaUpdate
		batchStart := time.Now()
		err := utilstats.CallWithSCtx(s.pool.SPool(), func(sctx sessionctx.Context) error {
			is := sctx.GetLatestInfoSchema().(infoschema.InfoSchema)
			snapshotTableInfoGetter := utilstats.NewSnapshotTableInfoGetter(is)
			batchUpdates = make([]*storage.DeltaUpdate, 0, len(batchTableIDs))
			// Collect all updates in the batch.
			for _, id := range batchTableIDs {
				// NOTE: Ensure InitTime is initialized before evaluating dump conditions.
				item := deltaMap[id]
				if item.InitTime.IsZero() {
					item.InitTime = batchStart
					deltaMap[id] = item
				}
				needDump := s.needDumpStatsDelta(snapshotTableInfoGetter, forceDump, id, item, batchStart)
				if !needDump {
					continue
				}
				batchUpdates = append(batchUpdates, storage.NewDeltaUpdate(id, item, false))
			}
			if time.Since(batchStart) > tooSlowThreshold {
				statslogutil.StatsSampleLogger().Warn("Collecting batch updates is too slow",
					zap.Int("tableCount", len(batchUpdates)),
					zap.Duration("duration", time.Since(batchStart)))
			}

			if len(batchUpdates) == 0 {
				return nil
			}

			// Process all updates in the batch with a single transaction.
			// Note: batchUpdates may be modified in dumpStatsDeltaToKV. (e.g. sorting, updating IsLocked)
			failpoint.InjectCall("beforeDumpStatsDeltaToKV")
			updated, err := s.dumpStatsDeltaToKV(snapshotTableInfoGetter, sctx, batchUpdates)
			if err != nil {
				return errors.Trace(err)
			}
			// Note: Ensure we use the updated slice after dumpStatsDeltaToKV,
			// because dumpStatsDeltaToKV may modify the underlying array of batchUpdates.
			// For example, dumpStatsDeltaToKV may sort the array.
			batchUpdates = updated
			intest.AssertFunc(
				func() bool {
					return slices.IsSortedFunc(batchUpdates, func(i, j *storage.DeltaUpdate) int {
						return cmp.Compare(i.TableID, j.TableID)
					})
				},
				"batchUpdates should be sorted by table ID",
			)

			// Update deltaMap after the batch is successfully dumped.
			for _, update := range batchUpdates {
				delete(deltaMap, update.TableID)
			}

			if time.Since(batchStart) > tooSlowThreshold {
				statslogutil.StatsSampleLogger().Warn("Dumping batch updates is too slow",
					zap.Int("tableCount", len(batchUpdates)),
					zap.Duration("duration", time.Since(batchStart)))
			}

			return nil
		}, utilstats.FlagWrapTxn)
		if err != nil {
			return errors.Trace(err)
		}
		unlockedTableIDs := make([]int64, 0, len(batchUpdates))
		for _, update := range batchUpdates {
			if !update.IsLocked {
				unlockedTableIDs = append(unlockedTableIDs, update.TableID)
			}
		}
		// The batch wrote its start_ts as the version. If it committed too late, the stats cache on other
		// TiDB nodes may have moved past that version, so write a newer one, as handleSlowStatsSaving does.
		if batchDur := time.Since(batchStart); len(unlockedTableIDs) > 0 &&
			storage.IsStatsMetaWriteTooSlow(s.lease.Lease(), batchDur) {
			updateStart := time.Now()
			newVersion, err := s.updateStatsMetaVerForSlowDump(unlockedTableIDs)
			updateDur := time.Since(updateStart)
			if err != nil {
				statslogutil.StatsLogger().Warn("Failed to update stats meta version for slow stats delta dump, "+
					"the stats cache on other TiDB nodes may miss the delta",
					zap.Int("tableCount", len(unlockedTableIDs)),
					zap.Duration("dumpDuration", batchDur),
					zap.Duration("updateVersionDuration", updateDur),
					zap.Error(err))
			} else {
				statslogutil.StatsSampleLogger().Info("Updated stats meta version for slow stats delta dump",
					zap.Int("tableCount", len(unlockedTableIDs)),
					zap.Duration("dumpDuration", batchDur),
					zap.Duration("updateVersionDuration", updateDur),
					zap.Uint64("statsVersion", newVersion))
			}
		}
	}

	return nil
}

// updateStatsMetaVerForSlowDump updates the version of the dumped tables to a newer TS.
func (s *Tracker) updateStatsMetaVerForSlowDump(tableIDs []int64) (statsVersion uint64, err error) {
	err = utilstats.CallWithSCtx(s.pool.SPool(), func(sctx sessionctx.Context) error {
		// It locks the same stats_meta rows as a dump, so it takes the buckets first too.
		if err := storage.LockStatsMetaBuckets(utilstats.StatsCtx, sctx, tableIDs...); err != nil {
			return err
		}
		statsVersion, err = storage.UpdateStatsMetaVer(utilstats.StatsCtx, sctx, tableIDs...)
		return err
	}, utilstats.FlagWrapTxn)
	return statsVersion, errors.Trace(err)
}

// dumpStatsDeltaToKV processes and writes multiple table stats count deltas to KV storage in batches.
// Note: The `batchUpdates` parameter may be modified during the execution of this function.
//
// 1. Handles partitioned tables:
//   - For partitioned tables, the function ensures that the global statistics are updated appropriately
//     in addition to the individual partition statistics.
//
// 2. Stashes lock information:
//   - Records lock information for each table or partition.
func (s *Tracker) dumpStatsDeltaToKV(
	snapshotTableInfoGetter *utilstats.SnapshotTableInfoGetter,
	sctx sessionctx.Context,
	updates []*storage.DeltaUpdate,
) (updated []*storage.DeltaUpdate, err error) {
	if len(updates) == 0 {
		return nil, nil
	}
	beforeLen := len(updates)
	statsVersion, err := utilstats.GetStartTS(sctx)
	if err != nil {
		return nil, errors.Trace(err)
	}

	// Collect all table IDs that need lock checking.
	allTableIDs := make([]int64, 0, len(updates))
	for _, update := range updates {
		// No need to update if the delta is zero.
		if update.Delta.Count == 0 {
			continue
		}
		// Add psychical table ID.
		allTableIDs = append(allTableIDs, update.TableID)
		// Add parent table ID if it's a partition table.
		if tblID, ok := snapshotTableInfoGetter.ParentTableID(update.TableID); ok {
			allTableIDs = append(allTableIDs, tblID)
		}
	}

	// Batch get lock status for all tables.
	lockedTables, err := s.locks.GetLockedTables(allTableIDs...)
	if err != nil {
		return nil, errors.Trace(err)
	}

	// Prepare batch updates
	for _, update := range updates {
		// No need to update if the delta is zero.
		if update.Delta.Count == 0 {
			continue
		}

		tableID, ok := snapshotTableInfoGetter.ParentTableID(update.TableID)
		if ok { // It's a partition table.
			isTableLocked := false
			isPartitionLocked := false

			if _, ok := lockedTables[tableID]; ok {
				isTableLocked = true
			}
			if _, ok := lockedTables[update.TableID]; ok {
				isPartitionLocked = true
			}

			tableOrPartitionLocked := isTableLocked || isPartitionLocked
			update.IsLocked = tableOrPartitionLocked

			// If the partition is locked, we don't need to update the global-stats.
			// We will update its global-stats when the partition is unlocked.
			// 1. If table is locked and partition is locked, we only stash the delta in the partition's lock info.
			//    we will update its global-stats when the partition is unlocked.
			// 2. If table is locked and partition is not locked(new partition after lock), we only stash the delta in the table's lock info.
			//    we will update its global-stats when the table is unlocked. We don't need to specially handle this case.
			//    Because updateStatsMeta will insert a new record if the record doesn't exist.
			// 3. If table is not locked and partition is locked, we only stash the delta in the partition's lock info.
			//    we will update its global-stats when the partition is unlocked.
			// 4. If table is not locked and partition is not locked, we update the global-stats.
			// To sum up, we only need to update the global-stats when the table and the partition are not locked.
			if !isTableLocked && !isPartitionLocked {
				updates = append(updates, storage.NewDeltaUpdate(tableID, update.Delta, isTableLocked))
			}
		} else {
			isTableLocked := false
			if _, ok := lockedTables[update.TableID]; ok {
				isTableLocked = true
			}
			update.IsLocked = isTableLocked
		}
	}
	intest.Assert(len(updates) >= beforeLen, "updates can only be appended")
	if len(updates) > beforeLen {
		// Resort updates after appending new updates.
		slices.SortFunc(updates, func(i, j *storage.DeltaUpdate) int {
			return cmp.Compare(i.TableID, j.TableID)
		})
	}

	// Lock the table ID buckets before UpdateStatsMeta locks any row, so dumps of the same tables wait
	// for each other with no row lock held and cannot deadlock on rows. See LockStatsMetaBuckets.
	tableIDs := make([]int64, 0, len(updates))
	for _, update := range updates {
		tableIDs = append(tableIDs, update.TableID)
	}
	if err = storage.LockStatsMetaBuckets(utilstats.StatsCtx, sctx, tableIDs...); err != nil {
		return nil, errors.Trace(err)
	}

	// Batch update stats meta.
	if err = storage.UpdateStatsMeta(utilstats.StatsCtx, sctx, statsVersion, updates...); err != nil {
		return nil, errors.Trace(err)
	}

	// Because we may sort the updates, we need to return the updated slice.
	// Otherwise the caller may use the original slice and get wrong results.
	return updates, nil
}

// DumpColStatsUsageToKV sweeps the whole list, updates the column stats usage map and dumps it to KV.
func (s *Tracker) DumpColStatsUsageToKV() error {
	defer util.Recover(metrics.LabelStats, "DumpColStatsUsageToKV", nil, false)
	start := time.Now()
	defer func() {
		dur := time.Since(start)
		metrics.StatsUsageUpdateHistogram.Observe(dur.Seconds())
	}()
	s.sessionStats.SweepSessionStatsList()
	colMap := s.sessionStats.SessionStatsUsage().GetUsageAndReset()
	defer func() {
		s.sessionStats.SessionStatsUsage().Merge(colMap)
	}()
	pairs := make([]ColStatsUsageEntry, 0, len(colMap))
	for id, t := range colMap {
		pairs = append(pairs, ColStatsUsageEntry{TableID: id.TableID, ColumnID: id.ID, LastUsedAt: t.UTC().Format(types.TimeFormat)})
	}
	if err := DumpColStatsUsageEntries(s.pool.SPool(), pairs, nil); err != nil {
		return errors.Trace(err)
	}
	for id := range colMap {
		delete(colMap, id)
	}
	return nil
}

// DumpColStatsUsageEntries batches and executes the insert/update for column_stats_usage.
func DumpColStatsUsageEntries(pool syssession.Pool, entries []ColStatsUsageEntry, rec TimeCostRecorderForTest) error {
	if len(entries) == 0 {
		return nil
	}
	// sort entries to ensure consistent order and reduce deadlock chance
	slices.SortFunc(entries, func(a, b ColStatsUsageEntry) int {
		if a.TableID == b.TableID {
			return cmp.Compare(a.ColumnID, b.ColumnID)
		}
		return cmp.Compare(a.TableID, b.TableID)
	})
	for i := 0; i < len(entries); i += batchInsertSize {
		end := min(i+batchInsertSize, len(entries))
		batch := entries[i:end]
		if err := utilstats.CallWithSCtx(pool, func(sctx sessionctx.Context) error {
			// build simple INSERT ... VALUES with threshold gating in ON DUPLICATE KEY UPDATE
			thresholdMinutes := int(colStatsUsageLastUsedThrottleInterval / time.Minute)
			sql := new(strings.Builder)
			sqlescape.MustFormatSQL(sql, "INSERT INTO mysql.column_stats_usage (table_id, column_id, last_used_at) VALUES ")
			for j := range batch {
				// Since we will use some session from session pool to execute the insert statement, we pass in UTC time here and covert it
				// to the session's time zone when executing the insert statement. In this way we can make the stored time right.
				sqlescape.MustFormatSQL(sql, "(%?, %?, CONVERT_TZ(%?, '+00:00', @@TIME_ZONE))", batch[j].TableID, batch[j].ColumnID, batch[j].LastUsedAt)
				if j < len(batch)-1 {
					sqlescape.MustFormatSQL(sql, ",")
				}
			}
			sqlescape.MustFormatSQL(sql, " ON DUPLICATE KEY UPDATE last_used_at = CASE WHEN last_used_at IS NULL OR TIMESTAMPDIFF(MINUTE, last_used_at, VALUES(last_used_at)) >= %? THEN VALUES(last_used_at) ELSE last_used_at END", thresholdMinutes)
			start := time.Now()
			if _, _, err := utilstats.ExecRows(sctx, sql.String()); err != nil {
				return err
			}
			dur := time.Since(start)
			statslogutil.StatsSampleLogger().Debug("column_stats_usage: upsert batch done",
				zap.Int("batchSize", len(batch)),
				zap.Duration("duration", dur))
			if rec != nil {
				rec.Record(dur)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

// ColStatsUsageEntry represents one (table_id, column_id, last_used_at) item to persist.
type ColStatsUsageEntry struct {
	LastUsedAt string
	TableID    int64
	ColumnID   int64
}

// ResetSessionStatsList resets the sessions stats list.
func (s *Tracker) ResetSessionStatsList() {
	s.sessionStats.ResetSessionStatsList()
}

// NewSessionStatsItem allocates a stats collector for a session.
func (s *Tracker) NewSessionStatsItem() *SessionStatsItem {
	return s.sessionStats.NewSessionStatsItem()
}

func merge(s *SessionStatsItem, deltaMap *TableDeltaMap, colMap *StatsUsage) {
	deltaMap.Merge(s.mapper.GetDeltaAndReset())
	colMap.Merge(s.statsUsage.GetUsageAndReset())
}

// SessionStatsItem is a list item that holds the delta mapper. If you want to write or read mapper, you must lock it.
type SessionStatsItem struct {
	mapper     *TableDeltaMap
	statsUsage *StatsUsage
	next       *SessionStatsItem
	sync.Mutex

	// deleted is set to true when a session is closed. Every time we sweep the list, we will remove the useless collector.
	deleted bool
}

// Delete only sets the deleted flag true, it will be deleted from list when DumpStatsDeltaToKV is called.
func (s *SessionStatsItem) Delete() {
	s.Lock()
	defer s.Unlock()
	s.deleted = true
}

// Update will updates the delta and count for one table id.
func (s *SessionStatsItem) Update(id int64, delta int64, count int64) {
	s.Lock()
	defer s.Unlock()
	s.mapper.Update(id, delta, count)
}

// ClearForTest clears the mapper for test.
func (s *SessionStatsItem) ClearForTest() {
	s.Lock()
	defer s.Unlock()
	s.mapper = NewTableDeltaMap()
	s.statsUsage = NewStatsUsage()
	s.next = nil
	s.deleted = false
}

// UpdateColStatsUsage updates the last time when the column stats are used(needed).
func (s *SessionStatsItem) UpdateColStatsUsage(colItems iter.Seq[model.TableItemID], updateTime time.Time) {
	s.Lock()
	defer s.Unlock()
	s.statsUsage.MergeRawData(colItems, updateTime)
}

// SessionStatsList is a list of SessionStatsItem, which is used to collect stats usage and table delta information from sessions.
// TODO: merge SessionIndexUsage into this list.
/*
                            [session1]                [session2]                        [sessionN]
                                |                         |                                 |
                            update into              update into                       update into
                                |                         |                                 |
                                v                         v                                 v
[StatsList.Head] --> [session1.StatsItem] --> [session2.StatsItem] --> ... --> [sessionN.StatsItem]
                                |                         |                                 |
                                +-------------------------+---------------------------------+
                                                          |
                                        collect and dump into storage periodically
                                                          |
                                                          v
                                                      [storage]
*/
type SessionStatsList struct {
	// tableDelta contains all the delta map from collectors when we dump them to KV.
	tableDelta *TableDeltaMap

	// dumping holds the tables whose deltas a running dump has taken from tableDelta. Another dump
	// cannot see these deltas, so it must not report them as written. The lock of tableDelta protects it.
	dumping map[int64]struct{}
	// dumpFinished wakes up the dumps that wait for tables in dumping.
	dumpFinished *sync.Cond

	// statsUsage contains all the column stats usage information from collectors when we dump them to KV.
	statsUsage *StatsUsage

	// listHead contains all the stats collector required by session.
	listHead *SessionStatsItem
}

// NewSessionStatsList initializes a new SessionStatsList.
func NewSessionStatsList() *SessionStatsList {
	tableDelta := NewTableDeltaMap()
	return &SessionStatsList{
		tableDelta:   tableDelta,
		dumping:      make(map[int64]struct{}),
		dumpFinished: sync.NewCond(&tableDelta.lock),
		statsUsage:   NewStatsUsage(),
		listHead: &SessionStatsItem{
			mapper:     NewTableDeltaMap(),
			statsUsage: NewStatsUsage(),
		},
	}
}

// NewSessionStatsItem allocates a stats collector for a session.
func (sl *SessionStatsList) NewSessionStatsItem() *SessionStatsItem {
	sl.listHead.Lock()
	defer sl.listHead.Unlock()
	newCollector := &SessionStatsItem{
		mapper:     NewTableDeltaMap(),
		next:       sl.listHead.next,
		statsUsage: NewStatsUsage(),
	}
	sl.listHead.next = newCollector
	return newCollector
}

// SweepSessionStatsList will loop over the list, merge each session's local stats into handle
// and remove closed session's collector.
func (sl *SessionStatsList) SweepSessionStatsList() {
	deltaMap := NewTableDeltaMap()
	colMap := NewStatsUsage()
	prev := sl.listHead
	prev.Lock()
	for curr := prev.next; curr != nil; curr = curr.next {
		curr.Lock()
		// Merge the session stats into deltaMap respectively.
		merge(curr, deltaMap, colMap)
		if curr.deleted {
			prev.next = curr.next
			// Since the session is already closed, we can safely unlock it here.
			curr.Unlock()
		} else {
			// Unlock the previous lock, so we only holds at most two session's lock at the same time.
			prev.Unlock()
			prev = curr
		}
	}
	// Merge before the last unlock. Then a later sweep, which follows this one through the list,
	// cannot end before these changes are in tableDelta, and its dump cannot miss them.
	sl.tableDelta.Merge(deltaMap.GetDeltaAndReset())
	sl.statsUsage.Merge(colMap.GetUsageAndReset())
	prev.Unlock()
}

// takeDeltaForDump takes the deltas of tableIDs out of tableDelta, or of all tables if tableIDs is empty.
// If another running dump holds one of these tables, it waits for that dump if wait is true, and leaves
// the table out if not. The caller must call finishDump for the taken tables.
func (sl *SessionStatsList) takeDeltaForDump(tableIDs []int64, wait bool) map[int64]variable.TableDelta {
	pending := sl.tableDelta
	pending.lock.Lock()
	defer pending.lock.Unlock()
	isHeld := func(id int64) bool {
		_, ok := sl.dumping[id]
		return ok
	}
	for wait && (slices.ContainsFunc(tableIDs, isHeld) || (len(tableIDs) == 0 && len(sl.dumping) > 0)) {
		sl.dumpFinished.Wait()
	}

	if len(tableIDs) == 0 {
		tableIDs = slices.Collect(maps.Keys(pending.delta))
	}
	taken := make(map[int64]variable.TableDelta, len(tableIDs))
	for _, id := range tableIDs {
		if item, ok := pending.delta[id]; ok && !isHeld(id) {
			taken[id] = item
			delete(pending.delta, id)
			sl.dumping[id] = struct{}{}
		}
	}
	return taken
}

// finishDump puts the deltas that the dump of tableIDs did not write back into tableDelta,
// and lets other dumps take these tables again.
func (sl *SessionStatsList) finishDump(tableIDs []int64, notDumped map[int64]variable.TableDelta) {
	sl.tableDelta.Merge(notDumped)
	sl.tableDelta.lock.Lock()
	defer sl.tableDelta.lock.Unlock()
	for _, id := range tableIDs {
		delete(sl.dumping, id)
	}
	sl.dumpFinished.Broadcast()
}

// SessionStatsUsage returns the current *StatsUsage.
func (sl *SessionStatsList) SessionStatsUsage() *StatsUsage {
	return sl.statsUsage
}

// ResetSessionStatsList resets this list.
func (sl *SessionStatsList) ResetSessionStatsList() {
	sl.listHead.ClearForTest()
	sl.tableDelta.Reset()
	sl.statsUsage.Reset()
}

// TableDeltaMap is used to collect tables' change information.
// All methods of it are thread-safe.
type TableDeltaMap struct {
	delta map[int64]variable.TableDelta // map[tableID]delta
	lock  sync.Mutex
}

// NewTableDeltaMap creates a new TableDeltaMap.
func NewTableDeltaMap() *TableDeltaMap {
	return &TableDeltaMap{
		delta: make(map[int64]variable.TableDelta),
	}
}

// Reset resets the TableDeltaMap.
func (m *TableDeltaMap) Reset() {
	m.lock.Lock()
	defer m.lock.Unlock()
	m.delta = make(map[int64]variable.TableDelta)
}

// GetDeltaAndReset gets the delta and resets the TableDeltaMap.
func (m *TableDeltaMap) GetDeltaAndReset() map[int64]variable.TableDelta {
	m.lock.Lock()
	defer m.lock.Unlock()
	ret := m.delta
	m.delta = make(map[int64]variable.TableDelta)
	return ret
}

// Update updates the delta of the table.
func (m *TableDeltaMap) Update(id int64, delta int64, count int64) {
	intest.Assert(id > 0, "table ID should be greater than 0")
	m.lock.Lock()
	defer m.lock.Unlock()
	item := m.delta[id]
	item.Delta += delta
	item.Count += count
	m.delta[id] = item
}

// Merge merges the deltaMap into the TableDeltaMap.
func (m *TableDeltaMap) Merge(deltaMap map[int64]variable.TableDelta) {
	if len(deltaMap) == 0 {
		return
	}
	m.lock.Lock()
	defer m.lock.Unlock()
	for id, incoming := range deltaMap {
		item := m.delta[id]
		item.MergeFrom(incoming)
		m.delta[id] = item
	}
}

// StatsUsage maps (tableID, columnID) to the last time when the column stats are used(needed).
// All methods of it are thread-safe.
type StatsUsage struct {
	usage map[model.TableItemID]time.Time
	lock  sync.RWMutex
}

// NewStatsUsage creates a new StatsUsage.
func NewStatsUsage() *StatsUsage {
	return &StatsUsage{
		usage: make(map[model.TableItemID]time.Time),
	}
}

// Reset resets the StatsUsage.
func (m *StatsUsage) Reset() {
	m.lock.Lock()
	defer m.lock.Unlock()
	m.usage = make(map[model.TableItemID]time.Time)
}

// GetUsageAndReset gets the usage and resets the StatsUsage.
func (m *StatsUsage) GetUsageAndReset() map[model.TableItemID]time.Time {
	m.lock.Lock()
	defer m.lock.Unlock()
	ret := m.usage
	m.usage = make(map[model.TableItemID]time.Time)
	return ret
}

// Merge merges the usageMap into the StatsUsage.
func (m *StatsUsage) Merge(other map[model.TableItemID]time.Time) {
	if len(other) == 0 {
		return
	}
	m.lock.Lock()
	defer m.lock.Unlock()
	for id, t := range other {
		if mt, ok := m.usage[id]; !ok || mt.Before(t) {
			m.usage[id] = t
		}
	}
}

// MergeRawData merges the new data passed by iterator.
func (m *StatsUsage) MergeRawData(raw iter.Seq[model.TableItemID], updateTime time.Time) {
	m.lock.Lock()
	defer m.lock.Unlock()
	for item := range raw {
		// TODO: Remove this assertion once it has been confirmed to operate correctly over a period of time.
		intest.Assert(!item.IsIndex, "predicate column should only be table column")
		if mt, ok := m.usage[item]; !ok || mt.Before(updateTime) {
			m.usage[item] = updateTime
		}
	}
}
