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

package executor

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"slices"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/distsql"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	plannerutil "github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/logutil/consistency"
	"github.com/pingcap/tidb/pkg/util/ranger"
	"github.com/pingcap/tidb/pkg/util/timeutil"
	"github.com/pingcap/tipb/go-tipb"
	"go.uber.org/zap"
)

type mvCheckBucket struct {
	xorLo uint64
	xorHi uint64
	count int64
}

func (b *mvCheckBucket) add(lo, hi uint64) {
	b.xorLo ^= lo
	b.xorHi ^= hi
	b.count++
}

type mvHandleEntries struct {
	handle  kv.Handle
	entries map[string][]types.Datum
}

type mvEntryCallback func(handle kv.Handle, handleHash uint64, idxKey []byte, idxVals []types.Datum) error

type mvCheckTarget struct {
	// phyTables holds the physical table(s) to scan on the table side.
	// For non-partitioned tables or local partition indexes, len == 1.
	// For global indexes on partitioned tables, it holds all partitions.
	phyTables []table.PhysicalTable
	// indexPhyID is the physical table ID used by the index scan.
	indexPhyID int64
	// idx is the table.Index instance used to generate canonical index keys.
	idx table.Index
}

// mvIndexEntryHash computes a non-linear 128-bit digest of (idxKey, handle[, phyID])
// so that XOR aggregation cannot suffer algebraic cancellation (e.g. swapped index entries
// between two rows that CRC64 would cancel out due to GF(2) linearity).
func mvIndexEntryHash(key, handleEncoded []byte, phyID int64, isGlobal bool) (uint64, uint64) {
	need := 4 + len(key) + 4 + len(handleEncoded)
	if isGlobal {
		need += 8
	}
	var stackBuf [256]byte
	var buf []byte
	if need <= len(stackBuf) {
		buf = stackBuf[:0]
	} else {
		buf = make([]byte, 0, need)
	}
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(key)))
	buf = append(buf, key...)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(handleEncoded)))
	buf = append(buf, handleEncoded...)
	if isGlobal {
		buf = binary.BigEndian.AppendUint64(buf, uint64(phyID))
	}
	sum := sha256.Sum256(buf)
	return binary.LittleEndian.Uint64(sum[0:8]), binary.LittleEndian.Uint64(sum[8:16])
}

func mvIndexHandleHash(handleEncoded []byte, phyID int64, isGlobal bool) uint64 {
	need := len(handleEncoded)
	if isGlobal {
		need += 8
	}
	var stackBuf [128]byte
	var buf []byte
	if need <= len(stackBuf) {
		buf = stackBuf[:0]
	} else {
		buf = make([]byte, 0, need)
	}
	buf = append(buf, handleEncoded...)
	if isGlobal {
		buf = binary.BigEndian.AppendUint64(buf, uint64(phyID))
	}
	sum := sha256.Sum256(buf)
	return binary.LittleEndian.Uint64(sum[0:8])
}

func findTableIndexByID(t table.Table, idxID int64) table.Index {
	for _, idx := range t.Indices() {
		if idx.Meta().ID == idxID {
			return idx
		}
	}
	return nil
}

// checkMVIndex verifies consistency of a multi-valued index using native Go streaming
// scans with O(1) memory for the global quick pass and fixed-size bucket arrays for
// localization, avoiding SQL HashAgg and disk spill on large tables.
func (w *checkIndexWorker) checkMVIndex(ctx context.Context, se sessionctx.Context, idxInfo *model.IndexInfo) error {
	startTS := se.GetSessionVars().SnapshotTS
	if startTS == 0 {
		if _, err := se.GetSQLExecutor().ExecuteInternal(ctx, "begin"); err != nil {
			return err
		}
		txn, err := se.Txn(true)
		if err != nil {
			return err
		}
		startTS = txn.StartTS()
	}

	targets, err := w.buildMVCheckTargets(idxInfo)
	if err != nil {
		return err
	}

	for _, target := range targets {
		if err := w.checkMVIndexTarget(ctx, se, idxInfo, target, startTS); err != nil {
			return err
		}
	}
	return nil
}

func (w *checkIndexWorker) buildMVCheckTargets(idxInfo *model.IndexInfo) ([]mvCheckTarget, error) {
	tblMeta := w.table.Meta()
	pi := tblMeta.GetPartitionInfo()
	if pi == nil {
		idx := findTableIndexByID(w.table, idxInfo.ID)
		if idx == nil {
			var err error
			idx, err = tables.NewIndex(tblMeta.ID, tblMeta, idxInfo)
			if err != nil {
				return nil, err
			}
		}
		return []mvCheckTarget{{
			phyTables:  []table.PhysicalTable{w.table.(table.PhysicalTable)},
			indexPhyID: tblMeta.ID,
			idx:        idx,
		}}, nil
	}

	pt := w.table.(table.PartitionedTable)
	if idxInfo.Global {
		idx := findTableIndexByID(w.table, idxInfo.ID)
		if idx == nil {
			var err error
			idx, err = tables.NewIndex(tblMeta.ID, tblMeta, idxInfo)
			if err != nil {
				return nil, err
			}
		}
		phyTables := make([]table.PhysicalTable, 0, len(pi.Definitions))
		for _, def := range pi.Definitions {
			phyTables = append(phyTables, pt.GetPartition(def.ID))
		}
		return []mvCheckTarget{{
			phyTables:  phyTables,
			indexPhyID: tblMeta.ID,
			idx:        idx,
		}}, nil
	}

	targets := make([]mvCheckTarget, 0, len(pi.Definitions))
	for _, def := range pi.Definitions {
		part := pt.GetPartition(def.ID)
		idx := findTableIndexByID(part, idxInfo.ID)
		if idx == nil {
			var err error
			idx, err = tables.NewIndex(def.ID, tblMeta, idxInfo)
			if err != nil {
				return nil, err
			}
		}
		targets = append(targets, mvCheckTarget{
			phyTables:  []table.PhysicalTable{part},
			indexPhyID: def.ID,
			idx:        idx,
		})
	}
	return targets, nil
}

func (w *checkIndexWorker) checkMVIndexTarget(
	ctx context.Context,
	se sessionctx.Context,
	idxInfo *model.IndexInfo,
	target mvCheckTarget,
	startTS uint64,
) error {
	// Phase 1: Global quick pass with O(1) memory.
	var tblGlobal, idxGlobal mvCheckBucket
	if err := w.scanMVTableSide(ctx, se, idxInfo, target, startTS, false, func(handle kv.Handle, _ uint64, idxKey []byte, _ []types.Datum) error {
		phyID := handlePhysicalID(handle, target.indexPhyID)
		lo, hi := mvIndexEntryHash(idxKey, handle.Encoded(), phyID, idxInfo.Global)
		tblGlobal.add(lo, hi)
		return nil
	}); err != nil {
		return err
	}
	if err := w.scanMVIndexSide(ctx, se, idxInfo, target, startTS, false, func(handle kv.Handle, _ uint64, idxKey []byte, _ []types.Datum) error {
		phyID := handlePhysicalID(handle, target.indexPhyID)
		lo, hi := mvIndexEntryHash(idxKey, handle.Encoded(), phyID, idxInfo.Global)
		idxGlobal.add(lo, hi)
		return nil
	}); err != nil {
		return err
	}

	match := tblGlobal == idxGlobal
	failpoint.Inject("forceAdminCheckBucketed", func() {
		match = false
	})
	if match {
		return nil
	}

	failpoint.Inject("mockFastCheckTableBucketedCalled", func() {
		failpoint.Return(errors.New("mock fast check table bucketed called"))
	})

	// Phase 2: Fixed-size bucketed localization (O(bucketSize) memory, zero spill).
	bucketSize := uint64(max(CheckTableFastBucketSize.Load(), 2))
	const (
		lookupCheckThreshold = int64(100)
		maxTimes             = 10
	)

	var (
		offset       uint64
		mod          uint64 = 1
		entriesToChk int64
		meetError    bool
		checkOnce    bool
		times        int
		tableBuckets = make([]mvCheckBucket, bucketSize)
		indexBuckets = make([]mvCheckBucket, bucketSize)
		tblMeta      = w.table.Meta()
	)

	for (entriesToChk > lookupCheckThreshold || !checkOnce) && mod <= math.MaxUint64/bucketSize {
		times++
		if times > maxTimes {
			logutil.BgLogger().Warn("compare mv-index checksum by bucket reaches time limit",
				zap.String("table", tblMeta.Name.String()),
				zap.String("index", idxInfo.Name.String()),
				zap.Int("times", times))
			break
		}
		checkOnce = true
		clear(tableBuckets)
		clear(indexBuckets)

		curOffset := offset
		curMod := mod

		if err := w.scanMVTableSide(ctx, se, idxInfo, target, startTS, false, func(handle kv.Handle, handleHash uint64, idxKey []byte, _ []types.Datum) error {
			if curMod > 1 && handleHash%curMod != curOffset {
				return nil
			}
			bkt := (handleHash / curMod) % bucketSize
			phyID := handlePhysicalID(handle, target.indexPhyID)
			lo, hi := mvIndexEntryHash(idxKey, handle.Encoded(), phyID, idxInfo.Global)
			tableBuckets[bkt].add(lo, hi)
			return nil
		}); err != nil {
			return err
		}
		if err := w.scanMVIndexSide(ctx, se, idxInfo, target, startTS, false, func(handle kv.Handle, handleHash uint64, idxKey []byte, _ []types.Datum) error {
			if curMod > 1 && handleHash%curMod != curOffset {
				return nil
			}
			bkt := (handleHash / curMod) % bucketSize
			phyID := handlePhysicalID(handle, target.indexPhyID)
			lo, hi := mvIndexEntryHash(idxKey, handle.Encoded(), phyID, idxInfo.Global)
			indexBuckets[bkt].add(lo, hi)
			return nil
		}); err != nil {
			return err
		}

		meetError = false
		for bkt := range bucketSize {
			if tableBuckets[bkt] != indexBuckets[bkt] {
				// Both offset and mod are updated together while mod <= MaxUint64/bucketSize,
				// preserving the invariant 0 <= offset < mod across every exit path.
				offset += bkt * mod
				mod *= bucketSize
				entriesToChk = max(tableBuckets[bkt].count, indexBuckets[bkt].count)
				meetError = true
				break
			}
		}
		if !meetError {
			break
		}
	}

	if !meetError {
		return nil
	}

	// Phase 3: Detail row comparison for the narrowed handle bucket (in-memory Go diff).
	tableEntries := make(map[string]*mvHandleEntries)
	indexEntries := make(map[string]*mvHandleEntries)

	if err := w.scanMVTableSide(ctx, se, idxInfo, target, startTS, true, func(handle kv.Handle, handleHash uint64, idxKey []byte, idxVals []types.Datum) error {
		if mod > 1 && handleHash%mod != offset {
			return nil
		}
		recordMVEntry(tableEntries, handle, idxKey, idxVals)
		return nil
	}); err != nil {
		return err
	}
	if err := w.scanMVIndexSide(ctx, se, idxInfo, target, startTS, true, func(handle kv.Handle, handleHash uint64, idxKey []byte, idxVals []types.Datum) error {
		if mod > 1 && handleHash%mod != offset {
			return nil
		}
		recordMVEntry(indexEntries, handle, idxKey, idxVals)
		return nil
	}); err != nil {
		return err
	}

	return w.reportMVInconsistency(ctx, idxInfo, target, tableEntries, indexEntries)
}

func handlePhysicalID(h kv.Handle, defaultPhyID int64) int64 {
	if ph, ok := h.(kv.PartitionHandle); ok {
		return ph.PartitionID
	}
	return defaultPhyID
}

func mvHandleMapKey(h kv.Handle) string {
	if ph, ok := h.(kv.PartitionHandle); ok {
		buf := make([]byte, 8+len(ph.Encoded()))
		binary.BigEndian.PutUint64(buf[:8], uint64(ph.PartitionID))
		copy(buf[8:], ph.Encoded())
		return string(buf)
	}
	return string(h.Encoded())
}

func recordMVEntry(m map[string]*mvHandleEntries, handle kv.Handle, idxKey []byte, idxVals []types.Datum) {
	hk := mvHandleMapKey(handle)
	he, ok := m[hk]
	if !ok {
		he = &mvHandleEntries{
			handle:  handle,
			entries: make(map[string][]types.Datum),
		}
		m[hk] = he
	}
	valsCopy := make([]types.Datum, len(idxVals))
	for i := range idxVals {
		idxVals[i].Copy(&valsCopy[i])
	}
	he.entries[string(idxKey)] = valsCopy
}

func (w *checkIndexWorker) reportMVInconsistency(
	ctx context.Context,
	idxInfo *model.IndexInfo,
	target mvCheckTarget,
	tableEntries, indexEntries map[string]*mvHandleEntries,
) error {
	allKeys := make([]string, 0, len(tableEntries)+len(indexEntries))
	seen := make(map[string]struct{}, len(tableEntries)+len(indexEntries))
	for k := range tableEntries {
		seen[k] = struct{}{}
		allKeys = append(allKeys, k)
	}
	for k := range indexEntries {
		if _, ok := seen[k]; !ok {
			allKeys = append(allKeys, k)
		}
	}

	getHandle := func(k string) kv.Handle {
		if he, ok := tableEntries[k]; ok {
			return he.handle
		}
		return indexEntries[k].handle
	}
	slices.SortFunc(allKeys, func(a, b string) int {
		return getHandle(a).Compare(getHandle(b))
	})

	sc := w.sctx.GetSessionVars().StmtCtx
	ir := &consistency.Reporter{
		HandleEncode: func(handle kv.Handle) kv.Key {
			phyID := handlePhysicalID(handle, target.indexPhyID)
			return tablecodec.EncodeRowKeyWithHandle(phyID, handle)
		},
		IndexEncode: func(idxRow *consistency.RecordData) kv.Key {
			k, _, err := target.idx.GenIndexKey(sc.ErrCtx(), sc.TimeZone(), idxRow.Values, idxRow.Handle, nil)
			if err != nil {
				return nil
			}
			return k
		},
		Tbl:             w.table.Meta(),
		Idx:             idxInfo,
		EnableRedactLog: w.sctx.GetSessionVars().EnableRedactLog,
		Storage:         w.sctx.GetStore(),
	}

	for _, hk := range allKeys {
		tblHe := tableEntries[hk]
		idxHe := indexEntries[hk]

		if tblHe == nil {
			// Handle exists only in index.
			idxKey := firstSortedKey(idxHe.entries)
			idxRec := &consistency.RecordData{Handle: idxHe.handle, Values: idxHe.entries[idxKey]}
			return ir.ReportAdminCheckInconsistent(ctx, idxHe.handle, idxRec, nil)
		}
		if idxHe == nil {
			// Handle exists only in table.
			tblKey := firstSortedKey(tblHe.entries)
			tblRec := &consistency.RecordData{Handle: tblHe.handle, Values: tblHe.entries[tblKey]}
			return ir.ReportAdminCheckInconsistent(ctx, tblHe.handle, nil, tblRec)
		}

		// Compare entry key sets for this handle.
		var missingKey string
		for k := range tblHe.entries {
			if _, ok := idxHe.entries[k]; !ok {
				if missingKey == "" || k < missingKey {
					missingKey = k
				}
			}
		}
		var extraKey string
		for k := range idxHe.entries {
			if _, ok := tblHe.entries[k]; !ok {
				if extraKey == "" || k < extraKey {
					extraKey = k
				}
			}
		}
		if missingKey != "" || extraKey != "" {
			var tblRec, idxRec *consistency.RecordData
			if missingKey != "" {
				tblRec = &consistency.RecordData{Handle: tblHe.handle, Values: tblHe.entries[missingKey]}
			}
			if extraKey != "" {
				idxRec = &consistency.RecordData{Handle: idxHe.handle, Values: idxHe.entries[extraKey]}
			}
			return ir.ReportAdminCheckInconsistent(ctx, tblHe.handle, idxRec, tblRec)
		}
	}
	return errors.Errorf("admin check detected checksum mismatch in table %s index %s, but found no inconsistent rows in narrowed bucket",
		w.table.Meta().Name.String(), idxInfo.Name.String())
}

func firstSortedKey(m map[string][]types.Datum) string {
	var first string
	for k := range m {
		if first == "" || k < first {
			first = k
		}
	}
	return first
}

func (w *checkIndexWorker) scanMVTableSide(
	ctx context.Context,
	se sessionctx.Context,
	idxInfo *model.IndexInfo,
	target mvCheckTarget,
	startTS uint64,
	needEntryVals bool,
	cb mvEntryCallback,
) error {
	tblMeta := w.table.Meta()
	plan := buildMVTableScanPlan(tblMeta, idxInfo)

	exprCols, _, err := expression.ColumnInfos2ColumnsAndNames(
		se.GetExprCtx(), ast.NewCIStr(w.e.dbName), tblMeta.Name, tblMeta.Columns, tblMeta,
	)
	if err != nil {
		return err
	}
	allVirtualIdx, allVirtualRetTypes := buildVirtualColumnInfo(expression.NewSchema(exprCols...), tblMeta.Columns)
	virtualColIndex := make([]int, 0, len(allVirtualIdx))
	virtualRetTypes := make([]*types.FieldType, 0, len(allVirtualRetTypes))
	for i, colIdx := range allVirtualIdx {
		if plan.neededCols[colIdx] {
			virtualColIndex = append(virtualColIndex, colIdx)
			virtualRetTypes = append(virtualRetTypes, allVirtualRetTypes[i])
		}
	}

	sc := se.GetSessionVars().StmtCtx
	initCap := se.GetSessionVars().InitChunkSize
	maxCap := se.GetSessionVars().MaxChunkSize
	scanChk := chunk.New(plan.scanFieldTypes, initCap, maxCap)
	fullChk := chunk.New(plan.fullFieldTypes, 0, 0)
	var dummyCol0 *chunk.Column
	if !plan.col0InScan {
		dummyCol0 = chunk.NewColumn(types.NewFieldType(mysql.TypeLonglong), maxCap)
	}
	idxVals := make([]types.Datum, len(idxInfo.Columns))
	rowSeenKeys := make(map[string]struct{})
	var keyBuf []byte

	var ranges []*ranger.Range
	if tblMeta.IsCommonHandle {
		ranges = ranger.FullNotNullRange()
	} else {
		ranges = ranger.FullIntRange(false)
	}

	for _, phyTbl := range target.phyTables {
		phyID := phyTbl.GetPhysicalID()
		dagReq, err := buildMVTableScanDAGPB(se, tblMeta, phyID, plan.scanCols)
		if err != nil {
			return err
		}

		var builder distsql.RequestBuilder
		kvReq, err := builder.
			SetHandleRanges(se.GetDistSQLCtx(), phyID, tblMeta.IsCommonHandle, ranges).
			SetDAGRequest(dagReq).
			SetStartTS(startTS).
			SetKeepOrder(false).
			SetConcurrency(se.GetSessionVars().DistSQLScanConcurrency()).
			SetFromSessionVars(se.GetDistSQLCtx()).
			SetFromInfoSchema(se.GetInfoSchema()).
			SetConnIDAndConnAlias(se.GetSessionVars().ConnectionID, se.GetSessionVars().SessionAlias).
			Build()
		if err != nil {
			return err
		}

		result, err := distsql.Select(ctx, se.GetDistSQLCtx(), kvReq, plan.scanFieldTypes)
		if err != nil {
			return err
		}

		scanErr := func() error {
			defer terror.Call(result.Close)
			for {
				if err := result.Next(ctx, scanChk); err != nil {
					return err
				}
				numRows := scanChk.NumRows()
				if numRows == 0 {
					return nil
				}
				if dummyCol0 != nil {
					dummyCol0.ResizeInt64(numRows, true)
					fullChk.SetCol(0, dummyCol0)
				}
				for scanIdx, origOffset := range plan.scanOrigOffsets {
					fullChk.SetCol(origOffset, scanChk.Column(scanIdx))
				}
				if err := table.FillVirtualColumnValue(virtualRetTypes, virtualColIndex, exprCols, tblMeta.Columns, se.GetExprCtx(), fullChk); err != nil {
					return err
				}
				iter := chunk.NewIterator4Chunk(fullChk)
				for row := iter.Begin(); row != iter.End(); row = iter.Next() {
					if idxInfo.HasCondition() {
						meet, err := target.idx.MeetPartialConditionWithChunk(row)
						if err != nil {
							return err
						}
						if !meet {
							continue
						}
					}

					handle, err := plan.handleCols.BuildHandle(sc, row)
					if err != nil {
						return err
					}
					if idxInfo.Global {
						handle = kv.NewPartitionHandle(phyID, handle)
					}
					handleHash := mvIndexHandleHash(handle.Encoded(), phyID, idxInfo.Global)

					for i, idxCol := range idxInfo.Columns {
						tblCol := tblMeta.Columns[idxCol.Offset]
						val := row.GetDatum(idxCol.Offset, &tblCol.FieldType)
						val.Copy(&idxVals[i])
					}

					// Deduplicate encoded index keys within a single row. Although getIndexedValue
					// deduplicates by BinaryJSON.HashValue, distinct JSON values (e.g. -0.0 and 0.0
					// for DOUBLE ARRAY, or collation-equivalent strings) can still encode to the
					// exact same index KV key and overwrite each other in storage.
					if len(rowSeenKeys) > 0 {
						clear(rowSeenKeys)
					}
					kvIter := target.idx.GenIndexKVIter(sc.ErrCtx(), sc.TimeZone(), idxVals, handle, nil)
					for kvIter.Valid() {
						var entryVals []types.Datum
						if needEntryVals {
							entryVals = kvIter.PeekIndexedValues()
						}
						key, _, _, err := kvIter.Next(keyBuf[:0], nil)
						if err != nil {
							return err
						}
						keyBuf = key
						if _, dup := rowSeenKeys[string(key)]; dup {
							continue
						}
						rowSeenKeys[string(key)] = struct{}{}
						if err := cb(handle, handleHash, key, entryVals); err != nil {
							return err
						}
					}
				}
			}
		}()
		if scanErr != nil {
			return scanErr
		}
	}
	return nil
}

func (w *checkIndexWorker) scanMVIndexSide(
	ctx context.Context,
	se sessionctx.Context,
	idxInfo *model.IndexInfo,
	target mvCheckTarget,
	startTS uint64,
	needEntryVals bool,
	cb mvEntryCallback,
) error {
	tblMeta := w.table.Meta()
	idxCols, handleCols, physTblIDOffset := buildMVIndexScanCols(tblMeta, idxInfo)

	colFieldTypes := make([]*types.FieldType, len(idxCols))
	for i, col := range idxCols {
		colFieldTypes[i] = col.FieldType.ArrayType()
	}

	dagReq, err := buildMVIndexScanDAGPB(se, tblMeta, target.indexPhyID, idxInfo, idxCols)
	if err != nil {
		return err
	}

	var builder distsql.RequestBuilder
	kvReq, err := builder.
		SetIndexRanges(se.GetDistSQLCtx(), target.indexPhyID, idxInfo.ID, ranger.FullRange()).
		SetDAGRequest(dagReq).
		SetStartTS(startTS).
		SetKeepOrder(false).
		SetConcurrency(se.GetSessionVars().DistSQLScanConcurrency()).
		SetFromSessionVars(se.GetDistSQLCtx()).
		SetFromInfoSchema(se.GetInfoSchema()).
		SetConnIDAndConnAlias(se.GetSessionVars().ConnectionID, se.GetSessionVars().SessionAlias).
		Build()
	if err != nil {
		return err
	}

	result, err := distsql.Select(ctx, se.GetDistSQLCtx(), kvReq, colFieldTypes)
	if err != nil {
		return err
	}
	defer terror.Call(result.Close)

	sc := se.GetSessionVars().StmtCtx
	chk := chunk.New(colFieldTypes, se.GetSessionVars().InitChunkSize, se.GetSessionVars().MaxChunkSize)
	idxColLen := len(idxInfo.Columns)
	idxVals := make([]types.Datum, idxColLen)
	var keyBuf []byte

	for {
		if err := result.Next(ctx, chk); err != nil {
			return err
		}
		if chk.NumRows() == 0 {
			return nil
		}
		iter := chunk.NewIterator4Chunk(chk)
		for row := iter.Begin(); row != iter.End(); row = iter.Next() {
			handle, err := handleCols.BuildHandle(sc, row)
			if err != nil {
				return err
			}
			phyID := target.indexPhyID
			if idxInfo.Global && physTblIDOffset >= 0 {
				phyID = row.GetInt64(physTblIDOffset)
				if tblMeta.Partition != nil && slices.Contains(tblMeta.Partition.IDsInDDLToIgnore(), phyID) {
					continue
				}
				handle = kv.NewPartitionHandle(phyID, handle)
			}
			handleHash := mvIndexHandleHash(handle.Encoded(), phyID, idxInfo.Global)

			idxVals = extractIdxVals(row, idxVals, colFieldTypes, idxColLen)
			key, _, err := target.idx.GenIndexKey(sc.ErrCtx(), sc.TimeZone(), idxVals, handle, keyBuf[:0])
			if err != nil {
				return err
			}
			keyBuf = key

			var entryVals []types.Datum
			if needEntryVals {
				entryVals = idxVals
			}
			if err := cb(handle, handleHash, key, entryVals); err != nil {
				return err
			}
		}
	}
}

type mvTableScanPlan struct {
	scanCols        []*model.ColumnInfo
	scanFieldTypes  []*types.FieldType
	scanOrigOffsets []int
	fullFieldTypes  []*types.FieldType
	neededCols      []bool
	handleCols      plannerutil.HandleCols
	col0InScan      bool
}

// buildMVTableScanPlan projects the table scan to only the physical columns needed
// by handle extraction, index columns, and transitive virtual-column dependencies
// (falling back to all columns when a partial-index condition is present), while
// mapping scanned columns back to original tblInfo.Columns offsets with zero copy.
func buildMVTableScanPlan(tblInfo *model.TableInfo, idxInfo *model.IndexInfo) mvTableScanPlan {
	numTblCols := len(tblInfo.Columns)
	needed := make([]bool, numTblCols)
	if idxInfo.HasCondition() {
		for i := range needed {
			needed[i] = true
		}
	} else {
		switch {
		case tblInfo.IsCommonHandle:
			pkIdx := tables.FindPrimaryIndex(tblInfo)
			for _, pkCol := range pkIdx.Columns {
				needed[pkCol.Offset] = true
			}
		case tblInfo.PKIsHandle:
			needed[tblInfo.GetPkColInfo().Offset] = true
		}
		for _, idxCol := range idxInfo.Columns {
			needed[idxCol.Offset] = true
		}
		// Transitive closure over virtual generated column dependencies.
		colByName := make(map[string]int, numTblCols)
		for i, c := range tblInfo.Columns {
			colByName[c.Name.L] = i
		}
		for changed := true; changed; {
			changed = false
			for i, c := range tblInfo.Columns {
				if !needed[i] || !c.IsVirtualGenerated() {
					continue
				}
				for depName := range c.Dependences {
					if depIdx, ok := colByName[depName]; ok && !needed[depIdx] {
						needed[depIdx] = true
						changed = true
					}
				}
			}
		}
	}

	fullFieldTypes := make([]*types.FieldType, numTblCols, numTblCols+1)
	for i, c := range tblInfo.Columns {
		fullFieldTypes[i] = &c.FieldType
	}

	scanCols := make([]*model.ColumnInfo, 0, numTblCols+1)
	scanFieldTypes := make([]*types.FieldType, 0, numTblCols+1)
	scanOrigOffsets := make([]int, 0, numTblCols+1)
	col0InScan := false
	for i, c := range tblInfo.Columns {
		if !needed[i] || c.IsVirtualGenerated() {
			continue
		}
		if i == 0 {
			col0InScan = true
		}
		scanCols = append(scanCols, c)
		scanFieldTypes = append(scanFieldTypes, &c.FieldType)
		scanOrigOffsets = append(scanOrigOffsets, i)
	}

	var handleCols plannerutil.HandleCols
	switch {
	case tblInfo.IsCommonHandle:
		pkIdx := tables.FindPrimaryIndex(tblInfo)
		tblExprCols := make([]*expression.Column, numTblCols)
		for i, c := range tblInfo.Columns {
			tblExprCols[i] = &expression.Column{
				ID:      c.ID,
				Index:   i,
				RetType: &c.FieldType,
			}
		}
		handleCols = plannerutil.NewCommonHandleCols(tblInfo, pkIdx, tblExprCols)
	case tblInfo.PKIsHandle:
		pkCol := tblInfo.GetPkColInfo()
		handleCols = plannerutil.NewIntHandleCols(&expression.Column{
			ID:      pkCol.ID,
			Index:   pkCol.Offset,
			RetType: &pkCol.FieldType,
		})
	default:
		extra := model.NewExtraHandleColInfo()
		extra.Offset = numTblCols
		scanCols = append(scanCols, extra)
		scanFieldTypes = append(scanFieldTypes, &extra.FieldType)
		scanOrigOffsets = append(scanOrigOffsets, numTblCols)
		fullFieldTypes = append(fullFieldTypes, &extra.FieldType)
		handleCols = plannerutil.NewIntHandleCols(&expression.Column{
			ID:      model.ExtraHandleID,
			Index:   numTblCols,
			RetType: types.NewFieldType(mysql.TypeLonglong),
		})
	}

	return mvTableScanPlan{
		scanCols:        scanCols,
		scanFieldTypes:  scanFieldTypes,
		scanOrigOffsets: scanOrigOffsets,
		fullFieldTypes:  fullFieldTypes,
		neededCols:      needed,
		handleCols:      handleCols,
		col0InScan:      col0InScan,
	}
}

// buildMVIndexScanCols builds the exact column layout expected by TiKV IndexScan:
// [idxInfo.Columns..., handleCols..., (ExtraPhysTblID if Global)].
func buildMVIndexScanCols(tblInfo *model.TableInfo, idxInfo *model.IndexInfo) (
	cols []*model.ColumnInfo,
	handleCols plannerutil.HandleCols,
	physTblIDOffset int,
) {
	physTblIDOffset = -1
	cols = make([]*model.ColumnInfo, 0, len(idxInfo.Columns)+2)
	for _, idxCol := range idxInfo.Columns {
		cols = append(cols, tblInfo.Columns[idxCol.Offset])
	}

	handleStart := len(cols)
	switch {
	case tblInfo.IsCommonHandle:
		pkIdx := tables.FindPrimaryIndex(tblInfo)
		tblExprCols := make([]*expression.Column, len(tblInfo.Columns))
		for _, pkCol := range pkIdx.Columns {
			tblCol := tblInfo.Columns[pkCol.Offset]
			cols = append(cols, tblCol)
			tblExprCols[pkCol.Offset] = &expression.Column{
				ID:      tblCol.ID,
				Index:   len(cols) - 1,
				RetType: &tblCol.FieldType,
			}
		}
		handleCols = plannerutil.NewCommonHandleCols(tblInfo, pkIdx, tblExprCols)
	case tblInfo.PKIsHandle:
		pkCol := tblInfo.GetPkColInfo()
		cols = append(cols, pkCol)
		handleCols = plannerutil.NewIntHandleCols(&expression.Column{
			ID:      pkCol.ID,
			Index:   handleStart,
			RetType: &pkCol.FieldType,
		})
	default:
		extra := model.NewExtraHandleColInfo()
		extra.Offset = handleStart
		cols = append(cols, extra)
		handleCols = plannerutil.NewIntHandleCols(&expression.Column{
			ID:      model.ExtraHandleID,
			Index:   handleStart,
			RetType: types.NewFieldType(mysql.TypeLonglong),
		})
	}

	if idxInfo.Global {
		physTblIDOffset = len(cols)
		extra := model.NewExtraPhysTblIDColInfo()
		extra.Offset = physTblIDOffset
		cols = append(cols, extra)
	}
	return cols, handleCols, physTblIDOffset
}

func buildMVTableScanDAGPB(
	se sessionctx.Context,
	tblInfo *model.TableInfo,
	phyID int64,
	cols []*model.ColumnInfo,
) (*tipb.DAGRequest, error) {
	dagReq := &tipb.DAGRequest{}
	dagReq.TimeZoneName, dagReq.TimeZoneOffset = timeutil.Zone(se.GetSessionVars().Location())
	dagReq.Flags = se.GetSessionVars().StmtCtx.PushDownFlags()
	dagReq.OutputOffsets = make([]uint32, len(cols))
	for i := range cols {
		dagReq.OutputOffsets[i] = uint32(i)
	}

	tblScan := tables.BuildTableScanFromInfos(tblInfo, cols, false)
	tblScan.TableId = phyID
	if err := tables.SetPBColumnsDefaultValue(se.GetExprCtx(), tblScan.Columns, cols); err != nil {
		return nil, err
	}
	dagReq.Executors = []*tipb.Executor{{Tp: tipb.ExecType_TypeTableScan, TblScan: tblScan}}
	distsql.SetEncodeType(se.GetDistSQLCtx(), dagReq)
	return dagReq, nil
}

func buildMVIndexScanDAGPB(
	se sessionctx.Context,
	tblInfo *model.TableInfo,
	phyID int64,
	idxInfo *model.IndexInfo,
	cols []*model.ColumnInfo,
) (*tipb.DAGRequest, error) {
	dagReq := &tipb.DAGRequest{}
	dagReq.TimeZoneName, dagReq.TimeZoneOffset = timeutil.Zone(se.GetSessionVars().Location())
	dagReq.Flags = se.GetSessionVars().StmtCtx.PushDownFlags()
	dagReq.OutputOffsets = make([]uint32, len(cols))
	for i := range cols {
		dagReq.OutputOffsets[i] = uint32(i)
	}

	idxScan := &tipb.IndexScan{
		TableId:          phyID,
		IndexId:          idxInfo.ID,
		Columns:          util.ColumnsToProto(cols, tblInfo.PKIsHandle, true, false),
		PrimaryColumnIds: tables.TryGetCommonPkColumnIds(tblInfo),
	}
	if err := tables.SetPBColumnsDefaultValue(se.GetExprCtx(), idxScan.Columns, cols); err != nil {
		return nil, err
	}
	dagReq.Executors = []*tipb.Executor{{Tp: tipb.ExecType_TypeIndexScan, IdxScan: idxScan}}
	distsql.SetEncodeType(se.GetDistSQLCtx(), dagReq)
	return dagReq, nil
}
