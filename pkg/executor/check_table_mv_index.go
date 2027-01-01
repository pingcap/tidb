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
	"encoding/binary"
	"maps"
	"math"
	"slices"
	"sync"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/copr"
	"github.com/pingcap/tidb/pkg/distsql"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/exprstatic"
	"github.com/pingcap/tidb/pkg/expression/sessionexpr"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	plannerutil "github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/logutil/consistency"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/ranger"
	"github.com/pingcap/tidb/pkg/util/timeutil"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/twmb/murmur3"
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
func mvIndexEntryHash(buf, key, handleEncoded []byte, phyID int64, isGlobal bool) (lo, hi uint64, outBuf []byte) {
	buf = buf[:0]
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(key)))
	buf = append(buf, key...)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(handleEncoded)))
	buf = append(buf, handleEncoded...)
	if isGlobal {
		buf = binary.BigEndian.AppendUint64(buf, uint64(phyID))
	}
	lo, hi = murmur3.Sum128(buf)
	return lo, hi, buf
}

func mvIndexHandleHash(buf, handleEncoded []byte, phyID int64, isGlobal bool) (uint64, []byte) {
	buf = buf[:0]
	buf = append(buf, handleEncoded...)
	if isGlobal {
		buf = binary.BigEndian.AppendUint64(buf, uint64(phyID))
	}
	return murmur3.Sum64(buf), buf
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
//
// Unlike ordinary indexes in check_table_index.go, MV indexes do not use internal SQL:
//   - Table side: standard SQL cannot replicate MV array expansion, type/collation key
//     encoding, and per-row encoded-key deduplication without custom SQL/planner hacks.
//   - Index side: SQL cannot select scalar elements directly from an ARRAY virtual column
//     via a covering IndexFullScan, and both sides must hash identical canonical index keys
//     (via GenIndexKVIter / GenIndexKey) to avoid encoding or collation drift.
func (w *checkIndexWorker) checkMVIndex(ctx context.Context, se sessionctx.Context, idxInfo *model.IndexInfo) error {
	// Until #70099 is resolved, the stored membership may depend on the writer's time zone.
	if idxInfo.HasCondition() {
		predicate, err := idxInfo.ConditionExpr()
		if err != nil {
			return err
		}
		for _, name := range ddl.FindColumnNamesInExpr(predicate) {
			col := model.FindColumnInfo(w.table.Meta().Columns, name.Name.L)
			if col == nil {
				return plannererrors.ErrUnknownColumn.GenWithStackByArgs(name.Name.O, "index condition")
			}
			if types.IsTypeTemporal(col.GetType()) || col.GetType() == mysql.TypeYear {
				return plannererrors.ErrNotSupportedYet.GenWithStackByArgs("fast check of multi-valued indexes with temporal columns in the index condition")
			}
		}
	}
	targets, err := w.buildMVCheckTargets(idxInfo)
	if err != nil {
		return err
	}

	for _, target := range targets {
		if err := w.checkMVIndexTarget(ctx, se, idxInfo, target, w.e.readTS); err != nil {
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

type mvScanResult struct {
	collectEntries bool
	buckets        []mvCheckBucket
	entries        map[string]*mvHandleEntries
	hashBuf        []byte
}

func newMVBucketResult(bucketCount int) *mvScanResult {
	return &mvScanResult{buckets: make([]mvCheckBucket, bucketCount)}
}

func newMVEntryResult() *mvScanResult {
	return &mvScanResult{collectEntries: true, entries: make(map[string]*mvHandleEntries)}
}

func (r *mvScanResult) newLocal() *mvScanResult {
	if r.collectEntries {
		return newMVEntryResult()
	}
	return newMVBucketResult(len(r.buckets))
}

func (r *mvScanResult) merge(other *mvScanResult) {
	for i, b := range other.buckets {
		r.buckets[i].count += b.count
		r.buckets[i].xorLo ^= b.xorLo
		r.buckets[i].xorHi ^= b.xorHi
	}
	// Index entries for one handle can span multiple chunks.
	for k, he := range other.entries {
		if existing := r.entries[k]; existing != nil {
			maps.Copy(existing.entries, he.entries)
		} else {
			r.entries[k] = he
		}
	}
}

func (r *mvScanResult) add(bucket uint64, handle kv.Handle, key []byte, vals []types.Datum, phyID int64, global bool) {
	if r.collectEntries {
		recordMVEntry(r.entries, handle, key, vals)
		return
	}
	var lo, hi uint64
	lo, hi, r.hashBuf = mvIndexEntryHash(r.hashBuf, key, handle.Encoded(), phyID, global)
	r.buckets[bucket].add(lo, hi)
}

type mvHashPushdown struct {
	projection []*tipb.Expr
	selection  *tipb.Expr
	fieldType  *types.FieldType
}

// canPushMVHash requires IndexScan and TableScan to hash the same handle values.
// Prefix keys and version 0 common handles for non-binary strings under new collations
// require local hashing because IndexScan has only truncated bytes or collation weights.
func canPushMVHash(tbl *model.TableInfo, idx *model.IndexInfo) bool {
	// Global handles also need the partition ID, a special trailing IndexScan column.
	if idx.Global {
		return false
	}
	if tbl.IsCommonHandle {
		for _, pk := range tables.FindPrimaryIndex(tbl).Columns {
			ft := &tbl.Columns[pk.Offset].FieldType
			if pk.Length != types.UnspecifiedLength ||
				(tbl.CommonHandleVersion == 0 && collate.NewCollationEnabled() && ft.EvalType() == types.ETString && !mysql.HasBinaryFlag(ft.GetFlag())) {
				return false
			}
		}
	}
	return true
}

func buildMVHashPushdown(
	se sessionctx.Context, handles plannerutil.HandleCols, fields []*types.FieldType,
	projection []*tipb.Expr, mod, offset uint64,
) *mvHashPushdown {
	ctx := se.GetExprCtx()
	eval := ctx.GetEvalCtx()
	client := se.GetDistSQLCtx().Client
	pc := expression.NewPushDownContextFromSessionVars(eval, se.GetSessionVars(), client)
	args := []expression.Expression{expression.NewStrConst("\x02")}
	for col := range handles.IterColumns() {
		args = append(args, col)
	}
	joined, err := expression.NewFunction(ctx, ast.ConcatWS, types.NewFieldType(mysql.TypeVarString), args...)
	if err != nil {
		return nil
	}
	digest, err := expression.NewFunction(ctx, ast.MD5, types.NewFieldType(mysql.TypeVarString), joined)
	if err != nil {
		return nil
	}
	hash, err := expression.NewFunction(ctx, ast.CRC32, types.NewFieldType(mysql.TypeLonglong), digest)
	if err != nil {
		return nil
	}
	ft := hash.GetType(eval)
	// Validate the entire predicate even in the first round, before choosing a hash.
	divisor := expression.NewUInt64ConstWithFieldType(max(mod, 2), ft)
	remainder, err := expression.NewFunction(ctx, ast.Mod, ft, hash, divisor)
	if err != nil {
		return nil
	}
	var exprs []expression.Expression
	if len(projection) == 0 {
		for i, field := range fields {
			exprs = append(exprs, &expression.Column{Index: i, RetType: field})
		}
	}
	cond, err := expression.NewFunction(ctx, ast.EQ, types.NewFieldType(mysql.TypeTiny), remainder, expression.NewUInt64ConstWithFieldType(offset, ft))
	if err != nil || !expression.CanExprsPushDown(pc, append([]expression.Expression{cond}, exprs...), kv.TiKV) {
		return nil
	}
	pb, err := expression.ExpressionsToPBList(eval, []expression.Expression{cond}, client)
	if err != nil {
		return nil
	}
	cols, err := expression.ExpressionsToPBList(eval, append(exprs, hash), client)
	if err != nil {
		return nil
	}
	p := &mvHashPushdown{projection: append(slices.Clip(projection), cols...), fieldType: ft}
	if mod > 1 {
		p.selection = pb[0]
	}
	return p
}

func applyMVScanPushdown(dag *tipb.DAGRequest, fields []*types.FieldType, baseProjection []*tipb.Expr, p *mvHashPushdown) []*types.FieldType {
	projection := baseProjection
	if p != nil {
		if p.selection != nil {
			last := dag.Executors[len(dag.Executors)-1]
			if last.Selection == nil {
				last = &tipb.Executor{Tp: tipb.ExecType_TypeSelection, Selection: &tipb.Selection{Child: last}}
				dag.Executors = append(dag.Executors, last)
			}
			last.Selection.Conditions = append(last.Selection.Conditions, p.selection)
		}
		projection = p.projection
		dag.OutputOffsets = append(dag.OutputOffsets, uint32(len(fields)))
		fields = append(slices.Clip(fields), p.fieldType)
	}
	if len(projection) > 0 {
		dag.Executors = append(dag.Executors, &tipb.Executor{
			Tp:         tipb.ExecType_TypeProjection,
			Projection: &tipb.Projection{Exprs: projection, Child: dag.Executors[len(dag.Executors)-1]},
		})
	}
	return fields
}

type mvScan struct {
	mvCheckTarget
	concurrentIndexes int
	memTracker        *memory.Tracker
	se                sessionctx.Context
	idxInfo           *model.IndexInfo
	startTS           uint64
	cop               *copr.CopContextSingleIndex
	idxCols           []*model.ColumnInfo
	idxFields         []*types.FieldType
	idxHandles        plannerutil.HandleCols
	physTblIDOffset   int
}

type mvScanPass struct {
	active               bool
	mod, offset          uint64
	hashPushed           bool
	tableHash, indexHash *mvHashPushdown
}

func (s *mvScan) bucketPass(mod, offset uint64, push bool) mvScanPass {
	pass := mvScanPass{active: true, mod: mod, offset: offset}
	if !push {
		return pass
	}
	base := s.cop.GetBase()
	handles := buildMVHandleColsFromCopBase(base.TableInfo, base)
	// Both Selection and Projection consume scan offsets, before JSON projection pruning.
	if len(base.ProjectionPBExprs) > 0 {
		for col := range handles.IterColumns() {
			col.Index = slices.IndexFunc(base.ScanColumnInfos, func(c *model.ColumnInfo) bool { return c.ID == col.ID })
		}
	}
	tableHash := buildMVHashPushdown(s.se, handles, base.FieldTypes, base.ProjectionPBExprs, mod, offset)
	indexHash := buildMVHashPushdown(s.se, s.idxHandles, s.idxFields, nil, mod, offset)
	if tableHash != nil && indexHash != nil {
		pass.hashPushed = true
		pass.tableHash, pass.indexHash = tableHash, indexHash
	}
	return pass
}

func (w *checkIndexWorker) checkMVIndexTarget(
	ctx context.Context, se sessionctx.Context, idxInfo *model.IndexInfo, target mvCheckTarget, startTS uint64,
) error {
	tbl := w.table.Meta()
	cop, err := copr.NewCopContextSingleIndex(se.GetExprCtx(), se.GetSessionVars().StmtCtx.PushDownFlags(), tbl, idxInfo, kv.InternalTxnAdmin)
	if err != nil {
		return err
	}
	s := &mvScan{
		mvCheckTarget:     target,
		concurrentIndexes: max(min(len(w.indexInfos), fastCheckTableIndexConcurrency), 1),
		cop:               cop,
		se:                se,
		idxInfo:           idxInfo,
		startTS:           startTS,
		memTracker:        w.sctx.GetSessionVars().StmtCtx.MemTracker,
	}
	s.idxCols, s.idxHandles, s.physTblIDOffset = buildMVIndexScanCols(tbl, idxInfo)
	for _, col := range s.idxCols {
		s.idxFields = append(s.idxFields, col.FieldType.ArrayType())
	}

	// The global checksum needs no handle hash.
	tableResult, indexResult := newMVBucketResult(1), newMVBucketResult(1)
	if err := w.scanMVBothSides(ctx, s, mvScanPass{}, tableResult, indexResult); err != nil {
		return err
	}
	match := tableResult.buckets[0] == indexResult.buckets[0]
	failpoint.Inject("forceAdminCheckBucketed", func() { match = false })
	if match {
		return nil
	}
	failpoint.Inject("mockFastCheckTableBucketedCalled", func() {
		failpoint.Return(errors.New("mock fast check table bucketed called"))
	})

	bucketSize := uint64(max(CheckTableFastBucketSize.Load(), 2))
	pass := s.bucketPass(1, 0, canPushMVHash(tbl, idxInfo))
	pass, mismatch, err := w.refineMVBuckets(ctx, s, bucketSize, pass)
	if err != nil || !mismatch {
		return err
	}

	tableResult, indexResult = newMVEntryResult(), newMVEntryResult()
	if err := w.scanMVBothSides(ctx, s, pass, tableResult, indexResult); err != nil {
		return err
	}
	return w.reportMVInconsistency(ctx, idxInfo, target, tableResult.entries, indexResult.entries)
}

func (w *checkIndexWorker) refineMVBuckets(
	ctx context.Context, s *mvScan, bucketSize uint64, pass mvScanPass,
) (mvScanPass, bool, error) {
	const lookupCheckThreshold, maxTimes = 100, 10
	var entries int64
	for round := 0; (round == 0 || entries > lookupCheckThreshold) &&
		pass.mod <= math.MaxUint64/bucketSize && (!pass.hashPushed || pass.mod <= math.MaxUint32); round++ {
		tableResult, indexResult := newMVBucketResult(int(bucketSize)), newMVBucketResult(int(bucketSize))
		if err := w.scanMVBothSides(ctx, s, pass, tableResult, indexResult); err != nil {
			return pass, false, err
		}
		b := 0
		for b < len(tableResult.buckets) && tableResult.buckets[b] == indexResult.buckets[b] {
			b++
		}
		if b == len(tableResult.buckets) {
			return pass, false, nil
		}
		entries = max(tableResult.buckets[b].count, indexResult.buckets[b].count)
		next := s.bucketPass(pass.mod*bucketSize, pass.offset+uint64(b)*pass.mod, pass.hashPushed)
		if pass.hashPushed && !next.hashPushed {
			// Local hashing partitions handles differently, so restart once over the full range.
			return w.refineMVBuckets(ctx, s, bucketSize, s.bucketPass(1, 0, false))
		}
		pass = next
		if round+1 == maxTimes && entries > lookupCheckThreshold {
			logutil.BgLogger().Warn("compare mv-index checksum by bucket reaches time limit",
				zap.String("table", w.table.Meta().Name.String()), zap.String("index", s.idxInfo.Name.String()), zap.Int("times", maxTimes))
			break
		}
	}
	return pass, true, nil
}

func (w *checkIndexWorker) scanMVBothSides(
	ctx context.Context, s *mvScan,
	pass mvScanPass, tableResult, indexResult *mvScanResult,
) error {
	if err := w.scanMVTableSide(ctx, s, pass, tableResult); err != nil {
		return err
	}
	return w.scanMVIndexSide(ctx, s, pass, indexResult)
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

func (s *mvScan) chunkWorkerConcurrency() int {
	total := min(max(s.se.GetSessionVars().ExecutorConcurrency, 1), 16)
	indexes := max(s.concurrentIndexes, 1)
	// Round up to keep CPU workers busy across indexes.
	return max((total+indexes-1)/indexes, 1)
}

func (s *mvScan) distSQLScanConcurrency() int {
	total := max(s.se.GetSessionVars().DistSQLScanConcurrency(), 1)
	indexes := max(s.concurrentIndexes, 1)
	// Round down because prefetched responses share the statement memory quota.
	return max(total/indexes, 1)
}

func (s *mvScan) newChunkTracker() func(int64) {
	var tracked int64
	return func(usage int64) {
		if s.memTracker == nil {
			return
		}
		prev := tracked
		// Consume can panic on quota after applying the delta.
		tracked = usage
		s.memTracker.Consume(tracked - prev)
	}
}

func (s *mvScan) processChunks(
	ctx context.Context, result distsql.SelectResult, fields []*types.FieldType,
	pass mvScanPass, out *mvScanResult, newWorker func(mvChunkWorker) func(*chunk.Chunk) error,
) (err error) {
	defer terror.Call(result.Close)
	vars := s.se.GetSessionVars()
	n := s.chunkWorkerConcurrency()
	newProcessor := func(sc *stmtctx.StatementContext, local *mvScanResult, trackChunk func(int64)) func(*chunk.Chunk) error {
		return newWorker(mvChunkWorker{
			trackChunk: trackChunk,
			sc:         sc,
			pass:       pass,
			out:        local,
			idx:        s.idx,
			global:     s.idxInfo.Global,
			idxVals:    make([]types.Datum, len(s.idxInfo.Columns)),
		})
	}
	newChunk := func() *chunk.Chunk { return chunk.New(fields, vars.InitChunkSize, vars.MaxChunkSize) }
	if n == 1 {
		defer func() {
			if r := recover(); r != nil {
				recoveredErr, ok := r.(error)
				if !ok || !(exeerrors.ErrMemoryExceedForQuery.Equal(recoveredErr) ||
					exeerrors.ErrMemoryExceedForInstance.Equal(recoveredErr) ||
					exeerrors.ErrQueryInterrupted.Equal(recoveredErr) ||
					exeerrors.ErrMaxExecTimeExceeded.Equal(recoveredErr)) {
					panic(r)
				}
				err = recoveredErr
			}
		}()
		trackChunk := s.newChunkTracker()
		defer trackChunk(0)
		process := newProcessor(vars.StmtCtx, out, trackChunk)
		chk := newChunk()
		for {
			if err := result.Next(ctx, chk); err != nil || chk.NumRows() == 0 {
				return err
			}
			trackChunk(chk.MemoryUsage())
			if err := process(chk); err != nil {
				return err
			}
		}
	}

	parentCtx := ctx
	group, ctx := util.NewErrorGroupWithRecoverWithCtx(ctx)
	var (
		mu   sync.Mutex
		done bool
	)
	nextChunk := func(chk *chunk.Chunk, trackChunk func(int64)) (bool, error) {
		mu.Lock()
		defer mu.Unlock()
		if done || ctx.Err() != nil {
			return false, ctx.Err()
		}
		if err := result.Next(ctx, chk); err != nil || chk.NumRows() == 0 {
			done = true
			return false, err
		}
		// Charge retained columns before another worker can release the DistSQL response.
		trackChunk(chk.MemoryUsage())
		return true, nil
	}

	locals := make([]*mvScanResult, n)
	contexts := make([]*stmtctx.StatementContext, n)
	for i := range n {
		sc := stmtctx.NewStmtCtxWithTimeZone(vars.StmtCtx.TimeZone())
		sc.SetTypeFlags(vars.StmtCtx.TypeFlags())
		sc.SetErrLevels(vars.StmtCtx.ErrLevels())
		contexts[i] = sc
		locals[i] = out.newLocal()
		trackChunk := s.newChunkTracker()
		process := newProcessor(sc, locals[i], trackChunk)
		group.Go(func() error {
			chk := newChunk()
			defer trackChunk(0)
			for {
				if ok, err := nextChunk(chk, trackChunk); !ok {
					return err
				}
				if err := process(chk); err != nil {
					return err
				}
			}
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	if err := parentCtx.Err(); err != nil {
		return err
	}
	for i, local := range locals {
		out.merge(local)
		vars.StmtCtx.AppendWarnings(contexts[i].GetWarnings())
	}
	return nil
}

func (w *checkIndexWorker) scanMVTableSide(
	ctx context.Context,
	target *mvScan,
	pass mvScanPass,
	out *mvScanResult,
) error {
	se, idxInfo := target.se, target.idxInfo
	tblMeta := w.table.Meta()
	copCtx := target.cop
	base := copCtx.GetBase()
	idxOffsets := copCtx.IndexColumnOutputOffsets(idxInfo.ID)
	var pushDownCondExpr, localCondExpr expression.Expression
	if idxInfo.HasCondition() {
		var err error
		pushDownCondExpr, err = copCtx.GetCondition()
		if err != nil {
			return err
		}
		schema, names := base.GetSchemaAndNames()
		localCondExpr, err = expression.ParseSimpleExpr(
			base.ExprCtx, idxInfo.ConditionExprString,
			expression.WithInputSchemaAndNames(schema, names, tblMeta),
		)
		if err != nil {
			return err
		}
	}

	var ranges []*ranger.Range
	if tblMeta.IsCommonHandle {
		ranges = ranger.FullNotNullRange()
	} else {
		ranges = ranger.FullIntRange(false)
	}

	for _, phyTbl := range target.phyTables {
		phyID := phyTbl.GetPhysicalID()
		dagReq, err := buildMVTableScanDAGPB(se, tblMeta, phyID, base)
		if err != nil {
			return err
		}

		conditionPushed := ddl.TryPushDownSelection(ctx, base, se.GetDistSQLCtx(), dagReq, pushDownCondExpr)
		fields := applyMVScanPushdown(dagReq, base.FieldTypes, base.ProjectionPBExprs, pass.tableHash)

		var builder distsql.RequestBuilder
		kvReq, err := builder.
			SetHandleRanges(se.GetDistSQLCtx(), phyID, tblMeta.IsCommonHandle, ranges).
			SetDAGRequest(dagReq).
			SetStartTS(target.startTS).
			SetMemTracker(target.memTracker).
			SetKeepOrder(false).
			SetConcurrency(target.distSQLScanConcurrency()).
			SetFromSessionVars(se.GetDistSQLCtx()).
			SetFromInfoSchema(se.GetInfoSchema()).
			SetConnIDAndConnAlias(se.GetSessionVars().ConnectionID, se.GetSessionVars().SessionAlias).
			Build()
		if err != nil {
			return err
		}

		result, err := distsql.Select(ctx, se.GetDistSQLCtx(), kvReq, fields)
		if err != nil {
			return err
		}

		scanErr := target.processChunks(ctx, result, fields, pass, out, func(common mvChunkWorker) func(*chunk.Chunk) error {
			common.handleCols = buildMVHandleColsFromCopBase(tblMeta, base)
			ectx := sessionexpr.NewExprContext(se).IntoStatic()
			evalCtx := ectx.GetStaticEvalCtx().Apply(exprstatic.WithWarnHandler(common.sc.WarnHandler))
			ectx = ectx.Apply(exprstatic.WithEvalCtx(evalCtx))
			cols := make([]*expression.Column, len(base.ExprColumnInfos))
			for _, off := range base.VirtualColumnsOutputOffsets {
				col := base.ExprColumnInfos[off].Clone().(*expression.Column)
				col.VirtualExpr = col.VirtualExpr.Clone()
				cols[off] = col
			}
			var cond expression.Expression
			if !conditionPushed && localCondExpr != nil {
				cond = localCondExpr.Clone()
			}
			worker := &mvTableChunkWorker{
				mvChunkWorker: common,
				base:          base,
				phyID:         phyID,
				idxOffsets:    idxOffsets,
				ectx:          ectx,
				cols:          cols,
				cond:          cond,
				rowSeenKeys:   newMVRowKeySet(target.memTracker),
			}
			return worker.processChunk
		})
		if scanErr != nil {
			return scanErr
		}
	}
	return nil
}

type mvChunkWorker struct {
	trackChunk func(int64)
	sc         *stmtctx.StatementContext
	pass       mvScanPass
	out        *mvScanResult
	idx        table.Index
	global     bool
	handleCols plannerutil.HandleCols
	idxVals    []types.Datum
	keyBuf     []byte
	hashBuf    []byte
}

func (w *mvChunkWorker) bucket(row chunk.Row, handle kv.Handle, phyID int64) (uint64, bool) {
	if !w.pass.active {
		return 0, true
	}
	var hash uint64
	if w.pass.hashPushed {
		hash = row.GetUint64(row.Len() - 1)
	} else {
		hash, w.hashBuf = mvIndexHandleHash(w.hashBuf, handle.Encoded(), phyID, w.global)
		if hash%w.pass.mod != w.pass.offset {
			return 0, false
		}
	}
	if w.out.collectEntries {
		return 0, true
	}
	return (hash / w.pass.mod) % uint64(len(w.out.buckets)), true
}

const mvRowSeenKeysMemBatch = 64 << 10

type mvRowKeySet struct {
	keys    map[string]struct{}
	tracker *memory.Tracker
	pending int64
	charged int64
}

func newMVRowKeySet(tracker *memory.Tracker) mvRowKeySet {
	return mvRowKeySet{keys: make(map[string]struct{}), tracker: tracker}
}

func (s *mvRowKeySet) add(key []byte) bool {
	if _, dup := s.keys[string(key)]; dup {
		return false
	}
	s.keys[string(key)] = struct{}{}
	if s.tracker != nil {
		s.pending += int64(len(key))
		if s.pending >= mvRowSeenKeysMemBatch {
			delta := s.pending
			// Consume can panic after charging the tracker.
			s.charged += delta
			s.pending = 0
			s.tracker.Consume(delta)
		}
	}
	return true
}

func (s *mvRowKeySet) reset() {
	// Avoid retaining oversized map buckets in every worker after a large array.
	if len(s.keys) > 1024 {
		s.keys = make(map[string]struct{})
	} else {
		clear(s.keys)
	}
	s.pending = 0
	if s.charged != 0 {
		s.tracker.Consume(-s.charged)
		s.charged = 0
	}
}

type mvTableChunkWorker struct {
	mvChunkWorker
	base        *copr.CopContextBase
	phyID       int64
	idxOffsets  []int
	ectx        *exprstatic.ExprContext
	cols        []*expression.Column
	cond        expression.Expression
	rowSeenKeys mvRowKeySet
}

func (w *mvTableChunkWorker) processChunk(chk *chunk.Chunk) error {
	// Release the current row on early errors or quota panics.
	defer w.rowSeenKeys.reset()

	if err := table.FillVirtualColumnValue(
		w.base.VirtualColumnsFieldTypes, w.base.VirtualColumnsOutputOffsets,
		w.cols, w.base.ColumnInfos, w.ectx, chk,
	); err != nil {
		return err
	}
	if len(w.base.VirtualColumnsOutputOffsets) > 0 && w.trackChunk != nil {
		w.trackChunk(chk.MemoryUsage())
	}
	iter := chunk.NewIterator4Chunk(chk)
	for row := iter.Begin(); row != iter.End(); row = iter.Next() {
		if w.cond != nil {
			v, isNull, err := w.cond.EvalInt(w.ectx.GetEvalCtx(), row)
			if err != nil {
				return err
			}
			if isNull || v == 0 {
				continue
			}
		}

		handle, err := w.handleCols.BuildHandle(w.sc, row)
		if err != nil {
			return err
		}
		if w.global {
			handle = kv.NewPartitionHandle(w.phyID, handle)
		}
		bucket, keep := w.bucket(row, handle, w.phyID)
		if !keep {
			continue
		}

		for i, off := range w.idxOffsets {
			val := row.GetDatum(off, w.base.FieldTypes[off])
			val.Copy(&w.idxVals[i])
		}

		if err := w.processRowKeys(handle, bucket); err != nil {
			return err
		}
	}
	return nil
}

func (w *mvTableChunkWorker) processRowKeys(handle kv.Handle, bucket uint64) error {
	kvIter := w.idx.GenIndexKVIter(w.sc.ErrCtx(), w.sc.TimeZone(), w.idxVals, handle, nil)
	for kvIter.Valid() {
		var entryVals []types.Datum
		if w.out.collectEntries {
			entryVals = kvIter.PeekIndexedValues()
		}
		key, _, _, err := kvIter.Next(w.keyBuf[:0], nil)
		if err != nil {
			return err
		}
		w.keyBuf = key
		// Distinct JSON values can encode to the same storage key within a row.
		if !w.rowSeenKeys.add(key) {
			continue
		}
		w.out.add(bucket, handle, key, entryVals, w.phyID, w.global)
	}
	w.rowSeenKeys.reset()
	return nil
}

func (w *checkIndexWorker) scanMVIndexSide(
	ctx context.Context,
	target *mvScan,
	pass mvScanPass,
	out *mvScanResult,
) error {
	se, idxInfo := target.se, target.idxInfo
	tblMeta := w.table.Meta()
	dagReq, err := buildMVIndexScanDAGPB(se, tblMeta, target.indexPhyID, idxInfo, target.idxCols)
	if err != nil {
		return err
	}

	colFieldTypes := applyMVScanPushdown(dagReq, target.idxFields, nil, pass.indexHash)
	var builder distsql.RequestBuilder
	kvReq, err := builder.
		SetIndexRanges(se.GetDistSQLCtx(), target.indexPhyID, idxInfo.ID, ranger.FullRange()).
		SetDAGRequest(dagReq).
		SetStartTS(target.startTS).
		SetMemTracker(target.memTracker).
		SetKeepOrder(false).
		SetConcurrency(target.distSQLScanConcurrency()).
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
	return target.processChunks(ctx, result, colFieldTypes, pass, out, func(common mvChunkWorker) func(*chunk.Chunk) error {
		common.handleCols = target.idxHandles.Clone()
		worker := &mvIndexChunkWorker{
			mvChunkWorker:   common,
			indexPhyID:      target.indexPhyID,
			physTblIDOffset: target.physTblIDOffset,
			partition:       tblMeta.Partition,
			colFieldTypes:   colFieldTypes,
		}
		return worker.processChunk
	})
}

type mvIndexChunkWorker struct {
	mvChunkWorker
	indexPhyID      int64
	physTblIDOffset int
	partition       *model.PartitionInfo
	colFieldTypes   []*types.FieldType
}

func (w *mvIndexChunkWorker) processChunk(chk *chunk.Chunk) error {
	iter := chunk.NewIterator4Chunk(chk)
	for row := iter.Begin(); row != iter.End(); row = iter.Next() {
		handle, err := w.handleCols.BuildHandle(w.sc, row)
		if err != nil {
			return err
		}
		phyID := w.indexPhyID
		if w.global {
			phyID = row.GetInt64(w.physTblIDOffset)
			if w.partition != nil && slices.Contains(w.partition.IDsInDDLToIgnore(), phyID) {
				continue
			}
			handle = kv.NewPartitionHandle(phyID, handle)
		}
		bucket, keep := w.bucket(row, handle, phyID)
		if !keep {
			continue
		}

		w.idxVals = extractIdxVals(row, w.idxVals, w.colFieldTypes, len(w.idxVals))
		key, _, err := w.idx.GenIndexKey(w.sc.ErrCtx(), w.sc.TimeZone(), w.idxVals, handle, w.keyBuf[:0])
		if err != nil {
			return err
		}
		w.keyBuf = key

		w.out.add(bucket, handle, key, w.idxVals, phyID, w.global)
	}
	return nil
}

func buildMVHandleColsFromCopBase(tblInfo *model.TableInfo, base *copr.CopContextBase) plannerutil.HandleCols {
	if tblInfo.IsCommonHandle {
		pkIdx := base.PrimaryKeyInfo
		tblExprCols := make([]*expression.Column, len(tblInfo.Columns))
		for i, pkCol := range pkIdx.Columns {
			off := base.HandleOutputOffsets[i]
			tblExprCols[pkCol.Offset] = &expression.Column{
				ID:      tblInfo.Columns[pkCol.Offset].ID,
				Index:   off,
				RetType: base.FieldTypes[off],
			}
		}
		return plannerutil.NewCommonHandleCols(tblInfo, pkIdx, tblExprCols)
	}
	off := base.HandleOutputOffsets[0]
	return plannerutil.NewIntHandleCols(&expression.Column{
		ID:      base.ColumnInfos[off].ID,
		Index:   off,
		RetType: base.FieldTypes[off],
	})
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
	base *copr.CopContextBase,
) (*tipb.DAGRequest, error) {
	dagReq := &tipb.DAGRequest{}
	dagReq.TimeZoneName, dagReq.TimeZoneOffset = timeutil.Zone(se.GetSessionVars().Location())
	dagReq.Flags = se.GetSessionVars().StmtCtx.PushDownFlags()
	dagReq.OutputOffsets = make([]uint32, len(base.FieldTypes))
	for i := range base.FieldTypes {
		dagReq.OutputOffsets[i] = uint32(i)
	}

	tblScan := tables.BuildTableScanFromInfos(tblInfo, base.ScanColumnInfos, false)
	tblScan.TableId = phyID
	if err := tables.SetPBColumnsDefaultValue(se.GetExprCtx(), tblScan.Columns, base.ScanColumnInfos); err != nil {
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
