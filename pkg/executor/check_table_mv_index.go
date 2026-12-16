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
	"math"
	"slices"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/copr"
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
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/logutil/consistency"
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
func mvIndexEntryHash(key, handleEncoded []byte, phyID int64, isGlobal bool) (lo, hi uint64) {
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
	return murmur3.Sum128(buf)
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
	return murmur3.Sum64(buf)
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
}

func newMVBucketResult(bucketCount int) *mvScanResult {
	return &mvScanResult{buckets: make([]mvCheckBucket, bucketCount)}
}

func newMVEntryResult() *mvScanResult {
	return &mvScanResult{collectEntries: true, entries: make(map[string]*mvHandleEntries)}
}

func (r *mvScanResult) add(bucket uint64, handle kv.Handle, key []byte, vals []types.Datum, phyID int64, global bool) {
	if r.collectEntries {
		recordMVEntry(r.entries, handle, key, vals)
		return
	}
	lo, hi := mvIndexEntryHash(key, handle.Encoded(), phyID, global)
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
	cond, err := expression.NewFunction(ctx, ast.EQ, types.NewFieldType(mysql.TypeTiny), remainder, expression.NewUInt64ConstWithFieldType(offset, ft))
	if err != nil || !expression.CanExprsPushDown(pc, []expression.Expression{cond}, kv.TiKV) {
		return nil
	}
	pb, err := expression.ExpressionsToPBList(eval, []expression.Expression{cond}, client)
	if err != nil {
		return nil
	}
	var exprs []expression.Expression
	if len(projection) == 0 {
		for i, field := range fields {
			exprs = append(exprs, &expression.Column{Index: i, RetType: field})
		}
	}
	cols, err := expression.ProjectionExpressionsToPBList(eval, append(exprs, hash), client)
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
	se              sessionctx.Context
	idxInfo         *model.IndexInfo
	startTS         uint64
	cop             *copr.CopContextSingleIndex
	idxCols         []*model.ColumnInfo
	idxFields       []*types.FieldType
	idxHandles      plannerutil.HandleCols
	physTblIDOffset int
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
		mvCheckTarget: target,
		cop:           cop,
		se:            se,
		idxInfo:       idxInfo,
		startTS:       startTS,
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

func (pass mvScanPass) bucket(out *mvScanResult, row chunk.Row, handle kv.Handle, phyID int64, global bool) (uint64, bool) {
	if !pass.active {
		return 0, true
	}
	var hash uint64
	if pass.hashPushed {
		hash = row.GetUint64(row.Len() - 1)
	} else {
		hash = mvIndexHandleHash(handle.Encoded(), phyID, global)
		if hash%pass.mod != pass.offset {
			return 0, false
		}
	}
	if out.collectEntries {
		return 0, true
	}
	return (hash / pass.mod) % uint64(len(out.buckets)), true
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

	sc := se.GetSessionVars().StmtCtx
	handleCols := buildMVHandleColsFromCopBase(tblMeta, base)
	evalCtx := se.GetExprCtx().GetEvalCtx()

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
			SetMemTracker(w.sctx.GetSessionVars().StmtCtx.MemTracker).
			SetKeepOrder(false).
			SetConcurrency(se.GetSessionVars().DistSQLScanConcurrency()).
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
		chk := chunk.New(fields, se.GetSessionVars().InitChunkSize, se.GetSessionVars().MaxChunkSize)
		scanErr := func() error {
			defer terror.Call(result.Close)
			for {
				if err := result.Next(ctx, chk); err != nil {
					return err
				}
				if chk.NumRows() == 0 {
					return nil
				}
				if err := table.FillVirtualColumnValue(
					base.VirtualColumnsFieldTypes, base.VirtualColumnsOutputOffsets,
					base.ExprColumnInfos, base.ColumnInfos, se.GetExprCtx(), chk,
				); err != nil {
					return err
				}
				iter := chunk.NewIterator4Chunk(chk)
				for row := iter.Begin(); row != iter.End(); row = iter.Next() {
					if localCondExpr != nil && !conditionPushed {
						v, isNull, err := localCondExpr.EvalInt(evalCtx, row)
						if err != nil {
							return err
						}
						if isNull || v == 0 {
							continue
						}
					}

					handle, err := handleCols.BuildHandle(sc, row)
					if err != nil {
						return err
					}
					if idxInfo.Global {
						handle = kv.NewPartitionHandle(phyID, handle)
					}
					bucket, keep := pass.bucket(out, row, handle, phyID, idxInfo.Global)
					if !keep {
						continue
					}

					for i, off := range idxOffsets {
						val := row.GetDatum(off, base.FieldTypes[off])
						val.Copy(&idxVals[i])
					}

					// Deduplicate encoded index keys within a single row. Although getIndexedValue
					// deduplicates by BinaryJSON.HashValue, distinct JSON values (e.g. -0.0 and 0.0
					// for DOUBLE ARRAY, or collation-equivalent strings) can still encode to the
					// exact same index KV key and overwrite each other in storage.
					if len(rowSeenKeys) > 1024 {
						rowSeenKeys = make(map[string]struct{})
					} else {
						clear(rowSeenKeys)
					}
					kvIter := target.idx.GenIndexKVIter(sc.ErrCtx(), sc.TimeZone(), idxVals, handle, nil)
					for kvIter.Valid() {
						var entryVals []types.Datum
						if out.collectEntries {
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
						out.add(bucket, handle, key, entryVals, phyID, idxInfo.Global)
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
		SetMemTracker(w.sctx.GetSessionVars().StmtCtx.MemTracker).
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
			handle, err := target.idxHandles.BuildHandle(sc, row)
			if err != nil {
				return err
			}
			phyID := target.indexPhyID
			if idxInfo.Global && target.physTblIDOffset >= 0 {
				phyID = row.GetInt64(target.physTblIDOffset)
				if tblMeta.Partition != nil && slices.Contains(tblMeta.Partition.IDsInDDLToIgnore(), phyID) {
					continue
				}
				handle = kv.NewPartitionHandle(phyID, handle)
			}
			bucket, keep := pass.bucket(out, row, handle, phyID, idxInfo.Global)
			if !keep {
				continue
			}

			idxVals = extractIdxVals(row, idxVals, colFieldTypes, idxColLen)
			key, _, err := target.idx.GenIndexKey(sc.ErrCtx(), sc.TimeZone(), idxVals, handle, keyBuf[:0])
			if err != nil {
				return err
			}
			keyBuf = key

			out.add(bucket, handle, key, idxVals, phyID, idxInfo.Global)
		}
	}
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
