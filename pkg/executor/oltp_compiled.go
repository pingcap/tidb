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
	"bytes"
	"context"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/log"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/errctx"
	executor_metrics "github.com/pingcap/tidb/pkg/executor/metrics"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/param"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	core_metrics "github.com/pingcap/tidb/pkg/planner/core/metrics"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/plugin"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/collate"
	contextutil "github.com/pingcap/tidb/pkg/util/context"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	"github.com/pingcap/tidb/pkg/util/plancodec"
	"github.com/pingcap/tidb/pkg/util/rowcodec"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/pingcap/tidb/pkg/util/stmtsummary"
	stmtsummaryv2 "github.com/pingcap/tidb/pkg/util/stmtsummary/v2"
	"github.com/pingcap/tidb/pkg/util/topsql"
	topsqlstate "github.com/pingcap/tidb/pkg/util/topsql/state"
	"github.com/pingcap/tidb/pkg/util/topsql/stmtstats"
	"github.com/pingcap/tidb/pkg/util/traceevent"
	"github.com/prometheus/client_golang/prometheus"
	tikverr "github.com/tikv/client-go/v2/error"
	clientutil "github.com/tikv/client-go/v2/util"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

var (
	archDebugEnabled = os.Getenv("TIDB_ARCH_DEBUG") == "1"
	archDebugSeen    sync.Map
)

func archDebugLogOnce(event, sql, detail string) {
	if !archDebugEnabled {
		return
	}
	key := event + "|" + sql + "|" + detail
	if _, loaded := archDebugSeen.LoadOrStore(key, struct{}{}); !loaded {
		log.Warn("ARCH_OLTP_DIAG", zap.String("event", event), zap.String("detail", detail), zap.String("sql", sql))
	}
}

const compiledObsMicroBatchMax = 16

type compiledOpKind uint8

const (
	compiledOpPKUpdate compiledOpKind = iota + 1
	compiledOpPKDelete
	compiledOpPointGet
	compiledOpInsertValues
	compiledOpBatchPointGet
)

type compiledAssignKind uint8

const (
	assignGeneralExpr compiledAssignKind = iota
	assignSetParam
	assignColAddParam
	assignColSubParam
	assignParamAddParam
	assignColAddIntConst
	assignColSubIntConst
	assignParamAddIntConst
)

type compiledAssign struct {
	colIdx   int
	col      *table.Column
	kind     compiledAssignKind
	paramA   int
	paramB   int
	intConst int64
	expr     expression.Expression
}

type compiledPKLookup struct {
	isCommonHandle bool
	intParamIdx    int
	intFieldType   *types.FieldType
	unsignedHandle bool

	commonParamIdxs []int
	commonColTypes  []*types.FieldType
	commonColOffs   []int
	pkVals          []types.Datum
	handleBuf       []byte
	keyBuf          []byte
}

type compiledPKUpdateKernel struct {
	tbl            *tables.TableCommon
	tblInfo        *model.TableInfo
	lookup         compiledPKLookup
	lockWaitMS     int64
	rowDecoder     *rowcodec.DatumSliceDecoder
	defaultVals           []types.Datum
	hasDefaultVal         []bool
	indexedColMask        []bool
	hasSecondaryUniqueIdx bool
	oldRow                []types.Datum
	newRow         []types.Datum
	rowDecs        []types.MyDecimal
	assignDecs     []types.MyDecimal
	hasVal         []bool
	touched        []bool
	assigns        []compiledAssign
	needEvalRow    bool
	evalRow        chunk.MutRow
}

type compiledPKDeleteKernel struct {
	tbl                   *tables.TableCommon
	tblInfo               *model.TableInfo
	lookup                compiledPKLookup
	lockWaitMS            int64
	rowDecoder            *rowcodec.DatumSliceDecoder
	defaultVals           []types.Datum
	hasDefaultVal         []bool
	hasSecondaryUniqueIdx bool
	oldRow                []types.Datum
	rowDecs               []types.MyDecimal
	hasVal                []bool
}

type compiledPointGetKernel struct {
	tbl          *tables.TableCommon
	tblInfo      *model.TableInfo
	schema       *expression.Schema
	fieldTypes   []*types.FieldType
	lookup       compiledPKLookup
	lock         bool
	lockWaitMS   int64
	rowDecoder   *rowcodec.ChunkDecoder
	rowChunk     *chunk.Chunk
	resultFields []*resolve.ResultField
	rs           compiledPointGetRecordSet
}

type compiledBatchPointGetKernel struct {
	tbl          *tables.TableCommon
	tblInfo      *model.TableInfo
	schema       *expression.Schema
	fieldTypes   []*types.FieldType
	lock         bool
	lockWaitMS   int64
	keepOrder    bool
	desc         bool
	rowDecoder   *rowcodec.ChunkDecoder
	rowChunk     *chunk.Chunk
	resultFields []*resolve.ResultField

	isCommonHandle  bool
	unsignedHandle  bool
	intParamIdxs    []int
	intFieldType    *types.FieldType
	commonParamGrid [][]int
	commonColTypes  []*types.FieldType
	pkValScratch    []types.Datum

	nUnique     int
	handles     []kv.Handle
	keys        []kv.Key
	vals        [][]byte
	resolved    []bool
	fetchKeys   []kv.Key
	fetchSlots  []int
	toLockKeys  []kv.Key
	keyArena    []byte
	handleArena []byte
	rs          compiledBatchPointGetRecordSet
}

type compiledInsertExpr struct {
	isParam  bool
	paramIdx int
	constVal types.Datum
	expr     expression.Expression
}

type compiledInsertKernel struct {
	tbl         *tables.TableCommon
	tblInfo     *model.TableInfo
	insertCols  []*table.Column
	lists       [][]compiledInsertExpr
	defaultVals []types.Datum
	hasValMask  []bool
	rowLen      int
	rowSlab     []types.Datum
	rows        [][]types.Datum
}

type sessionPendingObsBatch struct {
	summaryCount    int64
	summarySumLat   time.Duration
	summaryMaxLat   time.Duration
	summaryMinLat   time.Duration
	summaryAffected uint64
	summaryRows     int64
	summaryRetries  uint
	lastStartTime   time.Time

	topSQLCount uint64
	topSQLDurNs uint64
	topSQLInB   uint64
	topSQLOutB  uint64
}

// CompiledOLTPStmt holds a session-bound compiled fast execution template for an OLTP prepared statement.
type CompiledOLTPStmt struct {
	kind       compiledOpKind
	ps         *plannercore.PlanCacheStmt
	innerPlan  base.Plan
	isReadOnly bool

	// Validation stamp
	schemaVersion int64
	currentDB     string
	currentDBLow  string
	sqlMode       mysql.SQLMode
	timeZone      *time.Location
	paramTps      []byte
	paramUnsigned []bool

	// Precomputed observability & lazy plan info
	stmtText       string
	stmtType       string
	normalizedSQL  string
	sqlDigest      *parser.Digest
	sqlDigestStr   string
	sqlDigestBytes []byte

	normalizedPlan  string
	planDigest      *parser.Digest
	planDigestStr   string
	planDigestBytes []byte
	binaryPlan      string

	// Cached Prometheus handles to avoid per-statement WithLabelValues map hashing
	metricDB         string
	metricRG         string
	queryDurObserver prometheus.Observer
	stmtNodeCounter  prometheus.Counter
	planCacheHitCnt  prometheus.Counter

	// Session-local micro-batch buffer (used when config.ArchConcLockFree is enabled; flushed on COMMIT/ROLLBACK/Close)
	pendingBatch sessionPendingObsBatch

	// Reusable per-session working buffers
	paramDatums []types.Datum
	paramDecs   []types.MyDecimal
	execStmtTpl ExecStmt

	pkUpdate      *compiledPKUpdateKernel
	pkDelete      *compiledPKDeleteKernel
	pointGet      *compiledPointGetKernel
	batchPointGet *compiledBatchPointGetKernel
	insert        *compiledInsertKernel
}

// SQLDigestStr returns the precomputed hex SQL digest string.
func (c *CompiledOLTPStmt) SQLDigestStr() string {
	return c.sqlDigestStr
}

// FlushSessionCompiledOLTPStats flushes any session-batched StatementSummary and TopSQL stats
// across all prepared statements of the session (called on COMMIT, ROLLBACK, and session Close).
func FlushSessionCompiledOLTPStats(sctx sessionctx.Context) {
	if sctx == nil {
		return
	}
	sessVars := sctx.GetSessionVars()
	if sessVars == nil || len(sessVars.PreparedStmts) == 0 {
		return
	}
	for _, raw := range sessVars.PreparedStmts {
		ps, ok := raw.(*plannercore.PlanCacheStmt)
		if !ok || ps == nil || ps.CompiledOLTP == nil {
			continue
		}
		if c, ok := ps.CompiledOLTP.(*CompiledOLTPStmt); ok && c != nil {
			c.flushPendingBatch(sctx)
		}
	}
}

var uncompilableOLTPSentinel = struct{}{}

// TryCompileOLTPStmt attempts to attach a CompiledOLTPStmt onto a cacheable prepared statement
// after a warm PlanCache hit. Unsupported shapes mark ps.CompiledOLTP with a sentinel so compilation is not retried.
func TryCompileOLTPStmt(
	sctx sessionctx.Context,
	is infoschema.InfoSchema,
	ps *plannercore.PlanCacheStmt,
	stmtID uint32,
	finalPlan base.Plan,
	names []*types.FieldName,
) {
	if !config.ArchExecEngine || ps == nil || ps.CompiledOLTP != nil {
		return
	}
	if !ps.StmtCacheable || ps.UncacheableReason != "" || ps.HasUsePlanCacheHint ||
		ps.HasDynamicLimitsOrSubquery() {
		ps.CompiledOLTP = uncompilableOLTPSentinel
		return
	}
	sessVars := sctx.GetSessionVars()
	if !sessVars.FoundInPlanCache || sessVars.FoundInBinding || vardef.EnableInstancePlanCache.Load() {
		return
	}
	innerPlan := finalPlan
	if execPlan, ok := finalPlan.(*plannercore.Execute); ok {
		innerPlan = execPlan.Plan
		if len(names) == 0 {
			names = execPlan.OutputNames()
		}
	}
	if innerPlan == nil {
		return
	}
	dbNames, _ := ps.ResolvedTables()
	var dbLow string
	if len(dbNames) > 0 {
		dbLow = dbNames[0].L
	} else {
		dbLow = strings.ToLower(sessVars.CurrentDB)
	}

	var (
		kind       compiledOpKind
		isReadOnly bool
		pkUpd      *compiledPKUpdateKernel
		pkDel      *compiledPKDeleteKernel
		ptGet      *compiledPointGetKernel
		bptGet     *compiledBatchPointGetKernel
		ins        *compiledInsertKernel
	)

	switch p := innerPlan.(type) {
	case *physicalop.Update:
		pkUpd = tryCompilePKUpdate(sctx, is, dbLow, p)
		if pkUpd == nil {
			archDebugLogOnce("compile_skip_update", ps.StmtText, p.SelectPlan.TP())
			ps.CompiledOLTP = uncompilableOLTPSentinel
			return
		}
		kind = compiledOpPKUpdate
	case *physicalop.Delete:
		pkDel = tryCompilePKDelete(sctx, is, dbLow, p)
		if pkDel == nil {
			archDebugLogOnce("compile_skip_delete", ps.StmtText, "")
			ps.CompiledOLTP = uncompilableOLTPSentinel
			return
		}
		kind = compiledOpPKDelete
	case *physicalop.PointGetPlan:
		ptGet = tryCompilePointGet(sctx, is, dbLow, p, names)
		if ptGet == nil {
			archDebugLogOnce("compile_skip_pointget", ps.StmtText, "")
			ps.CompiledOLTP = uncompilableOLTPSentinel
			return
		}
		kind = compiledOpPointGet
		isReadOnly = !p.Lock
	case *physicalop.BatchPointGetPlan:
		if !config.ArchBatchPoint {
			ps.CompiledOLTP = uncompilableOLTPSentinel
			return
		}
		bptGet = tryCompileBatchPointGet(sctx, is, dbLow, p, nil, names)
		if bptGet == nil {
			archDebugLogOnce("compile_skip_batchpointget", ps.StmtText, "")
			ps.CompiledOLTP = uncompilableOLTPSentinel
			return
		}
		kind = compiledOpBatchPointGet
		isReadOnly = !p.Lock
	case *physicalop.PhysicalProjection:
		if config.ArchBatchPoint && len(p.Children()) == 1 {
			if childBPG, ok := p.Children()[0].(*physicalop.BatchPointGetPlan); ok {
				bptGet = tryCompileBatchPointGet(sctx, is, dbLow, childBPG, p, names)
				if bptGet != nil {
					kind = compiledOpBatchPointGet
					isReadOnly = !childBPG.Lock
					break
				}
			}
		}
		archDebugLogOnce("compile_skip_proj", ps.StmtText, "")
		ps.CompiledOLTP = uncompilableOLTPSentinel
		return
	case *physicalop.Insert:
		ins = tryCompileInsertValues(sctx, is, dbLow, p)
		if ins == nil {
			archDebugLogOnce("compile_skip_insert", ps.StmtText, "")
			ps.CompiledOLTP = uncompilableOLTPSentinel
			return
		}
		kind = compiledOpInsertValues
	default:
		archDebugLogOnce("compile_skip_other", ps.StmtText, innerPlan.TP())
		ps.CompiledOLTP = uncompilableOLTPSentinel
		return
	}
	archDebugLogOnce("compiled_ok", ps.StmtText, innerPlan.TP())

	pcv, _ := sessVars.PlanCacheValue.(*plannercore.PlanCacheValue)
	normSQL := ps.NormalizedSQL
	sqlDig := ps.SQLDigest
	if sqlDig == nil {
		normSQL, sqlDig = parser.NormalizeDigest(ps.StmtText)
	}
	var sqlDigStr string
	var sqlDigBytes []byte
	if sqlDig != nil {
		sqlDigStr = sqlDig.String()
		sqlDigBytes = sqlDig.Bytes()
	}

	normPlan := ps.NormalizedPlan
	planDig := ps.PlanDigest
	var binPlan string
	if pcv != nil {
		if pcv.PlanDigestObj != nil {
			normPlan = pcv.NormalizedPlan
			planDig = pcv.PlanDigestObj
		}
		binPlan = pcv.BinaryPlan
	}
	if planDig == nil && innerPlan.TP() != plancodec.TypePointGet {
		normPlan, planDig = plannercore.NormalizePlan(innerPlan)
	}
	var planDigStr string
	var planDigBytes []byte
	if planDig != nil && innerPlan.TP() != plancodec.TypePointGet {
		planDigStr = planDig.String()
		planDigBytes = planDig.Bytes()
	}

	stmtType := ps.PreparedAst.StmtType
	if stmtType == "" {
		stmtType = stmtctx.GetStmtLabel(context.Background(), ps.PreparedAst.Stmt)
	}

	c := &CompiledOLTPStmt{
		kind:            kind,
		ps:              ps,
		innerPlan:       innerPlan,
		isReadOnly:      isReadOnly,
		schemaVersion:   is.SchemaMetaVersion(),
		currentDB:       sessVars.CurrentDB,
		currentDBLow:    strings.ToLower(sessVars.CurrentDB),
		sqlMode:         sessVars.SQLMode,
		timeZone:        sessVars.Location(),
		stmtText:        ps.StmtText,
		stmtType:        stmtType,
		normalizedSQL:   normSQL,
		sqlDigest:       sqlDig,
		sqlDigestStr:    sqlDigStr,
		sqlDigestBytes:  sqlDigBytes,
		normalizedPlan:  normPlan,
		planDigest:      planDig,
		planDigestStr:   planDigStr,
		planDigestBytes: planDigBytes,
		binaryPlan:      binPlan,
		planCacheHitCnt: core_metrics.GetPlanCacheHitCounter(false),
		paramDatums:     make([]types.Datum, len(ps.Params)),
		paramDecs:       make([]types.MyDecimal, len(ps.Params)),
		pkUpdate:        pkUpd,
		pkDelete:        pkDel,
		pointGet:        ptGet,
		batchPointGet:   bptGet,
		insert:          ins,
	}
	execAst := &ast.ExecuteStmt{
		PrepStmt:   ps,
		PrepStmtId: stmtID,
	}
	execAst.SetText(nil, ps.StmtText)
	c.execStmtTpl = ExecStmt{
		InfoSchema:     is,
		Plan:           innerPlan,
		StmtNode:       execAst,
		Ctx:            sctx,
		isPreparedStmt: true,
		OutputNames:    names,
		PsStmt:         ps,
	}
	if ptGet != nil {
		ptGet.rs.compiled = c
	}
	if bptGet != nil {
		bptGet.rs.compiled = c
	}
	ps.CompiledOLTP = c
}

func isStandardOLTPTable(is infoschema.InfoSchema, dbLow string, tbl table.Table) (*tables.TableCommon, *model.TableInfo, bool) {
	if tbl == nil || !tbl.Type().IsNormalTable() {
		return nil, nil, false
	}
	tc, ok := tbl.(*tables.TableCommon)
	if !ok {
		return nil, nil, false
	}
	meta := tc.Meta()
	if meta == nil || meta.State != model.StatePublic || meta.GetPartitionInfo() != nil || meta.IsView() ||
		meta.TempTableType != model.TempTableNone ||
		meta.TableCacheStatusType != model.TableCacheStatusDisable ||
		meta.ExchangePartitionInfo != nil ||
		len(meta.ForeignKeys) > 0 ||
		len(tc.WritableConstraint()) > 0 {
		return nil, nil, false
	}
	if is != nil && dbLow != "" && len(is.GetTableReferredForeignKeys(dbLow, meta.Name.L)) > 0 {
		return nil, nil, false
	}
	cols := tc.Cols()
	if len(cols) == 0 || len(cols) != len(tc.WritableCols()) || len(cols) != len(meta.Columns) {
		return nil, nil, false
	}
	for i, c := range cols {
		if c.Offset != i || c.State != model.StatePublic || c.IsGenerated() || mysql.HasOnUpdateNowFlag(c.GetFlag()) {
			return nil, nil, false
		}
	}
	return tc, meta, true
}

func extractPKLookupFromPointGet(p *physicalop.PointGetPlan, meta *model.TableInfo) (compiledPKLookup, bool) {
	var lk compiledPKLookup
	if p.IsTableDual || p.PartitionIdx != nil || len(p.PartitionNames) > 0 || len(p.MaskingExprs) > 0 {
		return lk, false
	}
	if p.IndexInfo == nil {
		if !meta.PKIsHandle {
			return lk, false
		}
		paramIdx := -1
		var ft *types.FieldType
		if p.HandleConstant != nil && p.HandleConstant.ParamMarker != nil && p.HandleConstant.DeferredExpr == nil {
			paramIdx = p.HandleConstant.ParamMarker.Order()
			ft = p.HandleFieldType
		} else if len(p.AccessConditions) == 1 {
			pkCol := meta.GetPkColInfo()
			if pkCol == nil {
				return lk, false
			}
			colID, pIdx, ok := matchColEqParam(p.AccessConditions[0])
			if !ok || colID != pkCol.ID {
				return lk, false
			}
			paramIdx = pIdx
			ft = &pkCol.FieldType
		}
		if paramIdx < 0 || ft == nil {
			return lk, false
		}
		lk.isCommonHandle = false
		lk.intParamIdx = paramIdx
		lk.intFieldType = ft
		lk.unsignedHandle = mysql.HasUnsignedFlag(ft.GetFlag()) || p.UnsignedHandle
		lk.keyBuf = make([]byte, 0, 32)
		return lk, true
	}

	if !p.IndexInfo.Primary || !meta.IsCommonHandle {
		return lk, false
	}
	nCols := len(p.IndexInfo.Columns)
	if nCols == 0 {
		return lk, false
	}
	paramIdxs := make([]int, nCols)
	colTypes := make([]*types.FieldType, nCols)
	colOffs := make([]int, nCols)
	for i, idxCol := range p.IndexInfo.Columns {
		if idxCol.Length != types.UnspecifiedLength {
			return lk, false
		}
		colInfo := meta.Columns[idxCol.Offset]
		colOffs[i] = idxCol.Offset
		colTypes[i] = &colInfo.FieldType
		paramIdxs[i] = -1
	}

	if len(p.IndexConstants) == nCols {
		allMatched := true
		for i, con := range p.IndexConstants {
			if con == nil || con.ParamMarker == nil || con.DeferredExpr != nil {
				allMatched = false
				break
			}
			paramIdxs[i] = con.ParamMarker.Order()
			if i < len(p.ColsFieldType) && p.ColsFieldType[i] != nil {
				colTypes[i] = p.ColsFieldType[i]
			}
		}
		if !allMatched {
			return lk, false
		}
	} else if len(p.AccessConditions) == nCols {
		for _, cond := range p.AccessConditions {
			colID, pIdx, ok := matchColEqParam(cond)
			if !ok {
				return lk, false
			}
			matchedSlot := -1
			for i, off := range colOffs {
				if meta.Columns[off].ID == colID {
					matchedSlot = i
					break
				}
			}
			if matchedSlot < 0 || paramIdxs[matchedSlot] >= 0 {
				return lk, false
			}
			paramIdxs[matchedSlot] = pIdx
		}
		for _, idx := range paramIdxs {
			if idx < 0 {
				return lk, false
			}
		}
	} else {
		return lk, false
	}

	lk.isCommonHandle = true
	lk.commonParamIdxs = paramIdxs
	lk.commonColTypes = colTypes
	lk.commonColOffs = colOffs
	lk.pkVals = make([]types.Datum, nCols)
	lk.handleBuf = make([]byte, 0, 64)
	lk.keyBuf = make([]byte, 0, 96)
	return lk, true
}

func matchColEqParam(expr expression.Expression) (colID int64, paramIdx int, ok bool) {
	sf, isSF := expr.(*expression.ScalarFunction)
	if !isSF || sf.FuncName.L != ast.EQ {
		return 0, 0, false
	}
	args := sf.GetArgs()
	if len(args) != 2 {
		return 0, 0, false
	}
	if col, isCol := args[0].(*expression.Column); isCol {
		if con, isCon := args[1].(*expression.Constant); isCon && con.ParamMarker != nil && con.DeferredExpr == nil {
			return col.ID, con.ParamMarker.Order(), true
		}
	}
	if col, isCol := args[1].(*expression.Column); isCol {
		if con, isCon := args[0].(*expression.Constant); isCon && con.ParamMarker != nil && con.DeferredExpr == nil {
			return col.ID, con.ParamMarker.Order(), true
		}
	}
	return 0, 0, false
}

func (lk *compiledPKLookup) buildKey(
	tc types.Context,
	ec errctx.Context,
	tz *time.Location,
	recordPrefix kv.Key,
	params []types.Datum,
) (kv.Handle, kv.Key, bool, error) {
	if !lk.isCommonHandle {
		raw := &params[lk.intParamIdx]
		if raw.IsNull() {
			return nil, nil, false, nil
		}
		dVal, err := raw.ConvertTo(tc, lk.intFieldType)
		if err != nil {
			return nil, nil, false, nil
		}
		cmp, err := dVal.Compare(tc, raw, collate.GetCollator(lk.intFieldType.GetCollate()))
		if err != nil || cmp != 0 {
			return nil, nil, false, nil
		}
		var iv int64
		if lk.unsignedHandle && dVal.Kind() == types.KindUint64 {
			iv = int64(dVal.GetUint64())
		} else {
			iv, err = dVal.ToInt64(tc)
			if err != nil {
				return nil, nil, false, nil
			}
		}
		h := kv.IntHandle(iv)
		if config.ArchMemArenaGC {
			lk.keyBuf = tablecodec.AppendRecordKey(lk.keyBuf[:0], recordPrefix, h)
			return h, lk.keyBuf, true, nil
		}
		return h, tablecodec.EncodeRecordKey(recordPrefix, h), true, nil
	}

	for i, pIdx := range lk.commonParamIdxs {
		raw := &params[pIdx]
		if raw.IsNull() {
			return nil, nil, false, nil
		}
		ft := lk.commonColTypes[i]
		dVal, err := raw.ConvertTo(tc, ft)
		if err != nil {
			return nil, nil, false, nil
		}
		cmp, err := dVal.Compare(tc, raw, collate.GetCollator(ft.GetCollate()))
		if err != nil || cmp != 0 {
			return nil, nil, false, nil
		}
		if types.NeedRestoredData(ft) {
			return nil, nil, false, nil
		}
		lk.pkVals[i] = dVal
	}
	var err error
	var handleBytes []byte
	if config.ArchMemArenaGC {
		lk.handleBuf, err = codec.EncodeKey(tz, lk.handleBuf[:0], lk.pkVals...)
		handleBytes = lk.handleBuf
	} else {
		handleBytes, err = codec.EncodeKey(tz, nil, lk.pkVals...)
	}
	err = ec.HandleError(err)
	if err != nil {
		return nil, nil, false, err
	}
	h, err := kv.NewCommonHandle(handleBytes)
	if err != nil {
		return nil, nil, false, err
	}
	if config.ArchMemArenaGC {
		lk.keyBuf = tablecodec.AppendRecordKey(lk.keyBuf[:0], recordPrefix, h)
		return h, lk.keyBuf, true, nil
	}
	return h, tablecodec.EncodeRecordKey(recordPrefix, h), true, nil
}

func unwrapUpdatePointGet(sel base.PhysicalPlan, cols []*table.Column) *physicalop.PointGetPlan {
	slotToCurIdx := make([]int, len(cols))
	for i := range cols {
		slotToCurIdx[i] = i
	}
	cur := sel
	for cur != nil {
		switch x := cur.(type) {
		case *physicalop.PointGetPlan:
			sch := x.Schema()
			for i, col := range cols {
				idx := slotToCurIdx[i]
				if idx < 0 || idx >= sch.Len() || sch.Columns[idx].ID != col.ID {
					return nil
				}
			}
			return x
		case *physicalop.PhysicalUnionScan:
			if len(x.Conditions) != 0 || len(x.Children()) != 1 {
				return nil
			}
			cur = x.Children()[0]
		case *physicalop.PhysicalProjection:
			if len(x.Children()) != 1 {
				return nil
			}
			for i := range cols {
				idx := slotToCurIdx[i]
				if idx < 0 || idx >= len(x.Exprs) {
					return nil
				}
				cExpr, isCol := x.Exprs[idx].(*expression.Column)
				if !isCol {
					return nil
				}
				slotToCurIdx[i] = cExpr.Index
			}
			cur = x.Children()[0]
		default:
			return nil
		}
	}
	return nil
}

func tryCompilePKUpdate(sctx sessionctx.Context, is infoschema.InfoSchema, dbLow string, p *physicalop.Update) *compiledPKUpdateKernel {
	if p.IgnoreError || p.IsMultiTable || len(p.PartitionedTable) > 0 ||
		len(p.TblColPosInfos) != 1 || len(p.FKChecks) > 0 || len(p.FKCascades) > 0 ||
		p.VirtualAssignmentsOffset != len(p.OrderedList) || len(p.OrderedList) == 0 {
		return nil
	}
	posInfo := p.TblColPosInfos[0]
	rawTbl := p.TblID2Table[posInfo.TblID]
	tc, meta, ok := isStandardOLTPTable(is, dbLow, rawTbl)
	if !ok {
		return nil
	}
	cols := tc.Cols()
	if posInfo.Start != 0 || posInfo.End != len(cols) {
		return nil
	}
	pg := unwrapUpdatePointGet(p.SelectPlan, cols)
	if pg == nil || pg.TblInfo == nil || meta.ID != pg.TblInfo.ID {
		return nil
	}
	lk, ok := extractPKLookupFromPointGet(pg, meta)
	if !ok {
		return nil
	}

	pkMask := make([]bool, len(cols))
	if meta.PKIsHandle {
		for i, c := range cols {
			if mysql.HasPriKeyFlag(c.GetFlag()) {
				pkMask[i] = true
			}
		}
	} else if meta.IsCommonHandle {
		for _, off := range lk.commonColOffs {
			pkMask[off] = true
		}
	}

	indexedColMask := make([]bool, len(cols))
	hasSecondaryUniqueIdx := false
	for _, idx := range tc.Indices() {
		idxMeta := idx.Meta()
		if idxMeta.Primary && meta.IsCommonHandle {
			continue
		}
		if idxMeta.Unique {
			hasSecondaryUniqueIdx = true
		}
		for _, ic := range idxMeta.Columns {
			if ic.Offset >= 0 && ic.Offset < len(cols) {
				indexedColMask[ic.Offset] = true
			}
		}
	}

	assigns := make([]compiledAssign, 0, len(p.OrderedList))
	needEvalRow := false
	for _, asgn := range p.OrderedList {
		if asgn == nil || asgn.LazyErr != nil || asgn.Col == nil {
			return nil
		}
		colIdx := asgn.Col.Index
		if colIdx < 0 || colIdx >= len(cols) || pkMask[colIdx] {
			return nil
		}
		ca := classifyCompiledAssign(colIdx, cols[colIdx], asgn.Expr)
		if ca.kind == assignGeneralExpr {
			needEvalRow = true
		}
		assigns = append(assigns, ca)
	}

	rcCols := make([]rowcodec.ColInfo, len(cols))
	defVals := make([]types.Datum, len(cols))
	hasDefVal := make([]bool, len(cols))
	fts := make([]*types.FieldType, len(cols))
	for i, c := range cols {
		rcCols[i] = rowcodec.ColInfo{
			ID:         c.ID,
			IsPKHandle: meta.PKIsHandle && mysql.HasPriKeyFlag(c.GetFlag()),
			Ft:         &c.FieldType,
		}
		fts[i] = &c.FieldType
		if c.GetOriginDefaultValue() != nil || !mysql.HasNotNullFlag(c.GetFlag()) {
			d, err := table.GetColOriginDefaultValue(sctx.GetExprCtx(), c.ColumnInfo)
			if err != nil {
				return nil
			}
			defVals[i] = d
			hasDefVal[i] = true
		}
	}

	k := &compiledPKUpdateKernel{
		tbl:                   tc,
		tblInfo:               meta,
		lookup:                lk,
		lockWaitMS:            pg.LockWaitTime,
		rowDecoder:            rowcodec.NewDatumSliceDecoder(rcCols, sctx.GetSessionVars().Location()),
		defaultVals:           defVals,
		hasDefaultVal:         hasDefVal,
		indexedColMask:        indexedColMask,
		hasSecondaryUniqueIdx: hasSecondaryUniqueIdx,
		oldRow:         make([]types.Datum, len(cols)),
		newRow:         make([]types.Datum, len(cols)),
		rowDecs:        make([]types.MyDecimal, len(cols)),
		assignDecs:     make([]types.MyDecimal, len(assigns)),
		hasVal:         make([]bool, len(cols)),
		touched:        make([]bool, len(cols)),
		assigns:        assigns,
		needEvalRow:    needEvalRow,
	}
	if needEvalRow {
		k.evalRow = chunk.MutRowFromTypes(fts)
	}
	return k
}

func classifyCompiledAssign(colIdx int, col *table.Column, expr expression.Expression) compiledAssign {
	ca := compiledAssign{
		colIdx: colIdx,
		col:    col,
		kind:   assignGeneralExpr,
		expr:   expr,
	}
	inner := expr
	if sf, isSF := inner.(*expression.ScalarFunction); isSF && sf.FuncName.L == ast.Cast && len(sf.GetArgs()) == 1 &&
		!mysql.HasUnsignedFlag(col.GetFlag()) && (col.FieldType.EvalType() == types.ETInt || col.FieldType.EvalType() == types.ETDecimal) {
		inner = sf.GetArgs()[0]
	}
	if con, ok := inner.(*expression.Constant); ok && con.ParamMarker != nil && con.DeferredExpr == nil {
		ca.kind = assignSetParam
		ca.paramA = con.ParamMarker.Order()
		return ca
	}
	sf, ok := inner.(*expression.ScalarFunction)
	if !ok {
		return ca
	}
	fn := sf.FuncName.L
	if fn != ast.Plus && fn != ast.Minus {
		return ca
	}
	args := sf.GetArgs()
	if len(args) != 2 {
		return ca
	}
	if c0, isCol := args[0].(*expression.Column); isCol && c0.Index == colIdx {
		if p1, isCon := args[1].(*expression.Constant); isCon && p1.DeferredExpr == nil {
			if p1.ParamMarker != nil {
				if fn == ast.Plus {
					ca.kind = assignColAddParam
				} else {
					ca.kind = assignColSubParam
				}
				ca.paramA = p1.ParamMarker.Order()
				return ca
			}
			if p1.Value.Kind() == types.KindInt64 {
				if fn == ast.Plus {
					ca.kind = assignColAddIntConst
				} else {
					ca.kind = assignColSubIntConst
				}
				ca.intConst = p1.Value.GetInt64()
				return ca
			}
		}
	}
	if fn == ast.Plus {
		p0, ok0 := args[0].(*expression.Constant)
		p1, ok1 := args[1].(*expression.Constant)
		if ok0 && ok1 && p0.DeferredExpr == nil && p1.DeferredExpr == nil {
			if p0.ParamMarker != nil && p1.ParamMarker != nil {
				ca.kind = assignParamAddParam
				ca.paramA = p0.ParamMarker.Order()
				ca.paramB = p1.ParamMarker.Order()
				return ca
			}
			if p0.ParamMarker != nil && p1.ParamMarker == nil && p1.Value.Kind() == types.KindInt64 {
				ca.kind = assignParamAddIntConst
				ca.paramA = p0.ParamMarker.Order()
				ca.intConst = p1.Value.GetInt64()
				return ca
			}
		}
	}
	return ca
}

func tryCompilePointGet(
	sctx sessionctx.Context,
	is infoschema.InfoSchema,
	dbLow string,
	p *physicalop.PointGetPlan,
	names []*types.FieldName,
) *compiledPointGetKernel {
	if p.TblInfo == nil || len(names) != p.Schema().Len() || is == nil {
		return nil
	}
	rawTbl, ok := is.TableByID(context.Background(), p.TblInfo.ID)
	if !ok {
		return nil
	}
	tc, meta, ok := isStandardOLTPTable(is, dbLow, rawTbl)
	if !ok {
		return nil
	}
	for _, col := range p.Schema().Columns {
		if col.ID == model.ExtraPhysTblID || col.ID == model.ExtraRowChecksumID || col.ID == model.ExtraCommitTSID {
			return nil
		}
	}
	lk, ok := extractPKLookupFromPointGet(p, meta)
	if !ok {
		return nil
	}

	schema := p.Schema()
	dbName := ast.NewCIStr(p.DBName)
	rfs := make([]*resolve.ResultField, schema.Len())
	fieldTypes := make([]*types.FieldType, schema.Len())
	for i, col := range schema.Columns {
		name := names[i]
		colInfo := findColInfoByID(meta, col.ID)
		if colInfo == nil {
			return nil
		}
		ci := *colInfo
		ci.FieldType = *col.RetType
		rf := &resolve.ResultField{
			Column:       &ci,
			ColumnAsName: name.ColName,
			Table:        meta,
			TableAsName:  name.TblName,
			DBName:       dbName,
		}
		rfs[i] = rf
		fieldTypes[i] = col.RetType
	}

	rowDec := NewRowDecoder(sctx, schema, meta)
	chk := chunk.NewChunkWithCapacity(fieldTypes, 1)
	return &compiledPointGetKernel{
		tbl:          tc,
		tblInfo:      meta,
		schema:       schema,
		fieldTypes:   fieldTypes,
		lookup:       lk,
		lock:         p.Lock,
		lockWaitMS:   p.LockWaitTime,
		rowDecoder:   rowDec,
		rowChunk:     chk,
		resultFields: rfs,
	}
}

func findColInfoByID(meta *model.TableInfo, id int64) *model.ColumnInfo {
	for _, c := range meta.Columns {
		if c.ID == id {
			return c
		}
	}
	if id == model.ExtraHandleID {
		return model.NewExtraHandleColInfo()
	}
	return nil
}

func tryCompileInsertValues(
	sctx sessionctx.Context,
	is infoschema.InfoSchema,
	dbLow string,
	p *physicalop.Insert,
) *compiledInsertKernel {
	if p.IsReplace || p.IgnoreErr || p.SelectPlan != nil || len(p.OnDuplicate) > 0 ||
		len(p.FKChecks) > 0 || len(p.FKCascades) > 0 ||
		p.NeedFillDefaultValue || len(p.Lists) == 0 {
		return nil
	}
	tc, meta, ok := isStandardOLTPTable(is, dbLow, p.Table)
	if !ok || meta.ContainsAutoRandomBits() {
		return nil
	}
	cols := tc.Cols()
	for _, c := range cols {
		if mysql.HasAutoIncrementFlag(c.GetFlag()) {
			return nil
		}
	}

	var insertCols []*table.Column
	if len(p.Columns) == 0 {
		insertCols = cols
	} else {
		insertCols = make([]*table.Column, len(p.Columns))
		for i, cn := range p.Columns {
			col := table.FindCol(cols, cn.Name.L)
			if col == nil {
				return nil
			}
			insertCols[i] = col
		}
	}

	hasValMask := make([]bool, len(cols))
	for _, ic := range insertCols {
		if hasValMask[ic.Offset] {
			return nil
		}
		hasValMask[ic.Offset] = true
	}

	defaultVals := make([]types.Datum, len(cols))
	for i, c := range cols {
		if !hasValMask[i] {
			if c.DefaultIsExpr {
				return nil
			}
			d, err := table.GetColDefaultValue(sctx.GetExprCtx(), c.ToInfo())
			if err != nil {
				return nil
			}
			defaultVals[i] = d
		}
	}

	compiledLists := make([][]compiledInsertExpr, len(p.Lists))
	evalCtx := sctx.GetExprCtx().GetEvalCtx()
	for rIdx, rowExprs := range p.Lists {
		if len(rowExprs) != len(insertCols) {
			return nil
		}
		cRow := make([]compiledInsertExpr, len(rowExprs))
		for cIdx, expr := range rowExprs {
			if con, isCon := expr.(*expression.Constant); isCon && con.DeferredExpr == nil {
				if con.ParamMarker != nil {
					cRow[cIdx] = compiledInsertExpr{
						isParam:  true,
						paramIdx: con.ParamMarker.Order(),
					}
				} else {
					val, err := con.Eval(evalCtx, chunk.Row{})
					if err != nil {
						return nil
					}
					cRow[cIdx] = compiledInsertExpr{constVal: val}
				}
			} else {
				return nil
			}
		}
		compiledLists[rIdx] = cRow
	}

	nRows := len(compiledLists)
	rowLen := len(cols)
	slab := make([]types.Datum, nRows*rowLen)
	rows := make([][]types.Datum, nRows)
	for i := range nRows {
		rows[i] = slab[i*rowLen : (i+1)*rowLen]
	}

	return &compiledInsertKernel{
		tbl:         tc,
		tblInfo:     meta,
		insertCols:  insertCols,
		lists:       compiledLists,
		defaultVals: defaultVals,
		hasValMask:  hasValMask,
		rowLen:      rowLen,
		rowSlab:     slab,
		rows:        rows,
	}
}

// ExecuteCompiledOLTP runs the compiled OLTP statement if all session/schema/parameter invariants hold.
func ExecuteCompiledOLTP(
	ctx context.Context,
	sctx sessionctx.Context,
	ps *plannercore.PlanCacheStmt,
	binaryParams []param.BinaryParam,
) (rs sqlexec.RecordSet, handled bool, err error) {
	if !config.ArchExecEngine || ps == nil || ps.CompiledOLTP == nil {
		return nil, false, nil
	}
	c, ok := ps.CompiledOLTP.(*CompiledOLTPStmt)
	if !ok || c == nil || len(binaryParams) != len(ps.Params) {
		return nil, false, nil
	}

	sessVars := sctx.GetSessionVars()
	if sessVars.InRestrictedSQL ||
		!sessVars.EnablePreparedPlanCache ||
		sessVars.PlanCacheStrategy == vardef.TiDBPlanCacheStrategyHintOnly ||
		sessVars.CurrentDB != c.currentDB ||
		sessVars.SQLMode != c.sqlMode ||
		sessVars.Location() != c.timeZone ||
		sessVars.SelectLimit != math.MaxUint64 ||
		sessVars.SnapshotInfoschema != nil ||
		sessVars.TxnCtx.CouldRetry ||
		sessVars.TxnCtx.IsStaleness ||
		sessVars.BulkDMLEnabled ||
		sessVars.BatchCommit ||
		sessVars.HasStatusFlag(mysql.ServerStatusCursorExists) ||
		len(sessVars.StmtCtx.SetVarHintRestore) > 0 ||
		vardef.RestrictedReadOnly.Load() ||
		vardef.VarTiDBSuperReadOnly.Load() ||
		vardef.EnableInstancePlanCache.Load() ||
		sessVars.EnablePlanReplayedContinuesCapture ||
		traceevent.IsEnabled(traceevent.StmtLifecycle) ||
		traceevent.IsEnabled(traceevent.StmtPlan) ||
		traceevent.GetFlightRecorder() != nil {
		return nil, false, nil
	}
	if sessVars.GetMaxExecutionTime() > 0 || sessVars.DMLMaxExecutionTime > 0 || sessVars.TxnReadTS.PeakTxnReadTS() > 0 {
		return nil, false, nil
	}
	dom := domain.GetDomain(sctx)
	if dom == nil || dom.ExpiredTimeStamp4PC().Compare(sessVars.LastUpdateTime4PC) > 0 {
		return nil, false, nil
	}

	if len(c.paramTps) == len(binaryParams) {
		for i := range binaryParams {
			if !binaryParams[i].IsNull && (binaryParams[i].Tp != c.paramTps[i] || binaryParams[i].IsUnsigned != c.paramUnsigned[i]) {
				archDebugLogOnce("fallback_param_tp", c.stmtText, "")
				return nil, false, nil
			}
		}
	}

	txnMgr := sessiontxn.GetTxnManager(sctx)
	if !sessVars.InTxn() {
		if err := txnMgr.EnterNewTxn(ctx, &sessiontxn.EnterNewTxnRequest{
			Type:    sessiontxn.EnterNewTxnDefault,
			TxnMode: sessVars.TxnMode,
		}); err != nil {
			archDebugLogOnce("fallback_enter_txn", c.stmtText, err.Error())
			return nil, false, nil
		}
	}
	is := txnMgr.GetTxnInfoSchema()
	if is == nil || !plannercore.FastCheckAndLockMDLForCompiled(sctx, is, ps, c.isReadOnly) {
		archDebugLogOnce("fallback_mdl", c.stmtText, "")
		return nil, false, nil
	}

	var sc *stmtctx.StatementContext
	if config.ArchMemArenaGC {
		sc = sessVars.InitStatementContext()
	} else {
		prevMT, prevDT := sessVars.StmtCtx.MemTracker, sessVars.StmtCtx.DiskTracker
		sc = stmtctx.NewStmtCtx()
		sc.MemTracker = prevMT
		sc.DiskTracker = prevDT
		sessVars.StmtCtx = sc
	}
	sc.SetTimeZone(c.timeZone)
	sc.TaskID = stmtctx.AllocateTaskID()
	sc.IsReadOnly = c.isReadOnly
	sc.StmtType = c.stmtType
	sc.OriginalSQL = c.stmtText
	sc.ResourceGroupName = sessVars.ResourceGroupName
	sc.SetPlan(c.innerPlan)
	if config.ArchObsZeroLoss {
		sc.InitSQLDigestWithStr(c.normalizedSQL, c.sqlDigest, c.sqlDigestStr)
		sc.SetPlanDigest(c.normalizedPlan, c.planDigest)
		if c.binaryPlan != "" {
			sc.SetBinaryPlan(c.binaryPlan)
		}
	}
	sc.SetCacheType(contextutil.SessionPrepared)
	sc.EnablePlanCache()
	switch c.kind {
	case compiledOpPKUpdate:
		sc.InUpdateStmt = true
	case compiledOpPKDelete:
		sc.InDeleteStmt = true
	case compiledOpInsertValues:
		sc.InInsertStmt = true
	case compiledOpPointGet, compiledOpBatchPointGet:
		sc.InSelectStmt = true
		sc.Priority = kv.PriorityHigh
	}
	sessVars.SQLKiller.Reset()
	sessVars.SQLKiller.ConnID.Store(sessVars.ConnectionID)
	sessVars.FoundInPlanCache = true
	sessVars.FoundInBinding = false
	sessVars.DurationParse = 0

	var decErr error
	var activeParams []types.Datum
	if config.ArchMemArenaGC {
		c.paramDatums, c.paramDecs, decErr = expression.DecodeBinaryParamsToDatums(
			sc.TypeCtx(), binaryParams, c.paramDatums, c.paramDecs,
		)
		activeParams = c.paramDatums
	} else {
		exprParams, eErr := expression.ExecBinaryParam(sc.TypeCtx(), binaryParams)
		decErr = eErr
		if decErr == nil {
			activeParams = make([]types.Datum, len(exprParams))
			evalCtx := sctx.GetExprCtx().GetEvalCtx()
			for i, ep := range exprParams {
				activeParams[i], decErr = ep.Eval(evalCtx, chunk.Row{})
				if decErr != nil {
					break
				}
			}
			c.paramDatums = activeParams
		}
	}
	if decErr != nil {
		return nil, false, nil
	}
	if len(c.paramTps) != len(binaryParams) {
		c.paramTps = make([]byte, len(binaryParams))
		c.paramUnsigned = make([]bool, len(binaryParams))
		for i := range binaryParams {
			c.paramTps[i] = binaryParams[i].Tp
			c.paramUnsigned[i] = binaryParams[i].IsUnsigned
		}
	}

	var (
		pkHandle  kv.Handle
		recordKey kv.Key
	)
	switch c.kind {
	case compiledOpPKUpdate:
		var okKey bool
		pkHandle, recordKey, okKey, decErr = c.pkUpdate.lookup.buildKey(
			sc.TypeCtx(), sc.ErrCtx(), c.timeZone, c.pkUpdate.tbl.RecordPrefix(), activeParams,
		)
		if decErr != nil || !okKey {
			archDebugLogOnce("fallback_buildkey_upd", c.stmtText, "")
			return nil, false, nil
		}
	case compiledOpPKDelete:
		var okKey bool
		pkHandle, recordKey, okKey, decErr = c.pkDelete.lookup.buildKey(
			sc.TypeCtx(), sc.ErrCtx(), c.timeZone, c.pkDelete.tbl.RecordPrefix(), activeParams,
		)
		if decErr != nil || !okKey {
			archDebugLogOnce("fallback_buildkey_del", c.stmtText, "")
			return nil, false, nil
		}
	case compiledOpPointGet:
		var okKey bool
		pkHandle, recordKey, okKey, decErr = c.pointGet.lookup.buildKey(
			sc.TypeCtx(), sc.ErrCtx(), c.timeZone, c.pointGet.tbl.RecordPrefix(), activeParams,
		)
		if decErr != nil || !okKey {
			archDebugLogOnce("fallback_buildkey_pg", c.stmtText, "")
			return nil, false, nil
		}
	case compiledOpBatchPointGet:
		okKeys, bErr := c.batchPointGet.buildKeys(
			sc.TypeCtx(), sc.ErrCtx(), c.timeZone, c.batchPointGet.tbl.RecordPrefix(), activeParams,
		)
		if bErr != nil || !okKeys {
			archDebugLogOnce("fallback_buildkey_bpg", c.stmtText, "")
			return nil, false, nil
		}
	}

	handled = true
	now := time.Now()
	sessVars.StartTime = now
	sessVars.DurationCompile = 0
	plannercore.SetParameterDatumsIntoSCtx(sctx.GetPlanCtx(), nil, activeParams)
	inBytesBefore := sessVars.InPacketBytes.Load()
	if vardef.EnableResourceControl.Load() {
		if rm := dom.RunawayManager(); rm != nil {
			sc.RunawayChecker = rm.DeriveChecker(sc.ResourceGroupName, c.stmtText, c.sqlDigestStr, c.planDigestStr, now)
			if sc.RunawayChecker != nil {
				switchGroupName, rErr := sc.RunawayChecker.BeforeExecutor()
				if rErr != nil {
					c.finishCompiled(ctx, sctx, 0, 0, inBytesBefore, rErr)
					return nil, true, rErr
				}
				if len(switchGroupName) > 0 {
					sc.ResourceGroupName = switchGroupName
				}
			}
		}
	}
	c.planCacheHitCnt.Inc()
	if config.ArchObsZeroLoss {
		c.ensureMetrics(sessVars).stmtNodeCounter.Inc()
	} else {
		db := strings.ToLower(sessVars.CurrentDB)
		if db == "" {
			db = metrics.LblGeneral
		}
		metrics.StmtNodeCounter.WithLabelValues(c.stmtType, db, sc.ResourceGroupName).Inc()
	}

	cmdByte := byte(atomic.LoadUint32(&sessVars.CommandValue))
	if pi, ok := sctx.(processinfoSetter); ok {
		pi.SetProcessInfo(c.stmtText, now, cmdByte, 0)
	}

	if err = txnMgr.OnStmtStart(ctx, c.execStmtTpl.StmtNode); err != nil {
		c.finishCompiled(ctx, sctx, 0, 0, inBytesBefore, err)
		return nil, true, err
	}
	if err = sessiontxn.AdviseOptimizeWithPlanAndThenWarmUp(sctx, c.innerPlan); err != nil {
		txnMgr.OnStmtEnd()
		c.finishCompiled(ctx, sctx, 0, 0, inBytesBefore, err)
		return nil, true, err
	}

	c.execStmtTpl.InfoSchema = is
	if config.ArchObsZeroLoss {
		ctx = c.observeTopProfilingBegin(ctx, sctx, sessVars, sc)
	} else {
		c.execStmtTpl.GoCtx = ctx
		ctx = c.execStmtTpl.observeStmtBeginForTopProfiling(ctx)
	}
	c.execStmtTpl.GoCtx = ctx

	var retryCount uint
	switch c.kind {
	case compiledOpPKUpdate:
		retryCount, err = c.runPKUpdate(ctx, sctx, txnMgr, pkHandle, recordKey)
		txnMgr.OnStmtEnd()
		var txnTS uint64
		if txn, _ := sctx.Txn(false); txn != nil && txn.Valid() {
			txnTS = txn.StartTS()
		}
		err = c.finalizeDMLTxn(ctx, sctx, err)
		c.finishCompiled(ctx, sctx, txnTS, retryCount, inBytesBefore, err)
		sessVars.TxnCtx.StatementCount++
		return nil, true, err

	case compiledOpPKDelete:
		retryCount, err = c.runPKDelete(ctx, sctx, txnMgr, pkHandle, recordKey)
		txnMgr.OnStmtEnd()
		var txnTS uint64
		if txn, _ := sctx.Txn(false); txn != nil && txn.Valid() {
			txnTS = txn.StartTS()
		}
		err = c.finalizeDMLTxn(ctx, sctx, err)
		c.finishCompiled(ctx, sctx, txnTS, retryCount, inBytesBefore, err)
		sessVars.TxnCtx.StatementCount++
		return nil, true, err

	case compiledOpInsertValues:
		retryCount, err = c.runInsertValues(ctx, sctx, txnMgr)
		txnMgr.OnStmtEnd()
		var txnTS uint64
		if txn, _ := sctx.Txn(false); txn != nil && txn.Valid() {
			txnTS = txn.StartTS()
		}
		err = c.finalizeDMLTxn(ctx, sctx, err)
		c.finishCompiled(ctx, sctx, txnTS, retryCount, inBytesBefore, err)
		sessVars.TxnCtx.StatementCount++
		return nil, true, err

	case compiledOpPointGet:
		var txnTS uint64
		retryCount, txnTS, err = c.runPointGet(ctx, sctx, txnMgr, pkHandle, recordKey)
		if err != nil {
			txnMgr.OnStmtEnd()
			_ = c.finalizeDMLTxn(ctx, sctx, err)
			c.finishCompiled(ctx, sctx, txnTS, retryCount, inBytesBefore, err)
			sessVars.TxnCtx.StatementCount++
			return nil, true, err
		}
		rs := &c.pointGet.rs
		rs.ctx = ctx
		rs.sctx = sctx
		rs.txnTS = txnTS
		rs.retryCount = retryCount
		rs.inBytesBefore = inBytesBefore
		rs.returnedRows = 0
		rs.delivered = false
		rs.closed = false
		sessVars.TxnCtx.StatementCount++
		return rs, true, nil

	case compiledOpBatchPointGet:
		var txnTS uint64
		retryCount, txnTS, err = c.runBatchPointGet(ctx, sctx, txnMgr)
		if err != nil {
			txnMgr.OnStmtEnd()
			_ = c.finalizeDMLTxn(ctx, sctx, err)
			c.finishCompiled(ctx, sctx, txnTS, retryCount, inBytesBefore, err)
			sessVars.TxnCtx.StatementCount++
			return nil, true, err
		}
		rs := &c.batchPointGet.rs
		rs.ctx = ctx
		rs.sctx = sctx
		rs.txnTS = txnTS
		rs.retryCount = retryCount
		rs.inBytesBefore = inBytesBefore
		rs.returnedRows = 0
		rs.delivered = false
		rs.closed = false
		sessVars.TxnCtx.StatementCount++
		return rs, true, nil
	}

	return nil, false, nil
}

func (c *CompiledOLTPStmt) ensureMetrics(sessVars *variable.SessionVars) *CompiledOLTPStmt {
	db := c.currentDBLow
	if db == "" {
		db = metrics.LblGeneral
	}
	rg := sessVars.StmtCtx.ResourceGroupName
	if c.queryDurObserver == nil || c.metricDB != db || c.metricRG != rg {
		c.metricDB = db
		c.metricRG = rg
		c.queryDurObserver = metrics.QueryDurationHistogram.WithLabelValues(c.stmtType, db, rg)
		c.stmtNodeCounter = metrics.StmtNodeCounter.WithLabelValues(c.stmtType, db, rg)
	}
	return c
}

func (c *CompiledOLTPStmt) observeTopProfilingBegin(
	ctx context.Context,
	sctx sessionctx.Context,
	vars *variable.SessionVars,
	sc *stmtctx.StatementContext,
) context.Context {
	topSQL, topRU := topsqlstate.TopSQLEnabled(), topsqlstate.TopRUEnabled()
	topProfiling := topSQL || topRU
	if !topProfiling && (c.kind == compiledOpPointGet || c.kind == compiledOpBatchPointGet) {
		return ctx
	}
	stats := sctx.GetStmtStats()
	if stats != nil {
		if !config.ArchConcLockFree || topRU {
			var beginInfo stmtstats.ExecBeginInfo
			beginInfo.InNetworkBytes = vars.InPacketBytes.Load()
			beginInfo.TopRUEnabled = topRU
			if topRU {
				beginInfo.Ctx = ctx
				if vars.User != nil {
					beginInfo.User = vars.User.String()
				}
				beginInfo.RUVersion = stmtstats.DefaultRUVersion()
				if do := domain.GetDomain(sctx); do != nil {
					beginInfo.RUVersion = stmtstats.NormalizeRUVersion(do.GetRUVersion())
				}
			}
			stats.OnExecutionBegin(c.sqlDigestBytes, c.planDigestBytes, &beginInfo)
		}
		if topSQL {
			sc.KvExecCounter = stats.CreateKvExecCounterFromDigest(
				stmtstats.BinaryDigest(c.sqlDigestBytes),
				stmtstats.BinaryDigest(c.planDigestBytes),
			)
		}
	}
	if !topProfiling {
		return topsql.AttachSQLAndPlanInfo(ctx, c.sqlDigest, c.planDigest)
	}
	topsql.RegisterSQL(c.normalizedSQL, c.sqlDigest, false)
	sc.IsSQLRegistered.Store(true)
	sc.IsSQLAndPlanRegistered.Store(true)
	if len(c.normalizedPlan) > 0 && c.planDigest != nil {
		topsql.RegisterPlan(c.normalizedPlan, c.planDigest)
	}
	return topsql.AttachSQLAndPlanInfo(ctx, c.sqlDigest, c.planDigest)
}

func (c *CompiledOLTPStmt) finalizeDMLTxn(ctx context.Context, sctx sessionctx.Context, execErr error) error {
	sessVars := sctx.GetSessionVars()
	if execErr != nil {
		execErr = NormalizeStmtCancellationError(sessVars, execErr)
		sctx.StmtRollback(ctx, false)
		if !sessVars.InTxn() {
			FlushSessionCompiledOLTPStats(sctx)
			sctx.RollbackTxn(ctx)
		} else if txn, _ := sctx.Txn(false); txn != nil && txn.Valid() &&
			(kv.ErrSharedLockLost.Equal(execErr) || (txn.IsPessimistic() && exeerrors.ErrDeadlock.Equal(execErr))) {
			FlushSessionCompiledOLTPStats(sctx)
			sctx.RollbackTxn(ctx)
		}
		return execErr
	}
	sctx.StmtCommit(ctx)
	if !sessVars.InTxn() {
		FlushSessionCompiledOLTPStats(sctx)
		if txn, _ := sctx.Txn(false); txn != nil && txn.Valid() {
			if err := sctx.CommitTxn(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *CompiledOLTPStmt) flushPendingBatch(sctx sessionctx.Context) {
	b := &c.pendingBatch
	if b.summaryCount == 0 && b.topSQLCount == 0 {
		return
	}
	sessVars := sctx.GetSessionVars()
	if b.summaryCount > 0 && stmtsummaryv2.Enabled() {
		var userString string
		if sessVars.User != nil {
			userString = sessVars.User.Username
		}
		isInternal := len(userString) == 0 && !sessVars.InExplainExplore
		if !isInternal || stmtsummaryv2.EnabledInternal() {
			charset, collation := sessVars.GetCharsetInfo()
			if sessVars.CacheStmtExecInfo == nil {
				sessVars.CacheStmtExecInfo = &stmtsummary.StmtExecInfo{}
			}
			info := sessVars.CacheStmtExecInfo
			var dummyDetail clientutilExecDetails
			*info = stmtsummary.StmtExecInfo{
				SchemaName:        c.currentDBLow,
				NormalizedSQL:     c.normalizedSQL,
				Digest:            c.sqlDigestStr,
				PlanDigest:        c.planDigestStr,
				User:              userString,
				TotalLatency:      b.summarySumLat,
				StmtCtx:           sessVars.StmtCtx,
				StartTime:         b.lastStartTime,
				IsInternal:        isInternal,
				Succeed:           true,
				PlanInCache:       true,
				ExecRetryCount:    b.summaryRetries,
				ResultRows:        b.summaryRows,
				TiKVExecDetails:   &dummyDetail.detail,
				Prepared:          true,
				KeyspaceName:      keyspace.GetKeyspaceNameBySettings(),
				ResourceGroupName: sessVars.StmtCtx.ResourceGroupName,
				LazyInfo:          &c.execStmtTpl,
				SampleParams:      sessVars.PlanCacheParams,
				BatchCount:        b.summaryCount,
				BatchMaxLatency:   b.summaryMaxLat,
				BatchMinLatency:   b.summaryMinLat,
				BatchAffectedRows: b.summaryAffected,
				HasBatchAffected:  true,
			}
			info.Charset = charset
			info.Collation = collation
			stmtsummaryv2.Add(info)
		}
	}
	if b.topSQLCount > 0 {
		if stats := sctx.GetStmtStats(); stats != nil && topsqlstate.TopSQLEnabled() {
			stats.OnExecutionBatch(
				c.sqlDigestBytes,
				c.planDigestBytes,
				b.topSQLCount,
				b.topSQLDurNs,
				b.topSQLInB,
				b.topSQLOutB,
			)
		}
	}
	*b = sessionPendingObsBatch{}
}

type clientutilExecDetails struct {
	detail clientutil.ExecDetails
}

func (c *CompiledOLTPStmt) finishCompiled(
	ctx context.Context,
	sctx sessionctx.Context,
	txnTS uint64,
	retryCount uint,
	inBytesBefore uint64,
	execErr error,
) {
	if !config.ArchObsZeroLoss {
		c.execStmtTpl.retryCount = retryCount
		c.execStmtTpl.FinishExecuteStmt(txnTS, execErr, false)
		return
	}

	sessVars := sctx.GetSessionVars()
	sc := sessVars.StmtCtx
	sc.ExecRetryCount += uint64(retryCount)
	succ := execErr == nil
	costTime := time.Since(sessVars.StartTime)

	cfg := config.GetGlobalConfig()
	if sc.WriteSlowLog || len(sessVars.SlowLogRules.EffectiveFields) != 0 || log.GetLevel() <= zapcore.DebugLevel {
		c.execStmtTpl.retryCount = retryCount
		c.execStmtTpl.LogSlowQuery(txnTS, succ, false, 0)
	} else if cfg.Instance.EnableSlowLog.Load() {
		threshold := time.Duration(atomic.LoadUint64(&cfg.Instance.SlowThreshold)) * time.Millisecond
		if costTime >= threshold {
			c.execStmtTpl.retryCount = retryCount
			c.execStmtTpl.LogSlowQuery(txnTS, succ, false, 0)
		}
	}

	topRU := topsqlstate.TopRUEnabled()
	canMicroBatch := config.ArchConcLockFree && succ && retryCount == 0 && !topRU && sc.WarningCount() == 0

	if canMicroBatch {
		sessVars.SetPrevStmtDigest(c.sqlDigestStr)
		b := &c.pendingBatch
		if stmtsummaryv2.Enabled() {
			if b.summaryCount == 0 {
				b.summaryMinLat = costTime
				b.summaryMaxLat = costTime
			} else {
				if costTime > b.summaryMaxLat {
					b.summaryMaxLat = costTime
				}
				if costTime < b.summaryMinLat {
					b.summaryMinLat = costTime
				}
			}
			b.summaryCount++
			b.summarySumLat += costTime
			b.summaryAffected += sc.AffectedRows()
			b.summaryRows += sc.GetResultRowsCount()
			b.lastStartTime = sessVars.StartTime
		}
		if sctx.GetStmtStats() != nil && topsqlstate.TopSQLEnabled() {
			b.topSQLCount++
			if ns := costTime.Nanoseconds(); ns > 0 {
				b.topSQLDurNs += uint64(ns)
			}
			b.topSQLInB += inBytesBefore
			b.topSQLOutB += sessVars.OutPacketBytes.Load()
		}
		if b.summaryCount >= compiledObsMicroBatchMax || b.topSQLCount >= compiledObsMicroBatchMax {
			c.flushPendingBatch(sctx)
		}
	} else {
		if config.ArchConcLockFree {
			c.flushPendingBatch(sctx)
		}
		if stmtsummaryv2.Enabled() {
			var userString string
			if sessVars.User != nil {
				userString = sessVars.User.Username
			}
			isInternal := len(userString) == 0 && !sessVars.InExplainExplore
			if !isInternal || stmtsummaryv2.EnabledInternal() {
				sessVars.SetPrevStmtDigest(c.sqlDigestStr)
				charset, collation := sessVars.GetCharsetInfo()
				execDetail := sc.GetExecDetails()
				_, tikvExecDetail, _ := execdetails.GetExecDetailsFromContext(ctx)
				if sessVars.CacheStmtExecInfo == nil {
					sessVars.CacheStmtExecInfo = &stmtsummary.StmtExecInfo{}
				}
				info := sessVars.CacheStmtExecInfo
				*info = stmtsummary.StmtExecInfo{
					SchemaName:        c.currentDBLow,
					NormalizedSQL:     c.normalizedSQL,
					Digest:            c.sqlDigestStr,
					PlanDigest:        c.planDigestStr,
					User:              userString,
					TotalLatency:      costTime,
					StmtCtx:           sc,
					ExecDetail:        execDetail,
					StartTime:         sessVars.StartTime,
					IsInternal:        isInternal,
					Succeed:           succ,
					PlanInCache:       true,
					ExecRetryCount:    retryCount,
					ResultRows:        sc.GetResultRowsCount(),
					TiKVExecDetails:   &tikvExecDetail,
					Prepared:          true,
					KeyspaceName:      keyspace.GetKeyspaceNameBySettings(),
					ResourceGroupName: sc.ResourceGroupName,
					LazyInfo:          &c.execStmtTpl,
					SampleParams:      sessVars.PlanCacheParams,
				}
				info.Charset = charset
				info.Collation = collation
				stmtsummaryv2.Add(info)
			}
		} else {
			sessVars.SetPrevStmtDigest("")
		}

		if stats := sctx.GetStmtStats(); stats != nil {
			if topsqlstate.TopSQLEnabled() || topRU {
				if config.ArchConcLockFree && !topRU {
					var beginInfo stmtstats.ExecBeginInfo
					beginInfo.InNetworkBytes = inBytesBefore
					stats.OnExecutionBegin(c.sqlDigestBytes, c.planDigestBytes, &beginInfo)
				}
				var finishInfo stmtstats.ExecFinishInfo
				finishInfo.OutNetworkBytes = sessVars.OutPacketBytes.Load()
				finishInfo.ExecDuration = costTime
				finishInfo.TopRUEnabled = topRU
				if topRU && sessVars.User != nil {
					finishInfo.User = sessVars.User.String()
				}
				stats.OnExecutionFinished(c.sqlDigestBytes, c.planDigestBytes, &finishInfo)
			} else {
				stats.ClearRUExecContext()
			}
		}
	}

	c.execStmtTpl.updatePrevStmt()
	if affected := sc.AffectedRows(); affected > 0 {
		switch c.kind {
		case compiledOpInsertValues:
			metrics.AffectedRowsCounterInsert.Add(float64(affected))
		case compiledOpPKUpdate:
			metrics.AffectedRowsCounterUpdate.Add(float64(affected))
		case compiledOpPKDelete:
			metrics.AffectedRowsCounterDelete.Add(float64(affected))
		}
	}
	costSec := costTime.Seconds()
	executor_metrics.SessionExecuteRunDurationGeneral.Observe(costSec)
	c.ensureMetrics(sessVars).queryDurObserver.Observe(costSec)
	sctx.ReportUsageStats()
	if plugin.IsEnable(plugin.Audit) {
		c.execStmtTpl.logAudit()
	}
}

func (c *CompiledOLTPStmt) runPKUpdate(
	ctx context.Context,
	sctx sessionctx.Context,
	txnMgr sessiontxn.TxnManager,
	h kv.Handle,
	recordKey kv.Key,
) (retryCount uint, err error) {
	k := c.pkUpdate
	sessVars := sctx.GetSessionVars()
	sc := sessVars.StmtCtx
	k.rowDecoder.SetLocation(c.timeZone)

	txn, err := sctx.Txn(true)
	if err != nil {
		return 0, err
	}
	setOptionForTopSQL(sc, txn)

	if sessVars.TxnCtx.IsPessimistic && sessVars.InTxn() {
		if err = txnMgr.OnPessimisticStmtStart(ctx); err != nil {
			return 0, err
		}
		defer func() {
			err1 := txnMgr.OnPessimisticStmtEnd(ctx, err == nil)
			if err == nil && err1 != nil {
				err = err1
			}
		}()
	}

	maxRetry := config.GetGlobalConfig().PessimisticTxn.MaxRetryCount
	for {
		sessVars.TxnCtx.ResetUnchangedKeysForLock()
		isPessimistic := sessVars.TxnCtx.IsPessimistic
		var oldVal []byte
		var gotValFromRC bool

		if isPessimistic {
			rc := sessVars.IsPessimisticReadConsistency()
			alreadyLocked := false
			valExists := false
			if config.ArchConcLockFree {
				if checker, ok := txn.(kv.ExclusiveLockChecker); ok {
					alreadyLocked, valExists = checker.IsExclusivelyLockedKey(recordKey)
				}
			}
			if alreadyLocked {
				if rc && !valExists {
					return retryCount, nil
				}
			} else {
				lockCtx, lErr := newLockCtx(sctx, k.lockWaitMS, 1, false)
				if lErr != nil {
					return retryCount, lErr
				}
				lockCtx.LockOnlyIfExists = rc
				lockCtx.InitReturnValues(1)
				lErr = doLockKeys(ctx, sctx, lockCtx, recordKey)
				if lErr != nil {
					if _, isDeadlock := errors.Cause(lErr).(*tikverr.ErrDeadlock); isDeadlock {
						return retryCount, exeerrors.ErrDeadlock
					}
					action, actErr := txnMgr.OnStmtErrorForNextAction(ctx, sessiontxn.StmtErrAfterPessimisticLock, lErr)
					if actErr != nil {
						return retryCount, actErr
					}
					if action != sessiontxn.StmtActionRetryReady {
						return retryCount, lErr
					}
					if retryCount >= maxRetry {
						return retryCount, errors.New("pessimistic lock retry limit reached")
					}
					retryCount++
					if rErr := txnMgr.OnStmtRetry(ctx); rErr != nil {
						return retryCount, rErr
					}
					if _, rErr := txnMgr.GetStmtForUpdateTS(); rErr != nil {
						return retryCount, rErr
					}
					sctx.StmtRollback(ctx, true)
					sc.ResetForRetry()
					continue
				}
				lockCtx.IterateValuesNotLocked(func(keyBytes, valBytes []byte) {
					sessVars.TxnCtx.SetPessimisticLockCache(keyBytes, valBytes)
				})
				if rc {
					if rv, exists := lockCtx.Values[string(recordKey)]; exists {
						if rv.Exists {
							oldVal = rv.Value
							gotValFromRC = true
						} else if !rv.AlreadyLocked {
							return retryCount, nil
						}
					} else {
						return retryCount, nil
					}
				}
			}
			sessVars.TxnCtx.UpdateDeltaForTable(k.tblInfo.ID, 0, 0)
		}

		if !gotValFromRC {
			oldVal, err = readPointValueInTxn(ctx, sessVars, txnMgr, txn, recordKey, isPessimistic)
			if err != nil {
				return retryCount, err
			}
		}
		if len(oldVal) == 0 {
			return retryCount, nil
		}

		if err = k.rowDecoder.DecodeToDatumSlice(oldVal, k.oldRow, k.rowDecs, k.hasVal, config.ArchMemArenaGC); err != nil {
			return retryCount, err
		}
		cols := k.tbl.Cols()
		if !k.lookup.isCommonHandle {
			for i, col := range cols {
				if !k.hasVal[i] {
					if mysql.HasPriKeyFlag(col.GetFlag()) {
						if mysql.HasUnsignedFlag(col.GetFlag()) {
							k.oldRow[i].SetUint64(uint64(h.IntValue()))
						} else {
							k.oldRow[i].SetInt64(h.IntValue())
						}
					} else if k.hasDefaultVal[i] {
						k.oldRow[i] = k.defaultVals[i]
					} else {
						d, defErr := table.GetColOriginDefaultValue(sctx.GetExprCtx(), col.ColumnInfo)
						if defErr != nil {
							return retryCount, defErr
						}
						k.oldRow[i] = d
					}
				}
			}
		} else {
			for pkSlot, colOff := range k.lookup.commonColOffs {
				if !k.hasVal[colOff] {
					k.oldRow[colOff] = k.lookup.pkVals[pkSlot]
					k.hasVal[colOff] = true
				}
			}
			for i, col := range cols {
				if !k.hasVal[i] {
					if k.hasDefaultVal[i] {
						k.oldRow[i] = k.defaultVals[i]
					} else {
						d, defErr := table.GetColOriginDefaultValue(sctx.GetExprCtx(), col.ColumnInfo)
						if defErr != nil {
							return retryCount, defErr
						}
						k.oldRow[i] = d
					}
				}
			}
		}

		copy(k.newRow, k.oldRow)
		clear(k.touched)
		if k.needEvalRow {
			k.evalRow.SetDatums(k.oldRow...)
		}

		tc := sc.TypeCtx()
		evalCtx := sctx.GetExprCtx().GetEvalCtx()
		binCollator := collate.GetBinaryCollator()
		changed := false
		touchedIndexedCol := false

		for aIdx := range k.assigns {
			a := &k.assigns[aIdx]
			val, evalErr := c.evalCompiledAssign(a, aIdx, k, evalCtx)
			if evalErr != nil {
				return retryCount, evalErr
			}
			casted, castErr := table.CastValue(sctx, val, a.col.ColumnInfo, false, false)
			if castErr != nil {
				return retryCount, castErr
			}
			if err = a.col.HandleBadNull(sc.ErrCtx(), &casted, 0); err != nil {
				return retryCount, err
			}
			cmp, cmpErr := casted.Compare(tc, &k.oldRow[a.colIdx], binCollator)
			if cmpErr != nil {
				return retryCount, cmpErr
			}
			k.newRow[a.colIdx] = casted
			if k.needEvalRow {
				k.evalRow.SetDatum(a.colIdx, casted)
			}
			if cmp != 0 || casted.IsNull() != k.oldRow[a.colIdx].IsNull() {
				k.touched[a.colIdx] = true
				changed = true
				if k.indexedColMask[a.colIdx] {
					touchedIndexedCol = true
				}
			}
		}

		sc.AddRecordRows(1)
		if !changed {
			sc.AddTouchedRows(1)
			if sessVars.ClientCapability&mysql.ClientFoundRows > 0 {
				sc.AddAffectedRows(1)
			}
			keySet := lockRowKey
			if sessVars.LockUnchangedKeys {
				keySet |= lockUniqueKeys
			}
			if _, err = addUnchangedKeysForLockByRow(sctx, k.tbl, h, k.oldRow, keySet); err != nil {
				return retryCount, err
			}
			return retryCount, txn.MayFlush()
		}

		sc.AddTouchedRows(1)
		if config.ArchMemArenaGC && !touchedIndexedCol && (!sessVars.LockUnchangedKeys || !k.hasSecondaryUniqueIdx) {
			err = k.tbl.FastUpdateRecordUnindexed(sctx.GetTableCtx(), txn, h, k.oldRow, k.newRow)
		} else {
			dupKeyCheck := optimizeDupKeyCheckForUpdate(txn, false)
			pessimisticLazyCheck := getPessimisticLazyCheckMode(sessVars)
			if sessVars.InTxn() {
				err = k.tbl.UpdateRecord(sctx.GetTableCtx(), txn, h, k.oldRow, k.newRow, k.touched,
					table.WithCtx(ctx), dupKeyCheck, pessimisticLazyCheck)
			} else {
				err = k.tbl.UpdateRecord(sctx.GetTableCtx(), txn, h, k.oldRow, k.newRow, k.touched,
					table.WithCtx(ctx), dupKeyCheck, pessimisticLazyCheck, table.SkipWriteUntouchedIndices)
			}
			if err == nil && sessVars.LockUnchangedKeys {
				_, err = addUnchangedKeysForLockByRow(sctx, k.tbl, h, k.oldRow, lockUniqueKeys)
			}
		}
		if err != nil {
			return retryCount, err
		}
		if isPessimistic && sessVars.InTxn() && (touchedIndexedCol || (sessVars.LockUnchangedKeys && k.hasSecondaryUniqueIdx)) {
			if pTxn, ok := txn.(pessimisticTxn); ok {
				keys, keysErr := pTxn.KeysNeedToLock()
				if keysErr != nil {
					return retryCount, keysErr
				}
				keys = sessVars.TxnCtx.CollectUnchangedKeysForXLock(keys)
				keys = sessVars.TxnCtx.CollectUnchangedKeysForSLock(keys)
				keys = filterLockTableKeys(sc, keys)
				if len(keys) > 0 {
					lockCtx, lErr := newLockCtx(sctx, sessVars.LockWaitTimeout, len(keys), false)
					if lErr != nil {
						return retryCount, lErr
					}
					lErr = doLockKeys(ctx, sctx, lockCtx, keys...)
					if lErr != nil {
						if _, isDeadlock := errors.Cause(lErr).(*tikverr.ErrDeadlock); isDeadlock {
							return retryCount, exeerrors.ErrDeadlock
						}
						action, actErr := txnMgr.OnStmtErrorForNextAction(ctx, sessiontxn.StmtErrAfterPessimisticLock, lErr)
						if actErr != nil {
							return retryCount, actErr
						}
						if action != sessiontxn.StmtActionRetryReady {
							return retryCount, lErr
						}
						if retryCount >= maxRetry {
							return retryCount, errors.New("pessimistic lock retry limit reached")
						}
						retryCount++
						if rErr := txnMgr.OnStmtRetry(ctx); rErr != nil {
							return retryCount, rErr
						}
						if _, rErr := txnMgr.GetStmtForUpdateTS(); rErr != nil {
							return retryCount, rErr
						}
						sctx.StmtRollback(ctx, true)
						sc.ResetForRetry()
						sessVars.RetryInfo.ResetOffset()
						continue
					}
				}
			}
		}
		sc.AddAffectedRows(1)
		sc.AddUpdatedRows(1)
		sc.AddCopiedRows(1)
		return retryCount, txn.MayFlush()
	}
}

func (c *CompiledOLTPStmt) evalCompiledAssign(
	a *compiledAssign,
	aIdx int,
	k *compiledPKUpdateKernel,
	evalCtx expression.EvalContext,
) (types.Datum, error) {
	switch a.kind {
	case assignSetParam:
		return c.paramDatums[a.paramA], nil
	case assignColAddParam, assignColSubParam:
		oldD := &k.oldRow[a.colIdx]
		argD := &c.paramDatums[a.paramA]
		if !oldD.IsNull() && !argD.IsNull() {
			if oldD.Kind() == types.KindInt64 && argD.Kind() == types.KindInt64 {
				x, y := oldD.GetInt64(), argD.GetInt64()
				if a.kind == assignColAddParam {
					if (y > 0 && x <= math.MaxInt64-y) || (y <= 0 && x >= math.MinInt64-y) {
						return types.NewIntDatum(x + y), nil
					}
				} else {
					if (y < 0 && x <= math.MaxInt64+y) || (y >= 0 && x >= math.MinInt64+y) {
						return types.NewIntDatum(x - y), nil
					}
				}
			} else if oldD.Kind() == types.KindMysqlDecimal && argD.Kind() == types.KindMysqlDecimal {
				dst := &k.assignDecs[aIdx]
				*dst = types.MyDecimal{}
				var dErr error
				if a.kind == assignColAddParam {
					dErr = types.DecimalAdd(oldD.GetMysqlDecimal(), argD.GetMysqlDecimal(), dst)
				} else {
					dErr = types.DecimalSub(oldD.GetMysqlDecimal(), argD.GetMysqlDecimal(), dst)
				}
				if dErr == nil {
					return types.NewDecimalDatum(dst), nil
				}
			} else if oldD.Kind() == types.KindMysqlDecimal && argD.Kind() == types.KindFloat64 {
				var rhs types.MyDecimal
				if rhs.FromFloat64(argD.GetFloat64()) == nil {
					dst := &k.assignDecs[aIdx]
					*dst = types.MyDecimal{}
					var dErr error
					if a.kind == assignColAddParam {
						dErr = types.DecimalAdd(oldD.GetMysqlDecimal(), &rhs, dst)
					} else {
						dErr = types.DecimalSub(oldD.GetMysqlDecimal(), &rhs, dst)
					}
					if dErr == nil {
						return types.NewDecimalDatum(dst), nil
					}
				}
			} else if oldD.Kind() == types.KindMysqlDecimal && argD.Kind() == types.KindInt64 {
				var rhs types.MyDecimal
				rhs.FromInt(argD.GetInt64())
				dst := &k.assignDecs[aIdx]
				*dst = types.MyDecimal{}
				var dErr error
				if a.kind == assignColAddParam {
					dErr = types.DecimalAdd(oldD.GetMysqlDecimal(), &rhs, dst)
				} else {
					dErr = types.DecimalSub(oldD.GetMysqlDecimal(), &rhs, dst)
				}
				if dErr == nil {
					return types.NewDecimalDatum(dst), nil
				}
			}
		}
		if chunk.Row(k.evalRow).Chunk() == nil {
			fts := make([]*types.FieldType, len(k.tbl.Cols()))
			for i, col := range k.tbl.Cols() {
				fts[i] = &col.FieldType
			}
			k.evalRow = chunk.MutRowFromTypes(fts)
		}
		k.evalRow.SetDatums(k.oldRow...)
		return a.expr.Eval(evalCtx, k.evalRow.ToRow())

	case assignColAddIntConst, assignColSubIntConst:
		oldD := &k.oldRow[a.colIdx]
		if !oldD.IsNull() && oldD.Kind() == types.KindInt64 {
			x, y := oldD.GetInt64(), a.intConst
			if a.kind == assignColAddIntConst {
				if (y > 0 && x <= math.MaxInt64-y) || (y <= 0 && x >= math.MinInt64-y) {
					return types.NewIntDatum(x + y), nil
				}
			} else {
				if (y < 0 && x <= math.MaxInt64+y) || (y >= 0 && x >= math.MinInt64+y) {
					return types.NewIntDatum(x - y), nil
				}
			}
		}
		if chunk.Row(k.evalRow).Chunk() == nil {
			fts := make([]*types.FieldType, len(k.tbl.Cols()))
			for i, col := range k.tbl.Cols() {
				fts[i] = &col.FieldType
			}
			k.evalRow = chunk.MutRowFromTypes(fts)
		}
		k.evalRow.SetDatums(k.oldRow...)
		return a.expr.Eval(evalCtx, k.evalRow.ToRow())

	case assignParamAddIntConst:
		d0 := &c.paramDatums[a.paramA]
		if !d0.IsNull() && d0.Kind() == types.KindInt64 {
			x, y := d0.GetInt64(), a.intConst
			if (y > 0 && x <= math.MaxInt64-y) || (y <= 0 && x >= math.MinInt64-y) {
				return types.NewIntDatum(x + y), nil
			}
		}
		return a.expr.Eval(evalCtx, chunk.Row{})

	case assignParamAddParam:
		d0, d1 := &c.paramDatums[a.paramA], &c.paramDatums[a.paramB]
		if d0.Kind() == types.KindInt64 && d1.Kind() == types.KindInt64 {
			x, y := d0.GetInt64(), d1.GetInt64()
			if (y > 0 && x <= math.MaxInt64-y) || (y <= 0 && x >= math.MinInt64-y) {
				return types.NewIntDatum(x + y), nil
			}
		}
		return a.expr.Eval(evalCtx, chunk.Row{})

	default:
		return a.expr.Eval(evalCtx, k.evalRow.ToRow())
	}
}

func (c *CompiledOLTPStmt) runInsertValues(
	ctx context.Context,
	sctx sessionctx.Context,
	txnMgr sessiontxn.TxnManager,
) (retryCount uint, err error) {
	k := c.insert
	sessVars := sctx.GetSessionVars()
	sc := sessVars.StmtCtx

	nRows := len(k.lists)
	cols := k.tbl.Cols()
	errCtx := sc.ErrCtx()

	var rows [][]types.Datum
	if config.ArchMemArenaGC {
		rows = k.rows
	} else {
		rows = make([][]types.Datum, nRows)
		for i := range nRows {
			rows[i] = make([]types.Datum, k.rowLen)
		}
	}

	for rIdx, rowExprs := range k.lists {
		row := rows[rIdx]
		for i := range cols {
			if !k.hasValMask[i] {
				row[i] = k.defaultVals[i]
			}
		}
		for cIdx := range rowExprs {
			ie := &rowExprs[cIdx]
			var raw types.Datum
			if ie.isParam {
				raw = c.paramDatums[ie.paramIdx]
			} else {
				raw = ie.constVal
			}
			col := k.insertCols[cIdx]
			casted, castErr := table.CastValue(sctx, raw, col.ColumnInfo, false, false)
			if castErr != nil {
				return 0, castErr
			}
			casted.Copy(&row[col.Offset])
		}
		for i, col := range cols {
			if err = col.HandleBadNull(errCtx, &row[i], 0); err != nil {
				return 0, err
			}
		}
	}

	txn, err := sctx.Txn(true)
	if err != nil {
		return 0, err
	}
	setOptionForTopSQL(sc, txn)

	isPessimisticInTxn := sessVars.TxnCtx.IsPessimistic && sessVars.InTxn()
	if isPessimisticInTxn {
		if err = txnMgr.OnPessimisticStmtStart(ctx); err != nil {
			return 0, err
		}
		defer func() {
			err1 := txnMgr.OnPessimisticStmtEnd(ctx, err == nil)
			if err == nil && err1 != nil {
				err = err1
			}
		}()
	}

	maxRetry := config.GetGlobalConfig().PessimisticTxn.MaxRetryCount
	dupKeyCheck := optimizeDupKeyCheckForNormalInsert(sessVars, txn)
	pessimisticLazyCheck := getPessimisticLazyCheckMode(sessVars)
	tblCtx := sctx.GetTableCtx()
	withCtx := table.WithCtx(ctx)

	for {
		sessVars.TxnCtx.ResetUnchangedKeysForLock()
		sc.AddRecordRows(uint64(nRows))
		var addErr error
		for _, row := range rows {
			if _, addErr = k.tbl.AddRecord(tblCtx, txn, row, withCtx, dupKeyCheck, pessimisticLazyCheck); addErr != nil {
				break
			}
		}
		if addErr != nil {
			return retryCount, addErr
		}

		if isPessimisticInTxn {
			if pTxn, ok := txn.(pessimisticTxn); ok {
				keys, keysErr := pTxn.KeysNeedToLock()
				if keysErr != nil {
					return retryCount, keysErr
				}
				keys = sessVars.TxnCtx.CollectUnchangedKeysForXLock(keys)
				keys = sessVars.TxnCtx.CollectUnchangedKeysForSLock(keys)
				keys = filterLockTableKeys(sc, keys)
				if len(keys) > 0 {
					lockCtx, lErr := newLockCtx(sctx, sessVars.LockWaitTimeout, len(keys), false)
					if lErr != nil {
						return retryCount, lErr
					}
					lErr = doLockKeys(ctx, sctx, lockCtx, keys...)
					if lErr != nil {
						if _, isDeadlock := errors.Cause(lErr).(*tikverr.ErrDeadlock); isDeadlock {
							return retryCount, exeerrors.ErrDeadlock
						}
						action, actErr := txnMgr.OnStmtErrorForNextAction(ctx, sessiontxn.StmtErrAfterPessimisticLock, lErr)
						if actErr != nil {
							return retryCount, actErr
						}
						if action != sessiontxn.StmtActionRetryReady {
							return retryCount, lErr
						}
						if retryCount >= maxRetry {
							return retryCount, errors.New("pessimistic lock retry limit reached")
						}
						retryCount++
						if rErr := txnMgr.OnStmtRetry(ctx); rErr != nil {
							return retryCount, rErr
						}
						if _, rErr := txnMgr.GetStmtForUpdateTS(); rErr != nil {
							return retryCount, rErr
						}
						sctx.StmtRollback(ctx, true)
						sc.ResetForRetry()
						sessVars.RetryInfo.ResetOffset()
						continue
					}
				}
			}
		}

		sc.AddAffectedRows(uint64(nRows))
		return retryCount, txn.MayFlush()
	}
}

func (c *CompiledOLTPStmt) runPointGet(
	ctx context.Context,
	sctx sessionctx.Context,
	txnMgr sessiontxn.TxnManager,
	h kv.Handle,
	recordKey kv.Key,
) (retryCount uint, txnTS uint64, err error) {
	k := c.pointGet
	sessVars := sctx.GetSessionVars()
	sc := sessVars.StmtCtx
	sc.IsTiKV.Store(true)
	k.rowChunk.Reset()

	if k.lock && sessVars.UseLowResolutionTSO() {
		return 0, 0, errors.New("can not execute select for update statement when 'tidb_low_resolution_tso' is set")
	}

	var txn kv.Transaction
	if k.lock && (sessVars.InTxn() || sessVars.IsAutocommit()) && (sessVars.TxnCtx.IsPessimistic || sessVars.TxnMode == ast.Pessimistic) {
		txn, err = sctx.Txn(true)
		if err != nil {
			return 0, 0, err
		}
		if sessVars.TxnCtx.IsPessimistic && sessVars.InTxn() {
			if err = txnMgr.OnPessimisticStmtStart(ctx); err != nil {
				return 0, 0, err
			}
			defer func() {
				err1 := txnMgr.OnPessimisticStmtEnd(ctx, err == nil)
				if err == nil && err1 != nil {
					err = err1
				}
			}()
		}
	} else {
		txn, err = sctx.Txn(false)
		if err != nil {
			return 0, 0, err
		}
	}
	if txn != nil && txn.Valid() {
		txnTS = txn.StartTS()
		setOptionForTopSQL(sc, txn)
	}

	maxRetry := config.GetGlobalConfig().PessimisticTxn.MaxRetryCount
	for {
		isPessimistic := k.lock && sessVars.TxnCtx.IsPessimistic
		var val []byte
		var gotValFromRC bool

		if isPessimistic {
			rc := sessVars.IsPessimisticReadConsistency()
			alreadyLocked := false
			valExists := false
			if config.ArchConcLockFree {
				if checker, ok := txn.(kv.ExclusiveLockChecker); ok {
					alreadyLocked, valExists = checker.IsExclusivelyLockedKey(recordKey)
				}
			}
			if alreadyLocked {
				if rc && !valExists {
					return retryCount, txnTS, nil
				}
			} else {
				lockCtx, lErr := newLockCtx(sctx, k.lockWaitMS, 1, false)
				if lErr != nil {
					return retryCount, txnTS, lErr
				}
				lockCtx.LockOnlyIfExists = rc
				lockCtx.InitReturnValues(1)
				lErr = doLockKeys(ctx, sctx, lockCtx, recordKey)
				if lErr != nil {
					if _, isDeadlock := errors.Cause(lErr).(*tikverr.ErrDeadlock); isDeadlock {
						return retryCount, txnTS, exeerrors.ErrDeadlock
					}
					action, actErr := txnMgr.OnStmtErrorForNextAction(ctx, sessiontxn.StmtErrAfterPessimisticLock, lErr)
					if actErr != nil {
						return retryCount, txnTS, actErr
					}
					if action != sessiontxn.StmtActionRetryReady {
						return retryCount, txnTS, lErr
					}
					if retryCount >= maxRetry {
						return retryCount, txnTS, errors.New("pessimistic lock retry limit reached")
					}
					retryCount++
					if rErr := txnMgr.OnStmtRetry(ctx); rErr != nil {
						return retryCount, txnTS, rErr
					}
					if _, rErr := txnMgr.GetStmtForUpdateTS(); rErr != nil {
						return retryCount, txnTS, rErr
					}
					sctx.StmtRollback(ctx, true)
					sc.ResetForRetry()
					continue
				}
				lockCtx.IterateValuesNotLocked(func(keyBytes, valBytes []byte) {
					sessVars.TxnCtx.SetPessimisticLockCache(keyBytes, valBytes)
				})
				if rc {
					if rv, exists := lockCtx.Values[string(recordKey)]; exists {
						if rv.Exists {
							val = rv.Value
							gotValFromRC = true
						} else if !rv.AlreadyLocked {
							return retryCount, txnTS, nil
						}
					} else {
						return retryCount, txnTS, nil
					}
				}
			}
			sessVars.TxnCtx.UpdateDeltaForTable(k.tblInfo.ID, 0, 0)
		}

		if !gotValFromRC {
			val, err = readPointValueInTxn(ctx, sessVars, txnMgr, txn, recordKey, isPessimistic)
			if err != nil {
				return retryCount, txnTS, err
			}
		}
		if txnTS == 0 {
			if readTS, tsErr := txnMgr.GetStmtReadTS(); tsErr == nil {
				txnTS = readTS
			}
		}
		if len(val) == 0 {
			return retryCount, txnTS, nil
		}

		if err = DecodeRowValToChunk(sctx, k.schema, k.tblInfo, h, val, k.rowChunk, k.rowDecoder); err != nil {
			return retryCount, txnTS, err
		}
		return retryCount, txnTS, nil
	}
}

func readPointValueInTxn(
	ctx context.Context,
	sessVars *variable.SessionVars,
	txnMgr sessiontxn.TxnManager,
	txn kv.Transaction,
	key kv.Key,
	checkLockCache bool,
) ([]byte, error) {
	if txn != nil && txn.Valid() && !txn.IsReadOnly() {
		val, err := kv.GetValue(ctx, txn.GetMemBuffer(), key)
		if err == nil {
			return val, nil
		}
		if !kv.IsErrNotFound(err) {
			return nil, err
		}
		if checkLockCache {
			if cached, ok := sessVars.TxnCtx.GetKeyInPessimisticLockCache(key); ok {
				return cached, nil
			}
		}
	}
	snap, err := txnMgr.GetSnapshotWithStmtReadTS()
	if err != nil {
		return nil, err
	}
	setOptionForTopSQL(sessVars.StmtCtx, snap)
	val, err := kv.GetValue(ctx, snap, key)
	if err != nil {
		if kv.IsErrNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return val, nil
}

type compiledPointGetRecordSet struct {
	compiled      *CompiledOLTPStmt
	ctx           context.Context
	sctx          sessionctx.Context
	txnTS         uint64
	retryCount    uint
	inBytesBefore uint64
	returnedRows  int64
	delivered     bool
	closed        bool
}

func (r *compiledPointGetRecordSet) Fields() []*resolve.ResultField {
	return r.compiled.pointGet.resultFields
}

func (r *compiledPointGetRecordSet) Next(_ context.Context, req *chunk.Chunk) error {
	req.Reset()
	if r.delivered {
		return nil
	}
	r.delivered = true
	src := r.compiled.pointGet.rowChunk
	if src.NumRows() > 0 {
		req.AppendRow(src.GetRow(0))
		src.Reset()
		r.returnedRows = 1
	}
	return nil
}

func (r *compiledPointGetRecordSet) NewChunk(alloc chunk.Allocator) *chunk.Chunk {
	fts := r.compiled.pointGet.fieldTypes
	if alloc != nil {
		return alloc.Alloc(fts, 1, 1)
	}
	return chunk.NewChunkWithCapacity(fts, 1)
}

func (r *compiledPointGetRecordSet) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	sessiontxn.GetTxnManager(r.sctx).OnStmtEnd()
	var commitErr error
	if r.compiled.pointGet.lock {
		commitErr = r.compiled.finalizeDMLTxn(r.ctx, r.sctx, nil)
	}
	r.compiled.finishCompiled(r.ctx, r.sctx, r.txnTS, r.retryCount, r.inBytesBefore, commitErr)
	return commitErr
}

// FastTxnControlMeta caches precomputed digests and AST nodes for BEGIN, START TRANSACTION, and COMMIT.
type FastTxnControlMeta struct {
	IsCommit      bool
	StmtType      string
	RawSQL        string
	NormalizedSQL string
	Digest        *parser.Digest
	DigestStr     string
	DigestBytes   []byte
	StmtNode      ast.StmtNode
}

// These transaction-control statements share their parsed metadata across sessions.
var (
	FastMetaBegin            = newFastTxnControlMeta(false, "Begin", "BEGIN")
	FastMetaStartTransaction = newFastTxnControlMeta(false, "Begin", "START TRANSACTION")
	FastMetaCommit           = newFastTxnControlMeta(true, "Commit", "COMMIT")
)

func newFastTxnControlMeta(isCommit bool, stmtType, rawSQL string) *FastTxnControlMeta {
	norm, dig := parser.NormalizeDigest(rawSQL)
	var node ast.StmtNode
	if isCommit {
		cs := &ast.CommitStmt{}
		cs.SetText(nil, rawSQL)
		node = cs
	} else {
		bs := &ast.BeginStmt{}
		bs.SetText(nil, rawSQL)
		node = bs
	}
	return &FastTxnControlMeta{
		IsCommit:      isCommit,
		StmtType:      stmtType,
		RawSQL:        rawSQL,
		NormalizedSQL: norm,
		Digest:        dig,
		DigestStr:     dig.String(),
		DigestBytes:   dig.Bytes(),
		StmtNode:      node,
	}
}

// ObserveFastTxnControlBegin attaches TopSQL context and records StatementStats begin for BEGIN/COMMIT.
func ObserveFastTxnControlBegin(ctx context.Context, sctx sessionctx.Context, meta *FastTxnControlMeta) context.Context {
	vars := sctx.GetSessionVars()
	topSQL, topRU := topsqlstate.TopSQLEnabled(), topsqlstate.TopRUEnabled()
	stats := sctx.GetStmtStats()
	if stats != nil {
		var beginInfo stmtstats.ExecBeginInfo
		beginInfo.InNetworkBytes = vars.InPacketBytes.Load()
		beginInfo.TopRUEnabled = topRU
		if topRU {
			beginInfo.Ctx = ctx
			if vars.User != nil {
				beginInfo.User = vars.User.String()
			}
			beginInfo.RUVersion = stmtstats.DefaultRUVersion()
		}
		stats.OnExecutionBegin(meta.DigestBytes, nil, &beginInfo)
		if topSQL {
			vars.StmtCtx.KvExecCounter = stats.CreateKvExecCounterFromDigest(
				stmtstats.BinaryDigest(meta.DigestBytes),
				"",
			)
		}
	}
	if topSQL || topRU {
		topsql.RegisterSQL(meta.NormalizedSQL, meta.Digest, false)
		vars.StmtCtx.IsSQLRegistered.Store(true)
	}
	return topsql.AttachSQLAndPlanInfo(ctx, meta.Digest, nil)
}

// FinishFastTxnControlObservability records SlowLog, StatementSummary, TopSQL finish, PrevStmt, and Metrics for BEGIN/COMMIT.
func FinishFastTxnControlObservability(
	ctx context.Context,
	sctx sessionctx.Context,
	meta *FastTxnControlMeta,
	simplePlan *plannercore.Simple,
	txnTS uint64,
	execErr error,
) {
	if meta.IsCommit {
		FlushSessionCompiledOLTPStats(sctx)
	}
	execTpl := ExecStmt{
		GoCtx:    ctx,
		Plan:     simplePlan,
		StmtNode: meta.StmtNode,
		Ctx:      sctx,
	}
	if !config.ArchObsZeroLoss {
		execTpl.FinishExecuteStmt(txnTS, execErr, false)
		return
	}

	sessVars := sctx.GetSessionVars()
	sc := sessVars.StmtCtx
	succ := execErr == nil
	costTime := time.Since(sessVars.StartTime)
	dbLow := strings.ToLower(sessVars.CurrentDB)
	metricDB := dbLow
	if metricDB == "" {
		metricDB = metrics.LblGeneral
	}

	cfg := config.GetGlobalConfig()
	if sc.WriteSlowLog || len(sessVars.SlowLogRules.EffectiveFields) != 0 || log.GetLevel() <= zapcore.DebugLevel {
		execTpl.LogSlowQuery(txnTS, succ, false, 0)
	} else if cfg.Instance.EnableSlowLog.Load() {
		threshold := time.Duration(atomic.LoadUint64(&cfg.Instance.SlowThreshold)) * time.Millisecond
		if costTime >= threshold {
			execTpl.LogSlowQuery(txnTS, succ, false, 0)
		}
	}

	if stmtsummaryv2.Enabled() {
		var userString string
		if sessVars.User != nil {
			userString = sessVars.User.Username
		}
		isInternal := len(userString) == 0 && !sessVars.InExplainExplore
		if !isInternal || stmtsummaryv2.EnabledInternal() {
			var prevSQL, prevSQLDigest string
			skipSummary := false
			if meta.IsCommit {
				prevSQLDigest = sessVars.GetPrevStmtDigest()
				if len(prevSQLDigest) == 0 {
					skipSummary = true
				} else if sessVars.PrevStmt != nil {
					prevSQL = sessVars.PrevStmt.String()
				}
			}
			if !skipSummary {
				sessVars.SetPrevStmtDigest(meta.DigestStr)
				charset, collation := sessVars.GetCharsetInfo()
				execDetail := sc.GetExecDetails()
				_, tikvExecDetail, _ := execdetails.GetExecDetailsFromContext(ctx)
				if sessVars.CacheStmtExecInfo == nil {
					sessVars.CacheStmtExecInfo = &stmtsummary.StmtExecInfo{}
				}
				info := sessVars.CacheStmtExecInfo
				*info = stmtsummary.StmtExecInfo{
					SchemaName:        dbLow,
					NormalizedSQL:     meta.NormalizedSQL,
					Digest:            meta.DigestStr,
					PrevSQL:           prevSQL,
					PrevSQLDigest:     prevSQLDigest,
					User:              userString,
					TotalLatency:      costTime,
					StmtCtx:           sc,
					ExecDetail:        execDetail,
					StartTime:         sessVars.StartTime,
					IsInternal:        isInternal,
					Succeed:           succ,
					TiKVExecDetails:   &tikvExecDetail,
					KeyspaceName:      keyspace.GetKeyspaceNameBySettings(),
					ResourceGroupName: sc.ResourceGroupName,
					LazyInfo:          &execTpl,
				}
				info.Charset = charset
				info.Collation = collation
				stmtsummaryv2.Add(info)
			}
		}
	} else {
		sessVars.SetPrevStmtDigest("")
	}

	if stats := sctx.GetStmtStats(); stats != nil {
		topRU := topsqlstate.TopRUEnabled()
		if topsqlstate.TopSQLEnabled() || topRU {
			var finishInfo stmtstats.ExecFinishInfo
			finishInfo.OutNetworkBytes = sessVars.OutPacketBytes.Load()
			finishInfo.ExecDuration = costTime
			finishInfo.TopRUEnabled = topRU
			if topRU && sessVars.User != nil {
				finishInfo.User = sessVars.User.String()
			}
			stats.OnExecutionFinished(meta.DigestBytes, nil, &finishInfo)
		} else {
			stats.ClearRUExecContext()
		}
	}

	execTpl.updatePrevStmt()
	costSec := costTime.Seconds()
	metrics.StmtNodeCounter.WithLabelValues(meta.StmtType, metricDB, sc.ResourceGroupName).Inc()
	executor_metrics.SessionExecuteRunDurationGeneral.Observe(costSec)
	metrics.QueryDurationHistogram.WithLabelValues(meta.StmtType, metricDB, sc.ResourceGroupName).Observe(costSec)
	sctx.ReportUsageStats()
}

func matchColInParams(expr expression.Expression) (colID int64, paramIdxs []int, ok bool) {
	sf, isSF := expr.(*expression.ScalarFunction)
	if !isSF || sf.FuncName.L != ast.In {
		return 0, nil, false
	}
	args := sf.GetArgs()
	if len(args) < 2 {
		return 0, nil, false
	}
	col, isCol := args[0].(*expression.Column)
	if !isCol {
		return 0, nil, false
	}
	idxs := make([]int, 0, len(args)-1)
	for _, a := range args[1:] {
		con, isCon := a.(*expression.Constant)
		if !isCon || con.ParamMarker == nil || con.DeferredExpr != nil {
			return 0, nil, false
		}
		idxs = append(idxs, con.ParamMarker.Order())
	}
	return col.ID, idxs, true
}

func matchRowInParams(expr expression.Expression) (colIDs []int64, grid [][]int, ok bool) {
	sf, isSF := expr.(*expression.ScalarFunction)
	if !isSF || sf.FuncName.L != ast.In {
		return nil, nil, false
	}
	args := sf.GetArgs()
	if len(args) < 2 {
		return nil, nil, false
	}
	lhsRow, isRow := args[0].(*expression.ScalarFunction)
	if !isRow || lhsRow.FuncName.L != ast.RowFunc {
		return nil, nil, false
	}
	lhsArgs := lhsRow.GetArgs()
	if len(lhsArgs) == 0 {
		return nil, nil, false
	}
	colIDs = make([]int64, len(lhsArgs))
	for i, a := range lhsArgs {
		col, isCol := a.(*expression.Column)
		if !isCol {
			return nil, nil, false
		}
		colIDs[i] = col.ID
	}
	grid = make([][]int, len(args)-1)
	for rIdx, rhs := range args[1:] {
		rhsRow, isRRow := rhs.(*expression.ScalarFunction)
		if !isRRow || rhsRow.FuncName.L != ast.RowFunc || len(rhsRow.GetArgs()) != len(colIDs) {
			return nil, nil, false
		}
		tuple := make([]int, len(colIDs))
		for cIdx, elem := range rhsRow.GetArgs() {
			con, isCon := elem.(*expression.Constant)
			if !isCon || con.ParamMarker == nil || con.DeferredExpr != nil {
				return nil, nil, false
			}
			tuple[cIdx] = con.ParamMarker.Order()
		}
		grid[rIdx] = tuple
	}
	return colIDs, grid, true
}

func tryCompileBatchPointGet(
	sctx sessionctx.Context,
	is infoschema.InfoSchema,
	dbLow string,
	p *physicalop.BatchPointGetPlan,
	proj *physicalop.PhysicalProjection,
	names []*types.FieldName,
) *compiledBatchPointGetKernel {
	if p == nil || p.TblInfo == nil || len(p.MaskingExprs) > 0 || len(p.PartitionNames) > 0 || is == nil {
		return nil
	}
	rawTbl, ok := is.TableByID(context.Background(), p.TblInfo.ID)
	if !ok {
		return nil
	}
	tc, meta, ok := isStandardOLTPTable(is, dbLow, rawTbl)
	if !ok {
		return nil
	}

	outSchema := p.Schema()
	if proj != nil {
		if proj.CalculateNoDelay || len(proj.Exprs) != len(names) {
			return nil
		}
		projCols := make([]*expression.Column, len(proj.Exprs))
		for i, expr := range proj.Exprs {
			col, isCol := expr.(*expression.Column)
			if !isCol || col.VirtualExpr != nil {
				return nil
			}
			cCopy := *col
			cCopy.Index = i
			projCols[i] = &cCopy
		}
		outSchema = expression.NewSchema(projCols...)
	} else if len(names) != outSchema.Len() {
		return nil
	}

	seenColIDs := make(map[int64]struct{}, outSchema.Len())
	dbName := ast.NewCIStr(p.DBName)
	rfs := make([]*resolve.ResultField, outSchema.Len())
	fieldTypes := make([]*types.FieldType, outSchema.Len())
	for i, col := range outSchema.Columns {
		if col.VirtualExpr != nil || col.ID == model.ExtraPhysTblID || col.ID == model.ExtraRowChecksumID || col.ID == model.ExtraCommitTSID {
			return nil
		}
		if _, dup := seenColIDs[col.ID]; dup {
			return nil
		}
		seenColIDs[col.ID] = struct{}{}
		colInfo := findColInfoByID(meta, col.ID)
		if colInfo == nil || colInfo.IsGenerated() {
			return nil
		}
		ci := *colInfo
		ci.FieldType = *col.RetType
		name := names[i]
		rfs[i] = &resolve.ResultField{
			Column:       &ci,
			ColumnAsName: name.ColName,
			Table:        meta,
			TableAsName:  name.TblName,
			DBName:       dbName,
		}
		fieldTypes[i] = col.RetType
	}

	k := &compiledBatchPointGetKernel{
		tbl:          tc,
		tblInfo:      meta,
		schema:       outSchema,
		fieldTypes:   fieldTypes,
		lock:         p.Lock,
		lockWaitMS:   p.LockWaitTime,
		keepOrder:    p.KeepOrder,
		desc:         p.Desc,
		resultFields: rfs,
	}

	var maxKeys int
	if !meta.IsCommonHandle {
		if !meta.PKIsHandle || p.IndexInfo != nil {
			return nil
		}
		pkCol := meta.GetPkColInfo()
		if pkCol == nil {
			return nil
		}
		k.intFieldType = &pkCol.FieldType
		k.unsignedHandle = mysql.HasUnsignedFlag(pkCol.GetFlag())
		if len(p.HandleParams) > 0 && len(p.AccessConditions) == 0 {
			idxs := make([]int, len(p.HandleParams))
			for i, con := range p.HandleParams {
				if con == nil || con.ParamMarker == nil || con.DeferredExpr != nil {
					return nil
				}
				idxs[i] = con.ParamMarker.Order()
			}
			k.intParamIdxs = idxs
		} else if len(p.AccessConditions) == 1 {
			colID, idxs, matched := matchColInParams(p.AccessConditions[0])
			if !matched || colID != pkCol.ID {
				return nil
			}
			k.intParamIdxs = idxs
		} else {
			return nil
		}
		maxKeys = len(k.intParamIdxs)
	} else {
		if p.IndexInfo == nil || !p.IndexInfo.Primary {
			return nil
		}
		nPK := len(p.IndexInfo.Columns)
		if nPK == 0 {
			return nil
		}
		pkColIDs := make([]int64, nPK)
		colTypes := make([]*types.FieldType, nPK)
		for i, ic := range p.IndexInfo.Columns {
			if ic.Length != types.UnspecifiedLength || ic.Offset < 0 || ic.Offset >= len(meta.Columns) {
				return nil
			}
			ft := &meta.Columns[ic.Offset].FieldType
			if types.NeedRestoredData(ft) {
				return nil
			}
			pkColIDs[i] = meta.Columns[ic.Offset].ID
			colTypes[i] = ft
		}
		k.isCommonHandle = true
		k.commonColTypes = colTypes
		k.pkValScratch = make([]types.Datum, nPK)

		if len(p.IndexValueParams) > 0 && len(p.AccessConditions) == 0 {
			grid := make([][]int, len(p.IndexValueParams))
			for rIdx, tuple := range p.IndexValueParams {
				if len(tuple) != nPK {
					return nil
				}
				row := make([]int, nPK)
				for cIdx, con := range tuple {
					if con == nil || con.ParamMarker == nil || con.DeferredExpr != nil {
						return nil
					}
					row[cIdx] = con.ParamMarker.Order()
				}
				grid[rIdx] = row
			}
			k.commonParamGrid = grid
		} else if len(p.AccessConditions) == 1 {
			rColIDs, rGrid, matched := matchRowInParams(p.AccessConditions[0])
			if !matched || len(rColIDs) != nPK {
				return nil
			}
			perm := make([]int, nPK)
			for wantIdx, wantID := range pkColIDs {
				found := -1
				for gotIdx, gotID := range rColIDs {
					if gotID == wantID {
						found = gotIdx
						break
					}
				}
				if found < 0 {
					return nil
				}
				perm[wantIdx] = found
			}
			grid := make([][]int, len(rGrid))
			for rIdx, rTuple := range rGrid {
				row := make([]int, nPK)
				for wantIdx, srcIdx := range perm {
					row[wantIdx] = rTuple[srcIdx]
				}
				grid[rIdx] = row
			}
			k.commonParamGrid = grid
		} else if len(p.AccessConditions) == nPK {
			slotParams := make([][]int, nPK)
			batchLen := 1
			hasIn := false
			for _, cond := range p.AccessConditions {
				if colID, pIdx, okEq := matchColEqParam(cond); okEq {
					slot := slices.Index(pkColIDs, colID)
					if slot < 0 || slotParams[slot] != nil {
						return nil
					}
					slotParams[slot] = []int{pIdx}
					continue
				}
				if colID, pIdxs, okIn := matchColInParams(cond); okIn {
					slot := slices.Index(pkColIDs, colID)
					if slot < 0 || slotParams[slot] != nil || hasIn {
						return nil
					}
					hasIn = true
					batchLen = len(pIdxs)
					slotParams[slot] = pIdxs
					continue
				}
				return nil
			}
			for _, sp := range slotParams {
				if len(sp) == 0 {
					return nil
				}
			}
			grid := make([][]int, batchLen)
			for rIdx := range batchLen {
				row := make([]int, nPK)
				for cIdx, sp := range slotParams {
					if len(sp) == 1 {
						row[cIdx] = sp[0]
					} else {
						row[cIdx] = sp[rIdx]
					}
				}
				grid[rIdx] = row
			}
			k.commonParamGrid = grid
		} else {
			return nil
		}
		maxKeys = len(k.commonParamGrid)
	}

	if maxKeys <= 0 || maxKeys > 64 {
		return nil
	}
	k.rowDecoder = NewRowDecoder(sctx, outSchema, meta)
	k.rowChunk = chunk.NewChunkWithCapacity(fieldTypes, maxKeys)
	k.handles = make([]kv.Handle, maxKeys)
	k.keys = make([]kv.Key, maxKeys)
	k.vals = make([][]byte, maxKeys)
	k.resolved = make([]bool, maxKeys)
	k.fetchKeys = make([]kv.Key, 0, maxKeys)
	k.fetchSlots = make([]int, 0, maxKeys)
	k.toLockKeys = make([]kv.Key, 0, maxKeys)
	k.keyArena = make([]byte, 0, maxKeys*32)
	k.handleArena = make([]byte, 0, maxKeys*24)
	return k
}

func appendRecordKeyToArena(arena []byte, recordPrefix kv.Key, h kv.Handle) []byte {
	arena = append(arena, recordPrefix...)
	if h.IsInt() {
		return codec.EncodeInt(arena, h.IntValue())
	}
	return append(arena, h.Encoded()...)
}

func (k *compiledBatchPointGetKernel) buildKeys(
	tc types.Context,
	ec errctx.Context,
	tz *time.Location,
	recordPrefix kv.Key,
	params []types.Datum,
) (bool, error) {
	k.nUnique = 0
	k.keyArena = k.keyArena[:0]
	k.handleArena = k.handleArena[:0]

	if !k.isCommonHandle {
		collator := collate.GetCollator(k.intFieldType.GetCollate())
		for _, pIdx := range k.intParamIdxs {
			if pIdx < 0 || pIdx >= len(params) {
				return false, nil
			}
			raw := &params[pIdx]
			if raw.IsNull() {
				continue
			}
			dVal, err := raw.ConvertTo(tc, k.intFieldType)
			if err != nil {
				return false, nil
			}
			cmp, err := dVal.Compare(tc, raw, collator)
			if err != nil || cmp != 0 {
				return false, nil
			}
			var iv int64
			if k.unsignedHandle && dVal.Kind() == types.KindUint64 {
				iv = int64(dVal.GetUint64())
			} else {
				iv, err = dVal.ToInt64(tc)
				if err != nil {
					return false, nil
				}
			}
			dup := false
			for j := range k.nUnique {
				if k.handles[j].IntValue() == iv {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
			h := kv.IntHandle(iv)
			startOff := len(k.keyArena)
			k.keyArena = appendRecordKeyToArena(k.keyArena, recordPrefix, h)
			endOff := len(k.keyArena)
			k.handles[k.nUnique] = h
			k.keys[k.nUnique] = k.keyArena[startOff:endOff:endOff]
			k.nUnique++
		}
	} else {
		for _, rowParams := range k.commonParamGrid {
			hasNull := false
			for cIdx, pIdx := range rowParams {
				if pIdx < 0 || pIdx >= len(params) {
					return false, nil
				}
				raw := &params[pIdx]
				if raw.IsNull() {
					hasNull = true
					break
				}
				ft := k.commonColTypes[cIdx]
				dVal, err := raw.ConvertTo(tc, ft)
				if err != nil {
					return false, nil
				}
				cmp, err := dVal.Compare(tc, raw, collate.GetCollator(ft.GetCollate()))
				if err != nil || cmp != 0 {
					return false, nil
				}
				k.pkValScratch[cIdx] = dVal
			}
			if hasNull {
				continue
			}
			hStart := len(k.handleArena)
			var err error
			k.handleArena, err = codec.EncodeKey(tz, k.handleArena, k.pkValScratch...)
			err = ec.HandleError(err)
			if err != nil {
				return false, err
			}
			hEnd := len(k.handleArena)
			hBytes := k.handleArena[hStart:hEnd:hEnd]
			dup := false
			for j := range k.nUnique {
				if bytes.Equal(k.handles[j].Encoded(), hBytes) {
					dup = true
					break
				}
			}
			if dup {
				k.handleArena = k.handleArena[:hStart]
				continue
			}
			h, err := kv.NewCommonHandle(hBytes)
			if err != nil {
				return false, err
			}
			keyStart := len(k.keyArena)
			k.keyArena = appendRecordKeyToArena(k.keyArena, recordPrefix, h)
			keyEnd := len(k.keyArena)
			k.handles[k.nUnique] = h
			k.keys[k.nUnique] = k.keyArena[keyStart:keyEnd:keyEnd]
			k.nUnique++
		}
	}

	if k.keepOrder && k.nUnique > 1 {
		// Insertion sort on <=64 items avoids closure/slice allocations while keeping handles & keys paired.
		for i := 1; i < k.nUnique; i++ {
			hi, ki := k.handles[i], k.keys[i]
			j := i - 1
			for j >= 0 && k.compareHandleOrder(k.handles[j], hi) > 0 {
				k.handles[j+1] = k.handles[j]
				k.keys[j+1] = k.keys[j]
				j--
			}
			k.handles[j+1] = hi
			k.keys[j+1] = ki
		}
	}
	return true, nil
}

func (k *compiledBatchPointGetKernel) compareHandleOrder(a, b kv.Handle) int {
	var cmp int
	if !k.isCommonHandle && k.unsignedHandle {
		ua, ub := uint64(a.IntValue()), uint64(b.IntValue())
		if ua < ub {
			cmp = -1
		} else if ua > ub {
			cmp = 1
		}
	} else {
		cmp = a.Compare(b)
	}
	if k.desc {
		return -cmp
	}
	return cmp
}

func (c *CompiledOLTPStmt) runBatchPointGet(
	ctx context.Context,
	sctx sessionctx.Context,
	txnMgr sessiontxn.TxnManager,
) (retryCount uint, txnTS uint64, err error) {
	k := c.batchPointGet
	sessVars := sctx.GetSessionVars()
	sc := sessVars.StmtCtx
	sc.IsTiKV.Store(true)
	k.rowChunk.Reset()

	if k.lock && sessVars.UseLowResolutionTSO() {
		return 0, 0, errors.New("can not execute select for update statement when 'tidb_low_resolution_tso' is set")
	}
	if sessVars.IsPessimisticReadConsistency() && k.lock {
		// Keep Read-Committed lock-after-read semantics on standard executor; default RR OLTP runs compiled.
		// Note: RC rarely triggers in TPC-C; handle cleanly if RC is off.
	}

	var txn kv.Transaction
	if k.lock && (sessVars.InTxn() || sessVars.IsAutocommit()) && (sessVars.TxnCtx.IsPessimistic || sessVars.TxnMode == ast.Pessimistic) {
		txn, err = sctx.Txn(true)
		if err != nil {
			return 0, 0, err
		}
		if sessVars.TxnCtx.IsPessimistic && sessVars.InTxn() {
			if err = txnMgr.OnPessimisticStmtStart(ctx); err != nil {
				return 0, 0, err
			}
			defer func() {
				err1 := txnMgr.OnPessimisticStmtEnd(ctx, err == nil)
				if err == nil && err1 != nil {
					err = err1
				}
			}()
		}
	} else {
		txn, err = sctx.Txn(false)
		if err != nil {
			return 0, 0, err
		}
	}
	if txn != nil && txn.Valid() {
		txnTS = txn.StartTS()
		setOptionForTopSQL(sc, txn)
	}
	if k.nUnique == 0 {
		return 0, txnTS, nil
	}

	maxRetry := config.GetGlobalConfig().PessimisticTxn.MaxRetryCount
	for {
		k.rowChunk.Reset()
		isPessimistic := k.lock && sessVars.TxnCtx.IsPessimistic
		rc := sessVars.IsPessimisticReadConsistency()

		if isPessimistic && !rc {
			k.toLockKeys = k.toLockKeys[:0]
			var checker kv.ExclusiveLockChecker
			if config.ArchConcLockFree && txn != nil {
				checker, _ = txn.(kv.ExclusiveLockChecker)
			}
			for i := range k.nUnique {
				key := k.keys[i]
				if checker != nil {
					if locked, _ := checker.IsExclusivelyLockedKey(key); locked {
						continue
					}
				}
				k.toLockKeys = append(k.toLockKeys, key)
			}
			if len(k.toLockKeys) > 0 {
				lockCtx, lErr := newLockCtx(sctx, k.lockWaitMS, len(k.toLockKeys), false)
				if lErr != nil {
					return retryCount, txnTS, lErr
				}
				lockCtx.InitReturnValues(len(k.toLockKeys))
				lErr = doLockKeys(ctx, sctx, lockCtx, k.toLockKeys...)
				if lErr != nil {
					if _, isDeadlock := errors.Cause(lErr).(*tikverr.ErrDeadlock); isDeadlock {
						return retryCount, txnTS, exeerrors.ErrDeadlock
					}
					action, actErr := txnMgr.OnStmtErrorForNextAction(ctx, sessiontxn.StmtErrAfterPessimisticLock, lErr)
					if actErr != nil {
						return retryCount, txnTS, actErr
					}
					if action != sessiontxn.StmtActionRetryReady {
						return retryCount, txnTS, lErr
					}
					if retryCount >= maxRetry {
						return retryCount, txnTS, errors.New("pessimistic lock retry limit reached")
					}
					retryCount++
					if rErr := txnMgr.OnStmtRetry(ctx); rErr != nil {
						return retryCount, txnTS, rErr
					}
					if _, rErr := txnMgr.GetStmtForUpdateTS(); rErr != nil {
						return retryCount, txnTS, rErr
					}
					sctx.StmtRollback(ctx, true)
					sc.ResetForRetry()
					continue
				}
				lockCtx.IterateValuesNotLocked(func(keyBytes, valBytes []byte) {
					sessVars.TxnCtx.SetPessimisticLockCache(keyBytes, valBytes)
				})
			}
			sessVars.TxnCtx.UpdateDeltaForTable(k.tblInfo.ID, 0, 0)
		}

		k.fetchKeys = k.fetchKeys[:0]
		k.fetchSlots = k.fetchSlots[:0]
		hasDirtyTxn := txn != nil && txn.Valid() && !txn.IsReadOnly()
		var memBuf kv.MemBuffer
		if hasDirtyTxn {
			memBuf = txn.GetMemBuffer()
		}

		for i := range k.nUnique {
			k.vals[i] = nil
			k.resolved[i] = false
			key := k.keys[i]
			if memBuf != nil {
				entry, mErr := memBuf.Get(ctx, key)
				if mErr == nil {
					k.vals[i] = entry.Value
					k.resolved[i] = true
					continue
				}
				if !kv.IsErrNotFound(mErr) {
					return retryCount, txnTS, mErr
				}
			}
			if isPessimistic && !rc {
				if cached, ok := sessVars.TxnCtx.GetKeyInPessimisticLockCache(key); ok {
					k.vals[i] = cached
					k.resolved[i] = true
					continue
				}
			}
			k.fetchKeys = append(k.fetchKeys, key)
			k.fetchSlots = append(k.fetchSlots, i)
		}

		if len(k.fetchKeys) > 0 {
			snap, sErr := txnMgr.GetSnapshotWithStmtReadTS()
			if sErr != nil {
				return retryCount, txnTS, sErr
			}
			setOptionForTopSQL(sc, snap)
			fetched, bErr := snap.BatchGet(ctx, k.fetchKeys)
			if bErr != nil {
				return retryCount, txnTS, bErr
			}
			for _, slot := range k.fetchSlots {
				entry := fetched[string(k.keys[slot])]
				k.vals[slot] = entry.Value
			}
		}

		if isPessimistic && rc {
			k.toLockKeys = k.toLockKeys[:0]
			for i := range k.nUnique {
				if len(k.vals[i]) > 0 {
					k.toLockKeys = append(k.toLockKeys, k.keys[i])
				}
			}
			if len(k.toLockKeys) > 0 {
				lockCtx, lErr := newLockCtx(sctx, k.lockWaitMS, len(k.toLockKeys), false)
				if lErr != nil {
					return retryCount, txnTS, lErr
				}
				if lErr = doLockKeys(ctx, sctx, lockCtx, k.toLockKeys...); lErr != nil {
					if _, isDeadlock := errors.Cause(lErr).(*tikverr.ErrDeadlock); isDeadlock {
						return retryCount, txnTS, exeerrors.ErrDeadlock
					}
					action, actErr := txnMgr.OnStmtErrorForNextAction(ctx, sessiontxn.StmtErrAfterPessimisticLock, lErr)
					if actErr != nil {
						return retryCount, txnTS, actErr
					}
					if action != sessiontxn.StmtActionRetryReady || retryCount >= maxRetry {
						return retryCount, txnTS, lErr
					}
					retryCount++
					if rErr := txnMgr.OnStmtRetry(ctx); rErr != nil {
						return retryCount, txnTS, rErr
					}
					if _, rErr := txnMgr.GetStmtForUpdateTS(); rErr != nil {
						return retryCount, txnTS, rErr
					}
					sctx.StmtRollback(ctx, true)
					sc.ResetForRetry()
					continue
				}
			}
			sessVars.TxnCtx.UpdateDeltaForTable(k.tblInfo.ID, 0, 0)
		}

		if txnTS == 0 {
			if readTS, tsErr := txnMgr.GetStmtReadTS(); tsErr == nil {
				txnTS = readTS
			}
		}

		for i := range k.nUnique {
			val := k.vals[i]
			if len(val) == 0 {
				continue
			}
			if err = DecodeRowValToChunk(sctx, k.schema, k.tblInfo, k.handles[i], val, k.rowChunk, k.rowDecoder); err != nil {
				return retryCount, txnTS, err
			}
		}
		return retryCount, txnTS, nil
	}
}

type compiledBatchPointGetRecordSet struct {
	compiled      *CompiledOLTPStmt
	ctx           context.Context
	sctx          sessionctx.Context
	txnTS         uint64
	retryCount    uint
	inBytesBefore uint64
	returnedRows  int64
	delivered     bool
	closed        bool
}

func (r *compiledBatchPointGetRecordSet) Fields() []*resolve.ResultField {
	return r.compiled.batchPointGet.resultFields
}

func (r *compiledBatchPointGetRecordSet) Next(_ context.Context, req *chunk.Chunk) error {
	req.Reset()
	if r.delivered {
		return nil
	}
	r.delivered = true
	src := r.compiled.batchPointGet.rowChunk
	if n := src.NumRows(); n > 0 {
		req.Append(src, 0, n)
		src.Reset()
		r.returnedRows = int64(n)
	}
	return nil
}

func (r *compiledBatchPointGetRecordSet) NewChunk(alloc chunk.Allocator) *chunk.Chunk {
	k := r.compiled.batchPointGet
	capRows := max(k.nUnique, 1)
	if alloc != nil {
		return alloc.Alloc(k.fieldTypes, capRows, capRows)
	}
	return chunk.NewChunkWithCapacity(k.fieldTypes, capRows)
}

func (r *compiledBatchPointGetRecordSet) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	sessiontxn.GetTxnManager(r.sctx).OnStmtEnd()
	var commitErr error
	if r.compiled.batchPointGet.lock {
		commitErr = r.compiled.finalizeDMLTxn(r.ctx, r.sctx, nil)
	}
	r.compiled.finishCompiled(r.ctx, r.sctx, r.txnTS, r.retryCount, r.inBytesBefore, commitErr)
	return commitErr
}

func unwrapDeletePointGet(plan base.PhysicalPlan) *physicalop.PointGetPlan {
	cur := plan
	for range 6 {
		switch x := cur.(type) {
		case *physicalop.PointGetPlan:
			return x
		case *physicalop.PhysicalUnionScan:
			if len(x.Conditions) > 0 || len(x.Children()) != 1 {
				return nil
			}
			cur = x.Children()[0]
		case *physicalop.PhysicalProjection:
			if x.CalculateNoDelay || len(x.Children()) != 1 {
				return nil
			}
			for _, expr := range x.Exprs {
				col, isCol := expr.(*expression.Column)
				if !isCol || col.VirtualExpr != nil {
					return nil
				}
			}
			cur = x.Children()[0]
		default:
			return nil
		}
	}
	return nil
}

func tryCompilePKDelete(sctx sessionctx.Context, is infoschema.InfoSchema, dbLow string, p *physicalop.Delete) *compiledPKDeleteKernel {
	if p == nil || p.IgnoreErr || p.IsMultiTable || len(p.TblColPosInfos) != 1 ||
		len(p.FKChecks) > 0 || len(p.FKCascades) > 0 || is == nil {
		return nil
	}
	posInfo := p.TblColPosInfos[0]
	rawTbl, ok := is.TableByID(context.Background(), posInfo.TblID)
	if !ok {
		return nil
	}
	tc, meta, ok := isStandardOLTPTable(is, dbLow, rawTbl)
	if !ok {
		return nil
	}
	cols := tc.Cols()
	if len(tc.DeletableCols()) != len(cols) {
		return nil
	}
	pg := unwrapDeletePointGet(p.SelectPlan)
	if pg == nil || pg.TblInfo == nil || meta.ID != pg.TblInfo.ID {
		return nil
	}
	lk, ok := extractPKLookupFromPointGet(pg, meta)
	if !ok {
		return nil
	}

	hasSecondaryUniqueIdx := false
	for _, idx := range tc.Indices() {
		idxMeta := idx.Meta()
		if idxMeta.Primary && meta.IsCommonHandle {
			continue
		}
		if idxMeta.Unique {
			hasSecondaryUniqueIdx = true
		}
	}

	rcCols := make([]rowcodec.ColInfo, len(cols))
	defVals := make([]types.Datum, len(cols))
	hasDefVal := make([]bool, len(cols))
	for i, c := range cols {
		rcCols[i] = rowcodec.ColInfo{
			ID:         c.ID,
			IsPKHandle: meta.PKIsHandle && mysql.HasPriKeyFlag(c.GetFlag()),
			Ft:         &c.FieldType,
		}
		if c.GetOriginDefaultValue() != nil || !mysql.HasNotNullFlag(c.GetFlag()) {
			d, err := table.GetColOriginDefaultValue(sctx.GetExprCtx(), c.ColumnInfo)
			if err != nil {
				return nil
			}
			defVals[i] = d
			hasDefVal[i] = true
		}
	}

	return &compiledPKDeleteKernel{
		tbl:                   tc,
		tblInfo:               meta,
		lookup:                lk,
		lockWaitMS:            pg.LockWaitTime,
		rowDecoder:            rowcodec.NewDatumSliceDecoder(rcCols, sctx.GetSessionVars().Location()),
		defaultVals:           defVals,
		hasDefaultVal:         hasDefVal,
		hasSecondaryUniqueIdx: hasSecondaryUniqueIdx,
		oldRow:                make([]types.Datum, len(cols)),
		rowDecs:               make([]types.MyDecimal, len(cols)),
		hasVal:                make([]bool, len(cols)),
	}
}

func (c *CompiledOLTPStmt) runPKDelete(
	ctx context.Context,
	sctx sessionctx.Context,
	txnMgr sessiontxn.TxnManager,
	h kv.Handle,
	recordKey kv.Key,
) (retryCount uint, err error) {
	k := c.pkDelete
	sessVars := sctx.GetSessionVars()
	sc := sessVars.StmtCtx
	k.rowDecoder.SetLocation(c.timeZone)

	txn, err := sctx.Txn(true)
	if err != nil {
		return 0, err
	}
	setOptionForTopSQL(sc, txn)

	if sessVars.TxnCtx.IsPessimistic && sessVars.InTxn() {
		if err = txnMgr.OnPessimisticStmtStart(ctx); err != nil {
			return 0, err
		}
		defer func() {
			err1 := txnMgr.OnPessimisticStmtEnd(ctx, err == nil)
			if err == nil && err1 != nil {
				err = err1
			}
		}()
	}

	maxRetry := config.GetGlobalConfig().PessimisticTxn.MaxRetryCount
	for {
		sessVars.TxnCtx.ResetUnchangedKeysForLock()
		isPessimistic := sessVars.TxnCtx.IsPessimistic
		var oldVal []byte
		var gotValFromRC bool

		if isPessimistic {
			rc := sessVars.IsPessimisticReadConsistency()
			alreadyLocked := false
			valExists := false
			if config.ArchConcLockFree {
				if checker, ok := txn.(kv.ExclusiveLockChecker); ok {
					alreadyLocked, valExists = checker.IsExclusivelyLockedKey(recordKey)
				}
			}
			if alreadyLocked {
				if rc && !valExists {
					return retryCount, nil
				}
			} else {
				lockCtx, lErr := newLockCtx(sctx, k.lockWaitMS, 1, false)
				if lErr != nil {
					return retryCount, lErr
				}
				lockCtx.LockOnlyIfExists = rc
				lockCtx.InitReturnValues(1)
				lErr = doLockKeys(ctx, sctx, lockCtx, recordKey)
				if lErr != nil {
					if _, isDeadlock := errors.Cause(lErr).(*tikverr.ErrDeadlock); isDeadlock {
						return retryCount, exeerrors.ErrDeadlock
					}
					action, actErr := txnMgr.OnStmtErrorForNextAction(ctx, sessiontxn.StmtErrAfterPessimisticLock, lErr)
					if actErr != nil {
						return retryCount, actErr
					}
					if action != sessiontxn.StmtActionRetryReady {
						return retryCount, lErr
					}
					if retryCount >= maxRetry {
						return retryCount, errors.New("pessimistic lock retry limit reached")
					}
					retryCount++
					if rErr := txnMgr.OnStmtRetry(ctx); rErr != nil {
						return retryCount, rErr
					}
					if _, rErr := txnMgr.GetStmtForUpdateTS(); rErr != nil {
						return retryCount, rErr
					}
					sctx.StmtRollback(ctx, true)
					sc.ResetForRetry()
					continue
				}
				lockCtx.IterateValuesNotLocked(func(keyBytes, valBytes []byte) {
					sessVars.TxnCtx.SetPessimisticLockCache(keyBytes, valBytes)
				})
				if rc {
					if rv, exists := lockCtx.Values[string(recordKey)]; exists {
						if rv.Exists {
							oldVal = rv.Value
							gotValFromRC = true
						} else if !rv.AlreadyLocked {
							return retryCount, nil
						}
					} else {
						return retryCount, nil
					}
				}
			}
			sessVars.TxnCtx.UpdateDeltaForTable(k.tblInfo.ID, 0, 0)
		}

		if !gotValFromRC {
			oldVal, err = readPointValueInTxn(ctx, sessVars, txnMgr, txn, recordKey, isPessimistic)
			if err != nil {
				return retryCount, err
			}
		}
		if len(oldVal) == 0 {
			return retryCount, nil
		}

		if err = k.rowDecoder.DecodeToDatumSlice(oldVal, k.oldRow, k.rowDecs, k.hasVal, config.ArchMemArenaGC); err != nil {
			return retryCount, err
		}
		cols := k.tbl.Cols()
		if !k.lookup.isCommonHandle {
			for i, col := range cols {
				if !k.hasVal[i] {
					if mysql.HasPriKeyFlag(col.GetFlag()) {
						if mysql.HasUnsignedFlag(col.GetFlag()) {
							k.oldRow[i].SetUint64(uint64(h.IntValue()))
						} else {
							k.oldRow[i].SetInt64(h.IntValue())
						}
					} else if k.hasDefaultVal[i] {
						k.oldRow[i] = k.defaultVals[i]
					} else {
						d, defErr := table.GetColOriginDefaultValue(sctx.GetExprCtx(), col.ColumnInfo)
						if defErr != nil {
							return retryCount, defErr
						}
						k.oldRow[i] = d
					}
				}
			}
		} else {
			for pkSlot, colOff := range k.lookup.commonColOffs {
				if !k.hasVal[colOff] {
					k.oldRow[colOff] = k.lookup.pkVals[pkSlot]
					k.hasVal[colOff] = true
				}
			}
			for i, col := range cols {
				if !k.hasVal[i] {
					if k.hasDefaultVal[i] {
						k.oldRow[i] = k.defaultVals[i]
					} else {
						d, defErr := table.GetColOriginDefaultValue(sctx.GetExprCtx(), col.ColumnInfo)
						if defErr != nil {
							return retryCount, defErr
						}
						k.oldRow[i] = d
					}
				}
			}
		}

		sc.AddRecordRows(1)
		if err = k.tbl.RemoveRecord(sctx.GetTableCtx(), txn, h, k.oldRow); err != nil {
			return retryCount, err
		}
		if isPessimistic && sessVars.InTxn() && k.hasSecondaryUniqueIdx {
			if pTxn, ok := txn.(pessimisticTxn); ok {
				keys, keysErr := pTxn.KeysNeedToLock()
				if keysErr != nil {
					return retryCount, keysErr
				}
				keys = filterLockTableKeys(sc, keys)
				if len(keys) > 0 {
					lockCtx, lErr := newLockCtx(sctx, sessVars.LockWaitTimeout, len(keys), false)
					if lErr != nil {
						return retryCount, lErr
					}
					if lErr = doLockKeys(ctx, sctx, lockCtx, keys...); lErr != nil {
						if _, isDeadlock := errors.Cause(lErr).(*tikverr.ErrDeadlock); isDeadlock {
							return retryCount, exeerrors.ErrDeadlock
						}
						action, actErr := txnMgr.OnStmtErrorForNextAction(ctx, sessiontxn.StmtErrAfterPessimisticLock, lErr)
						if actErr != nil {
							return retryCount, actErr
						}
						if action != sessiontxn.StmtActionRetryReady || retryCount >= maxRetry {
							return retryCount, lErr
						}
						retryCount++
						if rErr := txnMgr.OnStmtRetry(ctx); rErr != nil {
							return retryCount, rErr
						}
						if _, rErr := txnMgr.GetStmtForUpdateTS(); rErr != nil {
							return retryCount, rErr
						}
						sctx.StmtRollback(ctx, true)
						sc.ResetForRetry()
						continue
					}
				}
			}
		}
		sc.AddAffectedRows(1)
		return retryCount, txn.MayFlush()
	}
}
