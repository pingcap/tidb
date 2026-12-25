// Copyright 2015 PingCAP, Inc.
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

package core

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/importdef"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/planner/mview"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/planner/util/costusage"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	"github.com/pingcap/tidb/pkg/util/hint"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/plancodec"
	"github.com/pingcap/tidb/pkg/util/ranger"
	"github.com/pingcap/tidb/pkg/util/size"
	"github.com/pingcap/tidb/pkg/util/texttree"
	"github.com/pingcap/tipb/go-tipb"
)

// LoadPlanReplayerForExplainExplore loads a plan replayer file and returns the target SQL for EXPLAIN EXPLORE.
var LoadPlanReplayerForExplainExplore func(sessionctx.Context, string) (string, error)

// ShowDDL is for showing DDL information.
type ShowDDL struct {
	physicalop.SimpleSchemaProducer
}

// DataReaderSnapshot binds a read timestamp to the infoschema used for planning.
type DataReaderSnapshot struct {
	TS         uint64
	InfoSchema infoschema.InfoSchema
}

// MViewDeltaMerge represents the physical fast-refresh merge operator.
type MViewDeltaMerge struct {
	physicalop.SimpleSchemaProducer
	Source                      base.PhysicalPlan
	FullUpdateInnerSource       base.PhysicalPlan
	FullUpdateInnerColumnCount  int
	FullUpdateIndexRanges       ranger.MutableRanges
	FullUpdateKeyOff2IdxOff     []int
	FullUpdateKeyResultColIdxes []int
	FullUpdateOutputMVOffsets   []int
	FullUpdateSnapshot          *DataReaderSnapshot
	MVTableID                   int64
	BaseTableID                 int64
	MLogTableID                 int64
	MVColumnCount               int
	DeltaColumnCount            int
	MVTablePKCols               util.HandleCols
	GroupKeyMVOffsets           []int
	CountStarMVOffset           int
	AggInfos                    []mview.AggInfo
	// RegisteredMLogIDs is the immutable input-log baseline captured before execution.
	RegisteredMLogIDs []int64 `plan-cache-clone:"shallow"`
	// MLogEmpty means the optimizer proved that the mlog input produces no rows.
	// MIN/MAX recomputation is unreachable, so its lookup template can be omitted.
	MLogEmpty bool
}

// ExplainInfo returns the aggregate dependencies and lookup strategy of the merge operator.
func (p *MViewDeltaMerge) ExplainInfo() string {
	if len(p.AggInfos) == 0 {
		return "agg_deps:[]"
	}
	var b strings.Builder
	b.WriteString("agg_deps:[")
	for i, info := range p.AggInfos {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(formatMViewDeltaMergeAggDependency(info))
	}
	b.WriteByte(']')
	if p.FullUpdateInnerSource != nil {
		b.WriteString(", full_update:index_lookup")
	}
	return b.String()
}

// MemoryUsage returns the memory usage of MViewDeltaMerge.
func (p *MViewDeltaMerge) MemoryUsage() (sum int64) {
	if p == nil {
		return
	}

	sum = p.SimpleSchemaProducer.MemoryUsage() + size.SizeOfInterface*4 + size.SizeOfInt64*3 + size.SizeOfPointer + size.SizeOfInt*4 + size.SizeOfSlice*6 + size.SizeOfBool
	sum += int64(cap(p.RegisteredMLogIDs)) * size.SizeOfInt64
	sum += int64(cap(p.GroupKeyMVOffsets)) * size.SizeOfInt
	sum += int64(cap(p.AggInfos)) * size.SizeOfInterface
	sum += int64(cap(p.FullUpdateKeyOff2IdxOff)) * size.SizeOfInt
	sum += int64(cap(p.FullUpdateKeyResultColIdxes)) * size.SizeOfInt
	sum += int64(cap(p.FullUpdateOutputMVOffsets)) * size.SizeOfInt
	if p.FullUpdateSnapshot != nil {
		sum += size.SizeOfUint64 + size.SizeOfInterface
	}
	if p.Source != nil {
		sum += p.Source.MemoryUsage()
	}
	if p.FullUpdateInnerSource != nil {
		sum += p.FullUpdateInnerSource.MemoryUsage()
	}
	if p.FullUpdateIndexRanges != nil {
		sum += p.FullUpdateIndexRanges.Range().MemUsage()
	}
	return
}

func formatMViewDeltaMergeAggDependency(aggInfo mview.AggInfo) string {
	return fmt.Sprintf(
		"%s@%d->%s",
		formatMViewDeltaMergeAggName(aggInfo),
		aggInfo.MVOffset,
		formatMViewDeltaMergeOffsets(aggInfo.Dependencies),
	)
}

func formatMViewDeltaMergeAggName(aggInfo mview.AggInfo) string {
	if aggInfo.Kind == mview.AggCountStar {
		return "count(*)"
	}
	name := formatMViewDeltaMergeAggKind(aggInfo.Kind)
	if aggInfo.ArgColName != "" {
		name += "(" + aggInfo.ArgColName + ")"
	}
	return name
}

func formatMViewDeltaMergeOffsets(offsets []int) string {
	if len(offsets) == 0 {
		return "[]"
	}
	var b strings.Builder
	b.WriteByte('[')
	for i, offset := range offsets {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.Itoa(offset))
	}
	b.WriteByte(']')
	return b.String()
}

func formatMViewDeltaMergeAggKind(kind mview.AggKind) string {
	switch kind {
	case mview.AggCount:
		return "count"
	case mview.AggSum:
		return "sum"
	case mview.AggAvg:
		return "avg"
	case mview.AggMin:
		return "min"
	case mview.AggMax:
		return "max"
	default:
		return fmt.Sprintf("agg(%d)", kind)
	}
}

// MViewCompleteDeltaApply represents the COMPLETE DELTA APPLY sink.
type MViewCompleteDeltaApply struct {
	physicalop.SimpleSchemaProducer
	Source                   base.PhysicalPlan
	MVTableID                int64
	MVColumnCount            int
	OpColID                  int
	MarkerMVOffset           int
	GroupKeyMVOffsets        []int
	CurrentHandleCols        util.HandleCols
	CurrentRowInputColIDs    []int
	RecomputedRowInputColIDs []int
	// Executor construction overwrites these computation inputs on every retry.
	RefreshReadTSO uint64
	RefreshSources []model.MViewRefreshSource `plan-cache-clone:"shallow"`
}

// ExplainInfo returns the row-diff layout used by the complete delta-apply operator.
func (p *MViewCompleteDeltaApply) ExplainInfo() string {
	return fmt.Sprintf(
		"op_offset:%d, current_marker_offset:%d, recomputed_marker_offset:%d, current_group_keys_offset:%s, recomputed_group_keys_offset:%s, current_handle_offset:%s, current_row_offset:%s, recomputed_row_offset:%s",
		p.OpColID,
		inputOffsetAtMVOffset(p.CurrentRowInputColIDs, p.MarkerMVOffset),
		inputOffsetAtMVOffset(p.RecomputedRowInputColIDs, p.MarkerMVOffset),
		formatMViewDeltaMergeOffsets(inputOffsetsAtMVOffsets(p.CurrentRowInputColIDs, p.GroupKeyMVOffsets)),
		formatMViewDeltaMergeOffsets(inputOffsetsAtMVOffsets(p.RecomputedRowInputColIDs, p.GroupKeyMVOffsets)),
		formatHandleColsInputOffsets(p.CurrentHandleCols),
		formatMViewDeltaMergeOffsets(p.CurrentRowInputColIDs),
		formatMViewDeltaMergeOffsets(p.RecomputedRowInputColIDs),
	)
}

// MemoryUsage returns the memory usage of MViewCompleteDeltaApply.
func (p *MViewCompleteDeltaApply) MemoryUsage() (sum int64) {
	if p == nil {
		return
	}

	sum = p.SimpleSchemaProducer.MemoryUsage() + size.SizeOfInterface*2 + size.SizeOfInt64 + size.SizeOfUint64 + size.SizeOfInt*3 + size.SizeOfSlice*4
	sum += int64(cap(p.RefreshSources)) * size.SizeOfInt64 * 2
	sum += int64(cap(p.GroupKeyMVOffsets)) * size.SizeOfInt
	sum += int64(cap(p.CurrentRowInputColIDs)) * size.SizeOfInt
	sum += int64(cap(p.RecomputedRowInputColIDs)) * size.SizeOfInt
	if p.Source != nil {
		sum += p.Source.MemoryUsage()
	}
	return
}

func inputOffsetAtMVOffset(inputColIDs []int, mvOffset int) int {
	if mvOffset < 0 || mvOffset >= len(inputColIDs) {
		return -1
	}
	return inputColIDs[mvOffset]
}

func inputOffsetsAtMVOffsets(inputColIDs, mvOffsets []int) []int {
	if len(mvOffsets) == 0 {
		return nil
	}
	offsets := make([]int, 0, len(mvOffsets))
	for _, mvOffset := range mvOffsets {
		offsets = append(offsets, inputOffsetAtMVOffset(inputColIDs, mvOffset))
	}
	return offsets
}

func formatHandleColsInputOffsets(handleCols util.HandleCols) string {
	if handleCols == nil {
		return "[]"
	}
	offsets := make([]int, 0, handleCols.NumCols())
	for i := range handleCols.NumCols() {
		col := handleCols.GetCol(i)
		if col != nil {
			offsets = append(offsets, col.Index)
		}
	}
	return formatMViewDeltaMergeOffsets(offsets)
}

// ShowSlow is for showing slow queries.
type ShowSlow struct {
	physicalop.SimpleSchemaProducer

	*ast.ShowSlow
}

// ShowDDLJobQueries is for showing DDL job queries sql.
type ShowDDLJobQueries struct {
	physicalop.SimpleSchemaProducer

	JobIDs []int64
}

// ShowDDLJobQueriesWithRange is for showing DDL job queries sql with specified limit and offset.
type ShowDDLJobQueriesWithRange struct {
	physicalop.SimpleSchemaProducer

	Limit  uint64
	Offset uint64
}

// ShowNextRowID is for showing the next global row ID.
type ShowNextRowID struct {
	physicalop.SimpleSchemaProducer
	TableName *ast.TableName
}

// CheckTable is used for checking table data, built from the 'admin check table' statement.
type CheckTable struct {
	physicalop.SimpleSchemaProducer

	DBName             string
	Table              table.Table
	IndexInfos         []*model.IndexInfo
	IndexLookUpReaders []*physicalop.PhysicalIndexLookUpReader
	CheckIndex         bool
}

// RecoverIndex is used for backfilling corrupted index data.
type RecoverIndex struct {
	physicalop.SimpleSchemaProducer

	Table     *resolve.TableNameW
	IndexName string
}

// CleanupIndex is used to delete dangling index data.
type CleanupIndex struct {
	physicalop.SimpleSchemaProducer

	Table     *resolve.TableNameW
	IndexName string
}

// CheckIndexRange is used for checking index data, output the index values that handle within begin and end.
type CheckIndexRange struct {
	physicalop.SimpleSchemaProducer

	Table     *ast.TableName
	IndexName string

	HandleRanges []ast.HandleRange
}

// ChecksumTable is used for calculating table checksum, built from the `admin checksum table` statement.
type ChecksumTable struct {
	physicalop.SimpleSchemaProducer

	Tables []*resolve.TableNameW
}

// CancelDDLJobs represents a cancel DDL jobs plan.
type CancelDDLJobs struct {
	physicalop.SimpleSchemaProducer

	JobIDs []int64
}

// PauseDDLJobs indicates a plan to pause the Running DDL Jobs.
type PauseDDLJobs struct {
	physicalop.SimpleSchemaProducer

	JobIDs []int64
}

// ResumeDDLJobs indicates a plan to resume the Paused DDL Jobs.
type ResumeDDLJobs struct {
	physicalop.SimpleSchemaProducer

	JobIDs []int64
}

const (
	// AlterDDLJobThread alter reorg worker count
	AlterDDLJobThread = "thread"
	// AlterDDLJobBatchSize alter reorg batch size
	AlterDDLJobBatchSize = "batch_size"
	// AlterDDLJobMaxWriteSpeed alter reorg max write speed
	AlterDDLJobMaxWriteSpeed = "max_write_speed"
)

var allowedAlterDDLJobParams = map[string]struct{}{
	AlterDDLJobThread:        {},
	AlterDDLJobBatchSize:     {},
	AlterDDLJobMaxWriteSpeed: {},
}

// AlterDDLJobOpt represents alter ddl job option.
type AlterDDLJobOpt struct {
	Name  string
	Value expression.Expression
}

// AlterDDLJob is the plan of admin alter ddl job
type AlterDDLJob struct {
	physicalop.SimpleSchemaProducer

	JobID   int64
	Options []*AlterDDLJobOpt
}

// WorkloadRepoCreate is the plan of admin create workload snapshot.
type WorkloadRepoCreate struct {
	physicalop.SimpleSchemaProducer
}

// ReloadExprPushdownBlacklist reloads the data from expr_pushdown_blacklist table.
type ReloadExprPushdownBlacklist struct {
	physicalop.SimpleSchemaProducer
}

// ReloadOptRuleBlacklist reloads the data from opt_rule_blacklist table.
type ReloadOptRuleBlacklist struct {
	physicalop.SimpleSchemaProducer
}

// AdminPluginsAction indicate action will be taken on plugins.
type AdminPluginsAction int

const (
	// Enable indicates enable plugins.
	Enable AdminPluginsAction = iota + 1
	// Disable indicates disable plugins.
	Disable
)

// AdminPlugins administrates tidb plugins.
type AdminPlugins struct {
	physicalop.SimpleSchemaProducer
	Action  AdminPluginsAction
	Plugins []string
}

// Prepare represents prepare plan.
type Prepare struct {
	physicalop.SimpleSchemaProducer

	Name    string
	SQLText string
}

// Execute represents prepare plan.
type Execute struct {
	physicalop.SimpleSchemaProducer

	Name     string
	Params   []expression.Expression
	PrepStmt *PlanCacheStmt
	Stmt     ast.StmtNode
	Plan     base.Plan
}

// Check if result of GetVar expr is BinaryLiteral
// Because GetVar use String to represent BinaryLiteral, here we need to convert string back to BinaryLiteral.
func isGetVarBinaryLiteral(sctx base.PlanContext, expr expression.Expression) (res bool) {
	scalarFunc, ok := expr.(*expression.ScalarFunction)
	if ok && scalarFunc.FuncName.L == ast.GetVar {
		name, isNull, err := scalarFunc.GetArgs()[0].EvalString(sctx.GetExprCtx().GetEvalCtx(), chunk.Row{})
		if err != nil || isNull {
			res = false
		} else if dt, ok2 := sctx.GetSessionVars().GetUserVarVal(name); ok2 {
			res = dt.Kind() == types.KindBinaryLiteral
		}
	}
	return res
}

// Deallocate represents deallocate plan.
type Deallocate struct {
	physicalop.SimpleSchemaProducer

	Name string
}

// Set represents a plan for set stmt.
type Set struct {
	physicalop.SimpleSchemaProducer

	VarAssigns []*expression.VarAssignment
}

// SetConfig represents a plan for set config stmt.
type SetConfig struct {
	physicalop.SimpleSchemaProducer

	Type     string
	Instance string
	Name     string
	Value    expression.Expression
}

// RecommendIndexPlan represents a plan for recommend index stmt.
type RecommendIndexPlan struct {
	physicalop.SimpleSchemaProducer

	Action   string
	SQL      string
	AdviseID int64
	Options  []ast.RecommendIndexOption
}

// SQLBindOpType repreents the SQL bind type
type SQLBindOpType int

const (
	// OpSQLBindCreate represents the operation to create a SQL bind.
	OpSQLBindCreate SQLBindOpType = iota
	// OpSQLBindDrop represents the operation to drop a SQL bind.
	OpSQLBindDrop
	// OpFlushBindings is used to flush plan bindings.
	OpFlushBindings
	// OpCaptureBindings is used to capture plan bindings.
	OpCaptureBindings
	// OpReloadBindings is used to reload plan binding in this node.
	OpReloadBindings
	// OpReloadClusterBindings is used to reload plan binding in the entire cluster.
	OpReloadClusterBindings
	// OpSetBindingStatus is used to set binding status.
	OpSetBindingStatus
	// OpSQLBindDropByDigest is used to drop SQL binds by digest
	OpSQLBindDropByDigest
	// OpSetBindingStatusByDigest represents the operation to set SQL binding status by sql digest.
	OpSetBindingStatusByDigest
)

// SQLBindPlan represents a plan for SQL bind.
// One SQLBindPlan can be either global or session, and can only contain one type of operation, but can contain multiple
// operations of that type.
type SQLBindPlan struct {
	physicalop.SimpleSchemaProducer

	IsGlobal     bool
	SQLBindOp    SQLBindOpType
	Details      []*SQLBindOpDetail
	IsFromRemote bool
}

// SQLBindOpDetail represents the detail of an operation on a single binding.
// Different SQLBindOpType use different fields in this struct.
type SQLBindOpDetail struct {
	NormdOrigSQL string
	BindSQL      string
	BindStmt     ast.StmtNode
	Db           string
	Charset      string
	Collation    string
	NewStatus    string
	Source       string // Source indicate how this binding was created, eg: bindinfo.Manual or bindinfo.History
	SQLDigest    string
	PlanDigest   string
}

// Simple represents a simple statement plan which doesn't need any optimization.
type Simple struct {
	physicalop.SimpleSchemaProducer

	Statement ast.StmtNode

	// IsFromRemote indicates whether the statement IS FROM REMOTE TiDB instance in cluster,
	//   and executing in co-processor.
	//   Used for `global kill`. See https://github.com/pingcap/tidb/blob/master/docs/design/2020-06-01-global-kill.md.
	IsFromRemote bool

	// StaleTxnStartTS is the StartTS that is used to build a staleness transaction by 'START TRANSACTION READ ONLY' statement.
	StaleTxnStartTS uint64

	ResolveCtx *resolve.Context
}

// PurgeMaterializedViewLog represents a "PURGE MATERIALIZED VIEW LOG" plan.
type PurgeMaterializedViewLog struct {
	physicalop.SimpleSchemaProducer

	Statement *ast.PurgeMaterializedViewLogStmt
}

// PhysicalPlanWrapper is a wrapper to wrap any Plan to a PhysicalPlan.
//
//	Used for simple statements executing in coprocessor.
type PhysicalPlanWrapper struct {
	physicalop.BasePhysicalPlan
	Inner base.Plan
}

// MemoryUsage return the memory usage of PhysicalSimpleWrapper
func (p *PhysicalPlanWrapper) MemoryUsage() (sum int64) {
	if p == nil {
		return
	}

	// base.Plan doesn't have MemoryUsage method, so we just use a fixed size.
	planMem := int64(256)
	sum = p.BasePhysicalPlan.MemoryUsage() + planMem
	return
}

// AnalyzeInfo is used to store the database name, table name and partition name of analyze task.
type AnalyzeInfo struct {
	DBName        string
	TableName     string
	PartitionName string
	TableID       statistics.AnalyzeTableID
	StatsVersion  int
}

// V2AnalyzeOptions is used to hold analyze options information.
type V2AnalyzeOptions struct {
	PhyTableID  int64
	RawOpts     map[ast.AnalyzeOptionType]uint64
	FilledOpts  statistics.AnalyzeOptions
	ResetOpts   map[ast.AnalyzeOptionType]struct{}
	ColChoice   ast.ColumnChoice
	ColumnList  []*model.ColumnInfo
	IsPartition bool
}

// AnalyzeColumnsTask is used for analyze columns.
type AnalyzeColumnsTask struct {
	HandleCols       util.HandleCols
	CommonHandleInfo *model.IndexInfo
	ColsInfo         []*model.ColumnInfo
	SkipColsInfo     []*model.ColumnInfo
	TblInfo          *model.TableInfo
	Indexes          []*model.IndexInfo
	AnalyzeInfo
}

// AnalyzeIndexTask is used for analyze index.
type AnalyzeIndexTask struct {
	IndexInfo *model.IndexInfo
	TblInfo   *model.TableInfo
	AnalyzeInfo
}

// Analyze represents an analyze plan
type Analyze struct {
	physicalop.SimpleSchemaProducer

	ColTasks            []AnalyzeColumnsTask
	IdxTasks            []AnalyzeIndexTask
	Opts                statistics.AnalyzeOptions
	SampledNDVThreshold int64
	// OptionsMap is used to store the options for each partition.
	OptionsMap map[int64]V2AnalyzeOptions
}

// LoadData represents a loaddata plan.
type LoadData struct {
	physicalop.SimpleSchemaProducer

	FileLocRef  ast.FileLocRefTp
	OnDuplicate ast.OnDuplicateKeyHandlingType
	Path        string
	Format      *string
	Table       *resolve.TableNameW
	Charset     *string
	Columns     []*ast.ColumnName
	FieldsInfo  *ast.FieldsClause
	LinesInfo   *ast.LinesClause
	IgnoreLines *uint64

	ColumnAssignments  []*ast.Assignment
	ColumnsAndUserVars []*ast.ColumnNameOrUserVar
	Options            []*LoadDataOpt

	GenCols physicalop.InsertGeneratedColumns
}

// LoadDataOpt represents load data option.
type LoadDataOpt struct {
	// Name is the name of the option, converted to lower case during parse.
	Name  string
	Value expression.Expression
}

// ImportInto represents a ingest into plan.
type ImportInto struct {
	physicalop.SimpleSchemaProducer

	Table              *resolve.TableNameW
	ColumnAssignments  []*ast.Assignment
	ColumnsAndUserVars []*ast.ColumnNameOrUserVar
	Path               string
	Format             *string
	Options            []*LoadDataOpt

	GenCols physicalop.InsertGeneratedColumns
	Stmt    string

	SelectPlan base.PhysicalPlan
}

// LoadStats represents a load stats plan.
type LoadStats struct {
	physicalop.SimpleSchemaProducer

	Path string
}

// LockStats represents a lock stats for table
type LockStats struct {
	physicalop.SimpleSchemaProducer

	Tables []*ast.TableName
}

// UnlockStats represents a unlock stats for table
type UnlockStats struct {
	physicalop.SimpleSchemaProducer

	Tables []*ast.TableName
}

// PlanReplayer represents a plan replayer plan.
type PlanReplayer struct {
	physicalop.SimpleSchemaProducer
	ExecStmt ast.StmtNode
	StmtList []string // For PLAN REPLAYER DUMP EXPLAIN ( "sql1", "sql2", ... )
	Analyze  bool
	Load     bool
	File     string

	Capture    bool
	Remove     bool
	SQLDigest  string
	PlanDigest string
}

// Traffic represents a traffic plan.
type Traffic struct {
	physicalop.SimpleSchemaProducer
	OpType  ast.TrafficOpType
	Options []*ast.TrafficOption
	Dir     string
}

// DistributeTable represents a distribute table plan.
type DistributeTable struct {
	physicalop.SimpleSchemaProducer
	TableInfo      *model.TableInfo
	PartitionNames []ast.CIStr
	Engine         string
	Rule           string
	Timeout        string
}

// SplitRegion represents a split regions plan.
type SplitRegion struct {
	physicalop.SimpleSchemaProducer

	TableInfo      *model.TableInfo
	PartitionNames []ast.CIStr
	IndexInfo      *model.IndexInfo
	Lower          []types.Datum
	Upper          []types.Datum
	Num            int
	ValueLists     [][]types.Datum
}

// SplitRegionStatus represents a split regions status plan.
type SplitRegionStatus struct {
	physicalop.SimpleSchemaProducer

	Table     table.Table
	IndexInfo *model.IndexInfo
}

// CompactTable represents a "ALTER TABLE [NAME] COMPACT ..." plan.
type CompactTable struct {
	physicalop.SimpleSchemaProducer

	ReplicaKind    ast.CompactReplicaKind
	TableInfo      *model.TableInfo
	PartitionNames []ast.CIStr
}

// DDL represents a DDL statement plan.
type DDL struct {
	physicalop.SimpleSchemaProducer

	Statement ast.DDLNode
}

// RefreshMaterializedView represents a REFRESH MATERIALIZED VIEW statement.
type RefreshMaterializedView struct {
	physicalop.SimpleSchemaProducer
	Statement *ast.RefreshMaterializedViewStmt
}

// DryRunRefreshMaterializedView represents a refresh dry-run statement.
type DryRunRefreshMaterializedView struct {
	physicalop.SimpleSchemaProducer
	Statement *ast.RefreshMaterializedViewStmt
}

// ProfileRefreshMaterializedView represents a refresh profile statement.
type ProfileRefreshMaterializedView struct {
	physicalop.SimpleSchemaProducer
	Statement *ast.RefreshMaterializedViewStmt
}

// SelectInto represents a select-into plan.
type SelectInto struct {
	physicalop.SimpleSchemaProducer

	TargetPlan base.Plan
	IntoOpt    *ast.SelectIntoOption
	importdef.LineFieldsInfo
}

// ExplainInfoForEncode store explain info for JSON encode
type ExplainInfoForEncode struct {
	ID                  string                  `json:"id"`
	EstRows             string                  `json:"estRows"`
	ActRows             string                  `json:"actRows,omitempty"`
	TaskType            string                  `json:"taskType"`
	AccessObject        string                  `json:"accessObject,omitempty"`
	ExecuteInfo         string                  `json:"executeInfo,omitempty"`
	OperatorInfo        string                  `json:"operatorInfo,omitempty"`
	EstCost             string                  `json:"estCost,omitempty"`
	CostFormula         string                  `json:"costFormula,omitempty"`
	MemoryInfo          string                  `json:"memoryInfo,omitempty"`
	DiskInfo            string                  `json:"diskInfo,omitempty"`
	TotalMemoryConsumed string                  `json:"totalMemoryConsumed,omitempty"`
	SubOperators        []*ExplainInfoForEncode `json:"subOperators,omitempty"`
}

// ExplainRUOperatorResult is the finalized RU projection for one flat-plan
// occurrence. Operator belongs to the exact forest used by the calculator, so
// it preserves occurrence identity even when different operators share a plan
// ID. The result is used only by synchronous RU EXPLAIN rendering; formal
// statement-RU publication uses the value-only aggregate result instead.
type ExplainRUOperatorResult struct {
	Operator *FlatOperator
	SelfRU   float64
	CumRU    float64
}

// ExplainRUResult is an occurrence-preserving RU EXPLAIN result produced by the
// statement-RU calculator. Its trees are the single source of truth for later
// rendering: each entry owns the exact flat-plan occurrence together with its
// finalized RU values. TotalRU is the whole-statement denominator and is not
// reconstructed from operator cumulative values.
type ExplainRUResult struct {
	inExplain        bool
	TotalRU          float64
	Main             []ExplainRUOperatorResult
	CTEs             [][]ExplainRUOperatorResult
	ScalarSubQueries [][]ExplainRUOperatorResult
}

// NewExplainRUResult creates an occurrence-aligned RU result from flat. It
// copies the forest containers but retains their operators, so the caller may
// discard or mutate the original slices but must not mutate the referenced
// operators. Callers only fill RU values at the returned coordinates before
// transferring the result to Explain.SetRUResult.
func NewExplainRUResult(flat *FlatPhysicalPlan) *ExplainRUResult {
	if flat == nil {
		return nil
	}
	newTree := func(tree FlatPlanTree) []ExplainRUOperatorResult {
		result := make([]ExplainRUOperatorResult, len(tree))
		for i, operator := range tree {
			result[i].Operator = operator
		}
		return result
	}
	result := &ExplainRUResult{
		inExplain:        flat.InExplain,
		Main:             newTree(flat.Main),
		CTEs:             make([][]ExplainRUOperatorResult, len(flat.CTEs)),
		ScalarSubQueries: make([][]ExplainRUOperatorResult, len(flat.ScalarSubQueries)),
	}
	for i, tree := range flat.CTEs {
		result.CTEs[i] = newTree(tree)
	}
	for i, tree := range flat.ScalarSubQueries {
		result.ScalarSubQueries[i] = newTree(tree)
	}
	return result
}

// JSONToString convert json to string
func JSONToString(j []*ExplainInfoForEncode) (string, error) {
	byteBuffer := bytes.NewBuffer([]byte{})
	encoder := json.NewEncoder(byteBuffer)
	// avoid wrongly embedding
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "    ")
	err := encoder.Encode(j)
	if err != nil {
		return "", err
	}
	return byteBuffer.String(), nil
}

// Explain represents a explain plan.
type Explain struct {
	physicalop.SimpleSchemaProducer

	TargetPlan base.Plan
	Format     string
	Analyze    bool
	Explore    bool // EXPLAIN EXPLORE statement
	// relevantOptVars and relevantOptFixes are the optimizer variables and fix controls that the
	// optimizer consulted for the statement, sorted. Only recorded for "EXPLAIN FORMAT='vars'".
	relevantOptVars  []string
	relevantOptFixes []uint64
	// relevantOptFixDefaults maps each relevant fix control to the default(s) it was read with.
	relevantOptFixDefaults  map[uint64]string
	relevantOptVarsRecorded bool
	SQLDigest               string // "EXPLAIN EXPLORE <sql_digest>"
	ReplayerFile            string // "EXPLAIN EXPLORE REPLAYER <replayer_file_path>"
	ExecStmt                ast.StmtNode
	RuntimeStatsColl        *execdetails.RuntimeStatsColl

	Rows                [][]string
	BriefBinaryPlan     string
	TargetLivePlanGuard func(func(scalarSubQs []any) error) (bool, error)
	ruResult            *ExplainRUResult
	ruResultSet         bool
}

// SetRUResult transfers one calculator result to Explain for later RU-format
// rendering. The caller must not mutate result or its owned flat operators
// after this call. A nil result marks the attempted calculation unavailable, so
// rendering fails closed instead of consulting legacy plan-ID-keyed RU stats
// that cannot represent forest occurrences.
func (e *Explain) SetRUResult(result *ExplainRUResult) {
	if e == nil {
		return
	}
	e.ruResultSet = true
	e.ruResult = result
}

// HasBriefBinaryPlan reports in O(1) whether p produces a non-empty brief binary
// plan without walking or serializing the operator tree.
func HasBriefBinaryPlan(p base.Plan) bool {
	if p == nil {
		return false
	}
	if exec, ok := p.(*Execute); ok {
		p = exec.Plan
		if p == nil {
			return false
		}
	}
	planCtx := p.SCtx()
	if planCtx == nil || planCtx.GetSessionVars().StmtCtx.ReadsMaskedColumn {
		return false
	}
	if len(p.TP()) != 0 || p.ID() != 0 {
		return true
	}
	if explain, ok := p.(*Explain); ok {
		if explain.TargetPlan == nil || explain.BriefBinaryPlan != "" || explain.TargetLivePlanGuard != nil || explain.TargetPlan.SCtx() != explain.SCtx() {
			return false
		}
		return HasBriefBinaryPlan(explain.TargetPlan)
	}
	return false
}

// GetBriefBinaryPlan returns the binary plan of the plan for explainfor.
func GetBriefBinaryPlan(p base.Plan) string {
	var plan base.Plan = p
	if plan == nil {
		return ""
	}
	// If the plan is a prepared statement, get execute.Plan.
	if exec, ok := p.(*Execute); ok {
		plan = exec.Plan
		if plan == nil {
			return ""
		}
	}
	// Get plan context and statement context
	planCtx := plan.SCtx()
	if planCtx == nil {
		return ""
	}
	if planCtx.GetSessionVars().StmtCtx.ReadsMaskedColumn {
		return ""
	}
	flat := FlattenPhysicalPlan(plan, true)
	return BinaryPlanStrFromFlatPlan(planCtx, flat, true)
}

// BuildBriefBinaryPlanSnapshot builds the brief binary plan lazily using
// statement-scoped state captured when ProcessInfo was recorded, using locked
// tracker lookups and without mutating StmtCtx.IgnoreExplainIDSuffix.
func BuildBriefBinaryPlanSnapshot(
	p base.Plan,
	stmtCtx *stmtctx.StatementContext,
	runtimeStatsColl *execdetails.RuntimeStatsColl,
	scalarSubQs []any,
	includeExecRuntime ...bool,
) string {
	var plan base.Plan = p
	if plan == nil {
		return ""
	}
	if exec, ok := p.(*Execute); ok {
		plan = exec.Plan
		if plan == nil {
			return ""
		}
	}
	planCtx := plan.SCtx()
	if planCtx == nil {
		return ""
	}
	if stmtCtx != nil && stmtCtx.ReadsMaskedColumn {
		return ""
	}
	withExecRuntime := true
	if len(includeExecRuntime) > 0 {
		withExecRuntime = includeExecRuntime[0]
	}
	flat := FlattenPhysicalPlanWithScalarSubQ(plan, true, scalarSubQs)
	binary := binaryDataFromFlatPlanWithRuntime(planCtx, flat, true, &binaryPlanRuntimeSnapshot{
		stmtCtx:          stmtCtx,
		runtimeStatsColl: runtimeStatsColl,
		preOpenSnapshot:  !withExecRuntime,
	})
	if binary == nil {
		return ""
	}
	proto, err := binary.Marshal()
	if err != nil {
		return ""
	}
	return plancodec.Compress(proto)
}

// GetExplainAnalyzeRowsForPlan get explain rows for plan.
func GetExplainAnalyzeRowsForPlan(plan *Explain) (rows [][]string) {
	if err := plan.prepareSchema(); err != nil {
		return rows
	}
	if err := plan.RenderResult(); err != nil {
		return rows
	}
	return plan.Rows
}

// prepareSchema prepares explain's result schema.
func (e *Explain) prepareSchema() error {
	var fieldNames []string
	format := strings.ToLower(e.Format)
	if format == types.ExplainFormatTraditional {
		format = types.ExplainFormatROW
		e.Format = types.ExplainFormatROW
	}
	// Ensure StmtCtx.ExplainFormat is set early so shouldRemoveColumnNumbers can access it
	// This needs to be set before any ExplainInfo() calls are made
	// ResetContextOfStmt already set ExplainFormat to the original format (normalized to lowercase),
	// so we preserve that value instead of overwriting it with the converted format
	if e.SCtx() != nil {
		stmtCtx := e.SCtx().GetSessionVars().StmtCtx
		stmtCtx.InExplainStmt = true
		// Only set ExplainFormat if it's not already set (it should be set in ResetContextOfStmt)
		// This preserves the original format value for test compatibility
		if stmtCtx.ExplainFormat == "" {
			stmtCtx.ExplainFormat = format
		}
	}
	switch {
	case (format == types.ExplainFormatROW || format == types.ExplainFormatBrief || format == types.ExplainFormatPlanCache) && (!e.Analyze && e.RuntimeStatsColl == nil):
		fieldNames = []string{"id", "estRows", "task", "access object", "operator info"}
	case format == types.ExplainFormatPlanTree && (!e.Analyze && e.RuntimeStatsColl == nil):
		fieldNames = []string{"id", "task", "access object", "operator info"}
	case format == types.ExplainFormatVerbose:
		if e.Analyze || e.RuntimeStatsColl != nil {
			fieldNames = []string{"id", "estRows", "estCost", "actRows", "task", "access object", "execution info", "operator info", "memory", "disk"}
		} else {
			fieldNames = []string{"id", "estRows", "estCost", "task", "access object", "operator info"}
		}
	case format == types.ExplainFormatTrueCardCost:
		fieldNames = []string{"id", "estRows", "estCost", "costFormula", "actRows", "task", "access object", "execution info", "operator info", "memory", "disk"}
	case format == types.ExplainFormatCostTrace:
		if e.Analyze || e.RuntimeStatsColl != nil {
			fieldNames = []string{"id", "estRows", "estCost", "costFormula", "actRows", "task", "access object", "execution info", "operator info", "memory", "disk"}
		} else {
			fieldNames = []string{"id", "estRows", "estCost", "costFormula", "task", "access object", "operator info"}
		}
	case (format == types.ExplainFormatROW || format == types.ExplainFormatBrief || format == types.ExplainFormatPlanCache) && (e.Analyze || e.RuntimeStatsColl != nil):
		fieldNames = []string{"id", "estRows", "actRows", "task", "access object", "execution info", "operator info", "memory", "disk"}
	case format == types.ExplainFormatDOT:
		fieldNames = []string{"dot contents"}
	case format == types.ExplainFormatHint:
		fieldNames = []string{"hint"}
	case format == types.ExplainFormatBinary:
		fieldNames = []string{"binary plan"}
	case format == types.ExplainFormatTiDBJSON:
		fieldNames = []string{"TiDB_JSON"}
	case format == types.ExplainFormatVars:
		fieldNames = []string{"type", "name", "value", "default"}
	case format == types.ExplainFormatRU:
		// TODO: Populate RU-specific columns after per-operator RU attribution is available.
		fieldNames = []string{"id", "task", "actRows", "selfRU", "cumRU", "cumRU%", "detail"}
	case e.Explore:
		fieldNames = []string{"statement", "binding_hint", "plan", "plan_digest", "avg_latency", "exec_times", "avg_scan_rows",
			"avg_returned_rows", "latency_per_returned_row", "scan_rows_per_returned_row", "recommend", "reason",
			"explain_analyze", "binding"}
	default:
		if e.Analyze {
			return errors.Errorf("explain format '%s' with analyze is not supported now", e.Format)
		}
		return errors.Errorf("explain format '%s' is not supported now", e.Format)
	}

	cwn := &columnsWithNames{
		cols:  make([]*expression.Column, 0, len(fieldNames)),
		names: make([]*types.FieldName, 0, len(fieldNames)),
	}

	for _, fieldName := range fieldNames {
		cwn.Append(buildColumnWithName("", fieldName, mysql.TypeString, mysql.MaxBlobWidth))
	}
	e.SetSchema(cwn.col2Schema())
	e.SetOutputNames(cwn.names)
	return nil
}

func (e *Explain) renderResultForExplore() error {
	sqlOrDigest := e.SQLDigest
	if e.ReplayerFile != "" {
		if LoadPlanReplayerForExplainExplore == nil {
			return errors.NewNoStackError("EXPLAIN EXPLORE REPLAYER is not available")
		}
		sctx, err := AsSctx(e.SCtx())
		if err != nil {
			return err
		}
		sqlOrDigest, err = LoadPlanReplayerForExplainExplore(sctx, e.ReplayerFile)
		if err != nil {
			return err
		}
	} else if sqlOrDigest == "" {
		if e.ExecStmt == nil {
			return errors.NewNoStackError("EXPLAIN EXPLORE target SQL is empty")
		}
		sqlOrDigest = e.ExecStmt.Text()
	}
	bindingHandle := domain.GetDomain(e.SCtx()).BindingHandle()
	plans, err := bindingHandle.ExplorePlansForSQL(e.SCtx(), sqlOrDigest, e.Analyze, e.checkExplorePrivileges)
	if err != nil {
		return err
	}
	for _, p := range plans {
		hintStr, err := p.Binding.Hint.Restore()
		if err != nil {
			return err
		}

		e.Rows = append(e.Rows, []string{
			p.Binding.OriginalSQL,
			hintStr,
			p.Plan,
			p.PlanDigest,
			strconv.FormatFloat(p.AvgLatency, 'f', -1, 64),
			strconv.Itoa(int(p.ExecTimes)),
			strconv.FormatFloat(p.AvgScanRows, 'f', -1, 64),
			strconv.FormatFloat(p.AvgReturnedRows, 'f', -1, 64),
			strconv.FormatFloat(p.LatencyPerReturnRow, 'f', -1, 64),
			strconv.FormatFloat(p.ScanRowsPerReturnRow, 'f', -1, 64),
			p.Recommend,
			p.Reason,
			fmt.Sprintf("EXPLAIN ANALYZE %v", p.BindSQL),
			fmt.Sprintf("CREATE GLOBAL BINDING USING %v", p.BindSQL)})
	}
	return nil
}

// renderResultForVars lists the optimizer variables and fix controls that are relevant to the
// statement, with their current and default values. A fix control has no registered default: the
// default is the one the optimizer applied where it read the fix, and a fix that is read with
// different defaults in different places lists all of them. A fix control that is not set in
// tidb_opt_fix_control runs at its default, so its value is the same as its default.
func (e *Explain) renderResultForVars() error {
	if !e.relevantOptVarsRecorded {
		return errors.Errorf("'explain format=%v' is not supported for this statement", types.ExplainFormatVars)
	}
	vars := e.SCtx().GetSessionVars()
	for _, name := range e.relevantOptVars {
		val, err := vars.GetSessionOrGlobalSystemVar(context.Background(), name)
		if err != nil {
			return err
		}
		var def string
		if sv := variable.GetSysVar(name); sv != nil {
			def = sv.Value
		}
		e.Rows = append(e.Rows, []string{"variable", name, val, def})
	}
	fixControls := vars.GetOptimizerFixControlMap()
	for _, fixID := range e.relevantOptFixes {
		def := e.relevantOptFixDefaults[fixID]
		val, ok := fixControls[fixID]
		if !ok {
			val = def
		}
		e.Rows = append(e.Rows, []string{"fix_control", strconv.FormatUint(fixID, 10), val, def})
	}
	return nil
}

func (e *Explain) decodeBriefBinaryPlanRows() error {
	if strings.ToLower(e.Format) != types.ExplainFormatBrief && strings.ToLower(e.Format) != types.ExplainFormatROW && strings.ToLower(e.Format) != types.ExplainFormatVerbose {
		return errors.Errorf("explain format '%s' for connection is not supported now", e.Format)
	}
	rows, err := plancodec.DecodeBinaryPlan4Connection(e.BriefBinaryPlan, strings.ToLower(e.Format), false)
	if err != nil {
		return err
	}
	e.Rows = rows
	return nil
}

// RenderResult renders the explain result as specified format.
func (e *Explain) RenderResult() error {
	if e.Explore {
		return e.renderResultForExplore()
	}

	if e.Format == types.ExplainFormatVars {
		return e.renderResultForVars()
	}

	if e.TargetPlan == nil {
		return nil
	}

	if e.Analyze && e.Format == types.ExplainFormatTrueCardCost {
		// true_card_cost mode is used to calibrate the cost model.
		pp, ok := e.TargetPlan.(base.PhysicalPlan)
		if ok {
			if _, err := getPlanCost(pp, property.RootTaskType,
				costusage.NewDefaultPlanCostOption().WithCostFlag(costusage.CostFlagRecalculate|costusage.CostFlagUseTrueCardinality|costusage.CostFlagTrace)); err != nil {
				return err
			}
			if pp.SCtx().GetSessionVars().CostModelVersion == modelVer2 {
				// output cost formula and factor costs through warning under model ver2 and true_card_cost mode for cost calibration.
				cost, _ := pp.GetPlanCostVer2(property.RootTaskType, costusage.NewDefaultPlanCostOption())
				if cost.GetTrace() != nil {
					trace := cost.GetTrace()
					pp.SCtx().GetSessionVars().StmtCtx.AppendWarning(errors.NewNoStackErrorf("cost formula: %v", trace.GetFormula()))
					data, err := json.Marshal(trace.GetFactorCosts())
					if err != nil {
						pp.SCtx().GetSessionVars().StmtCtx.AppendWarning(errors.NewNoStackErrorf("marshal factor costs error %v", err))
					}
					pp.SCtx().GetSessionVars().StmtCtx.AppendWarning(errors.NewNoStackErrorf("factor costs: %v", string(data)))

					// output cost factor weights for cost calibration
					factors := defaultVer2Factors.tolist()
					weights := make(map[string]float64)
					for _, factor := range factors {
						if factorCost, ok := trace.GetFactorCosts()[factor.Name]; ok && factor.Value > 0 {
							weights[factor.Name] = factorCost / factor.Value // cost = [factors] * [weights]
						}
					}
					if wstr, err := json.Marshal(weights); err != nil {
						pp.SCtx().GetSessionVars().StmtCtx.AppendWarning(errors.NewNoStackErrorf("marshal weights error %v", err))
					} else {
						pp.SCtx().GetSessionVars().StmtCtx.AppendWarning(errors.NewNoStackErrorf("factor weights: %v", string(wstr)))
					}
				}
			}
		} else {
			e.SCtx().GetSessionVars().StmtCtx.AppendWarning(errors.NewNoStackError("'explain format=true_card_cost' cannot support this plan"))
		}
	}
	// EXPLAIN FOR CONNECTION should prefer the live runtime stats collector because
	// BriefBinaryPlan is only a snapshot taken when ProcessInfo was recorded.
	if e.BriefBinaryPlan != "" {
		_, isExecute := e.TargetPlan.(*Execute)
		if e.RuntimeStatsColl == nil || isExecute {
			return e.decodeBriefBinaryPlanRows()
		}
	}
	if e.TargetLivePlanGuard != nil && e.TargetPlan.SCtx() != e.SCtx() {
		if strings.ToLower(e.Format) != types.ExplainFormatBrief && strings.ToLower(e.Format) != types.ExplainFormatROW && strings.ToLower(e.Format) != types.ExplainFormatVerbose {
			return errors.Errorf("explain format '%s' for connection is not supported now", e.Format)
		}
		if e.SCtx() != nil {
			e.SCtx().GetSessionVars().StmtCtx.InExplainStmt = true
		}
		ran, err := e.TargetLivePlanGuard(func(scalarSubQs []any) error {
			flat := FlattenPhysicalPlanWithScalarSubQ(e.TargetPlan, true, scalarSubQs)
			e.Rows = explainFlatPlanInRowFormat(flat, e.Format, e.Analyze, e.RuntimeStatsColl, false)
			return nil
		})
		if err != nil {
			return err
		}
		if ran {
			return nil
		}
		if e.BriefBinaryPlan != "" {
			return e.decodeBriefBinaryPlanRows()
		}
		return nil
	}
	// Ensure StmtCtx.ExplainFormat is set to match e.Format so shouldRemoveColumnNumbers can access it
	// e.Format is already normalized to lowercase in planbuilder.go and may have been converted from Traditional to ROW in prepareSchema()
	// prepareSchema() already set ExplainFormat (preserving the original from ResetContextOfStmt), so we just ensure InExplainStmt is set
	if e.SCtx() != nil {
		e.SCtx().GetSessionVars().StmtCtx.InExplainStmt = true
		// ExplainFormat should already be set correctly in prepareSchema() or ResetContextOfStmt
	}
	switch strings.ToLower(e.Format) {
	case types.ExplainFormatROW, types.ExplainFormatBrief, types.ExplainFormatVerbose, types.ExplainFormatTrueCardCost, types.ExplainFormatCostTrace, types.ExplainFormatPlanCache, types.ExplainFormatPlanTree:
		if e.Rows == nil || e.Analyze {
			flat := FlattenPhysicalPlan(e.TargetPlan, true)
			e.Rows = ExplainFlatPlanInRowFormat(flat, e.Format, e.Analyze, e.RuntimeStatsColl)
			if e.Analyze &&
				e.SCtx().GetSessionVars().MemoryDebugModeMinHeapInUse != 0 &&
				e.SCtx().GetSessionVars().MemoryDebugModeAlarmRatio > 0 {
				row := e.Rows[0]
				tracker := e.SCtx().GetSessionVars().MemTracker
				row[7] = row[7] + "(Total: " + tracker.FormatBytes(tracker.MaxConsumed()) + ")"
			}
		}
	case types.ExplainFormatDOT:
		if physicalPlan, ok := e.TargetPlan.(base.PhysicalPlan); ok {
			e.prepareDotInfo(physicalPlan)
		}
	case types.ExplainFormatHint:
		flat := FlattenPhysicalPlan(e.TargetPlan, false)
		hints := GenHintsFromFlatPlan(flat)
		hints = append(hints, hint.ExtractTableHintsFromStmtNode(e.ExecStmt, nil)...)
		e.Rows = append(e.Rows, []string{hint.RestoreOptimizerHints(hints)})
	case types.ExplainFormatBinary:
		flat := FlattenPhysicalPlan(e.TargetPlan, false)
		str := BinaryPlanStrFromFlatPlan(e.SCtx(), flat, false)
		e.Rows = append(e.Rows, []string{str})
	case types.ExplainFormatTiDBJSON:
		flat := FlattenPhysicalPlan(e.TargetPlan, true)
		encodes := e.explainFlatPlanInJSONFormat(flat)
		if e.Analyze && len(encodes) > 0 &&
			e.SCtx().GetSessionVars().MemoryDebugModeMinHeapInUse != 0 &&
			e.SCtx().GetSessionVars().MemoryDebugModeAlarmRatio > 0 {
			encodeRoot := encodes[0]
			tracker := e.SCtx().GetSessionVars().MemTracker
			encodeRoot.TotalMemoryConsumed = tracker.FormatBytes(tracker.MaxConsumed())
		}
		str, err := JSONToString(encodes)
		if err != nil {
			return err
		}
		e.Rows = append(e.Rows, []string{str})
	case types.ExplainFormatRU:
		if e.ruResultSet {
			var ok bool
			e.Rows, ok = explainRUResultInRUFormat(e.RuntimeStatsColl, e.ruResult)
			if !ok {
				flat := FlattenPhysicalPlan(e.TargetPlan, true)
				e.Rows = explainFlatPlanInRUFormatUnavailable(flat, e.RuntimeStatsColl)
			}
		} else {
			flat := FlattenPhysicalPlan(e.TargetPlan, true)
			e.Rows = explainFlatPlanInRUFormatLegacy(flat, e.RuntimeStatsColl)
		}
	default:
		return errors.Errorf("explain format '%s' is not supported now", e.Format)
	}
	return nil
}

// ExplainFlatPlanInRowFormat returns the explain result in row format.
func ExplainFlatPlanInRowFormat(flat *FlatPhysicalPlan, format string, analyze bool,
	runtimeStatsColl *execdetails.RuntimeStatsColl) (rows [][]string) {
	return explainFlatPlanInRowFormat(flat, format, analyze, runtimeStatsColl, true)
}

func explainFlatPlanInRowFormat(flat *FlatPhysicalPlan, format string, analyze bool,
	runtimeStatsColl *execdetails.RuntimeStatsColl, mutatePlanStmtCtx bool) (rows [][]string) {
	if flat == nil || len(flat.Main) == 0 || flat.InExplain {
		return
	}
	for _, flatOp := range flat.Main {
		rows = prepareOperatorInfoWithStmtCtxOpt(flatOp, format, analyze,
			runtimeStatsColl, rows, mutatePlanStmtCtx)
	}
	for _, cte := range flat.CTEs {
		for _, flatOp := range cte {
			rows = prepareOperatorInfoWithStmtCtxOpt(flatOp, format, analyze,
				runtimeStatsColl, rows, mutatePlanStmtCtx)
		}
	}
	for _, subQ := range flat.ScalarSubQueries {
		for _, flatOp := range subQ {
			rows = prepareOperatorInfoWithStmtCtxOpt(flatOp, format, analyze,
				runtimeStatsColl, rows, mutatePlanStmtCtx)
		}
	}
	return
}

func (e *Explain) explainFlatPlanInJSONFormat(flat *FlatPhysicalPlan) (encodes []*ExplainInfoForEncode) {
	if flat == nil || len(flat.Main) == 0 || flat.InExplain {
		return
	}
	// flat.Main[0] must be the root node of tree
	encodes = append(encodes, e.explainOpRecursivelyInJSONFormat(flat.Main[0], flat.Main))

	for _, cte := range flat.CTEs {
		encodes = append(encodes, e.explainOpRecursivelyInJSONFormat(cte[0], cte))
	}
	for _, subQ := range flat.ScalarSubQueries {
		encodes = append(encodes, e.explainOpRecursivelyInJSONFormat(subQ[0], subQ))
	}
	return
}

func (e *Explain) explainOpRecursivelyInJSONFormat(flatOp *FlatOperator, flats FlatPlanTree) *ExplainInfoForEncode {
	taskTp := ""
	if flatOp.IsRoot {
		taskTp = "root"
	} else {
		taskTp = flatOp.ReqType.Name() + "[" + flatOp.StoreType.Name() + "]"
	}
	explainID := flatOp.ExplainID().String() + flatOp.Label.String()

	cur := e.prepareOperatorInfoForJSONFormat(flatOp.Origin, taskTp, explainID)

	for _, idx := range flatOp.ChildrenIdx {
		cur.SubOperators = append(cur.SubOperators,
			e.explainOpRecursivelyInJSONFormat(flats[idx], flats))
	}
	return cur
}

func getExplainIDAndTaskTp(flatOp *FlatOperator) (taskTp, textTreeExplainID string) {
	if flatOp.IsRoot {
		taskTp = "root"
	} else {
		taskTp = flatOp.ReqType.Name() + "[" + flatOp.StoreType.Name() + "]"
	}
	textTreeExplainID = texttree.PrettyIdentifier(flatOp.ExplainID().String()+flatOp.Label.String(),
		flatOp.TextTreeIndent,
		flatOp.IsLastChild)
	return
}

func getRuntimeInfoStr(ctx base.PlanContext, p base.Plan, runtimeStatsColl *execdetails.RuntimeStatsColl) (actRows, analyzeInfo, memoryInfo, diskInfo string) {
	if runtimeStatsColl == nil {
		runtimeStatsColl = ctx.GetSessionVars().StmtCtx.RuntimeStatsColl
		if runtimeStatsColl == nil {
			return
		}
	}
	statsSnap := runtimeStatsColl.FormatPlanStats(p.ID())
	_, _, memTracker, diskTracker := getRuntimeInfo(ctx, p, runtimeStatsColl)
	actRows = "0"
	memoryInfo = "N/A"
	diskInfo = "N/A"
	if statsSnap.HasRootStats {
		actRows = strconv.FormatInt(statsSnap.RootActRows, 10)
		analyzeInfo = statsSnap.RootSummary
	}
	if statsSnap.HasCopStats {
		if len(analyzeInfo) > 0 {
			analyzeInfo += ", "
		}
		analyzeInfo += statsSnap.CopExecInfo
		actRows = strconv.FormatInt(statsSnap.CopActRows, 10)
	}
	if memTracker != nil {
		memoryInfo = memTracker.FormatBytes(memTracker.MaxConsumed())
	}
	if diskTracker != nil {
		diskInfo = diskTracker.FormatBytes(diskTracker.MaxConsumed())
	}
	return
}

func getRuntimeInfo(ctx base.PlanContext, p base.Plan, runtimeStatsColl *execdetails.RuntimeStatsColl) (
	rootStats *execdetails.RootRuntimeStats,
	copStats *execdetails.CopRuntimeStats,
	memTracker *memory.Tracker,
	diskTracker *memory.Tracker,
) {
	if runtimeStatsColl == nil {
		runtimeStatsColl = ctx.GetSessionVars().StmtCtx.RuntimeStatsColl
	}
	explainID := p.ID()
	// There maybe some mock information for cop task to let runtimeStatsColl.Exists(p.ExplainID()) is true.
	// So check copTaskExecDetail first and print the real cop task information if it's not empty.
	if runtimeStatsColl != nil && runtimeStatsColl.ExistsRootStats(explainID) {
		rootStats = runtimeStatsColl.GetRootStats(explainID)
	}
	if runtimeStatsColl != nil && runtimeStatsColl.ExistsCopStats(explainID) {
		copStats = runtimeStatsColl.GetCopStats(explainID)
	}
	if stmtCtx := ctx.GetSessionVars().StmtCtx; stmtCtx != nil {
		if stmtCtx.MemTracker != nil {
			memTracker = stmtCtx.MemTracker.SearchTracker(p.ID())
		}
		if stmtCtx.DiskTracker != nil {
			diskTracker = stmtCtx.DiskTracker.SearchTracker(p.ID())
		}
	}
	return
}

// prepareOperatorInfo generates the following information for every plan:
// operator id, estimated rows, task type, access object and other operator info.
func prepareOperatorInfo(flatOp *FlatOperator, format string, analyze bool,
	runtimeStatsColl *execdetails.RuntimeStatsColl, rows [][]string) [][]string {
	return prepareOperatorInfoWithStmtCtxOpt(flatOp, format, analyze, runtimeStatsColl, rows, true)
}

func prepareOperatorInfoWithStmtCtxOpt(flatOp *FlatOperator, format string, analyze bool,
	runtimeStatsColl *execdetails.RuntimeStatsColl, rows [][]string, mutatePlanStmtCtx bool) [][]string {
	p := flatOp.Origin
	if p.ExplainID().String() == "_0" {
		return rows
	}
	taskType, id := getExplainIDAndTaskTp(flatOp)

	estRows, estCost, costFormula, accessObject, operatorInfo := getOperatorInfoWithStmtCtxOpt(p, format, mutatePlanStmtCtx)

	var row []string
	if analyze || runtimeStatsColl != nil {
		row = []string{id}
		if format != types.ExplainFormatPlanTree {
			row = append(row, estRows)
		}
		if format == types.ExplainFormatVerbose || format == types.ExplainFormatTrueCardCost || format == types.ExplainFormatCostTrace {
			row = append(row, estCost)
		}
		if format == types.ExplainFormatTrueCardCost || format == types.ExplainFormatCostTrace {
			row = append(row, costFormula)
		}
		actRows, analyzeInfo, memoryInfo, diskInfo := getRuntimeInfoStr(p.SCtx(), p, runtimeStatsColl)
		row = append(row, actRows, taskType, accessObject, analyzeInfo, operatorInfo, memoryInfo, diskInfo)
	} else {
		row = []string{id}
		if format != types.ExplainFormatPlanTree {
			row = append(row, estRows)
		}
		if format == types.ExplainFormatVerbose || format == types.ExplainFormatTrueCardCost ||
			format == types.ExplainFormatCostTrace {
			row = append(row, estCost)
		}
		if format == types.ExplainFormatCostTrace {
			row = append(row, costFormula)
		}
		row = append(row, taskType, accessObject, operatorInfo)
	}
	return append(rows, row)
}

// ExplainFlatPlanInRUFormat returns the explain analyze result with RU columns.
func ExplainFlatPlanInRUFormat(flat *FlatPhysicalPlan, runtimeStatsColl *execdetails.RuntimeStatsColl) (rows [][]string) {
	return explainFlatPlanInRUFormatLegacy(flat, runtimeStatsColl)
}

func explainRUResultInRUFormat(
	runtimeStatsColl *execdetails.RuntimeStatsColl,
	result *ExplainRUResult,
) (rows [][]string, ok bool) {
	if result == nil {
		return nil, false
	}
	if len(result.Main) == 0 || result.inExplain {
		return nil, true
	}
	validTree := func(tree []ExplainRUOperatorResult) bool {
		for _, operatorResult := range tree {
			if operatorResult.Operator == nil || operatorResult.Operator.Origin == nil {
				return false
			}
		}
		return true
	}
	if !validTree(result.Main) {
		return nil, false
	}
	for _, tree := range result.CTEs {
		if !validTree(tree) {
			return nil, false
		}
	}
	for _, tree := range result.ScalarSubQueries {
		if !validTree(tree) {
			return nil, false
		}
	}

	visitTree := func(tree []ExplainRUOperatorResult) {
		for _, operatorResult := range tree {
			cumRUPct := "0.00%"
			if result.TotalRU > 0 {
				cumRUPct = fmt.Sprintf("%.2f%%", operatorResult.CumRU/result.TotalRU*100)
			}
			fields := explainRUFields{
				selfRU:   strconv.FormatFloat(operatorResult.SelfRU, 'f', 2, 64),
				cumRU:    strconv.FormatFloat(operatorResult.CumRU, 'f', 2, 64),
				cumRUPct: cumRUPct,
			}
			rows = prepareRUOperatorInfoWithFields(operatorResult.Operator, runtimeStatsColl, fields, rows)
		}
	}
	visitTree(result.Main)
	for _, tree := range result.CTEs {
		visitTree(tree)
	}
	for _, tree := range result.ScalarSubQueries {
		visitTree(tree)
	}
	return rows, true
}

func explainFlatPlanInRUFormatUnavailable(
	flat *FlatPhysicalPlan,
	runtimeStatsColl *execdetails.RuntimeStatsColl,
) (rows [][]string) {
	return explainFlatPlanInRUFormatWithProvider(
		flat,
		runtimeStatsColl,
		func(*FlatOperator) explainRUFields {
			return explainRUFields{}
		},
	)
}

func explainFlatPlanInRUFormatLegacy(
	flat *FlatPhysicalPlan,
	runtimeStatsColl *execdetails.RuntimeStatsColl,
) (rows [][]string) {
	totalRU := getExplainRUTotal(flat.Main, runtimeStatsColl)
	return explainFlatPlanInRUFormatWithProvider(
		flat,
		runtimeStatsColl,
		func(flatOp *FlatOperator) explainRUFields {
			ruStats := getExplainRURuntimeStats(runtimeStatsColl, flatOp.Origin)
			if ruStats == nil {
				return explainRUFields{}
			}
			cumRUPct := "0.00%"
			if totalRU > 0 {
				cumRUPct = fmt.Sprintf("%.2f%%", ruStats.CumRU/totalRU*100)
			}
			return explainRUFields{
				selfRU:   strconv.FormatFloat(ruStats.SelfRU, 'f', 2, 64),
				cumRU:    strconv.FormatFloat(ruStats.CumRU, 'f', 2, 64),
				cumRUPct: cumRUPct,
			}
		},
	)
}

type explainRUFields struct {
	selfRU   string
	cumRU    string
	cumRUPct string
}

func explainFlatPlanInRUFormatWithProvider(
	flat *FlatPhysicalPlan,
	runtimeStatsColl *execdetails.RuntimeStatsColl,
	provider func(*FlatOperator) explainRUFields,
) (rows [][]string) {
	if flat == nil || len(flat.Main) == 0 || flat.InExplain {
		return
	}
	visitTree := func(tree FlatPlanTree) {
		for _, flatOp := range tree {
			fields := provider(flatOp)
			rows = prepareRUOperatorInfoWithFields(flatOp, runtimeStatsColl, fields, rows)
		}
	}
	visitTree(flat.Main)
	for _, tree := range flat.CTEs {
		visitTree(tree)
	}
	for _, tree := range flat.ScalarSubQueries {
		visitTree(tree)
	}
	return rows
}

func prepareRUOperatorInfoWithFields(
	flatOp *FlatOperator,
	runtimeStatsColl *execdetails.RuntimeStatsColl,
	fields explainRUFields,
	rows [][]string,
) [][]string {
	p := flatOp.Origin
	if p.ExplainID().String() == "_0" {
		return rows
	}
	taskType, id := getExplainIDAndTaskTp(flatOp)
	actRows, _, _, _ := getRuntimeInfoStr(p.SCtx(), p, runtimeStatsColl)
	return append(rows, []string{
		id,
		taskType,
		actRows,
		fields.selfRU,
		fields.cumRU,
		fields.cumRUPct,
		"",
	})
}

func getExplainRUTotal(tree FlatPlanTree, runtimeStatsColl *execdetails.RuntimeStatsColl) float64 {
	if len(tree) == 0 || tree[0] == nil || tree[0].Origin == nil {
		return 0
	}
	if ruStats := getExplainRURuntimeStats(runtimeStatsColl, tree[0].Origin); ruStats != nil {
		return ruStats.CumRU
	}
	return 0
}

func getExplainRURuntimeStats(runtimeStatsColl *execdetails.RuntimeStatsColl, p base.Plan) *execdetails.ExplainRURuntimeStats {
	if runtimeStatsColl == nil && p != nil && p.SCtx() != nil &&
		p.SCtx().GetSessionVars() != nil && p.SCtx().GetSessionVars().StmtCtx != nil {
		runtimeStatsColl = p.SCtx().GetSessionVars().StmtCtx.RuntimeStatsColl
	}
	if runtimeStatsColl == nil || p == nil || !runtimeStatsColl.ExistsRootStats(p.ID()) {
		return nil
	}
	rootStats := runtimeStatsColl.GetRootStats(p.ID())
	_, groups := rootStats.MergeStats()
	for _, group := range groups {
		if ruStats, ok := group.(*execdetails.ExplainRURuntimeStats); ok {
			return ruStats
		}
	}
	return nil
}

func (e *Explain) prepareOperatorInfoForJSONFormat(p base.Plan, taskType, explainID string) *ExplainInfoForEncode {
	if p.ExplainID().String() == "_0" {
		return nil
	}

	estRows, _, _, accessObject, operatorInfo := getOperatorInfo(p, e.Format)
	jsonRow := &ExplainInfoForEncode{
		ID:           explainID,
		TaskType:     taskType,
		AccessObject: accessObject,
		OperatorInfo: operatorInfo,
		SubOperators: make([]*ExplainInfoForEncode, 0),
	}
	if e.Format != types.ExplainFormatPlanTree {
		jsonRow.EstRows = estRows
	}

	if e.Analyze || e.RuntimeStatsColl != nil {
		jsonRow.ActRows, jsonRow.ExecuteInfo, jsonRow.MemoryInfo, jsonRow.DiskInfo = getRuntimeInfoStr(e.SCtx(), p, e.RuntimeStatsColl)
	}
	return jsonRow
}

func getOperatorInfo(p base.Plan, format string) (estRows, estCost, costFormula, accessObject, operatorInfo string) {
	return getOperatorInfoWithStmtCtxOpt(p, format, true)
}

func getOperatorInfoWithStmtCtxOpt(p base.Plan, format string, mutatePlanStmtCtx bool) (estRows, estCost, costFormula, accessObject, operatorInfo string) {
	pp, isPhysicalPlan := p.(base.PhysicalPlan)
	estRows = "N/A"
	estCost = "N/A"
	costFormula = "N/A"
	sctx := p.SCtx()
	// Ensure StmtCtx.ExplainFormat is set before calling ExplainInfo() so shouldRemoveColumnNumbers can access it
	// format is already normalized to lowercase when passed from ExplainFlatPlanInRowFormat (which uses e.Format)
	if sctx != nil && mutatePlanStmtCtx {
		stmtCtx := sctx.GetSessionVars().StmtCtx
		stmtCtx.InExplainStmt = true
		stmtCtx.ExplainFormat = format
	}
	if isPhysicalPlan {
		if format != types.ExplainFormatPlanTree {
			estRows = strconv.FormatFloat(pp.GetEstRowCountForDisplay(), 'f', 2, 64)
		}
		if sctx != nil && sctx.GetSessionVars().CostModelVersion == modelVer2 {
			costOpt := costusage.NewDefaultPlanCostOption()
			if format == types.ExplainFormatCostTrace || sctx.GetSessionVars().StmtCtx.ExplainFormat == types.ExplainFormatCostTrace {
				costOpt = costOpt.WithCostFlag(costusage.CostFlagTrace)
			}
			costVer2, _ := pp.GetPlanCostVer2(property.RootTaskType, costOpt)
			estCost = strconv.FormatFloat(costVer2.GetCost(), 'f', 2, 64)
			if costVer2.GetTrace() != nil {
				costFormula = costVer2.GetTrace().GetFormula()
			}
		} else {
			planCost, _ := getPlanCost(pp, property.RootTaskType, costusage.NewDefaultPlanCostOption())
			estCost = strconv.FormatFloat(planCost, 'f', 2, 64)
		}
	} else if si := p.StatsInfo(); si != nil {
		estRows = strconv.FormatFloat(si.RowCount, 'f', 2, 64)
	}

	if plan, ok := p.(base.DataAccesser); ok {
		accessObject = plan.AccessObject().String()
		operatorInfo = plan.OperatorInfo(false)
	} else {
		if pa, ok := p.(base.PartitionAccesser); ok && sctx != nil {
			accessObject = pa.AccessObject(sctx).String()
		}
		operatorInfo = p.ExplainInfo()
	}

	// Column numbers are now removed in column.ExplainInfo() when format is plan_tree
	return estRows, estCost, costFormula, accessObject, operatorInfo
}

type binaryPlanRuntimeSnapshot struct {
	stmtCtx          *stmtctx.StatementContext
	runtimeStatsColl *execdetails.RuntimeStatsColl
	preOpenSnapshot  bool
}

func getRuntimeInfoFromSnapshot(explainCtx base.PlanContext, fop *FlatOperator, snap *binaryPlanRuntimeSnapshot) (
	statsSnap execdetails.FormattedPlanRuntimeStats,
	memTracker *memory.Tracker,
	diskTracker *memory.Tracker,
) {
	explainID := fop.Origin.ID()
	if snap == nil {
		var coll *execdetails.RuntimeStatsColl
		if stmtCtx := explainCtx.GetSessionVars().StmtCtx; stmtCtx != nil {
			coll = stmtCtx.RuntimeStatsColl
			if stmtCtx.MemTracker != nil {
				memTracker = stmtCtx.MemTracker.SearchTracker(explainID)
			}
			if stmtCtx.DiskTracker != nil {
				diskTracker = stmtCtx.DiskTracker.SearchTracker(explainID)
			}
		}
		statsSnap = coll.FormatPlanStats(explainID)
		return
	}
	if snap.preOpenSnapshot {
		if fop.IsRoot && snap.runtimeStatsColl != nil && snap.runtimeStatsColl.ExistsRootStats(explainID) {
			statsSnap = execdetails.FormattedPlanRuntimeStats{
				HasRootStats:      true,
				RootBasicExecInfo: "time:0s, open:0s, close:0s, loops:0",
			}
		}
		return
	}
	statsSnap = snap.runtimeStatsColl.FormatPlanStats(explainID)
	if snap.stmtCtx != nil {
		if snap.stmtCtx.MemTracker != nil {
			memTracker = snap.stmtCtx.MemTracker.SearchTracker(explainID)
		}
		if snap.stmtCtx.DiskTracker != nil {
			diskTracker = snap.stmtCtx.DiskTracker.SearchTracker(explainID)
		}
	}
	return
}

// BinaryPlanStrFromFlatPlan generates the compressed and encoded binary plan from a FlatPhysicalPlan.
func BinaryPlanStrFromFlatPlan(explainCtx base.PlanContext, flat *FlatPhysicalPlan, briefBinaryPlan bool) string {
	binary := binaryDataFromFlatPlan(explainCtx, flat, briefBinaryPlan)
	if binary == nil {
		return ""
	}
	proto, err := binary.Marshal()
	if err != nil {
		return ""
	}
	str := plancodec.Compress(proto)
	return str
}

func binaryDataFromFlatPlan(explainCtx base.PlanContext, flat *FlatPhysicalPlan, briefBinaryPlan bool) *tipb.ExplainData {
	return binaryDataFromFlatPlanWithRuntime(explainCtx, flat, briefBinaryPlan, nil)
}

func binaryDataFromFlatPlanWithRuntime(
	explainCtx base.PlanContext,
	flat *FlatPhysicalPlan,
	briefBinaryPlan bool,
	snap *binaryPlanRuntimeSnapshot,
) *tipb.ExplainData {
	if flat == nil || len(flat.Main) == 0 {
		return nil
	}
	// Please see comments in EncodeFlatPlan() for this case.
	// We keep consistency with EncodeFlatPlan() here.
	if flat.InExecute {
		return nil
	}
	res := &tipb.ExplainData{}
	for _, op := range flat.Main {
		// We assume that runtime stats are available to this plan tree if any operator in the "Main" has runtime stats.
		statsSnap, _, _ := getRuntimeInfoFromSnapshot(explainCtx, op, snap)
		if statsSnap.HasRootStats || statsSnap.HasCopStats {
			res.WithRuntimeStats = true
			break
		}
	}
	res.Main = binaryOpTreeFromFlatOps(explainCtx, flat.Main, briefBinaryPlan, snap)
	for _, explainedCTE := range flat.CTEs {
		res.Ctes = append(res.Ctes, binaryOpTreeFromFlatOps(explainCtx, explainedCTE, briefBinaryPlan, snap))
	}
	for _, subQ := range flat.ScalarSubQueries {
		res.Subqueries = append(res.Subqueries, binaryOpTreeFromFlatOps(explainCtx, subQ, briefBinaryPlan, snap))
	}
	return res
}

func binaryOpTreeFromFlatOps(
	explainCtx base.PlanContext,
	ops FlatPlanTree,
	briefBinaryPlan bool,
	snap *binaryPlanRuntimeSnapshot,
) *tipb.ExplainOperator {
	operators := make([]tipb.ExplainOperator, len(ops))

	// First phase: Generate all operators with normal processing (including ID suffix)
	for i, op := range ops {
		binaryOpFromFlatOp(explainCtx, op, &operators[i], snap)
	}

	// Second phase: Generate BriefName and BriefOperatorInfo without mutating StmtCtx.IgnoreExplainIDSuffix.
	if briefBinaryPlan && len(ops) > 0 && ops[0].Origin.SCtx() != nil {
		for i, op := range ops {
			operators[i].BriefName = physicalop.BriefExplainID(op.Origin, op.IsINLProbeChild)
			switch v := op.Origin.(type) {
			case *physicalop.PhysicalTableReader:
				operators[i].BriefOperatorInfo = v.BriefExplainInfo()
			case *physicalop.PhysicalIndexReader:
				operators[i].BriefOperatorInfo = v.BriefExplainInfo()
			case *physicalop.PhysicalHashJoin:
				operators[i].BriefOperatorInfo = v.BriefExplainInfo()
			case *physicalop.PhysicalIndexJoin:
				operators[i].BriefOperatorInfo = v.BriefExplainInfo()
			case *physicalop.PhysicalIndexHashJoin:
				operators[i].BriefOperatorInfo = v.BriefExplainInfo()
			case *physicalop.PhysicalMergeJoin:
				operators[i].BriefOperatorInfo = v.BriefExplainInfo()
			}
		}
	}

	// Build the tree structure
	for i, op := range ops {
		for _, idx := range op.ChildrenIdx {
			operators[i].Children = append(operators[i].Children, &operators[idx])
		}
	}
	return &operators[0]
}

func binaryOpFromFlatOp(
	explainCtx base.PlanContext,
	fop *FlatOperator,
	out *tipb.ExplainOperator,
	snap *binaryPlanRuntimeSnapshot,
) {
	out.Name = fop.ExplainID().String()
	switch fop.Label {
	case BuildSide:
		out.Labels = []tipb.OperatorLabel{tipb.OperatorLabel_buildSide}
	case ProbeSide:
		out.Labels = []tipb.OperatorLabel{tipb.OperatorLabel_probeSide}
	case SeedPart:
		out.Labels = []tipb.OperatorLabel{tipb.OperatorLabel_seedPart}
	case RecursivePart:
		out.Labels = []tipb.OperatorLabel{tipb.OperatorLabel_recursivePart}
	}
	switch fop.StoreType {
	case kv.TiDB:
		out.StoreType = tipb.StoreType_tidb
	case kv.TiKV:
		out.StoreType = tipb.StoreType_tikv
	case kv.TiFlash:
		out.StoreType = tipb.StoreType_tiflash
	}
	if fop.IsRoot {
		out.TaskType = tipb.TaskType_root
	} else {
		switch fop.ReqType {
		case physicalop.Cop:
			out.TaskType = tipb.TaskType_cop
		case physicalop.BatchCop:
			out.TaskType = tipb.TaskType_batchCop
		case physicalop.MPP:
			out.TaskType = tipb.TaskType_mpp
		}
	}

	if fop.IsPhysicalPlan {
		p := fop.Origin.(base.PhysicalPlan)
		out.Cost, _ = getPlanCost(p, property.RootTaskType, costusage.NewDefaultPlanCostOption())
		out.EstRows = p.GetEstRowCountForDisplay()
	} else if statsInfo := fop.Origin.StatsInfo(); statsInfo != nil {
		out.EstRows = statsInfo.RowCount
	}

	// Runtime info
	statsSnap, memTracker, diskTracker := getRuntimeInfoFromSnapshot(explainCtx, fop, snap)
	if statsSnap.HasRootStats {
		out.RootBasicExecInfo = statsSnap.RootBasicExecInfo
		out.RootGroupExecInfo = statsSnap.RootGroupExecInfo
		out.ActRows = uint64(statsSnap.RootActRows)
	}
	if statsSnap.HasCopStats {
		out.CopExecInfo = statsSnap.CopExecInfo
		out.ActRows = uint64(statsSnap.CopActRows)
	}
	if memTracker != nil {
		out.MemoryBytes = memTracker.MaxConsumed()
	} else {
		out.MemoryBytes = -1
	}
	if diskTracker != nil {
		out.DiskBytes = diskTracker.MaxConsumed()
	} else {
		out.DiskBytes = -1
	}

	// Operator info
	if plan, ok := fop.Origin.(base.DataAccesser); ok {
		out.OperatorInfo = plan.OperatorInfo(false)
	} else {
		out.OperatorInfo = fop.Origin.ExplainInfo()
	}
	// Access object
	switch p := fop.Origin.(type) {
	case base.DataAccesser:
		ao := p.AccessObject()
		if ao != nil {
			ao.SetIntoPB(out)
		}
	case base.PartitionAccesser:
		ao := p.AccessObject(explainCtx)
		if ao != nil {
			ao.SetIntoPB(out)
		}
	}
}

func (e *Explain) prepareDotInfo(p base.PhysicalPlan) {
	buffer := bytes.NewBufferString("")
	fmt.Fprintf(buffer, "\ndigraph %s {\n", p.ExplainID())
	e.prepareTaskDot(&pair{p, false}, "root", buffer)
	buffer.WriteString("}\n")

	e.Rows = append(e.Rows, []string{buffer.String()})
}

type pair struct {
	physicalPlan base.PhysicalPlan
	isChildOfINL bool
}

func (e *Explain) prepareTaskDot(pa *pair, taskTp string, buffer *bytes.Buffer) {
	fmt.Fprintf(buffer, "subgraph cluster%v{\n", pa.physicalPlan.ID())
	buffer.WriteString("node [style=filled, color=lightgrey]\n")
	buffer.WriteString("color=black\n")
	fmt.Fprintf(buffer, "label = \"%s\"\n", taskTp)

	if len(pa.physicalPlan.Children()) == 0 {
		if taskTp == "cop" {
			fmt.Fprintf(buffer, "\"%s\"\n}\n", pa.physicalPlan.ExplainID(pa.isChildOfINL))
			return
		}
		fmt.Fprintf(buffer, "\"%s\"\n", pa.physicalPlan.ExplainID(pa.isChildOfINL))
	}
	var copTasks []*pair
	var pipelines []string

	for planQueue := []*pair{pa}; len(planQueue) > 0; planQueue = planQueue[1:] {
		curPair := planQueue[0]
		switch copPlan := curPair.physicalPlan.(type) {
		case *physicalop.PhysicalTableReader:
			pipelines = append(pipelines, fmt.Sprintf("\"%s\" -> \"%s\"\n", copPlan.ExplainID(), copPlan.TablePlan.ExplainID()))
			copTasks = append(copTasks, &pair{physicalPlan: copPlan.TablePlan})
		case *physicalop.PhysicalIndexReader:
			pipelines = append(pipelines, fmt.Sprintf("\"%s\" -> \"%s\"\n", copPlan.ExplainID(), copPlan.IndexPlan.ExplainID()))
			copTasks = append(copTasks, &pair{physicalPlan: copPlan.IndexPlan})
		case *physicalop.PhysicalIndexLookUpReader:
			pipelines = append(pipelines, fmt.Sprintf("\"%s\" -> \"%s\"\n", copPlan.ExplainID(), copPlan.TablePlan.ExplainID()))
			pipelines = append(pipelines, fmt.Sprintf("\"%s\" -> \"%s\"\n", copPlan.ExplainID(), copPlan.IndexPlan.ExplainID()))
			copTasks = append(copTasks, &pair{physicalPlan: copPlan.TablePlan, isChildOfINL: true})
			copTasks = append(copTasks, &pair{physicalPlan: copPlan.IndexPlan})
		case *physicalop.PhysicalIndexMergeReader:
			for i := range copPlan.PartialPlansRaw {
				pipelines = append(pipelines, fmt.Sprintf("\"%s\" -> \"%s\"\n", copPlan.ExplainID(), copPlan.PartialPlansRaw[i].ExplainID()))
				copTasks = append(copTasks, &pair{physicalPlan: copPlan.PartialPlansRaw[i]})
			}
			if copPlan.TablePlan != nil {
				pipelines = append(pipelines, fmt.Sprintf("\"%s\" -> \"%s\"\n", copPlan.ExplainID(), copPlan.TablePlan.ExplainID()))
				copTasks = append(copTasks, &pair{physicalPlan: copPlan.TablePlan, isChildOfINL: true})
			}
		}
		for _, child := range curPair.physicalPlan.Children() {
			fmt.Fprintf(buffer, "\"%s\" -> \"%s\"\n", curPair.physicalPlan.ExplainID(curPair.isChildOfINL), child.ExplainID(curPair.isChildOfINL))
			// pass current pair isChildOfINL.
			planQueue = append(planQueue, &pair{physicalPlan: child, isChildOfINL: curPair.isChildOfINL})
		}
	}
	buffer.WriteString("}\n")

	for _, cop := range copTasks {
		e.prepareTaskDot(cop, "cop", buffer)
	}

	for i := range pipelines {
		buffer.WriteString(pipelines[i])
	}
}

// IsPointGetWithPKOrUniqueKeyByAutoCommit returns true when meets following conditions:
//  1. ctx is auto commit tagged
//  2. session is not InTxn
//  3. plan is point get by pk, or point get by unique index (no double read)
func IsPointGetWithPKOrUniqueKeyByAutoCommit(vars *variable.SessionVars, p base.Plan) bool {
	if !IsAutoCommitTxn(vars) {
		return false
	}

	// check plan
	if proj, ok := p.(*physicalop.PhysicalProjection); ok {
		for _, expr := range proj.Exprs {
			if hasSequenceWrite(expr) {
				// Sequence mutations use an independent metadata transaction.
				// Keep a real session start TS so database read-only can drain it.
				return false
			}
		}
		p = proj.Children()[0]
	}

	switch v := p.(type) {
	case *physicalop.PhysicalIndexReader:
		indexScan := v.IndexPlans[0].(*physicalop.PhysicalIndexScan)
		return indexScan.IsPointGetByUniqueKey(vars.StmtCtx.TypeCtx())
	case *physicalop.PhysicalTableReader:
		tableScan, ok := v.TablePlans[0].(*physicalop.PhysicalTableScan)
		if !ok {
			return false
		}
		isPointRange := len(tableScan.Ranges) == 1 && tableScan.Ranges[0].IsPointNonNullable(vars.StmtCtx.TypeCtx())
		if !isPointRange {
			return false
		}
		pkLength := 1
		if tableScan.Table.IsCommonHandle {
			pkIdx := tables.FindPrimaryIndex(tableScan.Table)
			pkLength = len(pkIdx.Columns)
		}
		return len(tableScan.Ranges[0].LowVal) == pkLength
	case *physicalop.PointGetPlan:
		// If the PointGetPlan needs to read data using unique index (double read), we
		// can't use max uint64, because using math.MaxUint64 can't guarantee repeatable-read
		// and the data and index would be inconsistent!
		// If the PointGetPlan needs to read data from Cache Table, we can't use max uint64,
		// because math.MaxUint64 always make cacheData invalid.
		noSecondRead := v.IndexInfo == nil || (v.IndexInfo.Primary && v.TblInfo.IsCommonHandle)
		if !noSecondRead {
			return false
		}
		if v.TblInfo != nil && (v.TblInfo.TableCacheStatusType != model.TableCacheStatusDisable) {
			return false
		}
		return true
	default:
		return false
	}
}

func hasSequenceWrite(expr expression.Expression) bool {
	function, ok := expr.(*expression.ScalarFunction)
	if !ok {
		return false
	}
	if function.FuncName.L == ast.NextVal || function.FuncName.L == ast.SetVal {
		return true
	}
	for _, arg := range function.GetArgs() {
		if hasSequenceWrite(arg) {
			return true
		}
	}
	return false
}

// IsAutoCommitTxn checks if session is in autocommit mode and not InTxn
// used for fast plan like point get
func IsAutoCommitTxn(vars *variable.SessionVars) bool {
	return vars.IsAutocommit() && !vars.InTxn()
}

// AdminShowBDRRole represents a show bdr role plan.
type AdminShowBDRRole struct {
	physicalop.SimpleSchemaProducer
}

// CompareMaterializedView represents a "COMPARE MATERIALIZED VIEW ..." plan.
type CompareMaterializedView struct {
	physicalop.SimpleSchemaProducer

	Statement *ast.CompareMaterializedViewStmt
}

// GetExplainRowsForPlan renders a row-format snapshot in the plan owner session.
func GetExplainRowsForPlan(plan base.Plan) (rows [][]string) {
	explain := &Explain{
		TargetPlan: plan,
		Format:     types.ExplainFormatROW,
		Analyze:    false,
	}
	if plan != nil {
		explain.SetSCtx(plan.SCtx())
		if sctx := plan.SCtx(); sctx != nil {
			stmtCtx := sctx.GetSessionVars().StmtCtx
			inExplain, format := stmtCtx.InExplainStmt, stmtCtx.ExplainFormat
			defer func() {
				stmtCtx.InExplainStmt, stmtCtx.ExplainFormat = inExplain, format
			}()
		}
	}
	if err := explain.RenderResult(); err != nil {
		return rows
	}
	return explain.Rows
}
