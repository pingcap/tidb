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

package logicalop

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/gogo/protobuf/proto"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	base2 "github.com/pingcap/tidb/pkg/planner/cascades/base"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/partidx"
	ruleutil "github.com/pingcap/tidb/pkg/planner/core/rule/util"
	fd "github.com/pingcap/tidb/pkg/planner/funcdep"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/planner/util/domainmisc"
	"github.com/pingcap/tidb/pkg/planner/util/tablesampler"
	"github.com/pingcap/tidb/pkg/planner/util/utilfuncp"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/collate"
	h "github.com/pingcap/tidb/pkg/util/hint"
	"github.com/pingcap/tidb/pkg/util/intset"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/plancodec"
	"go.uber.org/zap"
)

// DataSource represents a tableScan without condition push down.
type DataSource struct {
	LogicalSchemaProducer `hash64-equals:"true"`

	// AstIndexHints keeps the original AST hints for later access-path selection.
	// It is treated as read-only after DataSource build and may be shared by plans rebuilt from the same AST.
	AstIndexHints []*ast.IndexHint
	IndexHints    []h.HintedIndex
	Table         table.Table
	TableInfo     *model.TableInfo `hash64-equals:"true"`
	Columns       []*model.ColumnInfo
	DBName        ast.CIStr

	// TableAsName points to the AST alias and is only used as read-only metadata after plan build.
	TableAsName *ast.CIStr `hash64-equals:"true"`
	// IndexMergeHints are the hint for indexmerge.
	IndexMergeHints []h.HintedIndex
	// Skip Scan hints constrain only ordered Skip Scan requests.
	SkipScanHint      string      // Lowercase index name, or empty if no SKIP_SCAN hint is bound.
	NoSkipScan        bool        // NO_SKIP_SCAN(t) disables Skip Scan for all access paths of this data source.
	NoSkipScanIndexes []ast.CIStr // NO_SKIP_SCAN(t, idx, ...) disables Skip Scan on the named indexes.
	// PushedDownConds are logical filters handled by the access path, including
	// predicates executed by a columnar index. Physical planning keeps filters
	// unsupported by the selected store in the root task.
	PushedDownConds []expression.Expression `hash64-equals:"true"`
	// TiFlashLMFilterColumnIDs are columns forced as TiFlash late-materialization filter columns by hints.
	TiFlashLMFilterColumnIDs []int64 `hash64-equals:"true"`
	// AllConds contains all the filters on this table. For now it's maintained
	// in predicate push down and used in partition pruning/index merge.
	AllConds []expression.Expression `hash64-equals:"true"`

	// The following property is used to cache the original statistic information of the table.
	// It will be initialized by the function initStats(ds *logicalop.DataSource) in stats.go and never modified after that.
	// The TableStats.RowCount is the original row count of the table, which is equal to the StatisticTable.RealtimeCount.
	StatisticTable *statistics.Table
	TableStats     *property.StatsInfo

	// AllPossibleAccessPaths stores all the possible access path from build datasource phase.
	AllPossibleAccessPaths []*util.AccessPath
	// PossibleAccessPaths stores all the possible access path for one specific logical alternative.
	// because different logical alternative may have different filter condition, so the possible access path may be different.
	// like:
	// * special rule XForm will gen additional selection which will be push down to a ds alternative.
	// * correlate rule XForm will gen additional correlated condition which will be push down to a ds alternative.
	// No matter whether the newly generated ds is always good or not, we should both derive the stats from the conditions we so far.
	PossibleAccessPaths []*util.AccessPath

	// The data source may be a partition, rather than a real table.
	PartitionDefIdx *int
	PhysicalTableID int64 `hash64-equals:"true"`
	// PartitionNames records the explicit partition list from AST and is treated as read-only after plan build.
	PartitionNames []ast.CIStr

	// handleCol represents the handle column for the datasource, either the
	// int primary key column or extra handle column.
	// handleCol *expression.Column
	HandleCols          util.HandleCols
	UnMutableHandleCols util.HandleCols
	// TblCols contains the original columns of table before being pruned, and it
	// is used for estimating table scan cost.
	TblCols     []*expression.Column
	TblColsByID map[int64]*expression.Column
	// CommonHandleCols and CommonHandleLens save the info of primary key which is the clustered index.
	CommonHandleCols []*expression.Column
	CommonHandleLens []int
	// TblColHists contains the Histogram of all original table columns,
	// it is converted from StatisticTable, and used for IO/network cost estimating.
	TblColHists *statistics.HistColl
	// PreferStoreType means the DataSource is enforced to which storage.
	PreferStoreType int `hash64-equals:"true"`
	// PreferPartitions store the map, the key represents store type, the value represents the partition name list.
	PreferPartitions map[int][]ast.CIStr
	SampleInfo       *tablesampler.TableSampleInfo
	IS               infoschema.InfoSchema
	// IsForUpdateRead should be true in either of the following situations
	// 1. use `inside insert`, `update`, `delete` or `select for update` statement
	// 2. isolation level is RC
	IsForUpdateRead bool `hash64-equals:"true"`

	// contain unique index and the first field is tidb_shard(),
	// such as (tidb_shard(a), a ...), the fields are more than 2
	ContainExprPrefixUk bool

	// ColsRequiringFullLen is the columns that must be fetched with full length.
	// It is used to decide whether single scan is enough when reading from an index.
	ColsRequiringFullLen []*expression.Column

	// PartialIndexParentSchema is set after logical pruning for direct consumers
	// that resolve their inputs by column ID. Their output may include a
	// placeholder chosen after PruneColumns recorded ColsRequiringFullLen.
	// TODO: Remove this field once DataSource tracks columns used internally
	// separately from its required output columns, including parent-selected placeholders.
	PartialIndexParentSchema *expression.Schema

	// AccessPathMinSelectivity is the minimal selectivity among the access paths.
	// It's calculated after we generated the access paths and estimated row count for them, and before entering findBestTask.
	// It considers CountAfterIndex for index paths and CountAfterAccess for table paths and index merge paths.
	AccessPathMinSelectivity float64

	// AskedColumnGroup is upper asked column groups for maintained of group ndv from composite index.
	AskedColumnGroup [][]*expression.Column

	// InterestingColumns stores columns from this DataSource that are used in the query.
	// NOTE: This list does not distinguish between the type of predicate or usage. It is used in
	// index pruning early in the planning phase - which is an approximate heuristic.
	InterestingColumns []*expression.Column

	// ftsResolveErr is recorded at the DataSource-local predicate-pushdown
	// boundary and reported by the final FTS rejection rule.
	ftsResolveErr error
}

// Init initializes DataSource.
func (ds DataSource) Init(ctx base.PlanContext, offset int) *DataSource {
	ds.BaseLogicalPlan = NewBaseLogicalPlan(ctx, plancodec.TypeDataSource, &ds, offset)
	return &ds
}

// *************************** start implementation of Plan interface ***************************

// ExplainInfo implements Plan interface.
func (ds *DataSource) ExplainInfo() string {
	buffer := bytes.NewBufferString("")
	tblName := ds.TableInfo.Name.O
	if ds.TableAsName != nil && ds.TableAsName.O != "" {
		tblName = ds.TableAsName.O
	}
	fmt.Fprintf(buffer, "table:%s", tblName)
	if ds.PartitionDefIdx != nil {
		if pi := ds.TableInfo.GetPartitionInfo(); pi != nil {
			fmt.Fprintf(buffer, ", partition:%s", pi.Definitions[*ds.PartitionDefIdx].Name.O)
		}
	}
	return buffer.String()
}

// *************************** end implementation of Plan interface ****************************

// *************************** start implementation of logicalPlan interface ***************************

// HashCode inherits BaseLogicalPlan.<0th> interface.

// PredicatePushDown implements base.LogicalPlan.<1st> interface.
func (ds *DataSource) PredicatePushDown(predicates []expression.Expression) ([]expression.Expression, base.LogicalPlan, error) {
	predicates = ds.restoreNotNullOfVirtualColumns(predicates)
	predicates = ruleutil.ApplyPredicateSimplification(ds.SCtx(), predicates, true, nil)
	// Add tidb_shard() prefix to the condtion for shard index in some scenarios
	// TODO: remove it to the place building logical plan
	predicates = utilfuncp.AddPrefix4ShardIndexes(ds, ds.SCtx(), predicates)
	ds.AllConds = predicates
	dual := Conds2TableDual(ds, ds.AllConds)
	if dual != nil {
		return nil, dual, nil
	}
	// TableSample does not evaluate DataSource filters. Keep them above the sample.
	if ds.SampleInfo != nil {
		ds.PushedDownConds = nil
		return predicates, ds, nil
	}
	ds.PushedDownConds, predicates = expression.PushDownExprs(util.GetPushDownCtx(ds.SCtx()), predicates, kv.UnSpecified)
	if ds.SCtx().GetSessionVars().StmtCtx.FTSFunctionIsUsed {
		ds.ftsResolveErr = ds.resolveFTSWherePredicate()
	}
	return predicates, ds, nil
}

// restoreNotNullOfVirtualColumns gives the virtual columns in the predicates the NOT NULL flag of the table
// again. An outer join removes it, and the flag decides whether another column with the same expression can
// be used, see Column.EqualByExprAndID.
func (ds *DataSource) restoreNotNullOfVirtualColumns(predicates []expression.Expression) []expression.Expression {
	if !slices.ContainsFunc(ds.TblCols, func(col *expression.Column) bool {
		return col.VirtualExpr != nil && mysql.HasNotNullFlag(col.RetType.GetFlag())
	}) {
		return predicates
	}
	var changed []*expression.Column
	nullable := func(col *expression.Column) bool {
		return col.VirtualExpr != nil && !mysql.HasNotNullFlag(col.RetType.GetFlag())
	}
	for _, col := range expression.ExtractColumnsFromExpressions(predicates, nullable) {
		tblCol := ds.TblColsByID[col.ID]
		if tblCol != nil && tblCol.UniqueID == col.UniqueID && mysql.HasNotNullFlag(tblCol.RetType.GetFlag()) {
			changed = append(changed, tblCol)
		}
	}
	if len(changed) == 0 {
		return predicates
	}
	schema, exprs := expression.NewSchema(changed...), expression.Column2Exprs(changed)
	restored := make([]expression.Expression, 0, len(predicates))
	for _, predicate := range predicates {
		restored = append(restored, expression.ColumnSubstitute(ds.SCtx().GetExprCtx(), predicate, schema, exprs))
	}
	return restored
}

// FTSResolveError returns an error captured while resolving the local FTS
// predicate after ordinary predicate pushdown.
func (ds *DataSource) FTSResolveError() error {
	return ds.ftsResolveErr
}

// exposeIntegerHandle restores any handle columns removed by column pruning
// before semi-join decorrelation. Validate the entire key before changing the scan.
func (ds *DataSource) exposeIntegerHandle() []*expression.Column {
	// Partition-local handles also need a partition ID.
	if ds.TableInfo.GetPartitionInfo() != nil || ds.UnMutableHandleCols == nil {
		return nil
	}
	keys := make([]*expression.Column, 0, ds.UnMutableHandleCols.NumCols())
	for col := range ds.UnMutableHandleCols.IterColumns() {
		if !mysql.IsIntegerType(col.RetType.GetType()) {
			return nil
		}
		keys = append(keys, col)
	}
	for _, col := range keys {
		if !ds.Schema().Contains(col) {
			var info *model.ColumnInfo
			if col.ID == model.ExtraHandleID {
				info = model.NewExtraHandleColInfo()
			} else {
				info = ds.TableInfo.FindColumnByID(col.ID)
			}
			ds.Columns = append(ds.Columns, info)
			ds.Schema().Append(col)
		}
		if ds.ColsRequiringFullLen != nil && !expression.NewSchema(ds.ColsRequiringFullLen...).Contains(col) {
			ds.ColsRequiringFullLen = append(ds.ColsRequiringFullLen, col)
		}
	}
	ds.HandleCols = ds.UnMutableHandleCols
	ds.refreshSingleScanOfIndexPaths()
	return keys
}

// PruneColumns implements base.LogicalPlan.<2nd> interface.
func (ds *DataSource) PruneColumns(parentUsedCols []*expression.Column) (base.LogicalPlan, error) {
	used := expression.GetUsedList(ds.SCtx().GetExprCtx().GetEvalCtx(), parentUsedCols, ds.Schema())

	exprCols := expression.ExtractColumnsFromExpressions(ds.AllConds, nil)
	exprUsed := expression.GetUsedList(ds.SCtx().GetExprCtx().GetEvalCtx(), exprCols, ds.Schema())

	originSchemaColumns := ds.Schema().Columns
	originColumns := ds.Columns

	// Later single-scan/index-covering checks should use columns required by
	// the DataSource output, not all columns in ds.Schema(). ds.Schema() may
	// also include columns kept only because ds.AllConds references them, so
	// build ColsRequiringFullLen from `used` here.
	ds.ColsRequiringFullLen = make([]*expression.Column, 0, len(used))
	for i, col := range ds.Schema().Columns {
		if used[i] || (ds.ContainExprPrefixUk && expression.GcColumnExprIsTidbShard(col.VirtualExpr)) {
			ds.ColsRequiringFullLen = append(ds.ColsRequiringFullLen, col)
		}
	}

	for i := len(used) - 1; i >= 0; i-- {
		if !used[i] && !exprUsed[i] {
			// If ds has a shard index, and the column is generated column by `tidb_shard()`
			// it can't prune the generated column of shard index
			if ds.ContainExprPrefixUk &&
				expression.GcColumnExprIsTidbShard(ds.Schema().Columns[i].VirtualExpr) {
				continue
			}
			// TODO: investigate why we cannot use slices.Delete for these two:
			ds.Schema().Columns = append(ds.Schema().Columns[:i], ds.Schema().Columns[i+1:]...)
			ds.Columns = append(ds.Columns[:i], ds.Columns[i+1:]...)
		}
	}
	addOneHandle := false
	// For SQL like `select 1 from t`, tikv's response will be empty if no column is in schema.
	// So we'll force to push one if schema doesn't have any column.
	if ds.Schema().Len() == 0 {
		var handleCol *expression.Column
		var handleColInfo *model.ColumnInfo
		handleCol, handleColInfo = preferKeyColumnFromTable(ds, originSchemaColumns, originColumns)
		ds.Columns = append(ds.Columns, handleColInfo)
		ds.Schema().Append(handleCol)
		addOneHandle = true
	}
	// ref: https://github.com/pingcap/tidb/issues/44579
	// when first entering columnPruner, we kept a column-a in datasource since upper agg function count(a) is used.
	//		then we mark the HandleCols as nil here.
	// when second entering columnPruner, the count(a) is eliminated since it always not null. we should fill another
	// 		extra col, in this way, handle col is useful again, otherwise, _tidb_rowid will be filled.
	if ds.HandleCols != nil && ds.HandleCols.IsInt() && ds.Schema().ColumnIndex(ds.HandleCols.GetCol(0)) == -1 {
		ds.HandleCols = nil
	}
	ds.refreshSingleScanOfIndexPaths()
	// Current DataSource operator contains all the filters on this table, and the columns used by these filters are always included
	// in the output schema. Even if they are not needed by DataSource's parent operator. Thus add a projection here to prune useless columns
	// Limit to MPP tasks, because TiKV can't benefit from this now(projection can't be pushed down to TiKV now).
	// If the parent operator need no columns from the DataSource, we return the smallest column. Don't add the empty proj.
	if !addOneHandle && ds.Schema().Len() > len(parentUsedCols) && len(parentUsedCols) > 0 && ds.SCtx().GetSessionVars().IsMPPEnforced() &&
		(ds.TableInfo.TiFlashReplica != nil || UsedHypoTiFlashReplicas(ds.SCtx().GetSessionVars(), ds.DBName, ds.TableInfo)) {
		proj := LogicalProjection{
			Exprs: expression.Column2Exprs(parentUsedCols),
		}.Init(ds.SCtx(), ds.QueryBlockOffset())
		proj.SetStats(ds.StatsInfo())
		proj.SetSchema(expression.NewSchema(parentUsedCols...))
		proj.SetChildren(ds)
		return proj, nil
	}
	return ds, nil
}

// refreshSingleScanOfIndexPaths recomputes IsSingleScan of the index paths after column
// pruning changed ColsRequiringFullLen. IsSingleScan is set when stats are derived, and stats
// can be derived before the last column pruning, for example by join reorder. At that point a
// column that only a pushed-down condition uses can still be in ColsRequiringFullLen, because
// the condition was above the join in the first column pruning. Without the refresh, the path
// keeps a table lookup it does not need, for example for a prefix index and `c IS NULL`.
func (ds *DataSource) refreshSingleScanOfIndexPaths() {
	if ds.StatsInfo() == nil {
		// Stats are derived later, after the last column pruning.
		return
	}
	for _, paths := range [][]*util.AccessPath{ds.AllPossibleAccessPaths, ds.PossibleAccessPaths} {
		for _, path := range paths {
			if path.IsTablePath() || path.Index == nil || path.Index.MVIndex ||
				len(path.PartialIndexPaths) > 0 || len(path.PartialAlternativeIndexPaths) > 0 {
				continue
			}
			path.IsSingleScan = ds.IsSingleScan(path.CoveringCols())
		}
	}
}

// HasTiFlash checks whether the table has TiFlash replicas (real or hypothetical).
// It does not include MPP gating; callers should check IsMPPAllowed() separately when needed.
func (ds *DataSource) HasTiFlash() bool {
	return (ds.TableInfo.TiFlashReplica != nil && ds.TableInfo.TiFlashReplica.Available &&
		ds.TableInfo.TiFlashReplica.Count > 0) ||
		UsedHypoTiFlashReplicas(ds.SCtx().GetSessionVars(), ds.DBName, ds.TableInfo)
}

// BuildKeyInfo implements base.LogicalPlan.<4th> interface.
func (ds *DataSource) BuildKeyInfo(selfSchema *expression.Schema, _ []*expression.Schema) {
	selfSchema.PKOrUK = nil
	var latestIndexes map[int64]*model.IndexInfo
	var changed bool
	var err error
	check := ds.SCtx().GetSessionVars().IsIsolation(ast.ReadCommitted) || ds.IsForUpdateRead
	check = check && ds.SCtx().GetSessionVars().ConnectionID > 0
	// we should check index valid while forUpdateRead, see detail in https://github.com/pingcap/tidb/pull/22152
	if check {
		latestIndexes, changed, err = domainmisc.GetLatestIndexInfo(ds.SCtx(), ds.Table.Meta().ID, 0)
		if err != nil {
			return
		}
	}
	for _, index := range ds.Table.Meta().Indices {
		if ds.IsForUpdateRead && changed {
			latestIndex, ok := latestIndexes[index.ID]
			if !ok || latestIndex.State != model.StatePublic {
				continue
			}
		} else if index.State != model.StatePublic {
			continue
		}
		if uniqueKey, newKey := ruleutil.CheckIndexCanBeKey(index, ds.Columns, selfSchema); newKey != nil {
			selfSchema.PKOrUK = append(selfSchema.PKOrUK, newKey)
		} else if uniqueKey != nil {
			selfSchema.NullableUK = append(selfSchema.NullableUK, uniqueKey)
		}
	}
	if ds.TableInfo.PKIsHandle {
		for i, col := range ds.Columns {
			if mysql.HasPriKeyFlag(col.GetFlag()) {
				selfSchema.PKOrUK = append(selfSchema.PKOrUK, []*expression.Column{selfSchema.Columns[i]})
				break
			}
		}
	}
}

// PushDownTopN inherits BaseLogicalPlan.LogicalPlan.<5th> interface.

// DeriveTopN inherits BaseLogicalPlan.LogicalPlan.<6th> implementation.

// PredicateSimplification implements the base.LogicalPlan.<7th> interface.
func (ds *DataSource) PredicateSimplification() base.LogicalPlan {
	p := ds.Self().(*DataSource)
	p.PushedDownConds = ruleutil.ApplyPredicateSimplification(p.SCtx(), p.PushedDownConds, true, nil)
	p.AllConds = ruleutil.ApplyPredicateSimplification(p.SCtx(), p.AllConds, true, nil)
	if p.FTSQueryInfo() != nil {
		path := p.PossibleAccessPaths[0]
		path.AccessConds = ruleutil.ApplyPredicateSimplification(p.SCtx(), path.AccessConds, true, nil)
		p.ftsResolveErr = p.resolveFTSWherePredicate()
	}
	return p
}

// ConstantPropagation inherits BaseLogicalPlan.LogicalPlan.<8th> implementation.

// PullUpConstantPredicates inherits BaseLogicalPlan.LogicalPlan.<9th> implementation.

// RecursiveDeriveStats inherits BaseLogicalPlan.LogicalPlan.<10th> implementation.

// DeriveStats implements base.LogicalPlan.<11th> interface.
func (ds *DataSource) DeriveStats(_ []*property.StatsInfo, _ *expression.Schema, _ []*expression.Schema, _ []bool) (*property.StatsInfo, bool, error) {
	return utilfuncp.DeriveStats4DataSource(ds)
}

// ExtractColGroups inherits BaseLogicalPlan.LogicalPlan.<12th> implementation.

// PreparePossibleProperties implements base.LogicalPlan.<13th> interface.
func (ds *DataSource) PreparePossibleProperties(_ *expression.Schema, _ ...*base.PossiblePropertiesInfo) *base.PossiblePropertiesInfo {
	result := make([][]*expression.Column, 0, len(ds.AllPossibleAccessPaths))
	for _, path := range ds.AllPossibleAccessPaths {
		if path.IsIntHandlePath {
			col := ds.GetPKIsHandleCol()
			if col != nil {
				result = append(result, []*expression.Column{col})
			}
			continue
		}

		if len(path.IdxCols) == 0 {
			continue
		}
		result = append(result, make([]*expression.Column, len(path.IdxCols)))
		copy(result[len(result)-1], path.IdxCols)
		for i := 0; i < path.EqCondCount && i+1 < len(path.IdxCols); i++ {
			result = append(result, make([]*expression.Column, len(path.IdxCols)-i-1))
			copy(result[len(result)-1], path.IdxCols[i+1:])
		}
	}
	_, tiflashInIsolationRead := ds.SCtx().GetSessionVars().GetIsolationReadEngines()[kv.TiFlash]
	preferTiKVOnly := ds.PreferStoreType&h.PreferTiKV != 0 && ds.PreferStoreType&h.PreferTiFlash == 0
	hasTiFlashReplica := ds.HasTiFlash()
	ds.hasTiFlash = tiflashInIsolationRead && !preferTiKVOnly && hasTiFlashReplica && ds.SCtx().GetSessionVars().IsMPPAllowed()
	return &base.PossiblePropertiesInfo{
		Orders:     result,
		HasTiFlash: ds.hasTiFlash,
	}
}

// MarkSkipScanHintPath marks the named TiKV path and reports whether it was found.
func (ds *DataSource) MarkSkipScanHintPath(paths []*util.AccessPath) bool {
	if ds.SkipScanHint != "" && !ds.NoSkipScan {
		for _, path := range paths {
			if path.StoreType == kv.TiKV && path.Index != nil && path.Index.Name.L == ds.SkipScanHint {
				path.ForceSkipScan = true
				return true
			}
		}
	}
	return false
}

// WarnUnavailableSkipScanHint reports and clears an unavailable SKIP_SCAN target.
func (ds *DataSource) WarnUnavailableSkipScanHint() {
	tableName := ds.TableInfo.Name
	if ds.TableAsName != nil && ds.TableAsName.L != "" {
		tableName = *ds.TableAsName
	}
	ds.SCtx().GetSessionVars().StmtCtx.SetHintWarning(fmt.Sprintf(
		"skip_scan(%s.%s, %s) is inapplicable because the named index is unavailable", ds.DBName, tableName, ds.SkipScanHint))
	ds.SkipScanHint = ""
}

// ExhaustPhysicalPlans inherits BaseLogicalPlan.LogicalPlan.<14th> implementation.

// ExtractCorrelatedCols implements base.LogicalPlan.<15th> interface.
func (ds *DataSource) ExtractCorrelatedCols() []*expression.CorrelatedColumn {
	corCols := make([]*expression.CorrelatedColumn, 0, len(ds.PushedDownConds))
	for _, expr := range ds.PushedDownConds {
		corCols = append(corCols, expression.ExtractCorColumns(expr)...)
	}
	return corCols
}

// MaxOneRow inherits BaseLogicalPlan.LogicalPlan.<16th> implementation.

// Children inherits BaseLogicalPlan.LogicalPlan.<17th> implementation.

// SetChildren inherits BaseLogicalPlan.LogicalPlan.<18th> implementation.

// SetChild inherits BaseLogicalPlan.LogicalPlan.<19th> implementation.

// RollBackTaskMap inherits BaseLogicalPlan.LogicalPlan.<20th> implementation.

// CanPushToCop inherits BaseLogicalPlan.LogicalPlan.<21st> implementation.

// ExtractFD implements the base.LogicalPlan.<22nd> interface.
func (ds *DataSource) ExtractFD() *fd.FDSet {
	// FD in datasource (leaf node) can be cached and reused.
	// Once the all conditions are not equal to nil, built it again.
	if ds.FDs() == nil || ds.AllConds != nil {
		fds := &fd.FDSet{HashCodeToUniqueID: make(map[string]int)}
		allCols := intset.NewFastIntSet()
		// should use the column's unique ID avoiding fdSet conflict.
		for _, col := range ds.TblCols {
			// todo: change it to int64
			allCols.Insert(int(col.UniqueID))
		}
		// int pk doesn't store its index column in indexInfo.
		if ds.TableInfo.PKIsHandle {
			keyCols := intset.NewFastIntSet()
			for _, col := range ds.TblCols {
				if mysql.HasPriKeyFlag(col.RetType.GetFlag()) {
					keyCols.Insert(int(col.UniqueID))
				}
			}
			fds.AddStrictFunctionalDependency(keyCols, allCols)
			fds.MakeNotNull(keyCols)
		}
		// we should check index valid while forUpdateRead, see detail in https://github.com/pingcap/tidb/pull/22152
		var (
			latestIndexes map[int64]*model.IndexInfo
			changed       bool
			err           error
		)
		check := ds.SCtx().GetSessionVars().IsIsolation(ast.ReadCommitted) || ds.IsForUpdateRead
		check = check && ds.SCtx().GetSessionVars().ConnectionID > 0
		if check {
			latestIndexes, changed, err = domainmisc.GetLatestIndexInfo(ds.SCtx(), ds.Table.Meta().ID, 0)
			if err != nil {
				ds.SetFDs(fds)
				return fds
			}
		}
		// other indices including common handle.
		for _, idx := range ds.TableInfo.Indices {
			keyCols := intset.NewFastIntSet()
			allColIsNotNull := true
			if ds.IsForUpdateRead && changed {
				latestIndex, ok := latestIndexes[idx.ID]
				if !ok || latestIndex.State != model.StatePublic {
					continue
				}
			}
			if idx.State != model.StatePublic || idx.HasCondition() {
				continue
			}
			for _, idxCol := range idx.Columns {
				// Note: even the prefix column can also be the FD. For example:
				// unique(char_column(10)), will also guarantee the prefix to be
				// the unique which means the while column is unique too.
				refCol := ds.TableInfo.Columns[idxCol.Offset]
				if !mysql.HasNotNullFlag(refCol.GetFlag()) {
					allColIsNotNull = false
				}
				keyCols.Insert(int(ds.TblCols[idxCol.Offset].UniqueID))
			}
			if idx.Primary {
				fds.AddStrictFunctionalDependency(keyCols, allCols)
				fds.MakeNotNull(keyCols)
			} else if idx.Unique {
				if allColIsNotNull {
					fds.AddStrictFunctionalDependency(keyCols, allCols)
					fds.MakeNotNull(keyCols)
				} else {
					// unique index:
					// 1: normal value should be unique
					// 2: null value can be multiple
					// for this kind of lax to be strict, we need to make the determinant not-null.
					fds.AddLaxFunctionalDependency(keyCols, allCols)
				}
			}
		}
		// handle the datasource conditions (maybe pushed down from upper layer OP)
		if len(ds.AllConds) != 0 {
			// extract the not null attributes from selection conditions.
			notnullColsUniqueIDs := util.ExtractNotNullFromConds(ds.AllConds, ds)

			// extract the constant cols from selection conditions.
			constUniqueIDs := util.ExtractConstantCols(ds.AllConds, ds.SCtx(), fds)

			// extract equivalence cols.
			equivUniqueIDs := util.ExtractEquivalenceCols(ds.AllConds, ds.SCtx(), fds)

			// apply conditions to FD.
			fds.MakeNotNull(notnullColsUniqueIDs)
			fds.AddConstants(constUniqueIDs)
			for _, equiv := range equivUniqueIDs {
				fds.AddEquivalence(equiv[0], equiv[1])
			}
		}
		// build the dependency for generated columns.
		// the generated column is sequentially dependent on the forward column.
		// a int, b int as (a+1), c int as (b+1), here we can build the strict FD down:
		// {a} -> {b}, {b} -> {c}, put the maintenance of the dependencies between generated columns to the FD graph.
		notNullCols := intset.NewFastIntSet()
		for _, col := range ds.TblCols {
			if col.VirtualExpr != nil {
				dependencies := intset.NewFastIntSet()
				dependencies.Insert(int(col.UniqueID))
				// dig out just for 1 level.
				directBaseCol := expression.ExtractColumns(col.VirtualExpr)
				determinant := intset.NewFastIntSet()
				for _, col := range directBaseCol {
					determinant.Insert(int(col.UniqueID))
				}
				fds.AddStrictFunctionalDependency(determinant, dependencies)
			}
			if mysql.HasNotNullFlag(col.RetType.GetFlag()) {
				notNullCols.Insert(int(col.UniqueID))
			}
		}
		fds.MakeNotNull(notNullCols)
		ds.SetFDs(fds)
	}
	return ds.FDs()
}

// GetBaseLogicalPlan inherits BaseLogicalPlan.LogicalPlan.<23rd> implementation.

// *************************** end implementation of logicalPlan interface ***************************

func (ds *DataSource) buildTableGather() base.LogicalPlan {
	ts := LogicalTableScan{Source: ds, HandleCols: ds.HandleCols}.Init(ds.SCtx(), ds.QueryBlockOffset())
	ts.SetSchema(ds.Schema())
	sg := TiKVSingleGather{Source: ds, IsIndexGather: false}.Init(ds.SCtx(), ds.QueryBlockOffset())
	sg.SetSchema(ds.Schema())
	sg.SetChildren(ts)
	return sg
}

func (ds *DataSource) buildIndexGather(path *util.AccessPath) base.LogicalPlan {
	is := LogicalIndexScan{
		Source:         ds,
		IsDoubleRead:   false,
		Index:          path.Index,
		FullIdxCols:    path.FullIdxCols,
		FullIdxColLens: path.FullIdxColLens,
		IdxCols:        path.IdxCols,
		IdxColLens:     path.IdxColLens,
	}.Init(ds.SCtx(), ds.QueryBlockOffset())
	is.SetNoncacheableReason(path.NoncacheableReason)

	is.Columns = make([]*model.ColumnInfo, len(ds.Columns))
	copy(is.Columns, ds.Columns)
	is.SetSchema(ds.Schema())
	is.IdxCols, is.IdxColLens = util.IndexInfo2PrefixCols(is.Columns, is.Schema().Columns, is.Index)

	sg := TiKVSingleGather{
		Source:        ds,
		IsIndexGather: true,
		Index:         path.Index,
	}.Init(ds.SCtx(), ds.QueryBlockOffset())
	sg.SetNoncacheableReason(path.NoncacheableReason)
	sg.SetSchema(ds.Schema())
	sg.SetChildren(is)
	return sg
}

// Convert2Gathers builds logical TiKVSingleGathers from DataSource.
func (ds *DataSource) Convert2Gathers() (gathers []base.LogicalPlan) {
	tg := ds.buildTableGather()
	gathers = append(gathers, tg)
	for _, path := range ds.PossibleAccessPaths {
		if !path.IsIntHandlePath {
			path.IdxCols, path.IdxColLens, path.FullIdxCols, path.FullIdxColLens =
				util.IndexInfo2Cols(ds.Columns, ds.Schema().Columns, path.Index)
			// If index columns can cover all the needed columns, we can use a IndexGather + IndexScan.
			if ds.IsSingleScan(path.FullIdxCols, path.FullIdxColLens) {
				gathers = append(gathers, ds.buildIndexGather(path))
			}
			// TODO: If index columns can not cover the schema, use IndexLookUpGather.
		}
	}
	return gathers
}

func getPKIsHandleColFromSchema(cols []*model.ColumnInfo, schema *expression.Schema, pkIsHandle bool) *expression.Column {
	if !pkIsHandle {
		// If the PKIsHandle is false, return the ExtraHandleColumn.
		for i, col := range cols {
			if col.ID == model.ExtraHandleID {
				return schema.Columns[i]
			}
		}
		return nil
	}
	for i, col := range cols {
		if mysql.HasPriKeyFlag(col.GetFlag()) {
			return schema.Columns[i]
		}
	}
	return nil
}

// GetPKIsHandleCol gets the handle column if the PKIsHandle is true, otherwise, returns the ExtraHandleColumn.
func (ds *DataSource) GetPKIsHandleCol() *expression.Column {
	return getPKIsHandleColFromSchema(ds.Columns, ds.Schema(), ds.TableInfo.PKIsHandle)
}

// HasV0NewCollationStringHandle reports whether ds has CommonHandleVersion == 0
// with new collation enabled and at least one non-binary string column in the
// handle. In this combination the handle bytes stored in the index are collation
// sortKey weights, not original values, so collation-aware comparison on those
// bytes during merge-sort would be incorrect.
func (ds *DataSource) HasV0NewCollationStringHandle() bool {
	if ds.TableInfo.CommonHandleVersion != 0 || !collate.NewCollationEnabled() {
		return false
	}
	for _, col := range ds.CommonHandleCols {
		if col != nil && col.RetType.EvalType() == types.ETString &&
			!mysql.HasBinaryFlag(col.RetType.GetFlag()) {
			return true
		}
	}
	return false
}

// HandleColsToAppend returns the clustered-handle columns (and their lengths) that TiKV
// physically appends to a non-unique secondary index's key beyond its declared columns,
// or nil when no append applies. declaredCols are the declared index columns (the result
// of util.IndexInfo2Cols for this index); nil entries mark unresolved columns and
// suppress the append.
//
// This is the single source of truth for that layout, shared by fillIndexPath — which
// mutates the path so ranger turns predicates on these columns into scan ranges — and by
// index pruning, which runs before fillIndexPath and needs the same layout to score access
// conditions. Keeping both on this one method ensures scoring never credits an access
// condition the ranger cannot realize. The append is skipped entirely (rather than
// partially) when any handle column already appears among the declared columns, because
// repeating a column in the physical key breaks range building.
func (ds *DataSource) HandleColsToAppend(path *util.AccessPath, declaredCols []*expression.Column) ([]*expression.Column, []int) {
	if path.Index == nil || path.Index.Unique || path.Index.Primary ||
		len(path.Index.Columns) != len(declaredCols) {
		return nil, nil
	}
	// A nil entry means an index column could not be resolved to a schema column
	// (util.IndexInfo2FullCols leaves such placeholders). The physical key layout past
	// that point is unknowable, so no append applies.
	if slices.Contains(declaredCols, nil) {
		return nil, nil
	}
	if ds.TableInfo != nil && ds.TableInfo.IsCommonHandle {
		if len(ds.CommonHandleCols) == 0 || len(ds.CommonHandleLens) != len(ds.CommonHandleCols) {
			return nil, nil
		}
		// Global indexes (V1+) encode the partition ID between the index columns and the
		// handle, and MV/columnar indexes build their ranges specially, so appended columns
		// would not align with the physical key layout. V0-new-collation string handles are
		// stored as sortKey bytes without restored data and cannot be ranged over.
		if path.Index.Global || path.Index.MVIndex || path.Index.IsColumnarIndex() ||
			ds.HasV0NewCollationStringHandle() {
			return nil, nil
		}
		for _, handleCol := range ds.CommonHandleCols {
			if handleCol == nil {
				return nil, nil
			}
			for _, col := range declaredCols {
				if col.EqualColumn(handleCol) {
					return nil, nil
				}
			}
		}
		return ds.CommonHandleCols, ds.CommonHandleLens
	}
	handleCol := ds.GetPKIsHandleCol()
	if handleCol == nil || mysql.HasUnsignedFlag(handleCol.RetType.GetFlag()) {
		return nil, nil
	}
	for _, col := range declaredCols {
		if col.ID == model.ExtraHandleID || col.EqualColumn(handleCol) {
			return nil, nil
		}
	}
	return []*expression.Column{handleCol}, []int{types.UnspecifiedLength}
}

// NewExtraHandleSchemaCol creates a new column for extra handle.
func (ds *DataSource) NewExtraHandleSchemaCol() *expression.Column {
	tp := types.NewFieldType(mysql.TypeLonglong)
	tp.SetFlag(mysql.NotNullFlag | mysql.PriKeyFlag)
	return &expression.Column{
		RetType:  tp,
		UniqueID: ds.SCtx().GetSessionVars().AllocPlanColumnID(),
		ID:       model.ExtraHandleID,
		OrigName: fmt.Sprintf("%v.%v.%v", ds.DBName, ds.TableInfo.Name, model.ExtraHandleName),
	}
}

// NewExtraCommitTSSchemaCol creates a new column for extra commit ts.
func (ds *DataSource) NewExtraCommitTSSchemaCol() *expression.Column {
	tp := types.NewFieldType(mysql.TypeLonglong)
	tp.SetFlag(tp.GetFlag() | mysql.UnsignedFlag)
	return &expression.Column{
		RetType:  tp,
		UniqueID: ds.SCtx().GetSessionVars().AllocPlanColumnID(),
		ID:       model.ExtraCommitTSID,
		OrigName: fmt.Sprintf("%v.%v.%v", ds.DBName, ds.TableInfo.Name, model.ExtraCommitTSName),
	}
}

func preferKeyColumnFromTable(dataSource *DataSource, originColumns []*expression.Column,
	originSchemaColumns []*model.ColumnInfo) (*expression.Column, *model.ColumnInfo) {
	var resultColumnInfo *model.ColumnInfo
	var resultColumn *expression.Column
	if dataSource.Table.Type().IsClusterTable() {
		// For cluster tables, ExtraHandleID is not valid as they are memory tables.
		// Use the first column from originColumns if available, otherwise fall back
		// to the first column from table metadata.
		if len(originColumns) > 0 {
			resultColumnInfo = originSchemaColumns[0]
			resultColumn = originColumns[0]
		} else {
			cols := dataSource.Table.Meta().Columns
			if len(cols) > 0 {
				col := cols[0]
				resultColumnInfo = col
				resultColumn = &expression.Column{
					RetType:  col.FieldType.Clone(),
					UniqueID: dataSource.SCtx().GetSessionVars().AllocPlanColumnID(),
					ID:       col.ID,
					OrigName: fmt.Sprintf("%v.%v.%v", dataSource.DBName, dataSource.TableInfo.Name, col.Name),
				}
			} else {
				// All cluster tables must have at least one column in their metadata.
				// If this is ever reached, it indicates a bug in table registration.
				logutil.BgLogger().Error("cluster table has no metadata columns",
					zap.String("db", dataSource.DBName.L),
					zap.String("table", dataSource.TableInfo.Name.L))
				resultColumn = dataSource.NewExtraHandleSchemaCol()
				resultColumnInfo = model.NewExtraHandleColInfo()
			}
		}
	} else {
		if dataSource.HandleCols != nil {
			resultColumn = dataSource.HandleCols.GetCol(0)
			resultColumnInfo = resultColumn.ToInfo()
		} else if dataSource.Table.Meta().PKIsHandle {
			// dataSource.HandleCols = nil doesn't mean datasource doesn't have a intPk handle.
			// since datasource.HandleCols will be cleared in the first columnPruner.
			resultColumn = dataSource.UnMutableHandleCols.GetCol(0)
			resultColumnInfo = resultColumn.ToInfo()
		} else {
			resultColumn = dataSource.NewExtraHandleSchemaCol()
			resultColumnInfo = model.NewExtraHandleColInfo()
		}
	}
	return resultColumn, resultColumnInfo
}

// IsSingleScan checks whether all the needed columns and conditions can be covered by the index.
func (ds *DataSource) IsSingleScan(indexColumns []*expression.Column, idxColLens []int) bool {
	if slices.ContainsFunc(idxColLens, func(l int) bool { return l != types.UnspecifiedLength }) {
		// The variable only matters when the index has a prefix column.
		ds.SCtx().GetSessionVars().RecordRelevantOptVar(vardef.TiDBOptPrefixIndexSingleScan)
	}
	if !ds.SCtx().GetSessionVars().OptPrefixIndexSingleScan || ds.ColsRequiringFullLen == nil {
		// ds.ColsRequiringFullLen is set at (*DataSource).PruneColumns. In some cases we don't reach (*DataSource).PruneColumns
		// and ds.ColsRequiringFullLen is nil, so we fall back to ds.isIndexCoveringColumns(ds.schema.Columns, indexColumns, idxColLens).
		return ds.IsIndexCoveringColumns(ds.Schema().Columns, indexColumns, idxColLens)
	}
	if !ds.IsIndexCoveringColumns(ds.ColsRequiringFullLen, indexColumns, idxColLens) {
		return false
	}
	for _, cond := range ds.AllConds {
		if !ds.IsIndexCoveringCondition(cond, indexColumns, idxColLens) {
			return false
		}
	}
	return true
}

// IsIndexCoveringColumns checks whether all the needed columns can be covered by the index.
func (ds *DataSource) IsIndexCoveringColumns(columns, indexColumns []*expression.Column, idxColLens []int) bool {
	for _, col := range columns {
		if !ds.indexCoveringColumn(col, indexColumns, idxColLens, false) {
			return false
		}
	}
	return true
}

// IsIndexCoveringCondition checks whether all the needed columns in the condition can be covered by the index.
func (ds *DataSource) IsIndexCoveringCondition(condition expression.Expression, indexColumns []*expression.Column, idxColLens []int) bool {
	switch v := condition.(type) {
	case *expression.Column:
		return ds.indexCoveringColumn(v, indexColumns, idxColLens, false)
	case *expression.ScalarFunction:
		// Even if the index only contains prefix `col`, the index can cover `col is null`.
		if v.FuncName.L == ast.IsNull {
			if col, ok := v.GetArgs()[0].(*expression.Column); ok {
				return ds.indexCoveringColumn(col, indexColumns, idxColLens, true)
			}
		}
		for _, arg := range v.GetArgs() {
			if !ds.IsIndexCoveringCondition(arg, indexColumns, idxColLens) {
				return false
			}
		}
		return true
	}
	return true
}

type handleCoverState uint8

const (
	stateNotCoveredByHandle handleCoverState = iota
	stateCoveredByIntHandle
	stateCoveredByCommonHandle
)

func (ds *DataSource) indexCoveringColumn(column *expression.Column, indexColumns []*expression.Column, idxColLens []int, ignoreLen bool) bool {
	handleCoveringState := ds.handleCoveringColumn(column, ignoreLen)
	// Original int pk can always cover the column.
	if handleCoveringState == stateCoveredByIntHandle {
		return true
	}
	evalCtx := ds.SCtx().GetExprCtx().GetEvalCtx()
	coveredByPlainIndex := isIndexColsCoveringCol(evalCtx, column, indexColumns, idxColLens, ignoreLen)
	if !coveredByPlainIndex && handleCoveringState != stateCoveredByCommonHandle {
		return false
	}
	isClusteredNewCollationIdx := collate.NewCollationEnabled() &&
		column.GetType(evalCtx).EvalType() == types.ETString &&
		!mysql.HasBinaryFlag(column.GetType(evalCtx).GetFlag())
	if !coveredByPlainIndex && handleCoveringState == stateCoveredByCommonHandle && isClusteredNewCollationIdx && ds.Table.Meta().CommonHandleVersion == 0 {
		return false
	}
	return true
}

// handleCoveringColumn checks if the column is covered by the primary key or extra handle columns.
func (ds *DataSource) handleCoveringColumn(column *expression.Column, ignoreLen bool) handleCoverState {
	if ds.TableInfo.PKIsHandle && mysql.HasPriKeyFlag(column.RetType.GetFlag()) {
		return stateCoveredByIntHandle
	}
	if column.ID == model.ExtraHandleID || column.ID == model.ExtraPhysTblID {
		return stateCoveredByIntHandle
	}
	evalCtx := ds.SCtx().GetExprCtx().GetEvalCtx()
	coveredByClusteredIndex := isIndexColsCoveringCol(evalCtx, column, ds.CommonHandleCols, ds.CommonHandleLens, ignoreLen)
	if coveredByClusteredIndex {
		return stateCoveredByCommonHandle
	}
	return stateNotCoveredByHandle
}

func isIndexColsCoveringCol(sctx expression.EvalContext, col *expression.Column, indexCols []*expression.Column, idxColLens []int, ignoreLen bool) bool {
	coveredByExpr, hasPrefix := false, false
	for i, indexCol := range indexCols {
		if indexCol == nil || !col.EqualByExprAndID(sctx, indexCol) {
			continue
		}
		if ignoreLen || idxColLens[i] == types.UnspecifiedLength || idxColLens[i] == col.RetType.GetFlen() {
			if col.ID == indexCol.ID {
				return true
			}
			coveredByExpr = true
		} else if col.ID == indexCol.ID {
			hasPrefix = true
		}
	}
	// The executor reads the column itself if the index has it, even if it is only a prefix. So a
	// complete column with the same virtual expression does not help in that case.
	return coveredByExpr && !hasPrefix
}

// AppendTableCol appends a column to the original columns of the table before pruning,
// accessed through ds.TblCols and ds.TblColsByID.
func (ds *DataSource) AppendTableCol(col *expression.Column) {
	ds.TblCols = append(ds.TblCols, col)
	ds.TblColsByID[col.ID] = col
}

func (ds *DataSource) partialIndexColumnNames() types.NameSlice {
	columnNames := make(types.NameSlice, 0, ds.schema.Len())
	for i := range ds.Schema().Columns {
		columnNames = append(columnNames, &types.FieldName{
			TblName: ds.TableInfo.Name,
			ColName: ds.Columns[i].Name,
		})
	}
	return columnNames
}

// partialIndexConds returns the CNF items of the WHERE condition of a partial index, built on
// the columns of ds. It returns nil if index is not a partial index, or if the condition can't
// be built on ds, e.g. because the columns it references were pruned.
func (ds *DataSource) partialIndexConds(index *model.IndexInfo, columnNames types.NameSlice) []expression.Expression {
	if index == nil || index.ConditionExprString == "" {
		return nil
	}
	expr, err := expression.ParseSimpleExpr(ds.SCtx().GetExprCtx(), index.ConditionExprString, expression.WithInputSchemaAndNames(ds.schema, columnNames, ds.TableInfo))
	if err != nil {
		return nil
	}
	return expression.SplitCNFItems(expr)
}

func notNullArgument(predicate expression.Expression) expression.Expression {
	for _, name := range []string{ast.UnaryNot, ast.IsNull} {
		fn, ok := predicate.(*expression.ScalarFunction)
		if !ok || fn.FuncName.L != name || len(fn.GetArgs()) != 1 {
			return nil
		}
		predicate = fn.GetArgs()[0]
	}
	return predicate
}

// ISNULL may insert a cast when binding a bare column (for example, JSON).
func notNullIndexColumn(predicate expression.Expression) *expression.Column {
	predicate = notNullArgument(predicate)
	if cast, ok := predicate.(*expression.ScalarFunction); ok && cast.FuncName.L == ast.Cast && len(cast.GetArgs()) == 1 {
		predicate = cast.GetArgs()[0]
	}
	col, _ := predicate.(*expression.Column)
	return col
}

func matchedNotNullPredicate(indexConds, filters []expression.Expression) expression.Expression {
	if len(indexConds) != 1 || notNullIndexColumn(indexConds[0]) == nil {
		return nil
	}
	bareCol, bare := notNullArgument(indexConds[0]).(*expression.Column)
	for _, cond := range filters {
		// SQL nullness of a bare column depends only on its binding. A query
		// may already have derived collation metadata on that same column.
		// For a cast, require equality of the complete bound expression.
		if (bare && bareCol.EqualColumn(notNullArgument(cond))) || indexConds[0].Equals(cond) {
			return cond
		}
	}
	return nil
}

// HasMatchedNotNullNonKeyPredicate checks for a filter guaranteed by
// index membership during index pruning, before the reader's output is known.
func (ds *DataSource) HasMatchedNotNullNonKeyPredicate(index *model.IndexInfo) bool {
	if len(index.AffectColumn) != 1 || index.FindColumnByName(index.AffectColumn[0].Name.L) != nil {
		return false
	}
	offset := index.AffectColumn[0].Offset
	if offset < 0 || offset >= len(ds.TableInfo.Columns) {
		return false
	}
	// Bind the definition only if a query filter tests this column for nullness.
	for _, filter := range ds.PushedDownConds {
		if col := notNullIndexColumn(filter); col != nil && col.ID == ds.TableInfo.Columns[offset].ID {
			return matchedNotNullPredicate(ds.partialIndexConds(index, ds.partialIndexColumnNames()), ds.PushedDownConds) != nil
		}
	}
	return false
}

// NotNullIndexSchema returns the ordinary index reader's output when the
// only unavailable column is used exclusively by the index's IS NOT NULL
// predicate. A nil result keeps the original lookup path.
func (ds *DataSource) NotNullIndexSchema(path *util.AccessPath) *expression.Schema {
	predicate := path.NotNullPredicate
	if predicate == nil || ds.PartialIndexParentSchema == nil || ds.ColsRequiringFullLen == nil {
		return nil
	}
	if len(path.TableFilters) != 1 || !predicate.Equals(path.TableFilters[0]) {
		return nil
	}
	// Keep the existing unique point/batch-point access path for complete key lookups.
	if path.Index.Unique && path.OnlyPointRange(ds.SCtx().GetSessionVars().StmtCtx.TypeCtx(), ds.TableInfo) {
		return nil
	}
	col := notNullIndexColumn(predicate)
	schema := ds.Schema()
	pos := schema.ColumnIndex(col)
	if pos < 0 || ds.PartialIndexParentSchema.Contains(col) || expression.NewSchema(ds.ColsRequiringFullLen...).Contains(col) {
		return nil
	}
	// The reader must still return at least one column.
	if schema.Len() == 1 {
		return nil
	}
	for _, cond := range ds.AllConds {
		if !predicate.Equals(cond) && !ds.IsIndexCoveringCondition(cond, path.FullIdxCols, path.FullIdxColLens) {
			return nil
		}
	}
	columns := slices.Delete(slices.Clone(schema.Columns), pos, pos+1)
	for _, output := range columns {
		if output.VirtualExpr != nil {
			// Equal virtual expressions can have different column constraints. The
			// reader must return the indexed value of this exact generated column.
			i := slices.IndexFunc(path.FullIdxCols, func(key *expression.Column) bool {
				return key != nil && output.EqualColumn(key)
			})
			if i < 0 || (path.FullIdxColLens[i] != types.UnspecifiedLength && path.FullIdxColLens[i] != output.RetType.GetFlen()) {
				return nil
			}
		} else if !ds.indexCoveringColumn(output, path.FullIdxCols, path.FullIdxColLens, false) {
			return nil
		}
	}
	return expression.NewSchema(columns...)
}

// CheckPartialIndexes checks and removes the partial indexes that cannot be used according to the pushed down conditions.
// It will go through each partial index to see whether it's condition constraints are all satisfied by the pushed down conditions.
// Detailed checking can be found in the comment of `CheckConstraints`.
// And we specially implement a `AlwaysMeetConstraints` function for IS NOT NULL constraint to make it suitable for plan cache.
// It's a special handler now, and it's not easy to extend to other constraints.
func (ds *DataSource) CheckPartialIndexes() {
	var columnNames types.NameSlice
	var removedPaths map[int64]struct{}
	partialIndexUsedHint, hasPartialIndex := false, false
	for _, path := range ds.PossibleAccessPaths {
		// If there is no condition expression, it is not a partial index.
		// So we skip it directly.
		if path.Index == nil || path.Index.ConditionExprString == "" {
			continue
		}
		hasPartialIndex = true
		if columnNames == nil {
			columnNames = ds.partialIndexColumnNames()
		}
		cnfExprs := ds.partialIndexConds(path.Index, columnNames)
		if len(cnfExprs) == 0 || !partidx.CheckConstraints(ds.SCtx(), cnfExprs, ds.PushedDownConds) {
			if removedPaths == nil {
				removedPaths = make(map[int64]struct{})
			}
			removedPaths[path.Index.ID] = struct{}{}
			continue
		}
		path.NotNullPredicate = matchedNotNullPredicate(cnfExprs, ds.PushedDownConds)
		if path.Forced {
			partialIndexUsedHint = true
		}
		// A special handler for plan cache.
		// We only do it for single IS NOT NULL constraint now.
		if ds.SCtx().GetSessionVars().StmtCtx.UseCache() {
			if path.NotNullPredicate == nil && !partidx.AlwaysMeetConstraints(ds.SCtx(), cnfExprs, ds.PushedDownConds) {
				path.NoncacheableReason = "IndexScan of partial index is uncacheable"
			}
		}
	}
	// 1. No partial index,
	// 2. Or no partial index is removed and no partial index is used by hint.
	// In these cases, we don't need to do anything.
	if !hasPartialIndex || (len(removedPaths) == 0 && !partialIndexUsedHint) {
		return
	}
	checkIndex := func(path *util.AccessPath, checkForced bool) bool {
		isRemoved := false
		if path.Index != nil {
			_, isRemoved = removedPaths[path.Index.ID]
		}
		return isRemoved || (checkForced && !path.Forced)
	}
	if partialIndexUsedHint {
		ds.AllPossibleAccessPaths = slices.DeleteFunc(ds.AllPossibleAccessPaths, func(path *util.AccessPath) bool {
			return checkIndex(path, true)
		})
		ds.PossibleAccessPaths = slices.DeleteFunc(ds.PossibleAccessPaths, func(path *util.AccessPath) bool {
			return checkIndex(path, true)
		})
	} else {
		ds.AllPossibleAccessPaths = slices.DeleteFunc(ds.AllPossibleAccessPaths, func(path *util.AccessPath) bool {
			return checkIndex(path, false)
		})
		ds.PossibleAccessPaths = slices.DeleteFunc(ds.PossibleAccessPaths, func(path *util.AccessPath) bool {
			return checkIndex(path, false)
		})
	}
}

// UsedHypoTiFlashReplicas checks whether the table uses hypothetical TiFlash replicas.
func UsedHypoTiFlashReplicas(ctx *variable.SessionVars, dbName ast.CIStr, tblInfo *model.TableInfo) bool {
	if ctx.StmtCtx.InExplainStmt && ctx.HypoTiFlashReplicas != nil {
		hypoReplicas := ctx.HypoTiFlashReplicas
		originalTableName := tblInfo.Name.L
		if hypoReplicas[dbName.L] != nil {
			_, ok := hypoReplicas[dbName.L][originalTableName]
			return ok
		}
	}
	return false
}

// hashFTSQuery includes the selected FTS query in the generated DataSource hash.
func (ds *DataSource) hashFTSQuery(h base2.Hasher) {
	if ds.FTSQueryInfo() == nil {
		h.HashByte(base2.NilFlag)
		return
	}
	h.HashByte(base2.NotNilFlag)
	encoded, err := proto.Marshal(ds.FTSQueryInfo())
	if err != nil {
		h.HashString(ds.FTSQueryInfo().String())
	} else {
		h.HashBytes(encoded)
	}
}

func (ds *DataSource) equalFTSQuery(other *DataSource) bool {
	return proto.Equal(ds.FTSQueryInfo(), other.FTSQueryInfo())
}
