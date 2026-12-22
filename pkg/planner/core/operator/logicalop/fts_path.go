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

package logicalop

import (
	"slices"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	h "github.com/pingcap/tidb/pkg/util/hint"
	"github.com/pingcap/tidb/pkg/util/intset"
	"github.com/pingcap/tidb/pkg/util/ranger"
	"github.com/pingcap/tipb/go-tipb"
)

// FTSMatchWordDirtyTxnErrMsg is the single planner error text for full-text
// searches against transaction-local changes.
const FTSMatchWordDirtyTxnErrMsg = "FTS_MATCH_WORD() cannot be used in a transaction with uncommitted changes"

var ftsScoreFieldType = func() types.FieldType {
	tp := *types.NewFieldType(mysql.TypeFloat)
	tp.SetFlag(mysql.NotNullFlag)
	return tp
}()

// NewFTSScoreFieldType returns the logical full-text score column type.
func NewFTSScoreFieldType() *types.FieldType {
	return ftsScoreFieldType.Clone()
}

// A cloned path can lose its table filters, and range extraction can remove
// predicates from them. Keep the last successful decisions and their original
// SQL expression references independently of the path's current filters.
type ftsResolution struct {
	input []ftsCondition
	// The selected leaf can be only part of a required AND. Its encoding
	// is independent of the request tree and shared read-only across clones.
	score *tipb.Expr
	err   error
}

func (r *ftsResolution) matches(ctx expression.EvalContext, predicates []expression.Expression) bool {
	return r != nil && r.err == nil && slices.EqualFunc(r.input, predicates, func(cond ftsCondition, expr expression.Expression) bool {
		return util.SameFTSCondition(ctx, cond.original, expr)
	})
}

// A refresh may see clones of the original expressions. AccessConds alone
// would miss exact filters retained for a SQL recheck.
func (r *ftsResolution) exactFilter(ctx expression.EvalContext, expr expression.Expression) *ftsCondition {
	if r == nil {
		return nil
	}
	for i := range r.input {
		cond := &r.input[i]
		if cond.kind == ftsExactFilter && util.SameFTSCondition(ctx, cond.original, expr) {
			return cond
		}
	}
	return nil
}

func (ds *DataSource) resolveFTSWherePredicate() {
	if err := ds.bindFTSWherePredicate(); err != nil {
		// Keep the decisions for the last successfully installed query. A
		// failed refresh must not change them or the state of a sibling clone.
		var failed ftsResolution
		if ds.fts != nil {
			failed = *ds.fts
		}
		failed.err = err
		ds.fts = &failed
	} else if ds.FTSQueryInfo() == nil {
		ds.fts = nil
	}
}

// bindFTSWherePredicate binds the one legal FTS predicate owned by this
// DataSource, preserving the logical conditions independently of which ones
// the selected index executes. Unsupported bindings are rejected by the final rule.
func (ds *DataSource) bindFTSWherePredicate() error {
	required := collectFTSConditionIndexes(ds.PushedDownConds)
	if ds.FTSQueryInfo() != nil {
		return ds.refreshFTSPath(required)
	}
	// A single top-level conjunct may itself be a Boolean query tree. Any
	// additional explicit searches are rejected by the final validation rule.
	i, ok := required.Next(0)
	if !ok || required.Len() != 1 || !ds.ownsFTSSearch(ds.PushedDownConds[i]) {
		return nil
	}
	if err := ds.checkFTSAccess(); err != nil {
		return err
	}
	selected, err := selectFTSIndex(ds, required)
	if err != nil {
		return plannererrors.ErrWrongUsage.FastGen("%s", err.Error())
	}
	if err := selected.apply(ds); err != nil {
		return err
	}
	ds.installFTSPath(selected.path)
	return nil
}

func (ds *DataSource) checkFTSAccess() error {
	if !hasPublicFTSIndex(ds.TableInfo) {
		return plannererrors.ErrWrongUsage.FastGen(ftsMissingPathErrMsg)
	}
	if util.TableHasDirtyContent(ds.SCtx(), ds.TableInfo) {
		return plannererrors.ErrWrongUsage.FastGen(FTSMatchWordDirtyTxnErrMsg)
	}
	if len(ds.IndexMergeHints) > 0 {
		return plannererrors.ErrWrongUsage.FastGen("INDEX_MERGE hints are incompatible with full-text index access")
	}
	replica := ds.TableInfo.TiFlashReplica
	if replica == nil || !replica.Available {
		return plannererrors.ErrWrongUsage.FastGen("Full text search requires an available TiFlash replica")
	}
	if _, ok := ds.SCtx().GetSessionVars().GetIsolationReadEngines()[kv.TiFlash]; !ok {
		return plannererrors.ErrWrongUsage.FastGen("Full text search requires TiFlash in tidb_isolation_read_engines")
	}
	if ds.PreferStoreType&h.PreferTiKV != 0 && ds.PreferStoreType&h.PreferTiFlash == 0 {
		return plannererrors.ErrWrongUsage.FastGen("Full text search cannot use a TiKV-only storage preference")
	}
	return nil
}

// refreshFTSPath keeps the index and score column selected by the first PPD.
// The same predicates may now be independent clones. Only original, exact
// predicates can establish ownership, never generated index expressions.
func (ds *DataSource) refreshFTSPath(required intset.FastIntSet) error {
	path := ds.PossibleAccessPaths[0]
	ctx := ds.SCtx().GetExprCtx().GetEvalCtx()
	bound := func(conds []expression.Expression, searches intset.FastIntSet) bool {
		i, ok := searches.Next(0)
		return ok && searches.Len() == 1 && path.IsFTSAccessCond(ctx, conds[i])
	}
	if !bound(ds.PushedDownConds, required) || !bound(ds.AllConds, collectFTSConditionIndexes(ds.AllConds)) {
		return plannererrors.ErrWrongUsage.FastGen("FTS_MATCH_WORD() must be a direct top-level conjunct owned by one data source")
	}

	if ds.fts.matches(ctx, ds.PushedDownConds) {
		// With cached stats, handle ranges have already consumed some SQL
		// predicates. Only fresh paths need their table filters restored.
		if ds.StatsInfo() == nil {
			path.SetFTSTableFilters(ctx, ds.PushedDownConds)
		}
		return nil
	}

	// A removed conjunct may have contributed a filter to MatchExpr. Rebuild
	// on the same index so neither exact nor lossy lookups survive their SQL.
	candidate, err := newFTSIndexBuilder(ds, required).bind(path.Index, path)
	if err != nil {
		return plannererrors.ErrWrongUsage.FastGen("%s", err.Error())
	}
	if candidate == nil {
		return plannererrors.ErrWrongUsage.FastGen("failed to rebuild the full-text query expression")
	}
	if err := candidate.apply(ds); err != nil {
		return err
	}
	ds.SetStats(nil)
	return nil
}

// apply encodes the winning query before committing any path changes.
// Only predicates that no longer need a SQL recheck go into AccessConds.
func (c *ftsIndexCandidate) apply(ds *DataSource) error {
	input := make([]ftsCondition, len(c.conditions))
	rebuilt := make([]expression.Expression, 0, 1+c.coveredFilters)
	var access, residual []expression.Expression
	for i, cond := range c.conditions {
		input[i] = cond.ftsCondition
		if cond.indexExpr != nil {
			rebuilt = append(rebuilt, cond.indexExpr)
		}
		if cond.consumed {
			access = append(access, cond.original)
		} else {
			residual = append(residual, cond.original)
		}
	}

	rebuiltExpr := expression.ComposeCNFCondition(ds.SCtx().GetExprCtx(), rebuilt...)
	if !expression.CanExprsPushDown(
		util.GetPushDownCtx(ds.SCtx()),
		[]expression.Expression{rebuiltExpr},
		kv.TiFlash,
	) {
		return plannererrors.ErrWrongUsage.FastGen("full-text query expression cannot be pushed down to TiFlash")
	}
	matchExpr, err := expression.FTSQueryExpressionToPB(
		ds.SCtx().GetExprCtx().GetEvalCtx(),
		ds.SCtx().GetClient(),
		rebuiltExpr, c.bindings,
	)
	if err != nil {
		return plannererrors.ErrWrongUsage.FastGen("%s", err.Error())
	}
	maxTopK := ^uint32(0)
	queryInfo := &tipb.FTSQueryInfo{
		// Only projection and TopN bind the score column. Otherwise pruning
		// removes it and the storage reader requires an unscored request.
		QueryType: tipb.FTSQueryType_FTSQueryTypeNoScore,
		IndexId:   c.index.ID,
		TopK:      &maxTopK,
		QueryFunc: ftsQueryFunc(rebuiltExpr),
		MatchExpr: []tipb.Expr{matchExpr},
	}
	resolution := &ftsResolution{input: input}
	if previous := c.path.FTSQueryInfo; previous != nil {
		queryInfo.TopK = previous.TopK
		if previous.QueryType == tipb.FTSQueryType_FTSQueryTypeWithScore {
			if ds.fts == nil || ds.fts.score == nil || !applyFTSScore(queryInfo, *ds.fts.score) {
				return plannererrors.ErrWrongUsage.FastGen("failed to rebuild the full-text scoring expression")
			}
			resolution.score = ds.fts.score
		}
	}
	c.path.FTSQueryInfo = queryInfo
	c.path.AccessConds = access
	c.path.IndexFilters = nil
	c.path.TableFilters = residual
	ds.fts = resolution
	return nil
}

// installFTSPath is called once, after all fallible binding steps succeed.
func (ds *DataSource) installFTSPath(path *util.AccessPath) {
	scoreColumnInfo := &model.ColumnInfo{
		Name:      ast.NewCIStr("_FTS_SCORE"),
		ID:        model.VirtualColFTSScoreID,
		FieldType: *NewFTSScoreFieldType(),
	}
	scoreColumn := &expression.Column{
		UniqueID: ds.SCtx().GetSessionVars().AllocPlanColumnID(),
		ID:       model.VirtualColFTSScoreID,
		RetType:  NewFTSScoreFieldType(),
		OrigName: "_FTS_SCORE",
	}

	ds.PossibleAccessPaths = []*util.AccessPath{path}
	ds.AllPossibleAccessPaths = ds.PossibleAccessPaths
	ds.Columns = append(ds.Columns, scoreColumnInfo)
	ds.Schema().Append(scoreColumn)
	if path.ForceKeepOrder {
		path.ForceKeepOrder = false
		ds.SCtx().GetSessionVars().StmtCtx.SetHintWarning("Optimizer Hint ORDER_INDEX is inapplicable for a full-text index because it does not provide natural order")
	}
}

func hasPublicFTSIndex(table *model.TableInfo) bool {
	if table == nil {
		return false
	}
	for _, index := range table.Indices {
		if index != nil && index.IsPublic() && index.FullTextInfo != nil {
			return true
		}
	}
	return false
}

func collectFTSConditionIndexes(conditions []expression.Expression) intset.FastIntSet {
	indexes := intset.NewFastIntSet()
	for i, condition := range conditions {
		if expression.ContainsFullTextSearchFn(condition) {
			indexes.Insert(i)
		}
	}
	return indexes
}

func ftsQueryFunc(expr expression.Expression) tipb.ScalarFuncSig {
	if scalar, ok := expr.(*expression.ScalarFunction); ok && scalar.FuncName.L == ast.FTSMatchWord {
		return tipb.ScalarFuncSig_FTSMatchWord
	}
	return tipb.ScalarFuncSig_FTSMatchExpression
}

// The sole pushed search must also be the only search in the original
// list. A separately built, equivalent expression does not prove ownership.
func (ds *DataSource) ownsFTSSearch(search expression.Expression) bool {
	indexes := collectFTSConditionIndexes(ds.AllConds)
	i, ok := indexes.Next(0)
	return ok && indexes.Len() == 1 && ds.AllConds[i] == search
}

// FTSQueryInfo returns the query bound to this DataSource's selected access
// path. Query ownership follows the path, including clones and alternatives.
func (ds *DataSource) FTSQueryInfo() *tipb.FTSQueryInfo {
	if ds == nil || len(ds.PossibleAccessPaths) != 1 || ds.PossibleAccessPaths[0] == nil {
		return nil
	}
	return ds.PossibleAccessPaths[0].FTSQueryInfo
}

// BuildHandleRanges derives table ranges from logical predicates, independently
// of the selected index's access conditions. Its result carries the exact
// conditions needed for physical range reconstruction, including correlations.
func (ds *DataSource) BuildHandleRanges() (*ranger.DetachRangeResult, error) {
	conds := slices.Clone(ds.PushedDownConds)
	if ds.TableInfo.IsCommonHandle {
		primary := ds.TableInfo.GetPrimaryKey()
		if primary == nil {
			return nil, errors.New("primary index is missing for common handle table")
		}
		cols, lengths, _, _ := util.IndexInfo2Cols(ds.Columns, ds.Schema().Columns, primary)
		if len(cols) == 0 {
			return &ranger.DetachRangeResult{Ranges: ranger.FullNotNullRange(), RemainedConds: conds}, nil
		}
		res, err := ranger.DetachCondAndBuildRangeForIndex(ds.SCtx().GetRangerCtx(), conds, cols, lengths, ds.SCtx().GetSessionVars().RangeMaxSize)
		if err != nil {
			return nil, err
		}
		if res.EqOrInCount == len(res.AccessConds) {
			access, remained := util.SplitCorColAccessCondFromFilters(ds.SCtx(), res.RemainedConds, cols, lengths, res.EqOrInCount)
			res.AccessConds = append(res.AccessConds, access...)
			res.RemainedConds = remained
		}
		return res, nil
	}
	var col *expression.Column
	unsigned := false
	if ds.TableInfo.PKIsHandle {
		if info := ds.TableInfo.GetPkColInfo(); info != nil {
			unsigned = mysql.HasUnsignedFlag(info.GetFlag())
			col = expression.ColInfo2Col(ds.Schema().Columns, info)
		}
	} else {
		col = ds.Schema().GetExtraHandleColumn()
	}
	res := &ranger.DetachRangeResult{Ranges: ranger.FullIntRange(unsigned), RemainedConds: conds}
	if col == nil {
		return res, nil
	}
	res.AccessConds, res.RemainedConds = ranger.DetachCondsForColumn(ds.SCtx().GetRangerCtx(), conds, col)
	if len(res.AccessConds) == 0 {
		access, remained := util.SplitCorColAccessCondFromFilters(ds.SCtx(), res.RemainedConds, []*expression.Column{col}, []int{types.UnspecifiedLength}, 0)
		if len(access) > 0 && access[0].(*expression.ScalarFunction).FuncName.L == ast.EQ {
			res.AccessConds, res.RemainedConds = access, remained
			return res, nil
		}
	}
	var remained []expression.Expression
	var err error
	res.Ranges, res.AccessConds, remained, err = ranger.BuildTableRange(res.AccessConds, ds.SCtx().GetRangerCtx(), col.RetType, ds.SCtx().GetSessionVars().RangeMaxSize)
	res.RemainedConds = append(res.RemainedConds, remained...)
	return res, err
}

// BindFTSScore binds a SELECT or ORDER BY expression to the selected index.
// Remember the exact target only after the request has accepted it.
func (ds *DataSource) BindFTSScore(expr expression.Expression) bool {
	query := ds.FTSQueryInfo()
	if query == nil || ds.fts == nil || ds.fts.err != nil {
		return false
	}
	score, ok := ds.encodeFTSScore(expr, ds.PossibleAccessPaths[0].Index)
	if !ok || !applyFTSScore(query, score) {
		return false
	}
	resolution := *ds.fts
	resolution.score = &score
	ds.fts = &resolution
	return true
}

// Both initial binding and refresh must mark the same non-scoring siblings.
func applyFTSScore(query *tipb.FTSQueryInfo, score tipb.Expr) bool {
	if len(query.MatchExpr) != 1 || !expression.FTSQueryPBMatchesScoringExpr(&query.MatchExpr[0], score) {
		return false
	}
	query.QueryType = tipb.FTSQueryType_FTSQueryTypeWithScore
	return true
}

func (ds *DataSource) encodeFTSScore(expr expression.Expression, index *model.IndexInfo) (tipb.Expr, bool) {
	// The wire query stores physical column IDs, which can be shared by
	// different aliases of the same table.
	if !expression.ExprFromSchema(expr, ds.Schema()) {
		return tipb.Expr{}, false
	}
	bindings := make(ftsIndexBindings)
	rebuilt, ok := bindings.rebuildCoveredPredicate(ds.SCtx().GetExprCtx(), expr, ds.TableInfo, index)
	if !ok {
		return tipb.Expr{}, false
	}
	candidate, err := expression.FTSQueryExpressionToPB(ds.SCtx().GetExprCtx().GetEvalCtx(), ds.SCtx().GetClient(), rebuilt, bindings)
	return candidate, err == nil
}
