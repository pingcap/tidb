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
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/util/intset"
)

const ftsMissingPathErrMsg = "full text search can only be used with a matching current TiFlash full-text index path"

var errFTSPureNegative = errors.NewNoStackError("scored pure-negative FTS match expression is not supported")

// ftsIndexBindings holds each match leaf's native query and analyzer choices while
// evaluating one candidate index. Only the winning bindings are serialized.
type ftsIndexBindings map[*expression.ScalarFunction]*expression.QueryClause

// One builder per pushdown. The SQL predicates and their ownership are
// shared across indexes, while each candidate has its own analyzer bindings.
type ftsIndexBuilder struct {
	ds          *DataSource
	required    intset.FastIntSet
	pushDownCtx expression.PushDownContext
	owned       map[expression.Expression]bool
}

func newFTSIndexBuilder(ds *DataSource, required intset.FastIntSet) *ftsIndexBuilder {
	return &ftsIndexBuilder{
		ds:          ds,
		required:    required,
		pushDownCtx: util.GetPushDownCtx(ds.SCtx()),
		owned:       make(map[expression.Expression]bool),
	}
}

// The candidate keeps one record per pushed-down SQL predicate in input
// order. Only the winner installs its conditions on an access path.
type ftsIndexCandidate struct {
	index          *model.IndexInfo
	path           *util.AccessPath
	bindings       ftsIndexBindings
	conditions     []ftsIndexCondition
	coveredFilters int // includes lookups that still need SQL rechecks
}

// ftsCondition keeps the SQL decision independently of the expression used
// to query this index. An exact lookup may still need a SQL recheck.
type ftsCondition struct {
	original expression.Expression
	kind     ftsConditionKind
	consumed bool // the index replaces the SQL predicate
}

type ftsIndexCondition struct {
	ftsCondition
	indexExpr expression.Expression
}

type ftsConditionKind uint8

const (
	ftsResidual ftsConditionKind = iota
	ftsSearch
	ftsExactFilter
	ftsPrefilter
)

// selectFTSIndex ranks only current paths. Metadata order breaks ties.
func selectFTSIndex(ds *DataSource, required intset.FastIntSet) (*ftsIndexCandidate, error) {
	if required.IsEmpty() {
		return nil, nil
	}
	if ds == nil || ds.TableInfo == nil {
		return nil, errors.NewNoStackError("full-text search data source has no table metadata")
	}
	builder := newFTSIndexBuilder(ds, required)
	var bindingErr error
	var best *ftsIndexCandidate
	for _, index := range ds.TableInfo.Indices {
		if index == nil || !index.IsPublic() || index.FullTextInfo == nil {
			continue
		}
		path := findCurrentFTSPath(ds.PossibleAccessPaths, index.ID)
		if path == nil {
			continue
		}
		candidate, err := builder.bind(index, path)
		if candidate == nil {
			if bindingErr == nil || err == errFTSPureNegative {
				bindingErr = err
			}
			continue
		}
		if best == nil || candidate.coveredFilters > best.coveredFilters {
			best = candidate
		}
	}
	if best != nil {
		return best, nil
	}
	if bindingErr == errFTSPureNegative {
		return nil, bindingErr
	}
	// If a matching path was excluded by a hint, prefer the path diagnostic
	// over a binding error from an unrelated index that survived the hint.
	if bindingErr != nil {
		for _, index := range ds.TableInfo.Indices {
			if index == nil || !index.IsPublic() || index.FullTextInfo == nil ||
				findCurrentFTSPath(ds.PossibleAccessPaths, index.ID) != nil {
				continue
			}
			if candidate, _ := builder.bindSearch(index); candidate != nil {
				return nil, errors.NewNoStackError(ftsMissingPathErrMsg)
			}
		}
		return nil, bindingErr
	}
	return nil, errors.NewNoStackError(ftsMissingPathErrMsg)
}

// bindSearch checks the entire required query, including non-FTS branches
// under OR. This is also sufficient to diagnose a path excluded by a hint.
func (b *ftsIndexBuilder) bindSearch(index *model.IndexInfo) (*ftsIndexCandidate, error) {
	ds := b.ds
	c := &ftsIndexCandidate{
		index:      index,
		bindings:   make(ftsIndexBindings),
		conditions: make([]ftsIndexCondition, len(ds.PushedDownConds)),
	}
	for i, cond := range ds.PushedDownConds {
		c.conditions[i].original = cond
		if !b.required.Has(i) {
			continue
		}
		rebuilt, ok, err := c.bindings.rebuildFTSPredicate(
			ds.SCtx().GetExprCtx(), cond, ds.TableInfo, index, false,
		)
		if !ok {
			return nil, err
		}
		c.conditions[i].indexExpr = rebuilt
		c.conditions[i].kind = ftsSearch
		c.conditions[i].consumed = true
	}
	return c, nil
}

// bind makes the same decisions for a new candidate and for a
// previously selected index. Rank only candidates with a positive, exact
// lookup. A lossy optimization must never make a pure-negative query legal.
func (b *ftsIndexBuilder) bind(index *model.IndexInfo, path *util.AccessPath) (*ftsIndexCandidate, error) {
	c, err := b.bindSearch(index)
	if c == nil {
		return nil, err
	}
	c.path = path
	positive := false
	for i := range c.conditions {
		cond := &c.conditions[i]
		if cond.kind != ftsSearch {
			b.bindFilter(c, cond)
		}
		if cond.kind == ftsSearch || cond.kind == ftsExactFilter {
			positive = positive || containsPositiveFTSMatch(cond.indexExpr)
		}
	}
	if !positive {
		return nil, errFTSPureNegative
	}
	return c, nil
}

// bindFilter leaves the original SQL as a residual unless the lookup is
// both exact and owned. Even a rechecked lookup can contribute to coverage.
func (b *ftsIndexBuilder) bindFilter(c *ftsIndexCandidate, cond *ftsIndexCondition) {
	ctx := b.ds.SCtx().GetExprCtx()
	lookup, kind := c.bindings.rebuildFTSFilter(ctx, cond.original, b.ds.TableInfo, c.index)
	if kind == ftsResidual {
		return
	}
	consumed := false
	if kind == ftsExactFilter {
		if c.path.FTSQueryInfo == nil {
			consumed = b.ownsFilter(cond.original)
		} else {
			// A new predicate cannot inherit credit for an older lookup.
			previous := b.ds.fts.exactFilter(ctx.GetEvalCtx(), cond.original)
			if previous == nil {
				return
			}
			consumed = previous.consumed
		}
	}
	if !expression.CanExprsPushDown(b.pushDownCtx, []expression.Expression{lookup}, kv.TiFlash) {
		return
	}
	cond.kind, cond.indexExpr, cond.consumed = kind, lookup, consumed
	c.coveredFilters++
}

// The original lists must share this predicate. An equivalent duplicate
// would be indistinguishable after cloning, so keep the SQL check for both.
func (b *ftsIndexBuilder) ownsFilter(filter expression.Expression) bool {
	if owned, ok := b.owned[filter]; ok {
		return owned
	}
	ctx := b.ds.SCtx().GetExprCtx().GetEvalCtx()
	unique := func(conds []expression.Expression) bool {
		found := false
		for _, cond := range conds {
			if !util.SameFTSCondition(ctx, filter, cond) {
				continue
			}
			if found || cond != filter {
				return false
			}
			found = true
		}
		return found
	}
	owned := unique(b.ds.AllConds) && unique(b.ds.PushedDownConds)
	b.owned[filter] = owned
	return owned
}

// containsPositiveFTSMatch mirrors the scored-query validation in the columnar
// engine. A match below NOT does not make that subtree positive.
func containsPositiveFTSMatch(expr expression.Expression) bool {
	scalar, ok := expr.(*expression.ScalarFunction)
	if !ok {
		return false
	}
	switch scalar.FuncName.L {
	case ast.FTSMatchWord:
		return true
	case ast.LogicAnd, ast.LogicOr, ast.IsTruthWithNull:
		for _, child := range scalar.GetArgs() {
			if containsPositiveFTSMatch(child) {
				return true
			}
		}
	case ast.UnaryNot:
		return false
	}
	return false
}

func findCurrentFTSPath(paths []*util.AccessPath, indexID int64) *util.AccessPath {
	for _, path := range paths {
		if path != nil && path.Index != nil && path.Index.ID == indexID {
			return path
		}
	}
	return nil
}

func resolveFTSQueryClause(index *model.IndexInfo, info *expression.FTSInfo) (*expression.QueryClause, error) {
	clause := *info.Clause
	clause.Fields = make([]expression.QueryField, 0, len(info.Columns))
	for i, column := range info.Columns {
		indexFields := index.FullTextInfo.IndexFieldsForColumn(column.ID)
		if len(indexFields) == 0 {
			return nil, errors.Errorf("full-text search index does not cover column %s", column.OrigName)
		}

		var parserType ast.FullTextParserType
		requestedParser := info.Clause.Fields[i].IndexField
		if requestedParser != "" {
			parserType = ast.GetFullTextParserTypeByName(requestedParser)
			if parserType == ast.FullTextParserTypeInvalid {
				return nil, errors.Errorf("unknown full-text parser type %q", requestedParser)
			}
			if !index.FullTextInfo.HasAnalyzerTypeForColumn(column.ID, parserType) {
				return nil, errors.Errorf(
					"full-text index %s does not provide parser %s for column %s",
					index.Name, requestedParser, column.OrigName,
				)
			}
		} else {
			// Keep parser-less queries compatible with legacy syntax by using
			// the first parser declared for this column.
			storedType := indexFields[0].IndexFieldOption.AnalyzerType
			parserType = ast.GetFullTextParserTypeByName(string(storedType))
			if parserType == ast.FullTextParserTypeInvalid {
				return nil, errors.Errorf("unknown full-text parser type %q", storedType)
			}
		}
		if parserType == ast.FullTextParserTypeExactV1 {
			return nil, errors.NewNoStackError(
				"FTS_MATCH_WORD does not support fields using the EXACT parser; use = or IN predicates instead",
			)
		}

		clause.Fields = append(clause.Fields, expression.QueryField{
			ColID:      column.ID,
			IndexField: string(parserType),
		})
	}
	return &clause, nil
}

func analyzeFTSMatchWord(match *expression.ScalarFunction) (*expression.FTSInfo, error) {
	query, ok := match.GetArgs()[0].(*expression.Constant)
	if !ok || query.RetType == nil || !query.RetType.EvalType().IsStringKind() ||
		!isStaticNonNullFTSConstant(query) {
		return nil, errors.NewNoStackError("invalid FTS_MATCH_WORD query argument")
	}
	info := expression.InterpretFullTextSearchExpr(match)
	if info == nil || info.Clause == nil || len(info.Columns) == 0 ||
		len(info.Columns) != len(info.Clause.Fields) {
		return nil, errors.NewNoStackError("invalid FTS_MATCH_WORD query expression")
	}
	for i := range info.Columns {
		parserName := info.Clause.Fields[i].IndexField
		if parserName != "" && ast.GetFullTextParserTypeByName(parserName) == ast.FullTextParserTypeInvalid {
			return nil, errors.Errorf("unknown full-text parser type %q", parserName)
		}
	}
	return info, nil
}

func findFTSIndexField(
	table *model.TableInfo,
	index *model.IndexInfo,
	columnID int64,
	analyzer ast.FullTextAnalyzerType,
) (ast.FullTextIndexFieldInfo, bool) {
	if !ftsIndexContainsColumn(table, index, columnID) {
		return ast.FullTextIndexFieldInfo{}, false
	}
	for _, field := range index.FullTextInfo.IndexFieldsForColumn(columnID) {
		if field.IndexFieldOption.AnalyzerType == analyzer {
			return field, true
		}
	}
	return ast.FullTextIndexFieldInfo{}, false
}

func ftsIndexContainsColumn(table *model.TableInfo, index *model.IndexInfo, columnID int64) bool {
	if table == nil || index == nil {
		return false
	}
	for _, indexColumn := range index.Columns {
		if indexColumn == nil || indexColumn.Offset < 0 || indexColumn.Offset >= len(table.Columns) || table.Columns[indexColumn.Offset] == nil {
			continue
		}
		if table.Columns[indexColumn.Offset].ID == columnID {
			return true
		}
	}
	return false
}

func (bindings ftsIndexBindings) bindFTSMatchWord(
	original *expression.ScalarFunction,
	table *model.TableInfo,
	index *model.IndexInfo,
) (expression.Expression, error) {
	info, err := analyzeFTSMatchWord(original)
	if err != nil {
		return nil, err
	}
	for _, column := range info.Columns {
		if !ftsIndexContainsColumn(table, index, column.ID) {
			return nil, errors.Errorf("full-text search index %s does not cover column %s", index.Name, column.OrigName)
		}
	}
	clause, err := resolveFTSQueryClause(index, info)
	if err != nil {
		return nil, err
	}
	bindings[original] = clause
	return original, nil
}
