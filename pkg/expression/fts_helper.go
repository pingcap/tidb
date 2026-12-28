// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package expression

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tipb/go-tipb"
)

const (
	// FtsScoreModeInherit means the current fts expr needs score iff
	// all its parents' score mode is also inherit.
	FtsScoreModeInherit string = "inherit"
	// FtsScoreModeFilter means the current fts expr does not need score.
	FtsScoreModeFilter string = "filter"

	// FTSQueryClauseVersion is the current JSON query-clause format version.
	FTSQueryClauseVersion uint = 1
)

// FTSInfo is an easy to use struct for interpreting a FullTextSearch expression.
type FTSInfo struct {
	// Query and Column retain the convenient single-column view used by
	// full-text match callers.
	Query    string
	Column   *Column
	FuncName string
	Columns  []*Column
	Clause   *QueryClause
}

// FTSWordOptions applies to each field of a match independently. An empty
// operator selects the analyzer default (AND for NGRAM, OR otherwise).
type FTSWordOptions struct {
	Operator     string `json:"operator,omitempty"`
	Distance     int64  `json:"distance,omitempty"`
	LastAsPrefix bool   `json:"last_as_prefix,omitempty"`
}

// ftsMatchOptions is the canonical internal encoding of literal options.
// The function name distinguishes WORD from PHRASE, including at defaults.
type ftsMatchOptions struct {
	FTSWordOptions
	Slop uint32 `json:"slop,omitempty"`
}

// NewFTSParserArg builds a match argument using default options.
func NewFTSParserArg(names []string) (*Constant, error) {
	return newFTSMatchArg(names, ftsMatchOptions{})
}

// NewFTSMatchWordArg binds the analyzer of each field and the WORD options.
func NewFTSMatchWordArg(names []string, options FTSWordOptions) (*Constant, error) {
	return newFTSMatchArg(names, ftsMatchOptions{FTSWordOptions: options})
}

// NewFTSMatchPhraseArg binds the analyzer of each field and the allowed slop.
func NewFTSMatchPhraseArg(names []string, slop uint32) (*Constant, error) {
	return newFTSMatchArg(names, ftsMatchOptions{Slop: slop})
}

// Keep selectors and options in a single canonical constant so cloning,
// hashing and column substitution preserve the match semantics.
// Default options retain the original comma-separated selector encoding.
func newFTSMatchArg(names []string, options ftsMatchOptions) (*Constant, error) {
	var canonical []string
	for i, name := range names {
		if name == "" {
			continue
		}
		parser := ast.GetFullTextParserTypeByName(name)
		if parser == ast.FullTextParserTypeInvalid {
			return nil, fmt.Errorf("unknown full-text parser type %q", name)
		}
		if canonical == nil {
			canonical = make([]string, len(names))
		}
		canonical[i] = string(parser)
	}
	encoded := strings.Join(canonical, ",")
	if options != (ftsMatchOptions{}) {
		data, err := json.Marshal(options)
		if err != nil {
			return nil, err
		}
		encoded += "|" + string(data)
	}
	arg := NewStrConst(encoded)
	arg.SetRepertoire(ASCII)
	return arg, nil
}

func decodeFTSMatchArg(name string, expr Expression, fieldCount int) ([]string, ftsMatchOptions, bool) {
	var options ftsMatchOptions
	arg, ok := expr.(*Constant)
	if !ok || arg.DeferredExpr != nil || arg.ParamMarker != nil || arg.Value.Kind() != types.KindString {
		return nil, options, false
	}
	encoded, data, hasOptions := strings.Cut(arg.Value.GetString(), "|")
	if hasOptions {
		if json.Unmarshal([]byte(data), &options) != nil || options == (ftsMatchOptions{}) ||
			(name == ast.FTSMatchWord && options.Slop != 0) ||
			(name == ast.FTSMatchPhrase && options.FTSWordOptions != (FTSWordOptions{})) ||
			options.Distance < 0 || options.Distance > 2 ||
			(options.Operator != "" && options.Operator != "AND" && options.Operator != "OR") {
			return nil, options, false
		}
		// Reject unknown, duplicate or reordered keys in internal arguments.
		canonical, err := json.Marshal(options)
		if err != nil || string(canonical) != data {
			return nil, options, false
		}
	}
	if encoded == "" {
		return nil, options, true
	}
	names := strings.Split(encoded, ",")
	if len(names) != fieldCount {
		return nil, options, false
	}
	explicit := false
	for _, name := range names {
		if name == "" {
			continue
		}
		parser := ast.GetFullTextParserTypeByName(name)
		if parser == ast.FullTextParserTypeInvalid || string(parser) != name {
			return nil, options, false
		}
		explicit = true
	}
	return names, options, explicit
}

func normalizeFTSScoreMode(mode string) string {
	switch strings.ToLower(mode) {
	case "", FtsScoreModeInherit:
		return FtsScoreModeInherit
	case FtsScoreModeFilter:
		return FtsScoreModeFilter
	default:
		return strings.ToLower(mode)
	}
}

// IsFTSMatchFunction identifies explicit full-text index predicates.
func IsFTSMatchFunction(name string) bool {
	return name == ast.FTSMatchWord || name == ast.FTSMatchPhrase
}

// FullTextSearchFuncName returns the first full-text match function in the
// expressions, or an empty string if there is none.
func FullTextSearchFuncName(exprs ...Expression) string {
	for _, expr := range exprs {
		x, ok := expr.(*ScalarFunction)
		if !ok {
			continue
		}
		if IsFTSMatchFunction(x.FuncName.L) {
			return x.FuncName.L
		}
		if name := FullTextSearchFuncName(x.GetArgs()...); name != "" {
			return name
		}
	}
	return ""
}

// ContainsFullTextSearchFn reports whether expr contains a full-text match.
func ContainsFullTextSearchFn(expr Expression) bool {
	return FullTextSearchFuncName(expr) != ""
}

// InterpretFullTextSearchExpr try to interpret a FullText search expression.
// If interpret successfully, return a FTSInfo struct, otherwise return nil.
func InterpretFullTextSearchExpr(expr Expression) *FTSInfo {
	x, ok := expr.(*ScalarFunction)
	if !ok {
		return nil
	}

	if !IsFTSMatchFunction(x.FuncName.L) {
		return nil
	}

	args := x.GetArgs()
	if len(args) < 3 {
		return nil
	}
	argQuery := args[0]

	query, ok := argQuery.(*Constant)
	if !ok {
		return nil
	}
	queryText := query.Value.GetString()
	fieldCount := len(args) - 2
	names, options, ok := decodeFTSMatchArg(x.FuncName.L, args[len(args)-1], fieldCount)
	if !ok {
		return nil
	}
	columns := make([]*Column, 0, fieldCount)
	fields := make([]QueryField, 0, fieldCount)
	for i, arg := range args[1 : len(args)-1] {
		column, ok := arg.(*Column)
		if !ok {
			return nil
		}
		columns = append(columns, column)
		parserName := ""
		if names != nil {
			parserName = names[i]
		}
		fields = append(fields, QueryField{
			ColID:      column.ID,
			IndexField: parserName,
		})
	}

	return &FTSInfo{
		Query:    queryText,
		Column:   columns[0],
		FuncName: x.FuncName.L,
		Columns:  columns,
		Clause: &QueryClause{
			Version:     FTSQueryClauseVersion,
			ScoreMode:   FtsScoreModeInherit,
			Query:       queryText,
			Fields:      fields,
			WordOptions: options.FTSWordOptions,
			Slop:        options.Slop,
		},
	}
}

// QueryField binds a column with specified parser type.
type QueryField struct {
	ColID int64 `json:"col_id"`
	// the parse_type of this column.
	IndexField string `json:"index_field"`
}

// QueryClause is the JSON query tree embedded in a full-text match expression.
type QueryClause struct {
	// query format version, current ver is 1.
	Version uint `json:"version"`
	// inherit or filter
	ScoreMode string `json:"score_mode"`
	// The query content is not necessarily a string; its type should be
	// compatible with the target column type.
	Query any `json:"query"`
	// The query fields.
	Fields      []QueryField   `json:"fields"`
	WordOptions FTSWordOptions `json:"word_options,omitzero"`
	Slop        uint32         `json:"slop,omitempty"`
}

func fullTextParserNameEqual(left, right string) bool {
	if strings.EqualFold(left, right) {
		return true
	}
	leftType := ast.GetFullTextParserTypeByName(left)
	return leftType != ast.FullTextParserTypeInvalid && leftType == ast.GetFullTextParserTypeByName(right)
}

// FTSQueryExpressionToPB converts an FTS query tree to TiPB. Every nested
// match node stores its resolved QueryClause as JSON in its Val field.
func FTSQueryExpressionToPB(
	ctx EvalContext,
	client kv.Client,
	expr Expression,
	clauses map[*ScalarFunction]*QueryClause,
) (tipb.Expr, error) {
	pbExpr := NewPBConverter(client, ctx).ExprToPB(expr)
	if pbExpr == nil {
		return tipb.Expr{}, fmt.Errorf("full-text query expression cannot be pushed down")
	}
	if err := attachFTSQueryClauses(expr, pbExpr, clauses); err != nil {
		return tipb.Expr{}, err
	}
	normalizeFTSMatchExprPB(pbExpr)
	if len(pbExpr.Val) == 0 {
		encoded, err := json.Marshal(struct {
			Version uint `json:"version"`
		}{Version: FTSQueryClauseVersion})
		if err != nil {
			return tipb.Expr{}, fmt.Errorf("encode full-text root metadata: %w", err)
		}
		pbExpr.Val = encoded
	}
	return *pbExpr, nil
}

func normalizeFTSMatchExprPB(expr *tipb.Expr) {
	if expr == nil {
		return
	}
	for i, child := range expr.Children {
		normalizeFTSMatchExprPB(child)
		if isFTSTruthWrapper(child) {
			expr.Children[i] = child.Children[0]
		}
	}
}

func isFTSTruthWrapper(expr *tipb.Expr) bool {
	if expr == nil || len(expr.Children) != 1 {
		return false
	}
	switch expr.Sig {
	case tipb.ScalarFuncSig_IntIsTrueWithNull,
		tipb.ScalarFuncSig_RealIsTrueWithNull,
		tipb.ScalarFuncSig_DecimalIsTrueWithNull,
		tipb.ScalarFuncSig_VectorFloat32IsTrueWithNull:
		return true
	default:
		return false
	}
}

func attachFTSQueryClauses(
	expr Expression,
	pbExpr *tipb.Expr,
	clauses map[*ScalarFunction]*QueryClause,
) error {
	scalar, ok := expr.(*ScalarFunction)
	if !ok {
		return nil
	}
	args := scalar.GetArgs()
	if len(args) != len(pbExpr.Children) {
		return fmt.Errorf(
			"full-text query expression child count mismatch for %s: expression has %d, protobuf has %d",
			scalar.FuncName.L, len(args), len(pbExpr.Children),
		)
	}
	if IsFTSMatchFunction(scalar.FuncName.L) {
		clause := clauses[scalar]
		if clause == nil {
			return fmt.Errorf("missing index binding for %s query expression", scalar.FuncName.L)
		}
		encoded, err := json.Marshal(clause)
		if err != nil {
			return fmt.Errorf("encode full-text query clause: %w", err)
		}
		if len(args) < 3 || len(clause.Fields) != len(args)-2 {
			return fmt.Errorf("full-text query field count does not match its index binding")
		}
		// TiFlash reads the resolved analyzers from Val. Its children contain
		// only the query and field columns, in their original order.
		pbExpr.Val = encoded
		pbExpr.Children = pbExpr.Children[:len(args)-1]
		return nil
	}
	for i, arg := range args {
		if err := attachFTSQueryClauses(arg, pbExpr.Children[i], clauses); err != nil {
			return err
		}
	}
	return nil
}

// DecodeFTSQueryClause decodes a query clause from an FTS match expression.
func DecodeFTSQueryClause(expr tipb.Expr) (QueryClause, error) {
	var clause QueryClause
	decoder := json.NewDecoder(bytes.NewReader(expr.Val))
	decoder.UseNumber()
	if err := decoder.Decode(&clause); err != nil {
		return QueryClause{}, fmt.Errorf("decode full-text query clause: %w", err)
	}
	return clause, nil
}

// FTSQueryPBMatchesScoringExpr reports whether candidate is the sole scoring
// expression in root. Logical-AND nodes are traversed recursively so nested
// CNF branches can contain the scoring expression. Only generated SQL filters
// may be its siblings. An explicit second match requires FTS_SCORE().
func FTSQueryPBMatchesScoringExpr(root *tipb.Expr, candidate tipb.Expr) bool {
	matchCount, ok := matchFTSQueryPBAndMarkFilters(root, &candidate)
	return ok && matchCount == 1
}

func matchFTSQueryPBAndMarkFilters(root, candidate *tipb.Expr) (int, bool) {
	if root == nil {
		return 0, false
	}
	if ftsQueryPBEqual(root, candidate) {
		return 1, true
	}
	if root.Sig != tipb.ScalarFuncSig_LogicalAnd {
		return 0, true
	}
	count := 0
	for _, child := range root.Children {
		childCount, ok := matchFTSQueryPBAndMarkFilters(child, candidate)
		if !ok {
			return 0, false
		}
		if childCount == 0 && !markFTSQueryPBFilter(child) {
			return 0, false
		}
		count += childCount
	}
	return count, true
}

func isFTSMatchSig(sig tipb.ScalarFuncSig) bool {
	return sig == tipb.ScalarFuncSig_FTSMatchWord || sig == tipb.ScalarFuncSig_FTSMatchPhrase
}

// Check the leaves even below OR and NOT. A prohibited match is still an
// explicit part of a compound query, although it contributes no score.
func ftsQueryPBFilterOnly(expr *tipb.Expr) bool {
	if expr == nil {
		return false
	}
	if isFTSMatchSig(expr.Sig) {
		clause, err := DecodeFTSQueryClause(*expr)
		return err == nil && clause.ScoreMode == FtsScoreModeFilter
	}
	for _, child := range expr.Children {
		if !ftsQueryPBFilterOnly(child) {
			return false
		}
	}
	return true
}

func markFTSQueryPBFilter(expr *tipb.Expr) bool {
	// AND children have already been checked recursively by the matcher.
	if expr.Sig != tipb.ScalarFuncSig_LogicalAnd && !ftsQueryPBFilterOnly(expr) {
		return false
	}
	if isFTSMatchSig(expr.Sig) {
		return true
	}
	encoded, err := json.Marshal(struct {
		Version   uint   `json:"version"`
		ScoreMode string `json:"score_mode"`
	}{
		Version:   FTSQueryClauseVersion,
		ScoreMode: FtsScoreModeFilter,
	})
	if err != nil {
		return false
	}
	expr.Val = encoded
	return true
}

func ftsQueryPBEqual(left, right *tipb.Expr) bool {
	if left == nil || right == nil || left.Sig != right.Sig {
		return false
	}
	if isFTSMatchSig(left.Sig) {
		leftClause, leftErr := DecodeFTSQueryClause(*left)
		rightClause, rightErr := DecodeFTSQueryClause(*right)
		return leftErr == nil && rightErr == nil && ftsQueryClauseEqual(leftClause, rightClause)
	}
	if len(left.Children) != len(right.Children) {
		return false
	}
	for i := range left.Children {
		if !ftsQueryPBEqual(left.Children[i], right.Children[i]) {
			return false
		}
	}
	return true
}

func ftsQueryClauseEqual(left, right QueryClause) bool {
	if left.Version != right.Version || left.WordOptions != right.WordOptions || left.Slop != right.Slop ||
		normalizeFTSScoreMode(left.ScoreMode) != normalizeFTSScoreMode(right.ScoreMode) ||
		len(left.Fields) != len(right.Fields) {
		return false
	}
	leftQuery, leftErr := json.Marshal(left.Query)
	rightQuery, rightErr := json.Marshal(right.Query)
	if leftErr != nil || rightErr != nil || !bytes.Equal(leftQuery, rightQuery) {
		return false
	}
	for i := range left.Fields {
		if left.Fields[i].ColID != right.Fields[i].ColID ||
			!fullTextParserNameEqual(left.Fields[i].IndexField, right.Fields[i].IndexField) {
			return false
		}
	}
	return true
}
