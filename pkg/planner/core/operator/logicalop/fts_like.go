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
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/fulltext"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/stringutil"
)

// rebuildFTSLike can consume a complete, delimiter-terminated path prefix
// exactly. An ancestor or an ngram lookup always needs the original SQL check.
func (bindings ftsIndexBindings) rebuildFTSLike(
	ctx expression.BuildContext,
	condition *expression.ScalarFunction,
	table *model.TableInfo,
	index *model.IndexInfo,
	allowPrefilter bool,
) (rebuilt expression.Expression, exact bool) {
	if len(condition.GetArgs()) != 3 {
		return nil, false
	}
	column, ok1 := condition.GetArgs()[0].(*expression.Column)
	pattern, ok2 := condition.GetArgs()[1].(*expression.Constant)
	escape, ok3 := condition.GetArgs()[2].(*expression.Constant)
	if !ok1 || !ok2 || !ok3 {
		return nil, false
	}
	// Only the exact path rewrite supports a bound parameter. The source
	// marker stays intact and is materialized afresh for each execution.
	if pattern.ParamMarker != nil {
		allowPrefilter = false
		var ok bool
		pattern, ok = materializeFTSConstant(pattern)
		if !ok {
			return nil, false
		}
	}
	patternText, escapeByte, ok := staticFTSLikePattern(pattern, escape)
	if !ok {
		return nil, false
	}
	_, collation := condition.CharsetAndCollation()
	caseInsensitive := condition.FuncName.L == ast.Ilike || collate.IsCICollation(collation)
	if !caseInsensitive {
		if field, found := findFTSIndexField(table, index, column.ID, ast.FullTextParserTypePathHierarchyV1); found {
			delimiter := ast.DefaultFullTextPathHierarchyDelimiter
			if option := field.IndexFieldOption.PathHierarchy; option != nil && option.Delimiter != "" {
				delimiter = option.Delimiter
			}
			if literal, ok := fulltext.PathHierarchyLikeLiteral(patternText, escapeByte); ok && strings.HasSuffix(literal, delimiter) {
				return bindings.rebuildFTSIndexMatch(ctx, column, literal, literal, field)
			}
			if allowPrefilter {
				if literal, ok := fulltext.PathHierarchyLikePrefilterLiteral(patternText, escapeByte, delimiter); ok {
					match, _ := bindings.rebuildFTSIndexMatch(ctx, column, literal, literal, field)
					return match, false
				}
			}
		}
	}
	if !allowPrefilter {
		return nil, false
	}
	if condition.FuncName.L == ast.Ilike {
		// ILIKE lowercases ASCII before compiling its wildcard pattern. Mirror
		// that transformation so alphabetic escape characters keep their exact
		// ILIKE meaning before mandatory literals are extracted.
		patternBytes := []byte(patternText)
		if stringutil.IsUpperASCII(escapeByte) || stringutil.IsLowerASCII(escapeByte) {
			escapeByte = stringutil.LowerOneStringExcludeEscapeChar(patternBytes, escapeByte)
		} else {
			stringutil.LowerOneString(patternBytes)
		}
		patternText = string(patternBytes)
	}

	match := bindings.ngramPrefilter(ctx, table, index, column, patternText, escapeByte, caseInsensitive)
	return match, false
}

func (bindings ftsIndexBindings) ngramPrefilter(
	ctx expression.BuildContext, table *model.TableInfo, index *model.IndexInfo, column *expression.Column,
	patternText string, escapeByte byte, caseInsensitive bool,
) expression.Expression {
	field, found := findFTSIndexField(table, index, column.ID, ast.FullTextParserTypeNgramV1)
	if !found {
		return nil
	}
	option := field.IndexFieldOption.Ngram
	minGram := ast.DefaultFullTextNgramMinGram
	granularity := ast.DefaultFullTextNgramGranularity
	lowerCase := ast.DefaultFullTextNgramLowerCase
	if option != nil {
		minGram = option.MinGram
		granularity = option.Granularity
		lowerCase = option.LowerCase
	}
	if caseInsensitive && !lowerCase {
		return nil
	}
	literals, ok := fulltext.LikeMandatoryLiterals(patternText, escapeByte)
	if !ok {
		return nil
	}
	candidates, ok := selectNgramPrefilterLiterals(literals, minGram, granularity)
	if !ok {
		return nil
	}
	if granularity == ast.FullTextNgramGranularityWord {
		query := strings.Join(candidates, " ")
		match, _ := bindings.rebuildFTSIndexMatch(ctx, column, query, query, field)
		return match
	}
	matches := make([]expression.Expression, 0, len(candidates))
	for _, candidate := range candidates {
		match, ok := bindings.rebuildFTSIndexMatch(ctx, column, candidate, candidate, field)
		if !ok {
			return nil
		}
		matches = append(matches, match)
	}
	return expression.ComposeCNFCondition(ctx, matches...)
}

// staticFTSLikePattern accepts only non-NULL constants whose values are fixed
// during planning. It also restricts the escape expression to the one-byte
// range expected by TiDB's LIKE pattern compiler.
func staticFTSLikePattern(pattern, escape *expression.Constant) (string, byte, bool) {
	if !isStaticNonNullFTSConstant(pattern) || pattern.RetType == nil || !pattern.RetType.EvalType().IsStringKind() ||
		!isStaticNonNullFTSConstant(escape) || escape.RetType == nil || escape.RetType.EvalType() != types.ETInt {
		return "", 0, false
	}
	escapeValue, err := escape.Value.ToInt64(types.StrictContext)
	if err != nil || escapeValue < 0 || escapeValue > 255 {
		return "", 0, false
	}
	return pattern.Value.GetString(), byte(escapeValue), true
}

// selectNgramPrefilterLiterals converts mandatory LIKE literal runs into terms
// compatible with the index granularity. Character ngrams keep each run
// intact; word ngrams split runs into Unicode letter-or-number sequences. It
// drops terms shorter than minGram and duplicates because every returned term
// is required by the generated prefilter.
func selectNgramPrefilterLiterals(
	literals []string,
	minGram uint64,
	granularity ast.FullTextNgramGranularity,
) ([]string, bool) {
	if minGram == 0 {
		return nil, false
	}
	candidates := make([]string, 0, len(literals))
	seen := make(map[string]struct{}, len(literals))
	consider := func(candidate string) {
		if utf8.RuneCountInString(candidate) < int(minGram) {
			return
		}
		if _, exists := seen[candidate]; exists {
			return
		}
		seen[candidate] = struct{}{}
		candidates = append(candidates, candidate)
	}
	for _, literal := range literals {
		switch granularity {
		case ast.FullTextNgramGranularityChar:
			consider(literal)
		case ast.FullTextNgramGranularityWord:
			var word strings.Builder
			flushWord := func() {
				consider(word.String())
				word.Reset()
			}
			for _, r := range literal {
				if unicode.IsLetter(r) || unicode.IsNumber(r) {
					word.WriteRune(r)
					continue
				}
				flushWord()
			}
			flushWord()
		default:
			return nil, false
		}
	}
	return candidates, len(candidates) > 0
}
