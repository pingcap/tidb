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

package fulltext

import (
	"fmt"
	"math"
	"strings"

	"github.com/pingcap/tidb/pkg/expression/matchagainst"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/util/collate"
)

// Query is an executable no-score boolean fulltext query.
type Query struct {
	root            queryNode
	matchesNothing  bool
	collator        collate.Collator
	selectivityTerm string
	// gramPhrases is set when the query's phrases are runs of NGRAM grams,
	// whose tokens appear together, rather than runs of words.
	gramPhrases bool
}

// CompileBooleanQuery parses and normalizes a BOOLEAN MODE query for local
// no-score MATCH ... AGAINST evaluation.
func CompileBooleanQuery(search string, config AnalyzerConfig) (*Query, error) {
	group, err := ParseBooleanQuery(search, config.ParserType)
	if err != nil {
		return nil, err
	}
	return CompileParsedBooleanQuery(group, config)
}

// CompileParsedBooleanQuery normalizes a parsed query without mutating its AST.
// Planning may reuse that AST for the TiFlash payload, independently of Tipb.
func CompileParsedBooleanQuery(group *matchagainst.BooleanGroup, config AnalyzerConfig) (*Query, error) {
	analyzer, err := getQueryAnalyzer(config)
	if err != nil {
		return nil, err
	}

	root, err := normalizeBooleanGroup(group, config, analyzer)
	if err != nil {
		return nil, err
	}
	query := &Query{
		root:           root,
		matchesNothing: queryNodeMatchesNothing(root),
		collator:       parserInfoFromConfig(config).collator,
		gramPhrases:    config.ParserType == model.FullTextParserTypeNgramV1,
	}
	if config.ParserType == model.FullTextParserTypeStandardV1 && !query.matchesNothing {
		query.selectivityTerm, _ = singlePositiveTerm(root)
	}
	return query, nil
}

// Match returns whether the document matches the no-score query.
func (q *Query) Match(doc *Document) bool {
	if q == nil || q.root == nil {
		return false
	}
	return q.root.match(doc, q.collator)
}

// MatchesNothing reports whether normalization proved that no document can
// match, for example because a required term was removed by the analyzer.
func (q *Query) MatchesNothing() bool {
	return q == nil || q.matchesNothing
}

// SelectivityTerm returns the analyzed token when a STANDARD query can be
// approximated by one string-match predicate for cardinality estimation.
func (q *Query) SelectivityTerm() (string, bool) {
	if q == nil || q.selectivityTerm == "" {
		return "", false
	}
	return q.selectivityTerm, true
}

// UsesPrefixPostings reports whether evaluating the query against an index
// reads the postings of every term with some prefix, rather than the postings
// of exact terms only. A reader that narrows exact-term postings to a range of
// handles cannot narrow a prefix's postings the same way, so such a query
// still needs the narrowing predicate re-checked on the rows it yields.
func (q *Query) UsesPrefixPostings() bool {
	if q == nil || q.matchesNothing {
		return false
	}
	return queryNodeUsesPrefix(q.root)
}

// PostingRead is one posting list that evaluating the query against an index
// reads in full: the postings of an exact term, or of every term with a
// prefix.
type PostingRead struct {
	Term   string
	Prefix bool
}

// PostingReads returns the posting lists OpenPostings reads, which is what
// evaluating the query against an index costs: every list is read from start
// to end, whatever the size of the result. A term read twice in one phrase
// is read once.
func (q *Query) PostingReads() []PostingRead {
	if q == nil || q.matchesNothing {
		return nil
	}
	return appendPostingReads(nil, q.root)
}

// appendPostingReads mirrors openPostingStream: a group reads its required
// children, or its optional ones when it has none required, and the
// prohibited children it can subtract (see subtractable). A verified phrase reads the postings of its indexed
// tokens; the words the index omits are checked on the row afterwards.
func appendPostingReads(reads []PostingRead, node queryNode) []PostingRead {
	switch n := node.(type) {
	case termNode:
		return append(reads, PostingRead{Term: n.token})
	case prefixNode:
		return append(reads, PostingRead{Term: n.prefix, Prefix: true})
	case phraseNode:
		seen := make(map[string]struct{}, len(n.tokens))
		for _, token := range n.tokens {
			if _, ok := seen[token]; ok {
				continue
			}
			seen[token] = struct{}{}
			reads = append(reads, PostingRead{Term: token})
		}
		return reads
	case verifiedPhraseNode:
		return appendPostingReads(reads, n.anchor)
	case groupNode:
		positive := n.must
		if len(positive) == 0 {
			positive = n.should
		}
		if len(positive) == 0 {
			return reads
		}
		for _, child := range positive {
			reads = appendPostingReads(reads, child)
		}
		for _, child := range subtractable(n.mustNot) {
			reads = appendPostingReads(reads, child)
		}
		return reads
	}
	return reads
}

// DocumentMatchCostPerByte is what evaluating a query against one document costs
// per byte of the document, as a multiple of the CPU factor, so that analyzing
// documents in TiDB weighs against a TiKV scan as it does in practice. Measured
// on 10M rows of ~28-byte documents (NGRAM and STANDARD alike): a root MATCH took
// about 4.6x the time of the scan feeding it, which at the cost model's scan
// factors is about 0.11 per byte on top of the filter's own CPU cost.
const DocumentMatchCostPerByte = 0.125

func queryNodeUsesPrefix(node queryNode) bool {
	switch n := node.(type) {
	case prefixNode:
		return true
	case verifiedPhraseNode:
		return queryNodeUsesPrefix(n.anchor)
	case groupNode:
		// The lists read are the ones appendPostingReads names: with a
		// required child, the optional ones only rank and are never read.
		positive := n.must
		if len(positive) == 0 {
			positive = n.should
		}
		if len(positive) == 0 {
			return false
		}
		for _, children := range [][]queryNode{positive, n.mustNot} {
			for _, child := range children {
				if queryNodeUsesPrefix(child) {
					return true
				}
			}
		}
	}
	return false
}

func singlePositiveTerm(node queryNode) (string, bool) {
	group, ok := node.(groupNode)
	if !ok || len(group.mustNot) > 0 {
		return "", false
	}
	var child queryNode
	switch {
	case len(group.must) == 1:
		child = group.must[0]
	case len(group.must) == 0 && len(group.should) == 1:
		child = group.should[0]
	default:
		return "", false
	}
	term, ok := child.(termNode)
	if !ok {
		return "", false
	}
	return term.token, true
}

// ParseBooleanQuery selects the Boolean grammar for the configured parser.
func ParseBooleanQuery(search string, parserType model.FullTextParserType) (*matchagainst.BooleanGroup, error) {
	switch parserType {
	case model.FullTextParserTypeStandardV1:
		return matchagainst.ParseStandardBooleanMode(search)
	case model.FullTextParserTypeNgramV1:
		return matchagainst.ParseNgramBooleanMode(search)
	default:
		return nil, fmt.Errorf("unsupported fulltext parser type: %s", parserType)
	}
}

type queryNode interface {
	match(doc *Document, collator collate.Collator) bool
}

type neverNode struct{}

func (neverNode) match(*Document, collate.Collator) bool {
	return false
}

type termNode struct {
	token string
}

func (n termNode) match(doc *Document, collator collate.Collator) bool {
	return doc.hasToken(n.token, collator)
}

type prefixNode struct {
	prefix  string
	pattern collate.WildcardPattern
	// keyRangeExact is set when the terms an index reads for the prefix,
	// those whose sort key starts with the prefix's, are exactly the tokens
	// pattern matches. See prefixKeyRangeExact.
	keyRangeExact bool
}

func (n prefixNode) match(doc *Document, _ collate.Collator) bool {
	return doc.hasTokenPrefix(n.prefix, n.pattern)
}

func newPrefixNode(prefix string, collator collate.Collator, collation string) prefixNode {
	node := prefixNode{prefix: prefix, keyRangeExact: prefixKeyRangeExact(collation)}
	if collator == nil {
		return node
	}
	// Pattern.DoMatch only reads the compiled pattern. The query is immutable
	// and may be shared by evaluator workers; never Compile it during Match.
	node.pattern = collator.Pattern()
	escaped := make([]byte, 0, len(prefix)+1)
	for i := range len(prefix) {
		switch prefix[i] {
		case '\\', '%', '_':
			escaped = append(escaped, '\\')
		}
		escaped = append(escaped, prefix[i])
	}
	escaped = append(escaped, '%')
	node.pattern.Compile(string(escaped), '\\')
	return node
}

// prefixKeyRangeExact reports whether, under collation, a token's sort key
// starts with a prefix's sort key only when the collation's LIKE 'prefix%'
// matches the token. An index that stores terms as sort keys reads a prefix
// as that range of keys. Every collation puts the tokens the pattern matches
// inside the range, but only the collations listed here keep every other
// token out: they weigh each character on its own and give none an empty
// weight. Elsewhere a character can weigh like several (under the UCA
// collations 'ß' weighs as "ss"), weigh nothing, or share its weight with
// characters the pattern tells apart (gbk_bin, for characters outside GBK),
// and the range then holds tokens the pattern does not match. A collation
// not listed is taken to be inexact. Without a collation the terms are the
// tokens' bytes, and a byte prefix is exact.
func prefixKeyRangeExact(collation string) bool {
	switch collation {
	case "",
		"binary",
		"ascii_bin",
		"latin1_bin",
		"utf8_bin",
		"utf8mb4_bin",
		"utf8mb4_0900_bin",
		"utf8_general_ci",
		"utf8mb4_general_ci":
		return true
	}
	return false
}

type phraseNode struct {
	tokens  []string
	offsets []int
	failure []int
}

// verifiedPhraseNode mirrors InnoDB's candidate lookup followed by verification
// against the document, including words omitted from its fulltext index.
type verifiedPhraseNode struct {
	anchor   queryNode
	phrase   queryNode
	analyzer Analyzer
}

func (n verifiedPhraseNode) match(doc *Document, collator collate.Collator) bool {
	if !n.anchor.match(doc, collator) {
		return false
	}
	for _, column := range doc.Columns {
		raw, err := BuildDocument([]ColumnInput{{Text: column.SourceText}}, n.analyzer)
		if err == nil && n.phrase.match(raw, collator) {
			return true
		}
	}
	return false
}

func (n phraseNode) match(doc *Document, collator collate.Collator) bool {
	if doc == nil || len(n.tokens) == 0 || len(n.tokens) != len(n.offsets) {
		return false
	}
	for _, col := range doc.Columns {
		if n.isDense() {
			if n.matchDense(col, collator) {
				return true
			}
			continue
		}

		// Sparse offsets arise when the analyzer removes phrase terms. Start
		// from the rarest document token so a missing or selective term ends the
		// intersection before repeated common-token lists are scanned.
		anchor := -1
		for i, token := range n.tokens {
			positions := col.positionsFor(token, collator)
			if len(positions) == 0 {
				anchor = -1
				break
			}
			if anchor < 0 || len(positions) < len(col.positionsFor(n.tokens[anchor], collator)) {
				anchor = i
			}
		}
		if anchor < 0 {
			continue
		}
		anchorPositions := col.positionsFor(n.tokens[anchor], collator)
		candidates := make([]int, len(anchorPositions))
		for i, position := range anchorPositions {
			candidates[i] = position - n.offsets[anchor]
		}
		for i := range n.tokens {
			if i == anchor || len(candidates) == 0 {
				continue
			}
			candidates = intersectPhraseStarts(candidates, col.positionsFor(n.tokens[i], collator), n.offsets[i])
		}
		if len(candidates) > 0 {
			return true
		}
	}
	return false
}

func (n phraseNode) isDense() bool {
	if len(n.tokens) == 0 || len(n.tokens) != len(n.offsets) {
		return false
	}
	for i, offset := range n.offsets {
		if offset != i {
			return false
		}
	}
	return true
}

func (n phraseNode) matchDense(col ColumnDocument, collator collate.Collator) bool {
	if len(col.Tokens) < len(n.tokens) {
		return false
	}
	failure := n.failure
	if len(failure) != len(n.tokens) {
		if collator != nil {
			failure = buildPhraseFailureWithCollator(n.tokens, collator)
		} else {
			failure = buildPhraseFailure(n.tokens)
		}
	}
	matched := 0
	previousPosition := -1
	for _, token := range col.Tokens {
		if previousPosition >= 0 && token.Position != previousPosition+1 {
			matched = 0
		}
		previousPosition = token.Position
		for matched > 0 && !tokensEqual(token.Text, n.tokens[matched], collator) {
			matched = failure[matched-1]
		}
		if tokensEqual(token.Text, n.tokens[matched], collator) {
			matched++
			if matched == len(n.tokens) {
				return true
			}
		}
	}
	return false
}

func tokensEqual(lhs, rhs string, collator collate.Collator) bool {
	if collator == nil {
		return lhs == rhs
	}
	return collator.Compare(lhs, rhs) == 0
}

func buildPhraseFailureWithCollator(tokens []string, collator collate.Collator) []int {
	failure := make([]int, len(tokens))
	for i, matched := 1, 0; i < len(tokens); i++ {
		for matched > 0 && !tokensEqual(tokens[i], tokens[matched], collator) {
			matched = failure[matched-1]
		}
		if tokensEqual(tokens[i], tokens[matched], collator) {
			matched++
		}
		failure[i] = matched
	}
	return failure
}

func buildPhraseFailure(tokens []string) []int {
	failure := make([]int, len(tokens))
	for i, matched := 1, 0; i < len(tokens); i++ {
		for matched > 0 && tokens[i] != tokens[matched] {
			matched = failure[matched-1]
		}
		if tokens[i] == tokens[matched] {
			matched++
		}
		failure[i] = matched
	}
	return failure
}

func intersectPhraseStarts(starts, positions []int, offset int) []int {
	matched := starts[:0]
	for i, j := 0, 0; i < len(starts) && j < len(positions); {
		target := starts[i] + offset
		switch {
		case target < positions[j]:
			i++
		case target > positions[j]:
			j++
		default:
			matched = append(matched, starts[i])
			i++
			j++
		}
	}
	return matched
}

type groupNode struct {
	must    []queryNode
	should  []queryNode
	mustNot []queryNode
}

func queryNodeMatchesNothing(node queryNode) bool {
	switch n := node.(type) {
	case nil, neverNode:
		return true
	case termNode, prefixNode, phraseNode:
		return false
	case verifiedPhraseNode:
		return queryNodeMatchesNothing(n.anchor)
	case groupNode:
		for _, child := range n.must {
			if queryNodeMatchesNothing(child) {
				return true
			}
		}
		if len(n.must) > 0 {
			return false
		}
		if len(n.should) == 0 {
			return true
		}
		for _, child := range n.should {
			if !queryNodeMatchesNothing(child) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func (n groupNode) match(doc *Document, collator collate.Collator) bool {
	for _, child := range n.must {
		if !child.match(doc, collator) {
			return false
		}
	}
	for _, child := range n.mustNot {
		if child.match(doc, collator) {
			return false
		}
	}
	if len(n.must) > 0 {
		return true
	}
	for _, child := range n.should {
		if child.match(doc, collator) {
			return true
		}
	}
	return false
}

func normalizeBooleanGroup(group *matchagainst.BooleanGroup, config AnalyzerConfig, analyzer Analyzer) (queryNode, error) {
	if group == nil {
		return nil, fmt.Errorf("invalid nil BOOLEAN MODE query")
	}

	node := groupNode{}
	for _, clause := range group.Must {
		child, err := normalizeBooleanClause(clause, config, analyzer)
		if err != nil {
			return nil, err
		}
		if child == nil {
			child = neverNode{}
		}
		node.must = append(node.must, child)
	}
	for _, clause := range group.MustNot {
		child, err := normalizeBooleanClause(clause, config, analyzer)
		if err != nil {
			return nil, err
		}
		if child != nil {
			node.mustNot = append(node.mustNot, child)
		}
	}
	for _, clause := range group.Should {
		child, err := normalizeBooleanClause(clause, config, analyzer)
		if err != nil {
			return nil, err
		}
		if child != nil {
			node.should = append(node.should, child)
		}
	}
	return node, nil
}

func normalizeBooleanClause(clause matchagainst.BooleanClause, config AnalyzerConfig, analyzer Analyzer) (queryNode, error) {
	switch clause.Modifier {
	case matchagainst.BooleanModifierNone, matchagainst.BooleanModifierMust, matchagainst.BooleanModifierMustNot:
	default:
		return nil, fmt.Errorf("unsupported BOOLEAN MODE score modifier")
	}

	switch x := clause.Expr.(type) {
	case *matchagainst.BooleanTerm:
		return normalizeBooleanTerm(x, clause.Modifier, config, analyzer)
	case *matchagainst.BooleanPhrase:
		return normalizeBooleanPhrase(x, config, analyzer)
	case *matchagainst.BooleanGroup:
		return nil, fmt.Errorf("unsupported BOOLEAN MODE group expression")
	default:
		return nil, fmt.Errorf("unsupported BOOLEAN MODE expression: %T", clause.Expr)
	}
}

func normalizeBooleanTerm(
	term *matchagainst.BooleanTerm,
	modifier matchagainst.BooleanModifier,
	config AnalyzerConfig,
	analyzer Analyzer,
) (queryNode, error) {
	if term == nil || term.Ignored {
		return nil, nil
	}
	if term.Wildcard {
		return normalizePrefixTerm(term.Text(), modifier, config, analyzer)
	}

	tokens, err := analyzer.Analyze(term.Text())
	if err != nil {
		return nil, err
	}
	switch config.ParserType {
	case model.FullTextParserTypeStandardV1:
		switch len(tokens) {
		case 0:
			// Optional/excluded filtered terms can be omitted. The caller turns
			// a filtered required term into neverNode, matching MySQL InnoDB.
			return nil, nil
		case 1:
			return termNode{token: tokens[0].Text}, nil
		default:
			children := make([]queryNode, 0, len(tokens))
			for _, token := range tokens {
				children = append(children, termNode{token: token.Text})
			}
			return combineBooleanTermNodes(children, modifier), nil
		}
	case model.FullTextParserTypeNgramV1:
		return normalizeAnalyzedPhrase(term.Text(), tokens, config)
	default:
		return nil, fmt.Errorf("unsupported fulltext parser type: %s", config.ParserType)
	}
}

func normalizeBooleanPhrase(phrase *matchagainst.BooleanPhrase, config AnalyzerConfig, analyzer Analyzer) (queryNode, error) {
	if phrase == nil {
		return nil, nil
	}
	if phrase.Distance != nil {
		return nil, fmt.Errorf("unsupported BOOLEAN MODE phrase proximity")
	}
	tokens, err := analyzer.Analyze(phrase.Text())
	if err != nil {
		return nil, err
	}
	return normalizeAnalyzedPhrase(phrase.Text(), tokens, config)
}

func normalizeAnalyzedPhrase(text string, tokens []Token, config AnalyzerConfig) (queryNode, error) {
	var collator collate.Collator
	if config.Collation != "" {
		collator = collate.GetCollator(config.Collation)
	}
	anchor := buildPhraseNode(tokens, collator)
	if anchor == nil {
		return nil, nil
	}
	rawConfig := config
	rawConfig.InnodbFtEnableStopword = false
	rawConfig.InnodbFtMinTokenSize = 0
	rawConfig.InnodbFtMaxTokenSize = math.MaxInt
	rawQueryAnalyzer, err := getQueryAnalyzer(rawConfig)
	if err != nil {
		return nil, err
	}
	rawTokens, err := rawQueryAnalyzer.Analyze(text)
	if err != nil {
		return nil, err
	}
	// InnoDB drops leading filtered tokens from its original phrase vector,
	// but preserves all words after the first indexed token for verification.
	for len(rawTokens) > 0 && rawTokens[0].Position < tokens[0].Position {
		rawTokens = rawTokens[1:]
	}
	if len(rawTokens) == len(tokens) {
		return anchor, nil
	}
	rawDocumentAnalyzer, err := GetAnalyzer(rawConfig)
	if err != nil {
		return nil, err
	}
	return verifiedPhraseNode{anchor: anchor, phrase: buildPhraseNode(rawTokens, collator), analyzer: rawDocumentAnalyzer}, nil
}

func normalizePrefixTerm(
	text string,
	modifier matchagainst.BooleanModifier,
	config AnalyzerConfig,
	analyzer Analyzer,
) (queryNode, error) {
	sourceTokens := PreserveUnderscoreTokenize(text)
	if len(sourceTokens) == 0 {
		return nil, nil
	}

	parserInfo := parserInfoFromConfig(config)
	switch config.ParserType {
	case model.FullTextParserTypeStandardV1:
		children := make([]queryNode, 0, len(sourceTokens))
		for _, sourceToken := range sourceTokens[:len(sourceTokens)-1] {
			tokens, err := analyzer.Analyze(sourceToken.Text)
			if err != nil {
				return nil, err
			}
			for _, token := range tokens {
				children = append(children, termNode{token: token.Text})
			}
		}

		// MySQL applies '*' to only the last word of a split term. The
		// wildcard also keeps that word when it is shorter than the normal
		// minimum token size or is a stopword.
		tail := sourceTokens[len(sourceTokens)-1]
		if charLen(tail.Text) <= parserInfo.innodbFtMaxTokenSize {
			prefix := tail.Text
			if parserInfo.collator == nil {
				prefix = strings.ToLower(prefix)
			}
			children = append(children, newPrefixNode(prefix, parserInfo.collator, config.Collation))
		}
		return combineBooleanTermNodes(children, modifier), nil
	case model.FullTextParserTypeNgramV1:
		if len(sourceTokens) != 1 {
			return nil, nil
		}
		if charLen(sourceTokens[0].Text) < parserInfo.ngramTokenSize {
			prefix := sourceTokens[0].Text
			if parserInfo.collator == nil {
				prefix = strings.ToLower(prefix)
			}
			return newPrefixNode(prefix, parserInfo.collator, config.Collation), nil
		}
		tokens, err := analyzer.Analyze(text)
		if err != nil {
			return nil, err
		}
		return normalizeAnalyzedPhrase(text, tokens, config)
	default:
		return nil, fmt.Errorf("unsupported fulltext parser type: %s", config.ParserType)
	}
}

func combineBooleanTermNodes(children []queryNode, modifier matchagainst.BooleanModifier) queryNode {
	switch len(children) {
	case 0:
		return nil
	case 1:
		return children[0]
	}
	if modifier == matchagainst.BooleanModifierMust {
		return groupNode{must: children}
	}
	return groupNode{should: children}
}

func buildPhraseNode(tokens []Token, collator collate.Collator) queryNode {
	if len(tokens) == 0 {
		return nil
	}
	if len(tokens) == 1 {
		return termNode{token: tokens[0].Text}
	}

	firstPosition := tokens[0].Position
	node := phraseNode{
		tokens:  make([]string, 0, len(tokens)),
		offsets: make([]int, 0, len(tokens)),
	}
	for _, token := range tokens {
		node.tokens = append(node.tokens, token.Text)
		node.offsets = append(node.offsets, token.Position-firstPosition)
	}
	if node.isDense() {
		if collator != nil {
			node.failure = buildPhraseFailureWithCollator(node.tokens, collator)
		} else {
			node.failure = buildPhraseFailure(node.tokens)
		}
	}
	return node
}
