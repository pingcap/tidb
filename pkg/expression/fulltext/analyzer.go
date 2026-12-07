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
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/pingcap/tidb/pkg/expression/matchagainst"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util/collate"
)

// Token is the analyzed fulltext token.
type Token struct {
	Text string
	// Position is the token-stream ordinal, not a byte or rune offset.
	Position int
}

// AnalyzerConfig is the fulltext analyzer configuration used for local
// MATCH ... AGAINST evaluation.
type AnalyzerConfig struct {
	ParserType model.FullTextParserType
	// Collation is the collation of the MATCH column and is used when matching
	// query tokens to document tokens.
	Collation string
	// StopwordCollation is collation_server, which MySQL uses for stopword
	// lookups. It is deliberately independent of the MATCH column collation.
	StopwordCollation      string
	InnodbFtMinTokenSize   int
	InnodbFtMaxTokenSize   int
	InnodbFtEnableStopword bool
	Stopwords              []string
	NgramTokenSize         int
}

// Equal reports whether two analyzer configurations analyze and match text
// the same way. The collations are part of that: the MATCH column's collation
// decides which tokens are equal, and collation_server which tokens are
// stopwords. Stopword order does not affect analysis; DDL stores it sorted,
// so an order-sensitive comparison also catches malformed or non-canonical
// metadata.
func (c AnalyzerConfig) Equal(other AnalyzerConfig) bool {
	return c.ParserType == other.ParserType &&
		c.Collation == other.Collation &&
		c.StopwordCollation == other.StopwordCollation &&
		c.InnodbFtMinTokenSize == other.InnodbFtMinTokenSize &&
		c.InnodbFtMaxTokenSize == other.InnodbFtMaxTokenSize &&
		c.InnodbFtEnableStopword == other.InnodbFtEnableStopword &&
		c.NgramTokenSize == other.NgramTokenSize &&
		slices.Equal(c.Stopwords, other.Stopwords)
}

// Analyzer analyzes text into fulltext tokens.
type Analyzer interface {
	Analyze(text string) ([]Token, error)
}

type analyzerFunc func(text string) ([]Token, error)

func (f analyzerFunc) Analyze(text string) ([]Token, error) {
	return f(text)
}

type ngramAnalysisMode uint8

const (
	ngramDocument ngramAnalysisMode = iota
	ngramQuery
)

// GetAnalyzer returns the analyzer for the selected fulltext parser type.
func GetAnalyzer(config AnalyzerConfig) (Analyzer, error) {
	return getAnalyzer(config, ngramDocument)
}

func getQueryAnalyzer(config AnalyzerConfig) (Analyzer, error) {
	return getAnalyzer(config, ngramQuery)
}

func getAnalyzer(config AnalyzerConfig, ngramMode ngramAnalysisMode) (Analyzer, error) {
	parserInfo := parserInfoFromConfig(config)
	switch config.ParserType {
	case model.FullTextParserTypeStandardV1:
		return analyzerFunc(func(text string) ([]Token, error) {
			return analyzeStandardV1(text, parserInfo), nil
		}), nil
	case model.FullTextParserTypeNgramV1:
		return analyzerFunc(func(text string) ([]Token, error) {
			return analyzeNgramV1(text, parserInfo, ngramMode), nil
		}), nil
	default:
		return nil, fmt.Errorf("unsupported fulltext parser type: %s", config.ParserType)
	}
}

// AnalyzerConfigFromSessionContext builds an AnalyzerConfig from the current
// session/global sysvars for row-wise Local MATCH. The parser type is supplied
// by the caller; this does not read analyzer settings or data from an index.
func AnalyzerConfigFromSessionContext(sctx sessionctx.Context, parserType model.FullTextParserType) (AnalyzerConfig, error) {
	if sctx == nil || sctx.GetSessionVars() == nil {
		return AnalyzerConfig{}, fmt.Errorf("missing session context for fulltext analyzer")
	}
	return AnalyzerConfigFromSessionVars(sctx.GetSessionVars(), parserType)
}

// TiKVFullTextAnalyzerFromSessionVars snapshots the analyzer settings a FULLTEXT
// index built in TiKV is created with. The parser type and the column's
// collation are left unset; they come from the index definition.
func TiKVFullTextAnalyzerFromSessionVars(sessVars *variable.SessionVars) (model.TiKVFullTextIndexInfo, error) {
	config, err := AnalyzerConfigFromSessionVars(sessVars, model.FullTextParserTypeInvalid)
	if err != nil {
		return model.TiKVFullTextIndexInfo{}, err
	}
	return model.TiKVFullTextIndexInfo{
		MinTokenSize:      config.InnodbFtMinTokenSize,
		MaxTokenSize:      config.InnodbFtMaxTokenSize,
		EnableStopword:    config.InnodbFtEnableStopword,
		NgramTokenSize:    config.NgramTokenSize,
		StopwordCollation: config.StopwordCollation,
	}, nil
}

// AnalyzerConfigFromTiKVFullTextIndex returns the analyzer a FULLTEXT index built
// in TiKV was created with. Writes and queries against the index must both use
// it, so that the terms stored and the terms looked up agree.
func AnalyzerConfigFromTiKVFullTextIndex(info *model.TiKVFullTextIndexInfo) AnalyzerConfig {
	return AnalyzerConfig{
		ParserType:             info.ParserType,
		Collation:              info.Collation,
		StopwordCollation:      info.StopwordCollation,
		InnodbFtMinTokenSize:   info.MinTokenSize,
		InnodbFtMaxTokenSize:   info.MaxTokenSize,
		InnodbFtEnableStopword: info.EnableStopword,
		NgramTokenSize:         info.NgramTokenSize,
	}
}

// TermEncoder turns tokens into the terms a FULLTEXT index built in TiKV
// stores. A term is the token's sort key under the tokenized column's
// collation, so the tokens the collation calls equal share one term, as they
// compare equal in a MATCH. Without a collation the analyzer has lowercased
// the token and the term is its bytes.
type TermEncoder struct {
	collator collate.Collator
}

// NewTermEncoder returns the encoder for the terms of an index analyzed with
// config.
func NewTermEncoder(config AnalyzerConfig) TermEncoder {
	if config.Collation == "" {
		return TermEncoder{}
	}
	return TermEncoder{collator: collate.GetCollator(config.Collation)}
}

// Term returns the term token is stored under.
func (e TermEncoder) Term(token string) []byte {
	if e.collator == nil {
		return []byte(token)
	}
	return e.collator.Key(token)
}

// PrefixRange returns the terms a prefix search reads, [start, end). Every
// collation builds a sort key one character at a time with no contractions,
// so every token the collation's LIKE 'prefix%' matches has a sort key that
// starts with the prefix's. The range can also hold tokens the pattern does
// not match, where an expansion or an ignorable character lines up with the
// prefix's weights; the MATCH above the index read removes them. end is nil
// when the range runs to the end of the terms.
func (e TermEncoder) PrefixRange(prefix string) (start, end []byte) {
	start = e.Term(prefix)
	return start, prefixNext(start)
}

func prefixNext(b []byte) []byte {
	next := slices.Clone(b)
	for i := len(next) - 1; i >= 0; i-- {
		next[i]++
		if next[i] != 0 {
			return next[:i+1]
		}
	}
	return nil
}

// ValidateTiKVFullTextIndex rejects an analyzer snapshot that would build an
// index no query could use: a parser with no local analyzer, or token bounds
// that admit no token at all.
func ValidateTiKVFullTextIndex(info *model.TiKVFullTextIndexInfo) error {
	switch info.ParserType {
	case model.FullTextParserTypeStandardV1:
		if info.MinTokenSize > info.MaxTokenSize {
			return fmt.Errorf("minimum token size %d above maximum %d, which admits no token",
				info.MinTokenSize, info.MaxTokenSize)
		}
	case model.FullTextParserTypeNgramV1:
		if info.NgramTokenSize <= 0 {
			return fmt.Errorf("ngram token size %d admits no token", info.NgramTokenSize)
		}
	default:
		return fmt.Errorf("parser %s has no analyzer in TiDB", info.ParserType.SQLName())
	}
	for _, name := range []string{info.Collation, info.StopwordCollation} {
		if !CollationHasSortKey(name) {
			return fmt.Errorf("collation %s, which has no sort key", name)
		}
	}
	_, err := GetAnalyzer(AnalyzerConfigFromTiKVFullTextIndex(info))
	return err
}

// CollationHasSortKey reports whether a FULLTEXT index built in TiKV can
// store terms under the collation. An empty name stands for none.
func CollationHasSortKey(name string) bool {
	// utf8mb4_zh_pinyin_tidb_as_cs is under development and implements no
	// sort key or comparison.
	return name != "utf8mb4_zh_pinyin_tidb_as_cs"
}

// AnalyzerConfigFromSessionVars builds an AnalyzerConfig from session/global
// sysvars.
func AnalyzerConfigFromSessionVars(sessVars *variable.SessionVars, parserType model.FullTextParserType) (AnalyzerConfig, error) {
	if sessVars == nil {
		return AnalyzerConfig{}, fmt.Errorf("missing session vars for fulltext analyzer")
	}
	enableStopword, err := getFulltextSysVar(sessVars, vardef.InnodbFtEnableStopword)
	if err != nil {
		return AnalyzerConfig{}, err
	}
	minTokenSize, err := getFulltextIntSysVar(sessVars, vardef.InnodbFtMinTokenSize)
	if err != nil {
		return AnalyzerConfig{}, err
	}
	maxTokenSize, err := getFulltextIntSysVar(sessVars, vardef.InnodbFtMaxTokenSize)
	if err != nil {
		return AnalyzerConfig{}, err
	}
	// Setting either variable checks it against the other, but two concurrent
	// updates, or updates between the two reads above, can still give a
	// minimum above the maximum. The STANDARD analyzer would then drop every
	// token and a search would silently match nothing, so the pair is refused.
	if minTokenSize > maxTokenSize {
		return AnalyzerConfig{}, fmt.Errorf("fulltext analyzer: %s (%d) is greater than %s (%d)",
			vardef.InnodbFtMinTokenSize, minTokenSize, vardef.InnodbFtMaxTokenSize, maxTokenSize)
	}
	ngramTokenSize, err := getFulltextIntSysVar(sessVars, vardef.NgramTokenSize)
	if err != nil {
		return AnalyzerConfig{}, err
	}
	stopwordCollation, err := getFulltextSysVar(sessVars, vardef.CollationServer)
	if err != nil {
		return AnalyzerConfig{}, err
	}

	return AnalyzerConfig{
		ParserType: parserType,
		// Use the server collation as a sensible default for standalone
		// analyzer calls. The planner replaces Collation with the MATCH
		// column's collation while preserving StopwordCollation.
		Collation:              stopwordCollation,
		StopwordCollation:      stopwordCollation,
		InnodbFtMinTokenSize:   minTokenSize,
		InnodbFtMaxTokenSize:   maxTokenSize,
		InnodbFtEnableStopword: variable.TiDBOptOn(enableStopword),
		NgramTokenSize:         ngramTokenSize,
	}, nil
}

// PreserveUnderscoreTokenize tokenizes STANDARD text: BMP Unicode letters,
// numbers and '_' form tokens. Supplementary characters delimit words, as in
// MySQL 8.0's utf8mb4 word scanner. NGRAM documents use a different scanner.
func PreserveUnderscoreTokenize(text string) []Token {
	tokens := make([]Token, 0)
	tokenPos := 0
	for i := 0; i < len(text); {
		ch, next := runeAtByte(text, i)
		if !isStandardTokenChar(ch) {
			i = next
			continue
		}

		start := i
		j := next
		for j < len(text) {
			ch, next = runeAtByte(text, j)
			if !isStandardTokenChar(ch) {
				break
			}
			j = next
		}
		tokens = append(tokens, Token{
			Text:     text[start:j],
			Position: tokenPos,
		})
		tokenPos++
		i = j
	}
	return tokens
}

// AnalyzeStandardV1 runs the STANDARD_V1 analyzer:
// PreserveUnderscore tokenizer, length filter, lower-case filter, and optional
// stopword filter.
func AnalyzeStandardV1(sctx sessionctx.Context, text string) ([]Token, error) {
	config, err := AnalyzerConfigFromSessionContext(sctx, model.FullTextParserTypeStandardV1)
	if err != nil {
		return nil, err
	}
	analyzer, err := GetAnalyzer(config)
	if err != nil {
		return nil, err
	}
	return analyzer.Analyze(text)
}

func analyzeStandardV1(text string, parserInfo parserInfo) []Token {
	tokens := PreserveUnderscoreTokenize(text)
	tokens = lengthFilter(tokens, parserInfo.innodbFtMinTokenSize, parserInfo.innodbFtMaxTokenSize)
	tokens = stopwordFilter(tokens, parserInfo)
	if parserInfo.collator == nil {
		tokens = lowerFilter(tokens)
	}
	return tokens
}

// AnalyzeNgramV1 runs the NGRAM_V1 analyzer: MySQL ngram document tokenizer,
// fixed-size ngram filter, lower-case filter, and optional stopword filter.
func AnalyzeNgramV1(sctx sessionctx.Context, text string) ([]Token, error) {
	config, err := AnalyzerConfigFromSessionContext(sctx, model.FullTextParserTypeNgramV1)
	if err != nil {
		return nil, err
	}
	analyzer, err := GetAnalyzer(config)
	if err != nil {
		return nil, err
	}
	return analyzer.Analyze(text)
}

func analyzeNgramV1(text string, parserInfo parserInfo, mode ngramAnalysisMode) []Token {
	tokens := tokenizeNgramDocument(text)
	tokens = ngramFilter(tokens, parserInfo.ngramTokenSize, mode)
	tokens = ngramStopwordFilter(tokens, parserInfo)
	if parserInfo.collator == nil {
		tokens = lowerFilter(tokens)
	}
	return tokens
}

// tokenizeNgramDocument follows MySQL's ngram plugin rather than STANDARD's
// Unicode word tokenizer: valid multibyte characters (including punctuation
// and symbols) stay in the stream; single-byte non-word characters split it.
// Invalid UTF-8 ends the document, as in the plugin's ngram_parse.
func tokenizeNgramDocument(text string) []Token {
	tokens := make([]Token, 0)
	start := 0
	for i := 0; i < len(text); {
		r, size := utf8.DecodeRuneInString(text[i:])
		if r == utf8.RuneError && size == 1 {
			text = text[:i]
			break
		}
		if size == 1 && !isTokenChar(r) {
			if start < i {
				tokens = append(tokens, Token{Text: text[start:i], Position: len(tokens)})
			}
			start = i + size
		}
		i += size
	}
	if start < len(text) {
		tokens = append(tokens, Token{Text: text[start:], Position: len(tokens)})
	}
	return tokens
}

type parserInfo struct {
	innodbFtMinTokenSize int
	innodbFtMaxTokenSize int
	ngramTokenSize       int
	stopwords            map[string]struct{}
	stopwordsByLength    map[int][]string
	stopwordKeys         map[string]struct{}
	stopwordKeysByLength map[int]map[string]struct{}
	collator             collate.Collator // MATCH column collation
	stopwordCollator     collate.Collator // collation_server
	// Zero disables the source-length shortcut for STANDARD tokens.
	standardStopwordMaxBytes int
}

func parserInfoFromConfig(config AnalyzerConfig) parserInfo {
	var collator, stopwordCollator collate.Collator
	if config.Collation != "" {
		collator = collate.GetCollator(config.Collation)
	}
	if config.StopwordCollation != "" {
		stopwordCollator = collate.GetCollator(config.StopwordCollation)
	}
	stopwords := stopwordSetFromConfig(config)
	info := parserInfo{
		innodbFtMinTokenSize: config.InnodbFtMinTokenSize,
		innodbFtMaxTokenSize: config.InnodbFtMaxTokenSize,
		ngramTokenSize:       config.NgramTokenSize,
		stopwords:            stopwords,
		stopwordsByLength:    stopwordsByLength(stopwords),
		collator:             collator,
		stopwordCollator:     stopwordCollator,
	}
	// Byte-preserving collations allow a STANDARD source byte bound. Leave
	// other collations on the existing collation-aware lookup path.
	if len(config.Stopwords) == 0 && stopwordCollator != nil &&
		(collate.IsBinCollation(config.StopwordCollation) || collate.CanUseRawMemAsKey(stopwordCollator)) {
		for word := range stopwords {
			info.standardStopwordMaxBytes = max(info.standardStopwordMaxBytes, len(word))
		}
	}
	if stopwordCollator != nil && len(stopwords) > 0 {
		// Compile immutable keys once per analyzer, not once per document.
		// Keep NGRAM buckets indexed by source code-point length: a collation
		// may expand or ignore characters, so key length is not token length.
		info.stopwordKeys = make(map[string]struct{}, len(stopwords))
		info.stopwordKeysByLength = make(map[int]map[string]struct{}, len(info.stopwordsByLength))
		for word := range stopwords {
			// Some collators return equality early on invalid UTF-8. Preserve
			// Compare semantics for standalone/custom-list callers rather than
			// assuming key equality is equivalent for malformed strings.
			if !utf8.ValidString(word) {
				info.stopwordKeys = nil
				info.stopwordKeysByLength = nil
				break
			}
			key := string(stopwordCollator.Key(word))
			info.stopwordKeys[key] = struct{}{}
			length := charLen(word)
			if info.stopwordKeysByLength[length] == nil {
				info.stopwordKeysByLength[length] = make(map[string]struct{})
			}
			info.stopwordKeysByLength[length][key] = struct{}{}
		}
	}
	return info
}

func stopwordsByLength(stopwords map[string]struct{}) map[int][]string {
	if len(stopwords) == 0 {
		return nil
	}
	byLength := make(map[int][]string)
	for stopword := range stopwords {
		length := charLen(stopword)
		byLength[length] = append(byLength[length], stopword)
	}
	return byLength
}

// defaultInnodbStopwords mirrors INFORMATION_SCHEMA.INNODB_FT_DEFAULT_STOPWORD,
// transcribed from the fts_default_stopword array in MySQL's fts0fts.cc. The
// array there lists "the" twice; as a set that makes no difference, and the
// duplicate is kept so the two can be compared word for word.
//
// This is what innodb_ft_enable_stopword filters when no explicit list is
// configured. Changing it changes which rows a query matches, so it should only
// be edited against that source.
var defaultInnodbStopwords = []string{
	"a", "about", "an", "are", "as", "at", "be", "by", "com", "de", "en",
	"for", "from", "how", "i", "in", "is", "it", "la", "of", "on", "or",
	"that", "the", "this", "to", "was", "what", "when", "where", "who",
	"will", "with", "und", "the", "www",
}

func stopwordSetFromConfig(config AnalyzerConfig) map[string]struct{} {
	if !config.InnodbFtEnableStopword {
		return nil
	}
	// An explicit list wins; otherwise the InnoDB default applies. Preserve
	// custom spelling when collation_server is known so binary/case-sensitive
	// collations can distinguish, for example, "The" from "the". The
	// case-insensitive fallback is for standalone analyzer callers that do not
	// provide a stopword collation.
	if len(config.Stopwords) == 0 {
		set := make(map[string]struct{}, len(defaultInnodbStopwords))
		for _, word := range defaultInnodbStopwords {
			set[word] = struct{}{}
		}
		return set
	}
	set := make(map[string]struct{}, len(config.Stopwords))
	for _, word := range config.Stopwords {
		if config.StopwordCollation == "" {
			word = strings.ToLower(word)
		}
		set[word] = struct{}{}
	}
	return set
}

func getFulltextSysVar(sessVars *variable.SessionVars, name string) (string, error) {
	val, err := sessVars.GetSessionOrGlobalSystemVar(context.Background(), name)
	if err != nil {
		return "", fmt.Errorf("get %s for fulltext analyzer: %w", name, err)
	}
	return val, nil
}

func getFulltextIntSysVar(sessVars *variable.SessionVars, name string) (int, error) {
	val, err := getFulltextSysVar(sessVars, name)
	if err != nil {
		return 0, err
	}
	n, err := strconv.Atoi(val)
	if err != nil {
		return 0, fmt.Errorf("parse %s for fulltext analyzer: %w", name, err)
	}
	return n, nil
}

func runeAtByte(text string, offset int) (rune, int) {
	ch, size := utf8.DecodeRuneInString(text[offset:])
	if size == 0 {
		return 0, len(text)
	}
	return ch, offset + size
}

func isTokenChar(ch rune) bool {
	// The classification is frozen at Unicode 15.0.0, the version Local MATCH
	// protocol version 2 and TiFlash use; the full-character regression test
	// fails if it changes.
	return matchagainst.IsWordChar(ch)
}

func isStandardTokenChar(ch rune) bool {
	return ch <= 0xFFFF && isTokenChar(ch)
}

func lengthFilter(tokens []Token, minLen, maxLen int) []Token {
	if minLen > maxLen {
		return nil
	}

	out := tokens[:0]
	for _, token := range tokens {
		n := charLen(token.Text)
		if minLen <= n && n <= maxLen {
			out = append(out, token)
		}
	}
	clear(tokens[len(out):])
	return out
}

func charLen(s string) int {
	n := 0
	for range s {
		n++
	}
	return n
}

func lowerFilter(tokens []Token) []Token {
	for i := range tokens {
		tokens[i].Text = strings.ToLower(tokens[i].Text)
	}
	return tokens
}

func stopwordFilter(tokens []Token, parserInfo parserInfo) []Token {
	if parserInfo.stopwords == nil {
		return tokens
	}

	out := tokens[:0]
	for _, token := range tokens {
		// STANDARD tokens contain no trailing spaces, so PAD SPACE cannot
		// shorten them. Keep this shortcut out of the general lookup helper.
		if (parserInfo.standardStopwordMaxBytes > 0 && len(token.Text) > parserInfo.standardStopwordMaxBytes) ||
			!parserInfo.isStopword(token.Text) {
			out = append(out, token)
		}
	}
	clear(tokens[len(out):])
	return out
}

// ngramStopwordFilter drops NGRAM tokens containing an enabled stopword.
// MySQL ignores stopwords longer than ngram_token_size for the NGRAM parser.
// Positions are deliberately preserved so phrase offsets remain tied to the
// original token stream.
func ngramStopwordFilter(tokens []Token, parserInfo parserInfo) []Token {
	if parserInfo.stopwords == nil || parserInfo.ngramTokenSize <= 0 {
		return tokens
	}

	out := tokens[:0]
	for _, token := range tokens {
		if !parserInfo.containsNgramStopword(token.Text) {
			out = append(out, token)
		}
	}
	clear(tokens[len(out):])
	return out
}

func (p parserInfo) containsNgramStopword(token string) bool {
	for startByte := 0; startByte < len(token); {
		for stopwordLen, stopwords := range p.stopwordsByLength {
			if stopwordLen == 0 || stopwordLen > p.ngramTokenSize {
				continue
			}
			endByte := startByte
			matchedChars := 0
			for matchedChars < stopwordLen && endByte < len(token) {
				_, size := utf8.DecodeRuneInString(token[endByte:])
				endByte += size
				matchedChars++
			}
			if matchedChars != stopwordLen {
				continue
			}
			candidate := token[startByte:endByte]
			if p.stopwordCollator == nil {
				if _, ok := p.stopwords[candidate]; ok {
					return true
				}
				continue
			}
			// Comparing a tiny bucket avoids allocating a key for every short
			// candidate. Use the precompiled key set only for larger buckets;
			// this applies to all collations, not a BIN-only specialization.
			if len(stopwords) > 2 && p.stopwordKeysByLength != nil && utf8.ValidString(candidate) {
				if _, ok := p.stopwordKeysByLength[stopwordLen][string(p.stopwordCollator.Key(candidate))]; ok {
					return true
				}
				continue
			}
			for _, stopword := range stopwords {
				if p.stopwordCollator.Compare(candidate, stopword) == 0 {
					return true
				}
			}
		}
		_, size := utf8.DecodeRuneInString(token[startByte:])
		startByte += size
	}
	return false
}

func (p parserInfo) isStopword(token string) bool {
	if p.stopwordCollator == nil {
		_, ok := p.stopwords[strings.ToLower(token)]
		return ok
	}
	if p.stopwordKeys != nil && utf8.ValidString(token) {
		_, ok := p.stopwordKeys[string(p.stopwordCollator.Key(token))]
		return ok
	}
	for stopword := range p.stopwords {
		if p.stopwordCollator.Compare(token, stopword) == 0 {
			return true
		}
	}
	return false
}

func stopwordSet(words ...string) map[string]struct{} {
	set := make(map[string]struct{}, len(words))
	for _, word := range words {
		set[word] = struct{}{}
	}
	return set
}

func ngramFilter(tokens []Token, gramSize int, mode ngramAnalysisMode) []Token {
	if gramSize <= 0 {
		return nil
	}

	out := make([]Token, 0)
	nextPositionBase := 0
	for _, token := range tokens {
		basePosition := nextPositionBase
		spans := utf8CharSpans(token.Text)
		charCount := len(spans)
		if charCount < gramSize {
			// A Boolean query retains a short word for collation-aware
			// lookup. The document stream still has only fixed-size grams.
			if mode == ngramQuery {
				out = append(out, Token{Text: token.Text, Position: basePosition})
				nextPositionBase++
			}
			continue
		}

		gramCount := charCount - gramSize + 1
		for startIdx := range gramCount {
			startByte := spans[startIdx].byteStart
			endByte := spans[startIdx+gramSize-1].byteEnd
			out = append(out, Token{
				Text:     token.Text[startByte:endByte],
				Position: basePosition + startIdx,
			})
		}
		nextPositionBase = basePosition + gramCount
	}
	return out
}

type charSpan struct {
	byteStart int
	byteEnd   int
}

func utf8CharSpans(text string) []charSpan {
	spans := make([]charSpan, 0, len(text))
	for start := 0; start < len(text); {
		_, size := utf8.DecodeRuneInString(text[start:])
		end := start + size
		spans = append(spans, charSpan{
			byteStart: start,
			byteEnd:   end,
		})
		start = end
	}
	return spans
}
