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
	"math/rand"
	"strings"
	"testing"
	"unicode"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestPreserveUnderscoreTokenize(t *testing.T) {
	tokens := PreserveUnderscoreTokenize("abc_def,ghi 你好-world")
	require.Equal(t, []Token{
		{Text: "abc_def", Position: 0},
		{Text: "ghi", Position: 1},
		{Text: "你好", Position: 2},
		{Text: "world", Position: 3},
	}, tokens)
}

func TestPreserveUnderscoreTokenizeUnicodeProtocol(t *testing.T) {
	// U+2EBF0 is a letter only from Unicode 15.1, so it delimits words here
	// whatever Unicode version the Go toolchain has.
	tokens := PreserveUnderscoreTokenize("foo🙃bar foo👁bar foo𞤀bar foo𝟙bar foo\U0002EBF0bar foo\xffbar")
	want := []string{"foo", "bar", "foo", "bar", "foo", "bar", "foo", "bar", "foo", "bar", "foo", "bar"}
	require.Len(t, tokens, len(want))
	for i, text := range want {
		require.Equal(t, Token{Text: text, Position: i}, tokens[i])
	}
}

func TestNgramDocumentScanner(t *testing.T) {
	for _, tc := range []struct {
		text  string
		words []string
	}{
		{"a,b a.b a\tb a\nb", []string{"a", "b", "a", "b", "a", "b", "a", "b"}},
		{"a，b a🙃b a𞤀b a𝟙b a\U0002EBF0b", []string{"a，b", "a🙃b", "a𞤀b", "a𝟙b", "a\U0002EBF0b"}},
		{"ab\xffcd ef", []string{"ab"}},
		{"a\uFFFD b", []string{"a\uFFFD", "b"}},
	} {
		tokens := tokenizeNgramDocument(tc.text)
		require.Len(t, tokens, len(tc.words), tc.text)
		for i, word := range tc.words {
			require.Equal(t, Token{Text: word, Position: i}, tokens[i], tc.text)
		}
	}
}

func TestLocalMatchTokenClassification(t *testing.T) {
	// The fingerprint was taken from Go's Unicode 15.0.0 tables, the version
	// TiFlash's generated table also uses. It must not follow the toolchain.
	fingerprint := uint64(14695981039346656037)
	for r := rune(0); r <= unicode.MaxRune; r++ {
		got := isTokenChar(r)
		if got {
			fingerprint ^= 1
		}
		fingerprint *= 1099511628211
	}
	require.Equal(t, uint64(0x71f51f3810b3b529), fingerprint, "Unicode 15.0.0 classification fingerprint: %016x", fingerprint)
	for _, r := range []rune{-1, unicode.MaxRune + 1} {
		require.False(t, isTokenChar(r))
	}
}

func TestAnalyzeStandardV1(t *testing.T) {
	sctx := newFulltextTestContext(t)

	// Stopwords are enabled by default, so "the" is dropped by the InnoDB
	// default list. Its position is not reused: the remaining tokens keep the
	// ordinals they had in the original stream, which is what phrase matching
	// relies on.
	tokens, err := AnalyzeStandardV1(sctx, "the foo_bar, a 好")
	require.NoError(t, err)
	require.Equal(t, []Token{
		{Text: "foo_bar", Position: 1},
	}, tokens)

	// Turning stopwords off keeps the same word, so the two settings produce
	// different token streams for identical input.
	require.NoError(t, sctx.GetSessionVars().SetSystemVar(vardef.InnodbFtEnableStopword, vardef.Off))
	tokens, err = AnalyzeStandardV1(sctx, "the foo_bar, a 好")
	require.NoError(t, err)
	require.Equal(t, []Token{
		{Text: "the", Position: 0},
		{Text: "foo_bar", Position: 1},
	}, tokens)

	// With TiDB's default utf8mb4_bin server collation, stopword lookup is
	// case-sensitive. "The" is therefore not the built-in stopword "the".
	require.NoError(t, sctx.GetSessionVars().SetSystemVar(vardef.InnodbFtEnableStopword, vardef.On))
	tokens, err = AnalyzeStandardV1(sctx, "The cat")
	require.NoError(t, err)
	require.Equal(t, []Token{
		{Text: "The", Position: 0},
		{Text: "cat", Position: 1},
	}, tokens)
}

func TestAnalyzeStandardV1StopwordsUseServerCollation(t *testing.T) {
	analyzer, err := GetAnalyzer(AnalyzerConfig{
		ParserType:             model.FullTextParserTypeStandardV1,
		Collation:              "utf8mb4_bin",
		StopwordCollation:      "utf8mb4_general_ci",
		InnodbFtMinTokenSize:   3,
		InnodbFtMaxTokenSize:   84,
		InnodbFtEnableStopword: true,
	})
	require.NoError(t, err)

	tokens, err := analyzer.Analyze("thé")
	require.NoError(t, err)
	require.Empty(t, tokens, "the server collation considers thé equal to the stopword the")

	// Stopword lookup follows collation_server, not the MATCH column collation.
	analyzer, err = GetAnalyzer(AnalyzerConfig{
		ParserType:             model.FullTextParserTypeStandardV1,
		Collation:              "utf8mb4_general_ci",
		StopwordCollation:      "utf8mb4_bin",
		InnodbFtMinTokenSize:   3,
		InnodbFtMaxTokenSize:   84,
		InnodbFtEnableStopword: true,
	})
	require.NoError(t, err)
	tokens, err = analyzer.Analyze("The thé the")
	require.NoError(t, err)
	require.Equal(t, []Token{
		{Text: "The", Position: 0},
		{Text: "thé", Position: 1},
	}, tokens, "the binary server collation is case- and accent-sensitive for stopwords")

	// Stopword filtering must see the source spelling even when there is no
	// MATCH-column collator and the remaining tokens are normalized to lower
	// case for TiDB's legacy binary-comparison path.
	analyzer, err = GetAnalyzer(AnalyzerConfig{
		ParserType:             model.FullTextParserTypeStandardV1,
		StopwordCollation:      "utf8mb4_bin",
		InnodbFtMinTokenSize:   3,
		InnodbFtMaxTokenSize:   84,
		InnodbFtEnableStopword: true,
	})
	require.NoError(t, err)
	tokens, err = analyzer.Analyze("The")
	require.NoError(t, err)
	require.Equal(t, []Token{{Text: "the", Position: 0}}, tokens,
		"case-sensitive stopword filtering happens before token normalization")
}

// TestDefaultInnodbStopwordList guards the transcription of MySQL's
// fts_default_stopword array. A wrong entry silently changes which rows a query
// matches, so the contents are pinned rather than only their effect.
func TestDefaultInnodbStopwordList(t *testing.T) {
	set := stopwordSetFromConfig(AnalyzerConfig{InnodbFtEnableStopword: true})
	require.Len(t, set, 35, "35 distinct words; the source array lists \"the\" twice")

	for _, word := range []string{"a", "the", "www", "und", "la", "com", "how", "who"} {
		require.Contains(t, set, word)
	}
	for _, word := range []string{"cat", "database", "tidb", "mysql", "storage"} {
		require.NotContains(t, set, word, "%q is not an InnoDB stop word", word)
	}

	// An explicit list replaces the default rather than adding to it.
	explicit := stopwordSetFromConfig(AnalyzerConfig{
		InnodbFtEnableStopword: true,
		Stopwords:              []string{"cat"},
	})
	require.Len(t, explicit, 1)
	require.Contains(t, explicit, "cat")
	require.NotContains(t, explicit, "the")

	require.Nil(t, stopwordSetFromConfig(AnalyzerConfig{InnodbFtEnableStopword: false}))
}

func TestAnalyzeStandardV1ReadsTokenSizesFromSessionContext(t *testing.T) {
	sctx := newFulltextTestContext(t)
	setGlobalSysVar(t, sctx, vardef.InnodbFtMinTokenSize, "1")
	require.NoError(t, sctx.GetSessionVars().SetSystemVar(vardef.InnodbFtEnableStopword, vardef.Off))

	tokens, err := AnalyzeStandardV1(sctx, "A 好 xy")
	require.NoError(t, err)
	require.Equal(t, []Token{
		{Text: "A", Position: 0},
		{Text: "好", Position: 1},
		{Text: "xy", Position: 2},
	}, tokens)
}

func TestAnalyzeNgramV1(t *testing.T) {
	sctx := newFulltextTestContext(t)

	tokens, err := AnalyzeNgramV1(sctx, "Hi世界 foo-bar")
	require.NoError(t, err)
	require.Equal(t, []Token{
		{Text: "世界", Position: 2},
		{Text: "fo", Position: 3},
		{Text: "oo", Position: 4},
	}, tokens)
}

func TestAnalyzeNgramV1ShortRunHasNoPosition(t *testing.T) {
	sctx := newFulltextTestContext(t)

	tokens, err := AnalyzeNgramV1(sctx, "abc x 好 y A_b 中z")
	require.NoError(t, err)
	require.Equal(t, []Token{
		{Text: "bc", Position: 1},
		{Text: "A_", Position: 2},
		{Text: "_b", Position: 3},
		{Text: "中z", Position: 4},
	}, tokens)
}

func TestUTF8CharSpansInvalidUTF8(t *testing.T) {
	text := string([]byte{'a', 0xff, 'b'})
	require.Equal(t, []charSpan{
		{byteStart: 0, byteEnd: 1},
		{byteStart: 1, byteEnd: 2},
		{byteStart: 2, byteEnd: 3},
	}, utf8CharSpans(text))
}

func TestAnalyzeNgramV1ReadsTokenSizeFromSessionContext(t *testing.T) {
	sctx := newFulltextTestContext(t)
	setGlobalSysVar(t, sctx, vardef.NgramTokenSize, "3")

	tokens, err := AnalyzeNgramV1(sctx, "abcd")
	require.NoError(t, err)
	require.Equal(t, []Token{
		{Text: "bcd", Position: 1},
	}, tokens)
}

func TestAnalyzeNgramV1Stopwords(t *testing.T) {
	config := AnalyzerConfig{
		ParserType:             model.FullTextParserTypeNgramV1,
		InnodbFtEnableStopword: true,
		NgramTokenSize:         2,
	}
	analyzer, err := GetAnalyzer(config)
	require.NoError(t, err)

	// "cool" has no stopwords. "the" is longer than the configured ngram
	// size, so its grams survive.
	tokens, err := analyzer.Analyze("cool the")
	require.NoError(t, err)
	require.Equal(t, []Token{
		{Text: "co", Position: 0},
		{Text: "oo", Position: 1},
		{Text: "ol", Position: 2},
		{Text: "th", Position: 3},
		{Text: "he", Position: 4},
	}, tokens)
	tokens, err = analyzer.Analyze("an")
	require.NoError(t, err)
	require.Empty(t, tokens, "a stopword whose length equals ngram_token_size is filtered")

	config.NgramTokenSize = 3
	analyzer, err = GetAnalyzer(config)
	require.NoError(t, err)
	tokens, err = analyzer.Analyze("other")
	require.NoError(t, err)
	require.Equal(t, []Token{
		{Text: "oth", Position: 0},
		{Text: "her", Position: 2},
	}, tokens, "the gram containing the default stopword must be removed without renumbering")

	config.InnodbFtEnableStopword = false
	analyzer, err = GetAnalyzer(config)
	require.NoError(t, err)
	tokens, err = analyzer.Analyze("other")
	require.NoError(t, err)
	require.Equal(t, []Token{
		{Text: "oth", Position: 0},
		{Text: "the", Position: 1},
		{Text: "her", Position: 2},
	}, tokens)
}

func TestAnalyzeNgramV1StopwordsUseCollation(t *testing.T) {
	analyzer, err := GetAnalyzer(AnalyzerConfig{
		ParserType:             model.FullTextParserTypeNgramV1,
		Collation:              "utf8mb4_bin",
		StopwordCollation:      "utf8mb4_general_ci",
		InnodbFtEnableStopword: true,
		NgramTokenSize:         2,
	})
	require.NoError(t, err)

	tokens, err := analyzer.Analyze("xá")
	require.NoError(t, err)
	require.Empty(t, tokens,
		"collation_server treats 'á' as containing stopword 'a'")

	analyzer, err = GetAnalyzer(AnalyzerConfig{
		ParserType:             model.FullTextParserTypeNgramV1,
		Collation:              "utf8mb4_general_ci",
		StopwordCollation:      "utf8mb4_bin",
		InnodbFtEnableStopword: true,
		NgramTokenSize:         2,
	})
	require.NoError(t, err)
	tokens, err = analyzer.Analyze("xá")
	require.NoError(t, err)
	require.Equal(t, []Token{{Text: "xá", Position: 0}}, tokens,
		"the MATCH column collation must not override the binary server collation for stopword lookup")

	analyzer, err = GetAnalyzer(AnalyzerConfig{
		ParserType:             model.FullTextParserTypeNgramV1,
		StopwordCollation:      "utf8mb4_bin",
		InnodbFtEnableStopword: true,
		NgramTokenSize:         2,
	})
	require.NoError(t, err)
	tokens, err = analyzer.Analyze("XA")
	require.NoError(t, err)
	require.Equal(t, []Token{{Text: "xa", Position: 0}}, tokens,
		"binary stopword matching must inspect the original gram before case normalization")
}

func TestAnalyzeStandardV1CustomStopwords(t *testing.T) {
	tokens := analyzeStandardV1("foo the bar", parserInfo{
		innodbFtMinTokenSize: 3,
		innodbFtMaxTokenSize: 84,
		stopwords:            stopwordSet("foo"),
	})
	require.Equal(t, []Token{
		{Text: "the", Position: 1},
		{Text: "bar", Position: 2},
	}, tokens)
}

func TestStopwordKeysMatchCompare(t *testing.T) {
	previous := collate.NewCollationEnabled()
	collate.SetNewCollationEnabledForTest(true)
	defer collate.SetNewCollationEnabledForTest(previous)
	texts := []string{
		"the THE The thé THÉ ｔｈｅ", "a A á Ａ i I í Ｉ", "ab a,b xby", "quick brown fox 数据库",
		"ss ß s ﬃ ffi", "a\u0301 a\u0000 a\u00ad", "the  the\tThe", "🙃𞤀𝟙，", "", "ab\xffcd",
		"the\u00ad\u00ad\u00ad\u00ad\u00ad", "the     ", "The     ", "ab\x00\xffthe",
	}
	rng := rand.New(rand.NewSource(20261012))
	parts := []string{"a", "i", "the", "The", "thé", "ss", "ß", "ａ", "，", "🙃", "\u0301", "\u00ad", "中", "x", " ", ",", "_"}
	for range 100 {
		var text strings.Builder
		for range 12 {
			text.WriteString(parts[rng.Intn(len(parts))])
		}
		texts = append(texts, text.String())
	}
	for _, name := range []string{"ascii_bin", "latin1_bin", "utf8_bin", "utf8_general_ci", "utf8_unicode_ci", "utf8mb4_bin", "utf8mb4_0900_bin", "utf8mb4_general_ci", "utf8mb4_unicode_ci", "utf8mb4_0900_ai_ci", "binary"} {
		for _, words := range [][]string{nil, {"ss", "s", "a\u0301", "a", "the", "中"}, {"th\xffe"}} {
			for size := 1; size <= 10; size++ {
				config := AnalyzerConfig{Collation: "utf8mb4_general_ci", StopwordCollation: name,
					InnodbFtMinTokenSize: 0, InnodbFtMaxTokenSize: 84, InnodbFtEnableStopword: true,
					Stopwords: words, NgramTokenSize: size}
				gotInfo := parserInfoFromConfig(config)
				// Retain the original per-word Compare path as the independent
				// lookup oracle, including malformed-list callers and positions.
				wantInfo := gotInfo
				wantInfo.stopwordKeys, wantInfo.stopwordKeysByLength = nil, nil
				wantInfo.standardStopwordMaxBytes = 0
				for _, text := range texts {
					require.Equal(t, wantInfo.isStopword(text), gotInfo.isStopword(text), "%s size=%d text=%q words=%q", name, size, text, words)
					require.Equal(t, wantInfo.containsNgramStopword(text), gotInfo.containsNgramStopword(text), "%s size=%d text=%q words=%q", name, size, text, words)
					require.Equal(t, analyzeStandardV1(text, wantInfo), analyzeStandardV1(text, gotInfo), "%s STANDARD %q", name, text)
					require.Equal(
						t,
						analyzeNgramV1(text, wantInfo, ngramDocument),
						analyzeNgramV1(text, gotInfo, ngramDocument),
						"%s NGRAM size=%d %q", name, size, text,
					)
				}
			}
		}
	}
}

func TestStandardStopwordLengthLimit(t *testing.T) {
	previous := collate.NewCollationEnabled()
	defer collate.SetNewCollationEnabledForTest(previous)
	for _, enabled := range []bool{false, true} {
		collate.SetNewCollationEnabledForTest(enabled)
		for _, name := range []string{"binary", "ascii_bin", "latin1_bin", "utf8_bin", "utf8mb4_bin", "utf8mb4_0900_bin"} {
			config := AnalyzerConfig{StopwordCollation: name, InnodbFtEnableStopword: true, NgramTokenSize: 3,
				InnodbFtMinTokenSize: 1, InnodbFtMaxTokenSize: 84}
			info := parserInfoFromConfig(config)
			require.Equal(t, 5, info.standardStopwordMaxBytes)
			counting := &stopwordCountingCollator{Collator: info.stopwordCollator}
			info.stopwordCollator = counting
			require.Equal(t, []Token{{Text: "database", Position: 1}, {Text: "数据库系统", Position: 2}},
				analyzeStandardV1("the database 数据库系统 where", info))
			require.Equal(t, 2, counting.keys, "only short tokens should create collation keys")
			require.Empty(t, analyzeStandardV1(strings.Join(defaultInnodbStopwords, " "), info))
			// The general helper must retain PAD SPACE semantics for arbitrary
			// strings; only the STANDARD token filter uses the byte shortcut.
			require.Equal(t, info.stopwordCollator.Compare("the     ", "the") == 0, info.isStopword("the     "))
			config.InnodbFtEnableStopword = false
			require.Zero(t, parserInfoFromConfig(config).standardStopwordMaxBytes)
			config.InnodbFtEnableStopword = true
			config.Stopwords = []string{"database", "The", "a "}
			custom := parserInfoFromConfig(config)
			require.Zero(t, custom.standardStopwordMaxBytes)
			require.True(t, custom.isStopword("database"))
			require.False(t, custom.isStopword("the"))
		}
	}
	collate.SetNewCollationEnabledForTest(true)
	for _, name := range []string{"", "utf8mb4_general_ci", "utf8mb4_unicode_ci", "utf8mb4_0900_ai_ci", "gbk_bin"} {
		require.Zero(t, parserInfoFromConfig(AnalyzerConfig{
			StopwordCollation: name, InnodbFtEnableStopword: true,
		}).standardStopwordMaxBytes, name)
	}
}

type stopwordCountingCollator struct {
	collate.Collator
	keys int
}

func (c *stopwordCountingCollator) Key(word string) []byte {
	c.keys++
	return c.Collator.Key(word)
}

func BenchmarkBuiltinStopwords(b *testing.B) {
	previous := collate.NewCollationEnabled()
	collate.SetNewCollationEnabledForTest(true)
	defer collate.SetNewCollationEnabledForTest(previous)
	for _, name := range []string{"utf8mb4_bin", "utf8mb4_0900_bin", "utf8mb4_unicode_ci"} {
		info := parserInfoFromConfig(AnalyzerConfig{
			StopwordCollation: name, Collation: name,
			InnodbFtMinTokenSize: 1, InnodbFtMaxTokenSize: 84,
			InnodbFtEnableStopword: true, NgramTokenSize: 2,
		})
		for _, token := range []string{"the", "xyz", "database", "数据库系统"} {
			b.Run(name+"/lookup/"+token, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					info.isStopword(token)
				}
			})
			b.Run(name+"/standard_filter/"+token, func(b *testing.B) {
				tokens := make([]Token, 1)
				b.ReportAllocs()
				for b.Loop() {
					tokens[0] = Token{Text: token}
					stopwordFilter(tokens, info)
				}
			})
		}
		text := strings.Repeat("the quick brown fox jumps over the lazy dog database storage 数据库系统 ", 32)
		b.Run(name+"/standard", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(text)))
			for b.Loop() {
				analyzeStandardV1(text, info)
			}
		})
		b.Run(name+"/ngram", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(text)))
			for b.Loop() {
				analyzeNgramV1(text, info, ngramDocument)
			}
		})
	}
}

func newFulltextTestContext(t *testing.T) *mock.Context {
	sctx := mock.NewContext()
	globalAccessor := variable.NewMockGlobalAccessor4Tests()
	globalAccessor.SessionVars = sctx.GetSessionVars()
	sctx.GetSessionVars().GlobalVarsAccessor = globalAccessor
	return sctx
}

func setGlobalSysVar(t *testing.T, sctx *mock.Context, name, value string) {
	globalAccessor, ok := sctx.GetSessionVars().GlobalVarsAccessor.(*variable.MockGlobalAccessor)
	require.True(t, ok)
	require.NoError(t, globalAccessor.SetGlobalSysVarOnly(context.Background(), name, value, false))
}

func TestAnalyzerConfigRefusesInvertedTokenSizes(t *testing.T) {
	sctx := newFulltextTestContext(t)
	setGlobalSysVar(t, sctx, vardef.InnodbFtMinTokenSize, "16")
	setGlobalSysVar(t, sctx, vardef.InnodbFtMaxTokenSize, "10")

	_, err := AnalyzerConfigFromSessionVars(sctx.GetSessionVars(), model.FullTextParserTypeStandardV1)
	require.ErrorContains(t, err, "innodb_ft_min_token_size (16) is greater than innodb_ft_max_token_size (10)")
	_, err = AnalyzeStandardV1(sctx, "distributed database")
	require.Error(t, err)

	setGlobalSysVar(t, sctx, vardef.InnodbFtMinTokenSize, "10")
	config, err := AnalyzerConfigFromSessionVars(sctx.GetSessionVars(), model.FullTextParserTypeStandardV1)
	require.NoError(t, err)
	require.Equal(t, 10, config.InnodbFtMinTokenSize)
	require.Equal(t, 10, config.InnodbFtMaxTokenSize)
}

func TestAnalyzerConfigEqualComparesCollations(t *testing.T) {
	base := standardConfigForTest()
	base.Collation = "utf8mb4_general_ci"
	base.StopwordCollation = "utf8mb4_bin"
	require.True(t, base.Equal(base))

	otherColumn := base
	otherColumn.Collation = "utf8mb4_bin"
	require.False(t, base.Equal(otherColumn))

	otherServer := base
	otherServer.StopwordCollation = "utf8mb4_general_ci"
	require.False(t, base.Equal(otherServer))
}
