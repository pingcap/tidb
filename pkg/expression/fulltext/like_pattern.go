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

import "strings"

type likePatternToken struct {
	literal  byte
	wildcard byte
}

// PathHierarchyLikeLiteral extracts the literal from a prefix LIKE pattern.
// For example, "/a/b/%" becomes "/a/b/".
func PathHierarchyLikeLiteral(pattern string, escape byte) (string, bool) {
	tokens, ok := tokenizeLikePattern(pattern, escape)
	if !ok || len(tokens) < 2 || tokens[len(tokens)-1].wildcard != '%' {
		return "", false
	}
	var literal strings.Builder
	for _, token := range tokens[:len(tokens)-1] {
		if token.wildcard != 0 {
			return "", false
		}
		literal.WriteByte(token.literal)
	}
	return literal.String(), literal.Len() > 0
}

// NgramLikeLiteral extracts the literal from a contains LIKE pattern.
// For example, "%hello%" becomes "hello".
func NgramLikeLiteral(pattern string, escape byte) (string, bool) {
	tokens, ok := tokenizeLikePattern(pattern, escape)
	if !ok || len(tokens) < 3 || tokens[0].wildcard != '%' || tokens[len(tokens)-1].wildcard != '%' {
		return "", false
	}
	var literal strings.Builder
	for _, token := range tokens[1 : len(tokens)-1] {
		if token.wildcard != 0 {
			return "", false
		}
		literal.WriteByte(token.literal)
	}
	return literal.String(), literal.Len() > 0
}

// LikeMandatoryLiterals returns the maximal literal runs that every string
// matching pattern must contain. Wildcards separate runs, while escaped
// wildcards remain part of a run.
func LikeMandatoryLiterals(pattern string, escape byte) ([]string, bool) {
	tokens, ok := tokenizeLikePattern(pattern, escape)
	if !ok {
		return nil, false
	}
	literals := make([]string, 0, 1)
	var literal strings.Builder
	flushLiteral := func() {
		if literal.Len() == 0 {
			return
		}
		literals = append(literals, literal.String())
		literal.Reset()
	}
	for _, token := range tokens {
		if token.wildcard != 0 {
			flushLiteral()
			continue
		}
		literal.WriteByte(token.literal)
	}
	flushLiteral()
	return literals, true
}

// PathHierarchyLikePrefilterLiteral extracts a hierarchy prefix for a LIKE
// prefilter. Both "/a/b/%" and "/a/b/prefix%" can use "/a/b/". The index
// looks up "/a/b", so even the first pattern needs a residual boundary check.
func PathHierarchyLikePrefilterLiteral(pattern string, escape byte, delimiter string) (string, bool) {
	if delimiter == "" {
		return "", false
	}
	literal, ok := PathHierarchyLikeLiteral(pattern, escape)
	if !ok {
		return "", false
	}
	// Match the tokenizer's left-to-right, non-overlapping delimiter scan.
	// Skip the root and boundaries where query normalization would strip
	// another delimiter and potentially look up a different term.
	var prefix string
	for offset := 0; offset < len(literal); {
		i := strings.Index(literal[offset:], delimiter)
		if i < 0 {
			break
		}
		boundary := offset + i
		offset = boundary + len(delimiter)
		if boundary > 0 && !strings.HasSuffix(literal[:boundary], delimiter) {
			prefix = literal[:offset]
		}
	}
	return prefix, prefix != ""
}

func tokenizeLikePattern(pattern string, escape byte) ([]likePatternToken, bool) {
	tokens := make([]likePatternToken, 0, len(pattern))
	for i := 0; i < len(pattern); i++ {
		current := pattern[i]
		if current == escape {
			if i+1 >= len(pattern) {
				return nil, false
			}
			i++
			tokens = append(tokens, likePatternToken{literal: pattern[i]})
			continue
		}
		if current == '%' || current == '_' {
			tokens = append(tokens, likePatternToken{wildcard: current})
			continue
		}
		tokens = append(tokens, likePatternToken{literal: current})
	}
	return tokens, true
}
