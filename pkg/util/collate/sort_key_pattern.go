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

package collate

import (
	"encoding/binary"

	"github.com/pingcap/tidb/pkg/util/stringutil"
)

// SortKeyPattern matches a LIKE pattern against sort keys produced by Collator.Key
// instead of against the original strings. It exists for callers that only hold
// sort keys, such as statistics of string columns with a non-binary collation.
//
// The result is an approximation of WildcardPattern.DoMatch on the original string:
// Key drops trailing spaces of PAD SPACE collations and stops at invalid UTF-8, so a
// value and its key can disagree on a pattern that depends on those characters.
// It must only be used for estimation, never to decide query results.
type SortKeyPattern interface {
	// Compile compiles the LIKE pattern with the same rules as WildcardPattern.Compile.
	Compile(patternStr string, escape byte)
	// DoMatch reports whether the string that produced the key matches the pattern.
	DoMatch(key []byte) bool
}

// NewSortKeyPattern returns a SortKeyPattern for the collation. It returns false
// when the collation's sort key does not keep one fixed-width weight per character,
// because then the key cannot be split back into characters.
func NewSortKeyPattern(collation string) (SortKeyPattern, bool) {
	if !NewCollationEnabled() {
		return nil, false
	}
	if _, ok := GetCollator(collation).(*generalCICollator); ok {
		return &generalCISortKeyPattern{}, true
	}
	return nil, false
}

// generalCISortKeyPattern relies on generalCICollator.Key writing exactly one
// big-endian uint16 weight per character, and on ciPattern comparing characters by
// that same weight.
type generalCISortKeyPattern struct {
	patWeights []uint16
	patTypes   []byte
}

// Compile implements SortKeyPattern interface.
func (p *generalCISortKeyPattern) Compile(patternStr string, escape byte) {
	patChars, patTypes := stringutil.CompilePatternInner(patternStr, escape)
	p.patWeights = make([]uint16, len(patChars))
	for i, r := range patChars {
		p.patWeights[i] = uint16(convertRuneGeneralCI(r))
	}
	p.patTypes = patTypes
}

// DoMatch implements SortKeyPattern interface.
func (p *generalCISortKeyPattern) DoMatch(key []byte) bool {
	if len(key)%2 != 0 {
		return false
	}
	return stringutil.DoMatchByIndex(len(p.patWeights), len(key)/2, p.patTypes, func(strIdx, patIdx int) bool {
		return binary.BigEndian.Uint16(key[2*strIdx:]) == p.patWeights[patIdx]
	})
}
