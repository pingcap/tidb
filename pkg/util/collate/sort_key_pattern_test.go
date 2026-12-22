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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSortKeyPattern(t *testing.T) {
	SetNewCollationEnabledForTest(true)
	defer SetNewCollationEnabledForTest(false)

	for _, collation := range []string{"utf8mb4_bin", "utf8mb4_unicode_ci", "utf8mb4_0900_ai_ci", "gbk_chinese_ci"} {
		_, ok := NewSortKeyPattern(collation)
		require.False(t, ok, collation)
	}

	values := []string{"", "a", "Active", "ACTIVE", "inactive", "Straße", "strasse", "données", "DONNEES",
		"中文 text", "a_b", "a%b", "50% off", "😀 smile", "x😀y", "tab\there", "quartz maple 42"}
	patterns := []string{"", "%", "_", "a", "A", "%a%", "%ACT%", "act%", "%ive", "Act_ve", "_ctive", "%s_r%",
		"%é%", "%E%", "%文%", "a\\_b", "a\\%b", "%\\%%", "%_%", "%😀%", "x_y", "%zzqxjw%", "%a%e%", "__"}
	for _, collation := range []string{"utf8mb4_general_ci", "utf8_general_ci"} {
		collator := GetCollator(collation)
		for _, pat := range patterns {
			keyPattern, ok := NewSortKeyPattern(collation)
			require.True(t, ok, collation)
			keyPattern.Compile(pat, '\\')
			strPattern := collator.Pattern()
			strPattern.Compile(pat, '\\')
			for _, v := range values {
				require.Equalf(t, strPattern.DoMatch(v), keyPattern.DoMatch(collator.Key(v)),
					"collation %s value %q pattern %q", collation, v, pat)
			}
		}
	}

	// The key drops trailing spaces, so only the key matches here. Estimation accepts this.
	collator := GetCollator("utf8mb4_general_ci")
	keyPattern, _ := NewSortKeyPattern("utf8mb4_general_ci")
	keyPattern.Compile("%a", '\\')
	require.True(t, keyPattern.DoMatch(collator.Key("a  ")))
	// A key that is not a whole number of weights never matches.
	require.False(t, keyPattern.DoMatch([]byte{0x00, 0x41, 0x00}))
}
