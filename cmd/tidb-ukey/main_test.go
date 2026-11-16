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

package main

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The binding embeds the device-reported serial number, which is untrusted:
// quotes and backslashes in it must not break out of the string literal.
func TestAccountSQLEscapesUntrustedParts(t *testing.T) {
	for _, serial := range []string{
		"K1426230902B1477",
		`x'; DROP TABLE mysql.user; --`,
		`x\'; DROP TABLE mysql.user; --`,
		`a\b'c`,
	} {
		binding := "ukey1:" + serial + ":0:AAAA"
		sql, err := accountSQL("CREATE", "al'ice", "127.0.0.1", binding)
		require.NoError(t, err)
		require.True(t, strings.HasPrefix(sql, "CREATE USER '"), sql)
		// The binding literal must round-trip: it is a single quoted literal
		// that unescapes back to the original binding.
		const marker = " AS '"
		idx := strings.LastIndex(sql, marker)
		require.Greater(t, idx, 0)
		literal := sql[idx+len(marker) : len(sql)-1]
		require.Equal(t, binding, unescapeSQLLiteral(literal))
	}
}

func unescapeSQLLiteral(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
		}
		b.WriteByte(s[i])
	}
	return b.String()
}
