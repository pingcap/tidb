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

package variable

import (
	"sort"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/stretchr/testify/require"
)

// TestSensitiveSysVarAudit enforces that every global/instance string system
// variable whose name suggests it may hold credentials, keys, tokens, URIs,
// or sensitive config either sets IsSensitive: true or is explicitly justified
// in nonSensitiveSecretNamedAllowlist.
func TestSensitiveSysVarAudit(t *testing.T) {
	sensitiveTokens := []string{
		"password", "passwd", "pwd", "secret", "token", "credential",
		"api_key", "apikey", "access_key", "private_key", "ssl_key",
		"kms", "init_connect", "init_slave", "cloud_storage_uri",
		"trace_event",
	}

	// Explicitly reviewed non-secret (or getter-redacted) variables whose names
	// match a sensitive token above. Adding a new secret-bearing variable MUST
	// set IsSensitive: true (and add masking coverage) instead of extending this map.
	nonSensitiveSecretNamedAllowlist := map[string]string{
		vardef.TiDBCloudStorageURI:          "getter redacts URL credentials via ast.RedactURL; covered by global_variables_test.go",
		"ssl_key":                           "server TLS key file path, not secret key material (ScopeNone)",
		"sha256_password_proxy_users":       "noop boolean-like compatibility setting",
		"mysql_native_password_proxy_users": "noop boolean-like compatibility setting",
		"innodb_ft_min_token_size":          "fulltext parser token length",
		"innodb_ft_max_token_size":          "fulltext parser token length",
	}

	matchesSensitiveToken := func(name string) bool {
		lower := strings.ToLower(name)
		for _, tok := range sensitiveTokens {
			if strings.Contains(lower, tok) {
				return true
			}
		}
		return false
	}

	allVars := GetSysVars()
	var missingSensitive []string
	for name, sv := range allVars {
		if sv.Scope == vardef.ScopeSession {
			continue
		}
		// Only string-typed (or untyped default-string) variables can hold arbitrary secret text.
		if sv.Type != 0 && sv.Type != vardef.TypeStr {
			continue
		}
		if !matchesSensitiveToken(name) {
			continue
		}
		if sv.IsSensitive {
			_, inAllowlist := nonSensitiveSecretNamedAllowlist[name]
			require.False(t, inAllowlist, "variable %q sets IsSensitive: true; remove it from nonSensitiveSecretNamedAllowlist", name)
			continue
		}
		if _, ok := nonSensitiveSecretNamedAllowlist[name]; !ok {
			missingSensitive = append(missingSensitive, name)
		}
	}
	sort.Strings(missingSensitive)
	require.Empty(t, missingSensitive,
		"string system variable(s) with secret-like names must set SysVar.IsSensitive = true (or document non-secret contract in nonSensitiveSecretNamedAllowlist): %v",
		missingSensitive)

	var staleAllowlist []string
	for name := range nonSensitiveSecretNamedAllowlist {
		sv, ok := allVars[name]
		if !ok || sv.Scope == vardef.ScopeSession || (sv.Type != 0 && sv.Type != vardef.TypeStr) || !matchesSensitiveToken(name) {
			staleAllowlist = append(staleAllowlist, name)
		}
	}
	sort.Strings(staleAllowlist)
	require.Empty(t, staleAllowlist, "stale entries in nonSensitiveSecretNamedAllowlist: %v", staleAllowlist)
}
