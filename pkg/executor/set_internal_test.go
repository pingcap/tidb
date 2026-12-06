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

package executor

import (
	"testing"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/stretchr/testify/require"
)

func TestRedactSysVarValue(t *testing.T) {
	for _, name := range []string{
		vardef.TiDBExpEmbedJinaAIAPIKey,
		vardef.TiDBExpEmbedOpenAIAPIKey,
		vardef.TiDBExpEmbedCohereAPIKey,
		vardef.TiDBExpEmbedHuggingFaceAPIKey,
		vardef.TiDBExpEmbedNvidiaNIMAPIKey,
		vardef.TiDBExpEmbedGeminiAPIKey,
	} {
		require.Equal(t, vardef.MaskPwd, redactSysVarValue(name, "secret-api-key"))
		require.Empty(t, redactSysVarValue(name, ""))
	}
	// Every registered IsSensitive sysvar (including newly added ones) must be redacted automatically.
	for name, sv := range variable.GetSysVars() {
		if sv.IsSensitive {
			require.Equal(t, vardef.MaskPwd, redactSysVarValue(name, "secret-val"), name)
			require.Empty(t, redactSysVarValue(name, ""), name)
		}
	}
	const customVar = "test_dynamic_sensitive_sysvar"
	variable.RegisterSysVar(&variable.SysVar{Name: customVar, Scope: vardef.ScopeGlobal, Type: vardef.TypeStr, IsSensitive: true})
	t.Cleanup(func() { variable.UnregisterSysVar(customVar) })
	require.Equal(t, vardef.MaskPwd, redactSysVarValue(customVar, "secret-token"))
	require.Empty(t, redactSysVarValue(customVar, ""))

	require.Equal(t, "ordinary-value", redactSysVarValue("ordinary-variable", "ordinary-value"))
	storageURL := "s3://bucket?secret-access-key=secret"
	require.Equal(t, ast.RedactURL(storageURL), redactSysVarValue(
		vardef.TiDBCloudStorageURI,
		storageURL,
	))
}
