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

package archtest

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	root := filepath.Join("..", "..", "..")
	if _, err := os.Stat(filepath.Join(root, "go.mod")); os.IsNotExist(err) && os.Getenv("TEST_SRCDIR") != "" {
		t.Skip("repo source tree not present in Bazel runfiles")
	}
	return root
}

// TestHTTPAPIDocSync enforces that every HTTP endpoint registered in pkg/server
// is documented in docs/tidb_http_api.md. Replaces pkg/server/AGENTS.md prose.
func TestHTTPAPIDocSync(t *testing.T) {
	root := repoRoot(t)
	docBytes, err := os.ReadFile(filepath.Join(root, "docs", "tidb_http_api.md"))
	require.NoError(t, err)
	doc := string(docBytes)

	serverDir := filepath.Join(root, "pkg", "server")
	entries, err := os.ReadDir(serverDir)
	require.NoError(t, err)

	fset := token.NewFileSet()
	routes := make(map[string]struct{})
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(serverDir, name), nil, 0)
		require.NoError(t, err)
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || len(call.Args) == 0 {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok || (sel.Sel.Name != "Handle" && sel.Sel.Name != "HandleFunc") {
				return true
			}
			lit, ok := call.Args[0].(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				return true
			}
			route, err := strconv.Unquote(lit.Value)
			if err == nil && strings.HasPrefix(route, "/") {
				routes[route] = struct{}{}
			}
			return true
		})
	}
	require.NotEmpty(t, routes, "expected registered HTTP routes in pkg/server")

	// Frozen allowlist of legacy internal/debug/test routes predating doc enforcement.
	// Do NOT add new routes here; document them in docs/tidb_http_api.md instead.
	legacyUndocumented := map[string]struct{}{
		"/config":                                    {},
		"/covdata":                                   {},
		"/debug/gogc":                                {},
		"/debug/traceevent":                          {},
		"/extract_task/dump":                         {},
		"/labels":                                    {},
		"/metrics/profile":                           {},
		"/optimize_trace/dump/{filename}":            {},
		"/owner_manager/auto_id_service":             {},
		"/schema_storage":                            {},
		"/schema_storage/{db}":                       {},
		"/schema_storage/{db}/{table}":               {},
		"/stats/priority-queue":                      {},
		"/tables/{colID}/{colTp}/{colFlag}/{colLen}": {},
		"/tables/{db}/{table}/disk-usage":            {},
		"/tables/{db}/{table}/ranges":                {},
		"/test/{mod}/{op}":                           {},
		"/test/ddl/hook":                             {},
		"/test/ttl/trigger/{db}/{table}":             {},
		"/tiflash/replica-deprecated":                {},
		"/web/trace":                                 {},
	}

	paramRe := regexp.MustCompile(`\{[^}]+\}`)
	isDocumented := func(route string) bool {
		if strings.Contains(doc, route) {
			return true
		}
		base := paramRe.ReplaceAllString(route, "")
		return len(base) > 3 && strings.Contains(doc, base)
	}

	var undocumented []string
	for route := range routes {
		if isDocumented(route) {
			_, inLegacy := legacyUndocumented[route]
			require.False(t, inLegacy, "route %q is now documented in docs/tidb_http_api.md; remove it from legacyUndocumented", route)
			continue
		}
		if _, ok := legacyUndocumented[route]; !ok {
			undocumented = append(undocumented, route)
		}
	}
	sort.Strings(undocumented)
	require.Empty(t, undocumented,
		"new or renamed HTTP routes must be documented in docs/tidb_http_api.md (including method, params, example, and runtime gate if any): %v",
		undocumented)

	var staleAllowlist []string
	for route := range legacyUndocumented {
		if _, ok := routes[route]; !ok {
			staleAllowlist = append(staleAllowlist, route)
		}
	}
	sort.Strings(staleAllowlist)
	require.Empty(t, staleAllowlist, "removed routes must be removed from legacyUndocumented: %v", staleAllowlist)
}

// TestExecutorImportBoundaries enforces architecture import rules that previously
// lived only as prose in docs/agents/architecture-index.md:
//   - pkg/executor production files must not import pkg/dxf/importinto directly.
//   - pkg/executor/importer production files must not import pkg/planner/core.
func TestExecutorImportBoundaries(t *testing.T) {
	root := repoRoot(t)
	checkDir := func(relDir string, isForbidden func(string) bool) {
		t.Helper()
		dir := filepath.Join(root, relDir)
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		fset := token.NewFileSet()
		for _, entry := range entries {
			name := entry.Name()
			if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				continue
			}
			file, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, parser.ImportsOnly)
			require.NoError(t, err)
			for _, imp := range file.Imports {
				p, err := strconv.Unquote(imp.Path.Value)
				require.NoError(t, err)
				require.False(t, isForbidden(p), "%s/%s must not import %s", relDir, name, p)
			}
		}
	}

	checkDir(filepath.Join("pkg", "executor"), func(p string) bool {
		return p == "github.com/pingcap/tidb/pkg/dxf/importinto"
	})
	checkDir(filepath.Join("pkg", "executor", "importer"), func(p string) bool {
		return p == "github.com/pingcap/tidb/pkg/planner/core" ||
			strings.HasPrefix(p, "github.com/pingcap/tidb/pkg/planner/core/")
	})
}
