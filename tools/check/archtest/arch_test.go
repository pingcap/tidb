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
			if !ok || (sel.Sel.Name != "Handle" && sel.Sel.Name != "HandleFunc" && sel.Sel.Name != "PathPrefix") {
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
		"/":                               {},
		"/config":                         {},
		"/covdata":                        {},
		"/debug/gogc":                     {},
		"/debug/traceevent":               {},
		"/extract_task/dump":              {},
		"/fail/":                          {},
		"/labels":                         {},
		"/metrics/profile":                {},
		"/optimize_trace/dump/{filename}": {},
		"/owner_manager/auto_id_service":  {},
		"/schema_storage":                 {},
		"/schema_storage/{db}":            {},
		"/schema_storage/{db}/{table}":    {},
		"/static/":                        {},
		"/stats/priority-queue":           {},
		"/tables/{colID}/{colTp}/{colFlag}/{colLen}": {},
		"/tables/{db}/{table}/disk-usage":            {},
		"/tables/{db}/{table}/ranges":                {},
		"/test/{mod}/{op}":                           {},
		"/test/ddl/hook":                             {},
		"/test/ttl/trigger/{db}/{table}":             {},
		"/tiflash/replica-deprecated":                {},
		"/web/trace":                                 {},
		"/web/trace/":                                {},
	}

	paramRe := regexp.MustCompile(`\{[^}]+\}|<[^>]+>`)
	normalizeRoute := func(r string) string {
		r = strings.SplitN(r, "?", 2)[0]
		r = strings.TrimRight(r, ".,;:\"'`)")
		norm := paramRe.ReplaceAllString(r, "{}")
		if len(norm) > 1 {
			norm = strings.TrimRight(norm, "/")
		}
		return norm
	}

	// Extract all endpoint path tokens mentioned in docs/tidb_http_api.md (after HTTP verbs,
	// host:port URLs, or inside backticks) and normalize parameter placeholders without dropping segments.
	docPathRe := regexp.MustCompile(`(?:https?://[^\s` + "`" + `"'/]+|\b(?:GET|POST|PUT|DELETE|PATCH|HEAD)\s+|` + "`" + `)(/[A-Za-z0-9_./{}:<>-]*)`)
	documentedPaths := make(map[string]struct{})
	for _, m := range docPathRe.FindAllStringSubmatch(doc, -1) {
		documentedPaths[normalizeRoute(m[1])] = struct{}{}
	}
	isDocumented := func(route string) bool {
		_, ok := documentedPaths[normalizeRoute(route)]
		return ok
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

// TestAgentDocsHygiene mechanically verifies all agent-facing markdown docs:
//   - repo-relative path references exist,
//   - referenced `make <target>` targets exist in Makefile,
//   - normative keywords (MUST/SHOULD/MAY/MUST NOT) are not wrapped in backticks,
//   - symlinks under .claude/skills (if present) are not broken.
func TestAgentDocsHygiene(t *testing.T) {
	root := repoRoot(t)

	var docFiles []string
	seen := make(map[string]struct{})
	addDoc := func(rel string) {
		rel = filepath.Clean(rel)
		if _, ok := seen[rel]; !ok {
			seen[rel] = struct{}{}
			docFiles = append(docFiles, rel)
		}
	}

	for _, name := range []string{"AGENTS.md", "CLAUDE.md", "PLANS.md"} {
		if info, err := os.Stat(filepath.Join(root, name)); err == nil && !info.IsDir() {
			addDoc(name)
		}
	}
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			base := d.Name()
			if base == ".git" || base == "vendor" || base == "node_modules" {
				return filepath.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		name := d.Name()
		if name == "AGENTS.md" || name == "SKILL.md" ||
			(strings.HasPrefix(relSlash, "docs/agents/") && strings.HasSuffix(name, ".md")) ||
			(strings.HasPrefix(relSlash, ".agents/skills/") && strings.HasSuffix(name, ".md")) {
			addDoc(relSlash)
		}
		return nil
	})
	require.NoError(t, err)
	sort.Strings(docFiles)

	// Verify .claude/skills symlinks if directory exists.
	claudeSkills := filepath.Join(root, ".claude", "skills")
	if entries, err := os.ReadDir(claudeSkills); err == nil {
		for _, entry := range entries {
			p := filepath.Join(claudeSkills, entry.Name())
			_, statErr := os.Stat(p)
			require.NoError(t, statErr, "broken symlink in .claude/skills: %s", entry.Name())
		}
	}

	// Collect valid Makefile targets.
	makeTargets := make(map[string]struct{})
	if mkBytes, err := os.ReadFile(filepath.Join(root, "Makefile")); err == nil {
		targetRe := regexp.MustCompile(`^([A-Za-z0-9_.-]+)\s*:`)
		for _, line := range strings.Split(string(mkBytes), "\n") {
			if m := targetRe.FindStringSubmatch(line); len(m) == 2 {
				makeTargets[m[1]] = struct{}{}
			}
		}
	}

	normativeRe := regexp.MustCompile("`(MUST(?: NOT)?|SHOULD|MAY)`")
	backtickSpanRe := regexp.MustCompile("`([^`]+)`")
	pathTokenRe := regexp.MustCompile(`(?:\./)?((?:\.agents|\.claude|\.github|docs|pkg|tools|tests|br|dumpling|lightning|cmd)/[A-Za-z0-9_./<>*{}$-]+)`)
	makeBtRe := regexp.MustCompile("`make\\s+([a-zA-Z0-9_-]+)(?:\\s[^`]*)?`")
	makeCmdRe := regexp.MustCompile(`^\s*make\s+([a-zA-Z0-9_-]+)\b`)

	for _, rel := range docFiles {
		data, err := os.ReadFile(filepath.Join(root, rel))
		require.NoError(t, err)
		inFence := false
		for idx, line := range strings.Split(string(data), "\n") {
			lineno := idx + 1
			trimmed := strings.TrimSpace(line)
			if strings.HasPrefix(trimmed, "```") {
				inFence = !inFence
				continue
			}
			if !inFence {
				require.False(t, normativeRe.MatchString(line), "%s:%d: normative keyword wrapped in backticks", rel, lineno)
			}
			var spans []string
			if inFence {
				spans = []string{line}
			} else {
				for _, sm := range backtickSpanRe.FindAllStringSubmatch(line, -1) {
					spans = append(spans, sm[1])
				}
			}
			for _, span := range spans {
				for _, m := range pathTokenRe.FindAllStringSubmatch(span, -1) {
					ref := strings.TrimRight(m[1], "/.,;:")
					if strings.ContainsAny(ref, "*<>{}$") || strings.Contains(ref, "...") {
						continue
					}
					if strings.HasPrefix(ref, "tools/bin/") || strings.HasPrefix(ref, "pkg/example/") {
						continue
					}
					_, statErr := os.Stat(filepath.Join(root, ref))
					require.NoError(t, statErr, "%s:%d: missing path reference %q", rel, lineno, ref)
				}
			}
			var targets []string
			for _, m := range makeBtRe.FindAllStringSubmatch(line, -1) {
				targets = append(targets, m[1])
			}
			if inFence {
				if m := makeCmdRe.FindStringSubmatch(line); len(m) == 2 {
					targets = append(targets, m[1])
				}
			}
			for _, target := range targets {
				if strings.HasPrefix(target, "<") || len(makeTargets) == 0 {
					continue
				}
				_, ok := makeTargets[target]
				require.True(t, ok, "%s:%d: unknown Makefile target 'make %s'", rel, lineno, target)
			}
		}
	}
}
