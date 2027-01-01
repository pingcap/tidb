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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"
)

type verdictKind string

const (
	verdictPass           verdictKind = "PASS"
	verdictFail           verdictKind = "FAIL"
	verdictSkip           verdictKind = "SKIP"
	verdictError          verdictKind = "ERROR"
	pkgOutcomePass        string      = "PASS"
	pkgOutcomePartialPass string      = "PARTIAL_PASS"
	pkgOutcomeRed         string      = "RED"
	pkgOutcomeCompileErr  string      = "COMPILE_COUPLED"
	pkgOutcomeSetupFail   string      = "SETUP_FAIL"
	pkgOutcomeNoTestsRan  string      = "NO_TESTS_RAN"
	pkgOutcomeUnknownFail string      = "UNKNOWN_FAIL"
)

type diffPlan struct {
	prodRestore []string // files to checkout from base (modified, deleted, or old path of rename)
	prodRemove  []string // files to delete when reverting to base (added, or new path of rename)
	prodAll     []string // all non-test .go paths in head/base for failpoint diff scan
	testFiles   []string // non-deleted *_test.go files in head
}

type hunkChanges struct {
	modified    []int // lines added or modified in head (count > 0)
	pureDeletes []int // anchor line in head for pure deletions (count == 0)
}

type goTestEvent struct {
	Action  string `json:"Action"`
	Package string `json:"Package"`
	Test    string `json:"Test"`
	Output  string `json:"Output"`
}

type pkgBaseResult struct {
	Pkg          string
	Tests        []string
	Outcome      string
	FailedTests  []string
	RanTests     []string
	PassedTests  []string
	SkippedTests []string
	CompileLines []string
	TailOutput   string
	Duration     time.Duration
}

type verdict struct {
	Kind   verdictKind
	Reason string
	Detail string
}

type options struct {
	repo            string
	base            string
	head            string
	tags            string
	pkgs            string
	timeout         time.Duration
	skipHead        bool
	enableFailpoint bool
}

var (
	reHunk      = regexp.MustCompile(`^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@`)
	reFailpoint = regexp.MustCompile(`failpoint\.Inject(?:Call)?\s*\(\s*"([^"]+)"`)
)

var gitOverrideEnvKeys = map[string]bool{
	"GIT_DIR":                          true,
	"GIT_WORK_TREE":                    true,
	"GIT_INDEX_FILE":                   true,
	"GIT_COMMON_DIR":                   true,
	"GIT_OBJECT_DIRECTORY":             true,
	"GIT_ALTERNATE_OBJECT_DIRECTORIES": true,
	"GIT_PREFIX":                       true,
	"GIT_SUPER_PREFIX":                 true,
}

func main() {
	var opts options
	flag.StringVar(&opts.repo, "repo", ".", "Path to git repository")
	flag.StringVar(&opts.base, "base", firstNonEmpty(os.Getenv("PULL_BASE_SHA"), "HEAD~1"), "Base git revision")
	flag.StringVar(&opts.head, "head", firstNonEmpty(os.Getenv("PULL_PULL_SHA"), "HEAD"), "Head git revision")
	flag.StringVar(&opts.tags, "tags", "intest", "Go build tags passed to go test")
	flag.StringVar(&opts.pkgs, "pkgs", "", "Optional comma-separated package paths to restrict checks")
	flag.DurationVar(&opts.timeout, "timeout", 2*time.Minute, "Per-package go test timeout")
	flag.BoolVar(&opts.skipHead, "skip-head", false, "Skip running target tests on HEAD before reverting production files")
	flag.BoolVar(&opts.enableFailpoint, "enable-failpoint", false, "Run make failpoint-enable in the temporary worktree before testing")
	flag.Parse()

	code := runCLI(opts, os.Stdout, os.Stderr)
	os.Exit(code)
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func runCLI(opts options, stdout, stderr io.Writer) int {
	repoAbs, err := filepath.Abs(opts.repo)
	if err != nil {
		fmt.Fprintf(stderr, "resolve repo path: %v\n", err)
		return 2
	}

	baseSHA, err := gitOutput(repoAbs, "rev-parse", "--verify", opts.base+"^{commit}")
	if err != nil {
		fmt.Fprintf(stderr, "resolve base revision %q: %v\n", opts.base, err)
		return 2
	}
	headSHA, err := gitOutput(repoAbs, "rev-parse", "--verify", opts.head+"^{commit}")
	if err != nil {
		fmt.Fprintf(stderr, "resolve head revision %q: %v\n", opts.head, err)
		return 2
	}

	nameStatusRaw, err := gitOutputRaw(repoAbs, "diff", "-z", "--name-status", baseSHA+".."+headSHA)
	if err != nil {
		fmt.Fprintf(stderr, "git diff -z --name-status failed: %v\n", err)
		return 2
	}

	plan := parseDiffStatusZ(nameStatusRaw)
	if len(plan.prodAll) == 0 || len(plan.testFiles) == 0 {
		fmt.Fprintf(stdout, "VERDICT: %s (not a prod+test diff: prod=%d, test=%d)\n",
			verdictSkip, len(plan.prodAll), len(plan.testFiles))
		return 0
	}

	diffArgs := append([]string{"diff", "-U0", baseSHA + ".." + headSHA, "--"}, plan.prodAll...)
	prodDiff, diffErr := gitOutput(repoAbs, diffArgs...)
	var newFailpoints []failpointRef
	if diffErr == nil {
		candidates := detectAddedFailpointsInDiff(prodDiff)
		newFailpoints = filterTrulyNewFailpoints(repoAbs, baseSHA, candidates)
	}
	newFailpointLabels := formatFailpointRefs(newFailpoints)

	wtDir, err := os.MkdirTemp("", "revert-red-*")
	if err != nil {
		fmt.Fprintf(stderr, "create temp dir: %v\n", err)
		return 2
	}
	if err := os.RemoveAll(wtDir); err != nil {
		fmt.Fprintf(stderr, "prepare worktree path: %v\n", err)
		return 2
	}
	if _, err := gitOutput(repoAbs, "worktree", "add", "--detach", "--quiet", wtDir, headSHA); err != nil {
		fmt.Fprintf(stderr, "git worktree add failed: %v\n", err)
		return 2
	}
	defer func() {
		_, _ = gitOutput(repoAbs, "worktree", "remove", "--force", wtDir)
		_ = os.RemoveAll(wtDir)
	}()

	activeTags := buildTagSet(opts.tags)
	pkgTests, skippedBuildFiles, skippedExternalFiles, err := collectChangedTests(repoAbs, wtDir, baseSHA, headSHA, plan.testFiles, activeTags)
	if err != nil {
		fmt.Fprintf(stderr, "extract changed tests: %v\n", err)
		return 2
	}
	if opts.pkgs != "" {
		allow := parseCSVSet(opts.pkgs)
		for pkg := range pkgTests {
			if !allow[pkg] {
				delete(pkgTests, pkg)
			}
		}
	}
	// Exclude only selected tests that depend on newly added production failpoints
	// (directly or via helpers/constants/vars/TestMain/init), keeping independent
	// sibling tests eligible for execution.
	skippedNewFPTests := map[string][]string{}
	if len(newFailpoints) > 0 {
		for _, pkg := range sortedKeys(pkgTests) {
			remaining, skipped := filterTestsReferencingNewFailpoints(
				filepath.Join(wtDir, filepath.FromSlash(pkg)),
				pkg,
				pkgTests[pkg],
				newFailpoints,
				activeTags,
			)
			for testName, fps := range skipped {
				skippedNewFPTests[pkg+":"+testName] = fps
			}
			if len(remaining) == 0 {
				delete(pkgTests, pkg)
			} else {
				pkgTests[pkg] = remaining
			}
		}
	}
	if len(pkgTests) == 0 {
		if len(skippedNewFPTests) > 0 {
			if len(skippedExternalFiles) > 0 {
				fmt.Fprintf(stdout, "Skipped external-cluster test files: %v\n", skippedExternalFiles)
			}
			fmt.Fprintf(stdout, "VERDICT: %s (NEW-FAILPOINT: selected tests reference newly added failpoints: %v)\n",
				verdictSkip, skippedNewFPTests)
			return 0
		}
		fmt.Fprintf(stdout, "VERDICT: %s (no runnable changed Test* functions; build_tag_skipped=%v external_cluster_skipped=%v)\n",
			verdictSkip, skippedBuildFiles, skippedExternalFiles)
		return 0
	}

	pkgs := sortedKeys(pkgTests)
	fmt.Fprintf(stdout, "=== Revert-Red Check: %s..%s ===\n", shortSHA(baseSHA), shortSHA(headSHA))
	fmt.Fprintf(stdout, "Production files to revert: restore=%d remove=%d | New failpoints: %s\n",
		len(plan.prodRestore), len(plan.prodRemove), formatListOrNone(newFailpointLabels))
	if len(skippedExternalFiles) > 0 {
		fmt.Fprintf(stdout, "Skipped external-cluster test files: %v\n", skippedExternalFiles)
	}
	if len(skippedNewFPTests) > 0 {
		fmt.Fprintf(stdout, "Skipped tests referencing new failpoints: %v\n", skippedNewFPTests)
	}

	if opts.enableFailpoint {
		if err := runMakeTarget(wtDir, "failpoint-enable"); err != nil {
			fmt.Fprintf(stderr, "make failpoint-enable failed: %v\n", err)
			return 2
		}
	}

	runnablePkgs := make([]string, 0, len(pkgs))
	if !opts.skipHead {
		for _, pkg := range pkgs {
			tests := pkgTests[pkg]
			rc, out, dur := runGoTestJSON(wtDir, pkg, tests, opts.tags, opts.timeout)
			headRes := classifyGoTestJSON(pkg, tests, rc, out, dur)
			fmt.Fprintf(stdout, "  [HEAD] ./%s (%s) -> rc=%d outcome=%s (%s)\n",
				pkg, strings.Join(tests, ","), rc, headRes.Outcome, dur.Round(100*time.Millisecond))
			if rc != 0 {
				fmt.Fprintf(stdout, "    HEAD test failed:\n%s\n", headRes.TailOutput)
				fmt.Fprintf(stdout, "VERDICT: %s (HEAD tests did not pass)\n", verdictError)
				return 2
			}
			if headRes.Outcome == pkgOutcomeNoTestsRan {
				fmt.Fprintf(stdout, "    HEAD ran 0 selected tests in ./%s; skipping package\n", pkg)
				continue
			}
			if headRes.Outcome == pkgOutcomePartialPass {
				fmt.Fprintf(stdout, "    HEAD skipped %v in ./%s; re-verifying reduced HEAD set %v\n",
					headRes.SkippedTests, pkg, headRes.PassedTests)
				rc2, out2, dur2 := runGoTestJSON(wtDir, pkg, headRes.PassedTests, opts.tags, opts.timeout)
				headRes2 := classifyGoTestJSON(pkg, headRes.PassedTests, rc2, out2, dur2)
				if rc2 != 0 || headRes2.Outcome != pkgOutcomePass {
					fmt.Fprintf(stdout, "    reduced HEAD set %v did not pass cleanly (rc=%d outcome=%s); skipping package\n",
						headRes.PassedTests, rc2, headRes2.Outcome)
					continue
				}
				pkgTests[pkg] = headRes.PassedTests
			}
			runnablePkgs = append(runnablePkgs, pkg)
		}
		if len(runnablePkgs) == 0 {
			fmt.Fprintf(stdout, "VERDICT: %s (no selected tests executed on HEAD)\n", verdictSkip)
			return 0
		}
	} else {
		runnablePkgs = pkgs
	}

	if opts.enableFailpoint {
		if err := runMakeTarget(wtDir, "failpoint-disable"); err != nil {
			fmt.Fprintf(stderr, "make failpoint-disable failed: %v\n", err)
			return 2
		}
	}

	if err := revertProductionFiles(wtDir, baseSHA, plan); err != nil {
		fmt.Fprintf(stderr, "revert production files to base: %v\n", err)
		return 2
	}

	if opts.enableFailpoint {
		if err := runMakeTarget(wtDir, "failpoint-enable"); err != nil {
			fmt.Fprintf(stderr, "make failpoint-enable on base failed: %v\n", err)
			return 2
		}
	}

	results := make([]pkgBaseResult, 0, len(runnablePkgs))
	for _, pkg := range runnablePkgs {
		tests := pkgTests[pkg]
		rc, out, dur := runGoTestJSON(wtDir, pkg, tests, opts.tags, opts.timeout)
		r := classifyGoTestJSON(pkg, tests, rc, out, dur)
		results = append(results, r)
		switch r.Outcome {
		case pkgOutcomePass:
			fmt.Fprintf(stdout, "  [BASE] ./%s (%s) -> PASS on base (%s) <-- did not fail!\n",
				pkg, strings.Join(r.PassedTests, ","), dur.Round(100*time.Millisecond))
		case pkgOutcomePartialPass:
			fmt.Fprintf(stdout, "  [BASE] ./%s -> PARTIAL_PASS on base (%s): passed=%v skipped=%v\n",
				pkg, dur.Round(100*time.Millisecond), r.PassedTests, r.SkippedTests)
		case pkgOutcomeRed:
			fmt.Fprintf(stdout, "  [BASE] ./%s -> RED as expected (%s): failed=%v\n",
				pkg, dur.Round(100*time.Millisecond), r.FailedTests)
		case pkgOutcomeCompileErr:
			fmt.Fprintf(stdout, "  [BASE] ./%s -> COMPILE-COUPLED (%s): %v\n",
				pkg, dur.Round(100*time.Millisecond), r.CompileLines)
		case pkgOutcomeNoTestsRan:
			fmt.Fprintf(stdout, "  [BASE] ./%s -> NO_TESTS_RAN (%s)\n",
				pkg, dur.Round(100*time.Millisecond))
		default:
			fmt.Fprintf(stdout, "  [BASE] ./%s -> %s (%s)\n",
				pkg, r.Outcome, dur.Round(100*time.Millisecond))
			if r.TailOutput != "" {
				fmt.Fprintf(stdout, "    base output tail:\n%s\n", r.TailOutput)
			}
		}
	}

	v := evaluateVerdict(results, newFailpointLabels, sortedKeys(skippedNewFPTests))
	if v.Detail != "" {
		fmt.Fprintf(stdout, "VERDICT: %s (%s: %s)\n", v.Kind, v.Reason, v.Detail)
	} else {
		fmt.Fprintf(stdout, "VERDICT: %s (%s)\n", v.Kind, v.Reason)
	}
	if v.Kind == verdictFail {
		return 1
	}
	return 0
}

func parseDiffStatusZ(raw []byte) diffPlan {
	var plan diffPlan
	restoreSet := map[string]bool{}
	removeSet := map[string]bool{}
	prodAllSet := map[string]bool{}
	testSet := map[string]bool{}

	tokens := bytes.Split(raw, []byte{0})
	for i := 0; i < len(tokens); {
		status := string(tokens[i])
		i++
		if status == "" {
			continue
		}
		switch {
		case strings.HasPrefix(status, "R") || strings.HasPrefix(status, "C"):
			if i+1 >= len(tokens) {
				break
			}
			oldPath := string(tokens[i])
			newPath := string(tokens[i+1])
			i += 2
			if strings.HasSuffix(oldPath, ".go") && !strings.HasSuffix(oldPath, "_test.go") {
				if strings.HasPrefix(status, "R") {
					restoreSet[oldPath] = true
				}
				prodAllSet[oldPath] = true
			}
			if strings.HasSuffix(newPath, ".go") {
				if strings.HasSuffix(newPath, "_test.go") {
					testSet[newPath] = true
				} else {
					removeSet[newPath] = true
					prodAllSet[newPath] = true
				}
			}
		default:
			if i >= len(tokens) {
				break
			}
			path := string(tokens[i])
			i++
			if !strings.HasSuffix(path, ".go") {
				continue
			}
			if strings.HasSuffix(path, "_test.go") {
				if !strings.HasPrefix(status, "D") {
					testSet[path] = true
				}
				continue
			}
			prodAllSet[path] = true
			switch {
			case strings.HasPrefix(status, "A"):
				removeSet[path] = true
			case strings.HasPrefix(status, "M"), strings.HasPrefix(status, "D"), strings.HasPrefix(status, "T"):
				restoreSet[path] = true
			}
		}
	}

	plan.prodRestore = sortedKeysBool(restoreSet)
	plan.prodRemove = sortedKeysBool(removeSet)
	plan.prodAll = sortedKeysBool(prodAllSet)
	plan.testFiles = sortedKeysBool(testSet)
	return plan
}

func parseHunkChanges(diff string) hunkChanges {
	modSeen := map[int]bool{}
	delSeen := map[int]bool{}
	var hc hunkChanges
	for _, line := range strings.Split(diff, "\n") {
		m := reHunk.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		start, err := strconv.Atoi(m[1])
		if err != nil {
			continue
		}
		count := 1
		if m[2] != "" {
			if c, err := strconv.Atoi(m[2]); err == nil {
				count = c
			}
		}
		if count <= 0 {
			if start > 0 && !delSeen[start] {
				delSeen[start] = true
				hc.pureDeletes = append(hc.pureDeletes, start)
			}
			continue
		}
		for ln := start; ln < start+count; ln++ {
			if !modSeen[ln] {
				modSeen[ln] = true
				hc.modified = append(hc.modified, ln)
			}
		}
	}
	sort.Ints(hc.modified)
	sort.Ints(hc.pureDeletes)
	return hc
}

type failpointRef struct {
	pkg  string
	name string
}

func (f failpointRef) String() string {
	if f.pkg == "" || f.pkg == "." {
		return f.name
	}
	return f.pkg + "/" + f.name
}

func formatFailpointRefs(refs []failpointRef) []string {
	out := make([]string, 0, len(refs))
	for _, r := range refs {
		out = append(out, r.String())
	}
	return out
}

func parseDiffHeaderPkg(line, prefix string) (string, bool) {
	if !strings.HasPrefix(line, prefix) {
		return "", false
	}
	p := strings.TrimSpace(strings.TrimPrefix(line, prefix))
	if p == "/dev/null" {
		return "", false
	}
	if strings.HasPrefix(p, "\"") {
		if unq, err := strconv.Unquote(p); err == nil {
			p = unq
		}
	}
	if strings.HasPrefix(p, "a/") || strings.HasPrefix(p, "b/") {
		p = p[2:]
	}
	return path.Dir(p), true
}

func detectAddedFailpointsInDiff(prodDiff string) []failpointRef {
	added := map[failpointRef]bool{}
	removed := map[failpointRef]bool{}
	oldPkg := "."
	newPkg := "."
	for _, line := range strings.Split(prodDiff, "\n") {
		if strings.HasPrefix(line, "--- ") {
			if p, ok := parseDiffHeaderPkg(line, "--- "); ok {
				oldPkg = p
			} else {
				oldPkg = "."
			}
			continue
		}
		if strings.HasPrefix(line, "+++ ") {
			if p, ok := parseDiffHeaderPkg(line, "+++ "); ok {
				newPkg = p
			} else {
				newPkg = "."
			}
			continue
		}
		if strings.HasPrefix(line, "+") && !strings.HasPrefix(line, "+++") {
			for _, m := range reFailpoint.FindAllStringSubmatch(line, -1) {
				if len(m) >= 2 {
					added[failpointRef{pkg: newPkg, name: m[1]}] = true
				}
			}
		} else if strings.HasPrefix(line, "-") && !strings.HasPrefix(line, "---") {
			for _, m := range reFailpoint.FindAllStringSubmatch(line, -1) {
				if len(m) >= 2 {
					removed[failpointRef{pkg: oldPkg, name: m[1]}] = true
				}
			}
		}
	}
	for fp := range removed {
		delete(added, fp)
	}
	out := make([]failpointRef, 0, len(added))
	for fp := range added {
		out = append(out, fp)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].pkg != out[j].pkg {
			return out[i].pkg < out[j].pkg
		}
		return out[i].name < out[j].name
	})
	return out
}

func filterTrulyNewFailpoints(repo, baseSHA string, candidates []failpointRef) []failpointRef {
	if len(candidates) == 0 {
		return nil
	}
	pkgs := map[string]bool{}
	for _, c := range candidates {
		pkgs[c.pkg] = true
	}
	existing := map[failpointRef]bool{}
	for _, pkgDir := range sortedKeysBool(pkgs) {
		lsArgs := []string{"ls-tree", "-z", "--name-only", baseSHA}
		if pkgDir != "" && pkgDir != "." {
			lsArgs = append(lsArgs, "--", pkgDir+"/")
		}
		raw, err := gitOutputRaw(repo, lsArgs...)
		if err != nil {
			continue
		}
		for _, tok := range bytes.Split(raw, []byte{0}) {
			filePath := string(tok)
			if filePath == "" || !strings.HasSuffix(filePath, ".go") || strings.HasSuffix(filePath, "_test.go") {
				continue
			}
			content, showErr := gitOutput(repo, "show", baseSHA+":"+filePath)
			if showErr != nil {
				continue
			}
			for _, m := range reFailpoint.FindAllStringSubmatch(content, -1) {
				if len(m) >= 2 {
					existing[failpointRef{pkg: pkgDir, name: m[1]}] = true
				}
			}
		}
	}
	trulyNew := make([]failpointRef, 0, len(candidates))
	for _, fp := range candidates {
		if !existing[fp] {
			trulyNew = append(trulyNew, fp)
		}
	}
	return trulyNew
}

func buildTagSet(userTags string) map[string]bool {
	tags := map[string]bool{
		runtime.GOOS:   true,
		runtime.GOARCH: true,
		"gc":           true,
	}
	if runtime.GOOS == "linux" || runtime.GOOS == "darwin" || runtime.GOOS == "freebsd" || runtime.GOOS == "openbsd" || runtime.GOOS == "netbsd" {
		tags["unix"] = true
	}
	if build.Default.CgoEnabled {
		tags["cgo"] = true
	}
	for _, rt := range build.Default.ReleaseTags {
		tags[rt] = true
	}
	for _, tt := range build.Default.ToolTags {
		tags[tt] = true
	}
	for _, t := range strings.FieldsFunc(userTags, func(r rune) bool { return r == ',' || r == ' ' }) {
		if t != "" {
			tags[t] = true
		}
	}
	return tags
}

func matchBuildFile(filePath string, src []byte, tags map[string]bool) bool {
	buildTags := make([]string, 0, len(tags))
	for t, enabled := range tags {
		if enabled {
			buildTags = append(buildTags, t)
		}
	}
	ctx := build.Default
	ctx.GOOS = runtime.GOOS
	ctx.GOARCH = runtime.GOARCH
	ctx.BuildTags = buildTags
	ctx.OpenFile = func(string) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(src)), nil
	}
	matched, err := ctx.MatchFile(filepath.Dir(filePath), filepath.Base(filePath))
	if err != nil {
		return false
	}
	return matched
}

func fileMatchesBuildConstraints(filePath string, src []byte, activeTags map[string]bool) bool {
	// Always exclude files that require the realtikv tag, even if --tags includes realtikv,
	// while still matching files constrained by !realtikv.
	if activeTags["realtikv"] {
		withoutRealTiKV := make(map[string]bool, len(activeTags))
		for k, v := range activeTags {
			if k != "realtikv" {
				withoutRealTiKV[k] = v
			}
		}
		if !matchBuildFile(filePath, src, withoutRealTiKV) {
			return false
		}
	}
	return matchBuildFile(filePath, src, activeTags)
}

var predeclaredTypes = map[string]bool{
	"any": true, "bool": true, "byte": true, "comparable": true,
	"complex64": true, "complex128": true, "error": true,
	"float32": true, "float64": true,
	"int": true, "int8": true, "int16": true, "int32": true, "int64": true,
	"rune": true, "string": true,
	"uint": true, "uint8": true, "uint16": true, "uint32": true, "uint64": true, "uintptr": true,
}

func isTypeExpr(expr ast.Expr, declaredTypes, declaredValues map[string]bool) bool {
	if expr == nil {
		return false
	}
	expr = ast.Unparen(expr)
	switch x := expr.(type) {
	case *ast.ArrayType, *ast.StructType, *ast.InterfaceType, *ast.MapType, *ast.ChanType, *ast.FuncType:
		return true
	case *ast.StarExpr:
		return isTypeExpr(x.X, declaredTypes, declaredValues)
	case *ast.Ident:
		if declaredValues[x.Name] {
			return false
		}
		return declaredTypes[x.Name] || predeclaredTypes[x.Name]
	default:
		return false
	}
}

func isTypeConversionCall(call *ast.CallExpr, declaredTypes, declaredValues map[string]bool) bool {
	if len(call.Args) != 1 {
		return false
	}
	return isTypeExpr(call.Fun, declaredTypes, declaredValues)
}

// exprHasCall reports whether expr contains an executable function call during
// package initialization. Uncalled closure literals and package-local/predeclared
// type conversions are treated as inert; qualified external conversions (e.g.,
// pkg.HandlerFunc(...)) are conservatively treated as calls because revertred
// stays AST-only without loading external package type information.
func exprHasCall(expr ast.Expr, declaredTypes, declaredValues map[string]bool) bool {
	found := false
	var walk func(ast.Node)
	walk = func(node ast.Node) {
		if node == nil || found {
			return
		}
		ast.Inspect(node, func(n ast.Node) bool {
			if found || n == nil {
				return false
			}
			switch x := n.(type) {
			case *ast.FuncLit:
				// Creating an uncalled closure does not execute its body during init.
				return false
			case *ast.CallExpr:
				if isTypeConversionCall(x, declaredTypes, declaredValues) {
					walk(x.Args[0])
					return false
				}
				found = true
				return false
			}
			return true
		})
	}
	walk(expr)
	return found
}

func literalMatchesFailpoint(val, testPkg string, fp failpointRef) bool {
	if strings.Contains(val, "/") {
		if fp.pkg == "" || fp.pkg == "." {
			return strings.HasSuffix(val, "/"+fp.name)
		}
		qualified := fp.pkg + "/" + fp.name
		return val == qualified || strings.HasSuffix(val, "/"+qualified)
	}
	return testPkg == fp.pkg && val == fp.name
}

// filterTestsReferencingNewFailpoints excludes only selected tests that depend
// on any newly added failpoint (directly or transitively via package-local
// helpers, methods, constants, vars, init(), or TestMain).
func filterTestsReferencingNewFailpoints(
	pkgDir, testPkg string,
	tests []string,
	newFailpoints []failpointRef,
	activeTags map[string]bool,
) ([]string, map[string][]string) {
	if len(newFailpoints) == 0 || len(tests) == 0 {
		return tests, nil
	}
	entries, err := os.ReadDir(pkgDir)
	if err != nil {
		return tests, nil
	}

	const initSym = "<init>"
	symKey := func(pkgClause, name string) string {
		return pkgClause + ":" + name
	}
	directFPs := map[string]map[string]bool{}
	refs := map[string]map[string]bool{}
	addDirectFP := func(sym, label string) {
		if directFPs[sym] == nil {
			directFPs[sym] = map[string]bool{}
		}
		directFPs[sym][label] = true
	}
	addRef := func(sym, target string) {
		if target == "" || target == "_" || target == sym {
			return
		}
		if refs[sym] == nil {
			refs[sym] = map[string]bool{}
		}
		refs[sym][target] = true
	}
	scanNode := func(pkgClause, sym string, node ast.Node) {
		if node == nil {
			return
		}
		ast.Inspect(node, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.BasicLit:
				if x.Kind != token.STRING {
					return true
				}
				val, unqErr := strconv.Unquote(x.Value)
				if unqErr != nil {
					return true
				}
				for _, fp := range newFailpoints {
					if literalMatchesFailpoint(val, testPkg, fp) {
						addDirectFP(sym, fp.String())
					}
				}
			case *ast.Ident:
				if x.Name != "" && x.Name != "_" {
					addRef(sym, symKey(pkgClause, x.Name))
				}
			}
			return true
		})
	}

	fset := token.NewFileSet()
	// Track declared type and value names per Go package clause (e.g., foo vs foo_test)
	// so shadowed predeclared names and cross-clause declarations never collide.
	pkgDeclaredTypes := map[string]map[string]bool{}
	pkgDeclaredValues := map[string]map[string]bool{}
	var parsedTestFiles []*ast.File
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") {
			continue
		}
		fullPath := filepath.Join(pkgDir, entry.Name())
		src, readErr := os.ReadFile(fullPath)
		if readErr != nil || !fileMatchesBuildConstraints(fullPath, src, activeTags) {
			continue
		}
		f, parseErr := parser.ParseFile(fset, fullPath, src, 0)
		if parseErr != nil {
			continue
		}
		pkgClause := ""
		if f.Name != nil {
			pkgClause = f.Name.Name
		}
		if pkgDeclaredTypes[pkgClause] == nil {
			pkgDeclaredTypes[pkgClause] = map[string]bool{}
		}
		if pkgDeclaredValues[pkgClause] == nil {
			pkgDeclaredValues[pkgClause] = map[string]bool{}
		}
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Recv == nil && d.Name != nil && d.Name.Name != "init" {
					pkgDeclaredValues[pkgClause][d.Name.Name] = true
				}
			case *ast.GenDecl:
				switch d.Tok {
				case token.TYPE:
					for _, spec := range d.Specs {
						if ts, ok := spec.(*ast.TypeSpec); ok && ts.Name != nil {
							pkgDeclaredTypes[pkgClause][ts.Name.Name] = true
						}
					}
				case token.VAR, token.CONST:
					for _, spec := range d.Specs {
						if vs, ok := spec.(*ast.ValueSpec); ok {
							for _, n := range vs.Names {
								if n != nil && n.Name != "_" {
									pkgDeclaredValues[pkgClause][n.Name] = true
								}
							}
						}
					}
				}
			}
		}
		if strings.HasSuffix(entry.Name(), "_test.go") {
			parsedTestFiles = append(parsedTestFiles, f)
		}
	}

	testPkgClauses := map[string][]string{}
	activeClauses := map[string]bool{}
	for _, f := range parsedTestFiles {
		pkgClause := ""
		if f.Name != nil {
			pkgClause = f.Name.Name
		}
		activeClauses[pkgClause] = true
		declaredTypes := pkgDeclaredTypes[pkgClause]
		declaredValues := pkgDeclaredValues[pkgClause]
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Name == nil {
					continue
				}
				name := d.Name.Name
				if d.Recv == nil && name == "init" {
					scanNode(pkgClause, symKey(pkgClause, initSym), d.Body)
					continue
				}
				if d.Recv == nil && strings.HasPrefix(name, "Test") {
					testPkgClauses[name] = append(testPkgClauses[name], pkgClause)
				}
				scanNode(pkgClause, symKey(pkgClause, name), d.Body)
			case *ast.GenDecl:
				if d.Tok != token.CONST && d.Tok != token.VAR {
					continue
				}
				var prevConstValues []ast.Expr
				for _, spec := range d.Specs {
					vs, ok := spec.(*ast.ValueSpec)
					if !ok {
						continue
					}
					vals := vs.Values
					if d.Tok == token.CONST {
						if len(vals) > 0 {
							prevConstValues = vals
						} else {
							vals = prevConstValues
						}
					}
					for i, name := range vs.Names {
						var val ast.Expr
						if i < len(vals) {
							val = vals[i]
						} else if len(vals) == 1 {
							val = vals[0]
						}
						if val == nil {
							continue
						}
						if name.Name == "_" {
							scanNode(pkgClause, symKey(pkgClause, initSym), val)
							continue
						}
						scanNode(pkgClause, symKey(pkgClause, name.Name), val)
						// Named package-level var initializers containing calls execute during
						// package initialization even if no test reads the variable.
						if d.Tok == token.VAR && exprHasCall(val, declaredTypes, declaredValues) {
							scanNode(pkgClause, symKey(pkgClause, initSym), val)
						}
					}
				}
			}
		}
	}

	reachableFPs := func(start string) []string {
		visited := map[string]bool{start: true}
		queue := []string{start}
		found := map[string]bool{}
		for len(queue) > 0 {
			cur := queue[0]
			queue = queue[1:]
			for fp := range directFPs[cur] {
				found[fp] = true
			}
			for nxt := range refs[cur] {
				if !visited[nxt] {
					visited[nxt] = true
					queue = append(queue, nxt)
				}
			}
		}
		return sortedKeysBool(found)
	}

	// If any active package clause's init() or TestMain references a new failpoint,
	// every test in the package binary depends on it.
	pkgWideFPs := map[string]bool{}
	for pkgClause := range activeClauses {
		for _, root := range []string{initSym, "TestMain"} {
			for _, fp := range reachableFPs(symKey(pkgClause, root)) {
				pkgWideFPs[fp] = true
			}
		}
	}
	pkgWideList := sortedKeysBool(pkgWideFPs)

	remaining := make([]string, 0, len(tests))
	skipped := map[string][]string{}
	for _, testName := range tests {
		if len(pkgWideList) > 0 {
			skipped[testName] = pkgWideList
			continue
		}
		matchedSet := map[string]bool{}
		for _, pkgClause := range testPkgClauses[testName] {
			for _, fp := range reachableFPs(symKey(pkgClause, testName)) {
				matchedSet[fp] = true
			}
		}
		if len(matchedSet) > 0 {
			skipped[testName] = sortedKeysBool(matchedSet)
			continue
		}
		remaining = append(remaining, testName)
	}
	return remaining, skipped
}

func extractChangedTestsFromFile(filePath string, hc hunkChanges, activeTags map[string]bool) ([]string, bool, error) {
	src, err := os.ReadFile(filePath)
	if err != nil {
		return nil, false, err
	}
	if !fileMatchesBuildConstraints(filePath, src, activeTags) {
		return nil, true, nil
	}
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, filePath, src, 0)
	if err != nil {
		return nil, false, err
	}

	seen := map[string]bool{}
	var tests []string
	for _, decl := range f.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv != nil || fn.Body == nil || !strings.HasPrefix(fn.Name.Name, "Test") {
			continue
		}
		if fn.Name.Name == "TestMain" {
			continue
		}
		startLine := fset.Position(fn.Pos()).Line
		endLine := fset.Position(fn.End()).Line
		matched := false
		for _, ln := range hc.modified {
			if ln >= startLine && ln <= endLine {
				matched = true
				break
			}
		}
		if !matched {
			// A zero-length deletion hunk anchors on the preceding surviving line.
			// Match from the opening line (deleting the first statement) up to before the closing '}',
			// so deleting a sibling test right after '}' does not select the preceding test.
			for _, ln := range hc.pureDeletes {
				if ln >= startLine && ln < endLine {
					matched = true
					break
				}
			}
		}
		if matched && !seen[fn.Name.Name] {
			seen[fn.Name.Name] = true
			tests = append(tests, fn.Name.Name)
		}
	}
	sort.Strings(tests)
	return tests, false, nil
}

// externalClusterTestPrefixes lists test trees that require an external cluster
// or external service/binary (e.g. real PD/TiKV, tidb-server, or LLM endpoint)
// and cannot run as standalone `go test` packages in revert-red-check.
var externalClusterTestPrefixes = []string{
	"tests/realtikvtest/",
	"tests/clusterintegrationtest/",
	"tests/globalkilltest/",
	"tests/graceshutdown/",
	"tests/readonlytest/",
	"tests/cncheckcert/",
	"tests/llmtest/",
}

func isExternalClusterTestFile(relPath string) bool {
	p := path.Clean(filepath.ToSlash(relPath))
	for _, prefix := range externalClusterTestPrefixes {
		if strings.HasPrefix(p, prefix) {
			return true
		}
	}
	return false
}

func collectChangedTests(repo, wtDir, baseSHA, headSHA string, testFiles []string, activeTags map[string]bool) (map[string][]string, []string, []string, error) {
	pkgTestSets := map[string]map[string]bool{}
	var skippedFiles []string
	var skippedExternalFiles []string
	for _, tf := range testFiles {
		if isExternalClusterTestFile(tf) {
			skippedExternalFiles = append(skippedExternalFiles, tf)
			continue
		}
		diff, err := gitOutput(repo, "diff", "-U0", baseSHA+".."+headSHA, "--", tf)
		if err != nil {
			return nil, nil, nil, err
		}
		hc := parseHunkChanges(diff)
		if len(hc.modified) == 0 && len(hc.pureDeletes) == 0 {
			continue
		}
		tests, skippedByTags, err := extractChangedTestsFromFile(filepath.Join(wtDir, tf), hc, activeTags)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("parse %s: %w", tf, err)
		}
		if skippedByTags {
			skippedFiles = append(skippedFiles, tf)
			continue
		}
		if len(tests) == 0 {
			continue
		}
		pkg := filepath.ToSlash(filepath.Dir(tf))
		if pkgTestSets[pkg] == nil {
			pkgTestSets[pkg] = map[string]bool{}
		}
		for _, tn := range tests {
			pkgTestSets[pkg][tn] = true
		}
	}
	result := make(map[string][]string, len(pkgTestSets))
	for pkg, set := range pkgTestSets {
		result[pkg] = sortedKeysBool(set)
	}
	return result, skippedFiles, skippedExternalFiles, nil
}

func revertProductionFiles(wtDir, baseSHA string, plan diffPlan) error {
	for _, p := range plan.prodRemove {
		full := filepath.Join(wtDir, p)
		if err := os.Remove(full); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if len(plan.prodRestore) > 0 {
		args := append([]string{"checkout", baseSHA, "--"}, plan.prodRestore...)
		if _, err := gitOutput(wtDir, args...); err != nil {
			return err
		}
	}
	return nil
}

func resolveModuleAndPkg(wtDir, repoRelPkg string) (string, string) {
	wtAbs, err := filepath.Abs(wtDir)
	if err != nil {
		return wtDir, "./" + repoRelPkg
	}
	cur := filepath.Join(wtAbs, filepath.FromSlash(repoRelPkg))
	for {
		if _, statErr := os.Stat(filepath.Join(cur, "go.mod")); statErr == nil {
			rel, relErr := filepath.Rel(cur, filepath.Join(wtAbs, filepath.FromSlash(repoRelPkg)))
			if relErr != nil || rel == "." {
				return cur, "."
			}
			return cur, "./" + filepath.ToSlash(rel)
		}
		if cur == wtAbs {
			break
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	if repoRelPkg == "." || repoRelPkg == "" {
		return wtAbs, "."
	}
	return wtAbs, "./" + repoRelPkg
}

func classifyGoTestJSON(pkg string, selectedTests []string, rc int, rawOut string, dur time.Duration) pkgBaseResult {
	res := pkgBaseResult{
		Pkg:      pkg,
		Tests:    selectedTests,
		Duration: dur,
	}
	selectedSet := make(map[string]bool, len(selectedTests))
	for _, t := range selectedTests {
		selectedSet[t] = true
	}

	var buildFail bool
	var buildLines []string
	rawLines := strings.Split(rawOut, "\n")
	plainLines := make([]string, 0, len(rawLines))
	ranSet := map[string]bool{}
	passedSet := map[string]bool{}
	skippedSet := map[string]bool{}
	activeTopSet := map[string]bool{}
	panickingTopSet := map[string]bool{}
	failedSet := map[string]bool{}

	for _, line := range rawLines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		var ev goTestEvent
		if strings.HasPrefix(trimmed, "{") && json.Unmarshal([]byte(trimmed), &ev) == nil && ev.Action != "" {
			topTest := ev.Test
			if idx := strings.IndexByte(topTest, '/'); idx >= 0 {
				topTest = topTest[:idx]
			}
			isTopSelected := ev.Test != "" && ev.Test == topTest && selectedSet[topTest]
			switch ev.Action {
			case "build-fail":
				buildFail = true
			case "build-output":
				outLine := strings.TrimSpace(ev.Output)
				if outLine != "" {
					buildLines = append(buildLines, outLine)
					plainLines = append(plainLines, outLine)
				}
			case "run":
				if ev.Test != "" && selectedSet[topTest] {
					ranSet[topTest] = true
					if isTopSelected {
						activeTopSet[topTest] = true
					}
				}
			case "pass":
				if isTopSelected {
					passedSet[topTest] = true
					delete(activeTopSet, topTest)
				}
			case "skip":
				if isTopSelected {
					skippedSet[topTest] = true
					delete(activeTopSet, topTest)
				}
			case "fail":
				if ev.Test != "" && selectedSet[topTest] {
					failedSet[ev.Test] = true
					ranSet[topTest] = true
					if isTopSelected {
						delete(activeTopSet, topTest)
					}
				}
			case "output":
				outLine := strings.TrimRight(ev.Output, "\r\n")
				if outLine != "" {
					plainLines = append(plainLines, outLine)
					if ev.Test != "" && selectedSet[topTest] && strings.Contains(outLine, "panic:") {
						panickingTopSet[topTest] = true
					}
				}
			}
			continue
		}
		// Non-JSON stderr line (e.g. build error or go tool error before JSON stream)
		plainLines = append(plainLines, trimmed)
		if strings.Contains(trimmed, "[build failed]") || strings.Contains(trimmed, "[setup failed]") {
			buildFail = true
		}
		if strings.Contains(trimmed, ".go:") {
			buildLines = append(buildLines, trimmed)
		}
	}

	res.RanTests = sortedKeysBool(ranSet)
	res.PassedTests = sortedKeysBool(passedSet)
	res.FailedTests = sortedKeysBool(failedSet)
	res.TailOutput = formatFailureOutput(plainLines, failureTailLimit)

	if buildFail {
		res.Outcome = pkgOutcomeCompileErr
		res.CompileLines = filterCompileLines(buildLines, 3)
		return res
	}
	if rc == 0 {
		if len(passedSet) == 0 {
			// Either 0 selected tests ran or all executed selected tests called t.Skip.
			res.Outcome = pkgOutcomeNoTestsRan
			return res
		}
		var skippedOrMissing []string
		for _, t := range selectedTests {
			if !passedSet[t] {
				skippedOrMissing = append(skippedOrMissing, t)
			}
		}
		if len(skippedOrMissing) > 0 {
			sort.Strings(skippedOrMissing)
			res.SkippedTests = skippedOrMissing
			res.Outcome = pkgOutcomePartialPass
			return res
		}
		res.Outcome = pkgOutcomePass
		return res
	}
	if len(res.FailedTests) > 0 {
		res.Outcome = pkgOutcomeRed
		return res
	}
	activePanicking := make([]string, 0, len(activeTopSet))
	for t := range activeTopSet {
		if panickingTopSet[t] {
			activePanicking = append(activePanicking, t)
		}
	}
	if len(activePanicking) > 0 {
		sort.Strings(activePanicking)
		res.Outcome = pkgOutcomeRed
		res.FailedTests = append([]string{"panic"}, activePanicking...)
		return res
	}
	if len(ranSet) == 0 || (len(activeTopSet) == 0 && (len(passedSet) > 0 || len(skippedSet) > 0)) {
		res.Outcome = pkgOutcomeSetupFail
		return res
	}
	res.Outcome = pkgOutcomeUnknownFail
	return res
}

func filterCompileLines(lines []string, limit int) []string {
	var out []string
	for _, l := range lines {
		if strings.Contains(l, ".go:") {
			out = append(out, l)
			if len(out) >= limit {
				break
			}
		}
	}
	if len(out) == 0 && len(lines) > 0 {
		if len(lines) > limit {
			return lines[:limit]
		}
		return lines
	}
	return out
}

func evaluateVerdict(results []pkgBaseResult, newFailpoints, skippedNewFPTests []string) verdict {
	var redTests []string
	var compilePkgs []string
	var setupFailPkgs []string
	var passedPkgs []string
	var partialDetails []string
	noTestsOnly := len(results) > 0

	for _, r := range results {
		if r.Outcome != pkgOutcomeNoTestsRan {
			noTestsOnly = false
		}
		switch r.Outcome {
		case pkgOutcomeRed:
			redTests = append(redTests, r.FailedTests...)
		case pkgOutcomeCompileErr:
			compilePkgs = append(compilePkgs, r.Pkg)
		case pkgOutcomeSetupFail:
			setupFailPkgs = append(setupFailPkgs, r.Pkg)
		case pkgOutcomePass:
			passedPkgs = append(passedPkgs, r.Pkg)
		case pkgOutcomePartialPass:
			partialDetails = append(partialDetails, fmt.Sprintf("%s(passed=%v,skipped=%v)", r.Pkg, r.PassedTests, r.SkippedTests))
		}
	}

	if len(redTests) > 0 {
		return verdict{
			Kind:   verdictPass,
			Reason: "REVERT-RED verified",
			Detail: strings.Join(redTests, ", "),
		}
	}
	if len(skippedNewFPTests) > 0 {
		return verdict{
			Kind:   verdictSkip,
			Reason: "NEW-FAILPOINT",
			Detail: fmt.Sprintf("failpoints=%v skipped_tests=%v", newFailpoints, skippedNewFPTests),
		}
	}
	if noTestsOnly {
		return verdict{
			Kind:   verdictSkip,
			Reason: "NO-TESTS-RAN",
			Detail: "selected tests did not execute under active build constraints",
		}
	}
	if len(passedPkgs) > 0 && len(partialDetails) == 0 && len(compilePkgs) == 0 && len(setupFailPkgs) == 0 && len(passedPkgs) == countNonNoTests(results) {
		return verdict{
			Kind:   verdictFail,
			Reason: "FAKE-GREEN",
			Detail: "all executed changed tests still passed after reverting production files to base",
		}
	}
	if len(partialDetails) > 0 && len(compilePkgs) == 0 && len(setupFailPkgs) == 0 {
		return verdict{
			Kind:   verdictSkip,
			Reason: "PARTIAL-EXECUTION",
			Detail: "some selected tests were skipped/unexecuted on base: " + strings.Join(partialDetails, "; "),
		}
	}
	if len(compilePkgs) > 0 {
		if len(newFailpoints) > 0 {
			return verdict{
				Kind:   verdictSkip,
				Reason: "NEW-FAILPOINT",
				Detail: strings.Join(newFailpoints, ", "),
			}
		}
		return verdict{
			Kind:   verdictSkip,
			Reason: "COMPILE-COUPLED",
			Detail: "white-box tests reference new symbols in " + strings.Join(compilePkgs, ", "),
		}
	}
	if len(setupFailPkgs) > 0 {
		return verdict{
			Kind:   verdictSkip,
			Reason: "SETUP-FAIL",
			Detail: "base test setup/init failed before selected tests ran in " + strings.Join(setupFailPkgs, ", "),
		}
	}
	return verdict{
		Kind:   verdictSkip,
		Reason: "INCONCLUSIVE",
		Detail: "non-standard failure on base; see base output tail above",
	}
}

func countNonNoTests(results []pkgBaseResult) int {
	n := 0
	for _, r := range results {
		if r.Outcome != pkgOutcomeNoTestsRan {
			n++
		}
	}
	return n
}

func runGoTestJSON(wtDir, repoRelPkg string, tests []string, tags string, timeout time.Duration) (int, string, time.Duration) {
	modDir, pkgArg := resolveModuleAndPkg(wtDir, repoRelPkg)
	escaped := make([]string, len(tests))
	for i, t := range tests {
		escaped[i] = regexp.QuoteMeta(t)
	}
	pattern := "^(" + strings.Join(escaped, "|") + ")$"
	args := []string{"test", "-json", "-count=1", "-timeout=" + timeout.String(), "-run", pattern}
	if strings.TrimSpace(tags) != "" {
		args = append(args, "-tags="+tags)
	}
	args = append(args, pkgArg)

	ctx, cancel := context.WithTimeout(context.Background(), timeout+3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Dir = modDir
	cmd.Env = sanitizedGitEnv(os.Environ())
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	start := time.Now()
	err := cmd.Run()
	dur := time.Since(start)
	rc := 0
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			rc = exitErr.ExitCode()
		} else {
			rc = 1
		}
	}
	return rc, buf.String(), dur
}

func runMakeTarget(wtDir, target string) error {
	cmd := exec.Command("make", target)
	cmd.Dir = wtDir
	cmd.Env = sanitizedGitEnv(os.Environ())
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%w: %s", err, tailLines(string(out), 10))
	}
	return nil
}

func sanitizedGitEnv(baseEnv []string) []string {
	clean := make([]string, 0, len(baseEnv))
	for _, kv := range baseEnv {
		key := kv
		if idx := strings.IndexByte(kv, '='); idx >= 0 {
			key = kv[:idx]
		}
		if gitOverrideEnvKeys[key] {
			continue
		}
		clean = append(clean, kv)
	}
	return clean
}

func gitOutputRaw(dir string, args ...string) ([]byte, error) {
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = sanitizedGitEnv(os.Environ())
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("git %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return out, nil
}

func gitOutput(dir string, args ...string) (string, error) {
	out, err := gitOutputRaw(dir, args...)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

func parseCSVSet(s string) map[string]bool {
	set := map[string]bool{}
	for _, item := range strings.Split(s, ",") {
		item = strings.Trim(strings.TrimPrefix(strings.TrimSpace(item), "./"), "/")
		if item != "" {
			set[item] = true
		}
	}
	return set
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func sortedKeysBool(m map[string]bool) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func shortSHA(sha string) string {
	if len(sha) > 10 {
		return sha[:10]
	}
	return sha
}

func formatListOrNone(items []string) string {
	if len(items) == 0 {
		return "none"
	}
	return strings.Join(items, ", ")
}

const failureTailLimit = 40

// formatFailureOutput returns up to tailLimit trailing lines and, when output
// is longer than tailLimit, prepends key diagnostic anchor lines (such as
// testify Error/Error Trace or panic headers) so long stack traces do not hide
// the underlying failure reason.
func formatFailureOutput(lines []string, tailLimit int) string {
	if len(lines) <= tailLimit {
		return strings.Join(lines, "\n")
	}
	tailStart := len(lines) - tailLimit
	const maxHighlights = 12
	var highlights []string
	includeNext := false
	for i := range tailStart {
		if len(highlights) >= maxHighlights {
			break
		}
		l := lines[i]
		trimmed := strings.TrimSpace(l)
		if includeNext {
			includeNext = false
			highlights = append(highlights, l)
			continue
		}
		if strings.HasPrefix(trimmed, "Error Trace:") ||
			strings.HasPrefix(trimmed, "Error:") ||
			strings.HasPrefix(trimmed, "Messages:") ||
			strings.Contains(trimmed, "panic:") ||
			strings.Contains(trimmed, "Received unexpected error:") ||
			strings.HasPrefix(trimmed, "FAIL\t") ||
			strings.HasPrefix(trimmed, "--- FAIL:") {
			highlights = append(highlights, l)
			if strings.HasPrefix(trimmed, "Error:") || strings.Contains(trimmed, "Received unexpected error:") {
				includeNext = true
			}
		}
	}
	tail := lines[tailStart:]
	if len(highlights) == 0 {
		return strings.Join(tail, "\n")
	}
	out := make([]string, 0, len(highlights)+1+len(tail))
	out = append(out, highlights...)
	out = append(out, "... (truncated) ...")
	out = append(out, tail...)
	return strings.Join(out, "\n")
}

func tailLines(s string, n int) string {
	trimmed := strings.TrimRight(s, "\n")
	if trimmed == "" {
		return ""
	}
	lines := strings.Split(trimmed, "\n")
	if len(lines) <= n {
		return strings.Join(lines, "\n")
	}
	return strings.Join(lines[len(lines)-n:], "\n")
}
