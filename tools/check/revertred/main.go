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
	"go/build/constraint"
	"go/parser"
	"go/token"
	"io"
	"os"
	"os/exec"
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
	pkgOutcomeRed         string      = "RED"
	pkgOutcomeCompileErr  string      = "COMPILE_COUPLED"
	pkgOutcomeMissingFP   string      = "NEW_FAILPOINT"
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
	Action     string `json:"Action"`
	Package    string `json:"Package"`
	Test       string `json:"Test"`
	Output     string `json:"Output"`
	OutputType string `json:"OutputType"`
}

type pkgBaseResult struct {
	Pkg          string
	Tests        []string
	Outcome      string
	FailedTests  []string
	RanTests     []string
	PassedTests  []string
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
	var newFailpoints []string
	if diffErr == nil {
		newFailpoints = detectNewFailpoints(prodDiff)
	}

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
	pkgTests, skippedBuildFiles, err := collectChangedTests(repoAbs, wtDir, baseSHA, headSHA, plan.testFiles, activeTags)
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
	if len(pkgTests) == 0 {
		fmt.Fprintf(stdout, "VERDICT: %s (no runnable changed Test* functions; build_tag_skipped=%v)\n",
			verdictSkip, skippedBuildFiles)
		return 0
	}

	pkgs := sortedKeys(pkgTests)
	fmt.Fprintf(stdout, "=== Revert-Red Check: %s..%s ===\n", shortSHA(baseSHA), shortSHA(headSHA))
	fmt.Fprintf(stdout, "Production files to revert: restore=%d remove=%d | New failpoints: %s\n",
		len(plan.prodRestore), len(plan.prodRemove), formatListOrNone(newFailpoints))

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
			headRes := classifyGoTestJSON(pkg, tests, rc, out, dur, nil)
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
		r := classifyGoTestJSON(pkg, tests, rc, out, dur, newFailpoints)
		results = append(results, r)
		switch r.Outcome {
		case pkgOutcomePass:
			fmt.Fprintf(stdout, "  [BASE] ./%s (%s) -> PASS on base (%s) <-- did not fail!\n",
				pkg, strings.Join(r.PassedTests, ","), dur.Round(100*time.Millisecond))
		case pkgOutcomeRed:
			fmt.Fprintf(stdout, "  [BASE] ./%s -> RED as expected (%s): failed=%v\n",
				pkg, dur.Round(100*time.Millisecond), r.FailedTests)
		case pkgOutcomeCompileErr:
			fmt.Fprintf(stdout, "  [BASE] ./%s -> COMPILE-COUPLED (%s): %v\n",
				pkg, dur.Round(100*time.Millisecond), r.CompileLines)
		case pkgOutcomeMissingFP:
			fmt.Fprintf(stdout, "  [BASE] ./%s -> NEW-FAILPOINT (%s): %v\n",
				pkg, dur.Round(100*time.Millisecond), newFailpoints)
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

	v := evaluateVerdict(results, newFailpoints)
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

func detectNewFailpoints(prodDiff string) []string {
	seen := map[string]bool{}
	for _, line := range strings.Split(prodDiff, "\n") {
		if !strings.HasPrefix(line, "+") || strings.HasPrefix(line, "+++") {
			continue
		}
		for _, m := range reFailpoint.FindAllStringSubmatch(line, -1) {
			if len(m) >= 2 {
				seen[m[1]] = true
			}
		}
	}
	return sortedKeysBool(seen)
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

func fileMatchesBuildConstraints(src []byte, activeTags map[string]bool) bool {
	var goBuildExpr constraint.Expr
	var plusBuildExprs []constraint.Expr

	for _, line := range strings.Split(string(src), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "package ") {
			break
		}
		if constraint.IsGoBuild(trimmed) {
			if expr, err := constraint.Parse(trimmed); err == nil {
				goBuildExpr = expr
			}
		} else if constraint.IsPlusBuild(trimmed) {
			if expr, err := constraint.Parse(trimmed); err == nil {
				plusBuildExprs = append(plusBuildExprs, expr)
			}
		}
	}

	evalTags := func(tags map[string]bool) bool {
		eval := func(tag string) bool { return tags[tag] }
		if goBuildExpr != nil {
			return goBuildExpr.Eval(eval)
		}
		for _, expr := range plusBuildExprs {
			if !expr.Eval(eval) {
				return false
			}
		}
		return true
	}

	// Always exclude files that require the realtikv tag, even if --tags includes realtikv,
	// while still matching files constrained by !realtikv.
	if activeTags["realtikv"] {
		withoutRealTiKV := make(map[string]bool, len(activeTags))
		for k, v := range activeTags {
			if k != "realtikv" {
				withoutRealTiKV[k] = v
			}
		}
		if !evalTags(withoutRealTiKV) {
			return false
		}
	}
	return evalTags(activeTags)
}

func extractChangedTestsFromFile(filePath string, hc hunkChanges, activeTags map[string]bool) ([]string, bool, error) {
	src, err := os.ReadFile(filePath)
	if err != nil {
		return nil, false, err
	}
	if !fileMatchesBuildConstraints(src, activeTags) {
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

func collectChangedTests(repo, wtDir, baseSHA, headSHA string, testFiles []string, activeTags map[string]bool) (map[string][]string, []string, error) {
	pkgTestSets := map[string]map[string]bool{}
	var skippedFiles []string
	for _, tf := range testFiles {
		diff, err := gitOutput(repo, "diff", "-U0", baseSHA+".."+headSHA, "--", tf)
		if err != nil {
			return nil, nil, err
		}
		hc := parseHunkChanges(diff)
		if len(hc.modified) == 0 && len(hc.pureDeletes) == 0 {
			continue
		}
		tests, skippedByTags, err := extractChangedTestsFromFile(filepath.Join(wtDir, tf), hc, activeTags)
		if err != nil {
			return nil, nil, fmt.Errorf("parse %s: %w", tf, err)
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
	return result, skippedFiles, nil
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

func classifyGoTestJSON(pkg string, selectedTests []string, rc int, rawOut string, dur time.Duration, newFailpoints []string) pkgBaseResult {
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
	activeExactSet := map[string]bool{}
	parentOf := map[string]string{}
	failedSet := map[string]bool{}
	ownErrorSet := map[string]bool{}
	panickingTests := map[string]bool{}
	var testOutputs map[string][]string
	if len(newFailpoints) > 0 {
		testOutputs = map[string][]string{}
	}
	var unattributedPanicLines []string
	hasPanic := false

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
					// Record the true runtime parent: the nearest slash-prefix currently active.
					for anc := ev.Test; ; {
						idx := strings.LastIndexByte(anc, '/')
						if idx < 0 {
							break
						}
						anc = anc[:idx]
						if activeExactSet[anc] {
							parentOf[ev.Test] = anc
							break
						}
					}
					activeExactSet[ev.Test] = true
				}
			case "pass":
				if ev.Test != "" && selectedSet[topTest] {
					delete(activeExactSet, ev.Test)
					if isTopSelected {
						passedSet[topTest] = true
					}
				}
			case "skip":
				if ev.Test != "" && selectedSet[topTest] {
					delete(activeExactSet, ev.Test)
					if isTopSelected {
						skippedSet[topTest] = true
					}
				}
			case "fail":
				if ev.Test != "" && selectedSet[topTest] {
					failedSet[ev.Test] = true
					ranSet[topTest] = true
					delete(activeExactSet, ev.Test)
				}
			case "output":
				outLine := strings.TrimRight(ev.Output, "\r\n")
				if outLine != "" {
					plainLines = append(plainLines, outLine)
					if ev.Test != "" && selectedSet[topTest] {
						if testOutputs != nil {
							testOutputs[ev.Test] = append(testOutputs[ev.Test], outLine)
						}
						if ev.OutputType == "error" && !isMissingNewFailpoint(outLine, newFailpoints) {
							ownErrorSet[ev.Test] = true
						}
					}
					if strings.Contains(outLine, "panic:") {
						hasPanic = true
						if ev.Test == "" {
							unattributedPanicLines = append(unattributedPanicLines, outLine)
						} else if selectedSet[topTest] {
							panickingTests[ev.Test] = true
						}
					}
				}
			}
			continue
		}
		// Non-JSON stderr line (e.g. build error or go tool error before JSON stream)
		plainLines = append(plainLines, trimmed)
		if strings.Contains(trimmed, "panic:") {
			hasPanic = true
			unattributedPanicLines = append(unattributedPanicLines, trimmed)
		}
		if strings.Contains(trimmed, "[build failed]") || strings.Contains(trimmed, "[setup failed]") {
			buildFail = true
		}
		if strings.Contains(trimmed, ".go:") {
			buildLines = append(buildLines, trimmed)
		}
	}

	allPlain := strings.Join(plainLines, "\n")
	res.RanTests = sortedKeysBool(ranSet)
	res.PassedTests = sortedKeysBool(passedSet)
	res.TailOutput = tailLines(allPlain, 12)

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
		res.Outcome = pkgOutcomePass
		return res
	}

	// Evaluate missing-failpoint exemptions per exact test/subtest once (O(output)),
	// only when the diff introduced new failpoints.
	missingFPExact := map[string]bool{}
	if len(newFailpoints) > 0 {
		for testName, lines := range testOutputs {
			if isMissingNewFailpoint(strings.Join(lines, "\n"), newFailpoints) {
				missingFPExact[testName] = true
			}
		}
	}

	realFailed := map[string]bool{}
	hasMissingFPTest := false
	// Process failed tests deepest-first so missing-failpoint exemptions propagate cleanly
	// to the nearest existing ancestor in failedSet (handling names containing '/').
	failedNames := sortedKeysBool(failedSet)
	sort.SliceStable(failedNames, func(i, j int) bool {
		di := strings.Count(failedNames[i], "/")
		dj := strings.Count(failedNames[j], "/")
		if di != dj {
			return di > dj
		}
		return failedNames[i] < failedNames[j]
	})

	hasChildFail := map[string]bool{}
	hasRealChildFail := map[string]bool{}
	for _, ft := range failedNames {
		exempt := missingFPExact[ft] || (hasChildFail[ft] && !hasRealChildFail[ft] && !ownErrorSet[ft])
		if exempt {
			hasMissingFPTest = true
		} else {
			realFailed[ft] = true
		}
		if parent, ok := parentOf[ft]; ok && failedSet[parent] {
			hasChildFail[parent] = true
			if !exempt {
				hasRealChildFail[parent] = true
			}
		}
	}
	res.FailedTests = sortedKeysBool(realFailed)

	if len(res.FailedTests) > 0 {
		res.Outcome = pkgOutcomeRed
		return res
	}
	if hasPanic && len(activeExactSet) > 0 {
		// Check for any independently recorded assertion errors in active tests before exempting a panic.
		activeErrors := make([]string, 0, len(activeExactSet))
		for at := range activeExactSet {
			if ownErrorSet[at] {
				activeErrors = append(activeErrors, at)
			}
		}
		if len(activeErrors) > 0 {
			sort.Strings(activeErrors)
			res.Outcome = pkgOutcomeRed
			res.FailedTests = activeErrors
			return res
		}

		// Attribute panics strictly to panicking active tests/subtests rather than innocent parallel tests.
		activePanicking := make([]string, 0, len(activeExactSet))
		for at := range activeExactSet {
			if panickingTests[at] {
				activePanicking = append(activePanicking, at)
			}
		}
		sort.Strings(activePanicking)

		if len(activePanicking) > 0 {
			realPanicking := make([]string, 0, len(activePanicking))
			for _, at := range activePanicking {
				if missingFPExact[at] {
					hasMissingFPTest = true
					continue
				}
				realPanicking = append(realPanicking, at)
			}
			if len(realPanicking) > 0 {
				res.Outcome = pkgOutcomeRed
				res.FailedTests = append([]string{"panic"}, realPanicking...)
				return res
			}
			if hasMissingFPTest {
				res.Outcome = pkgOutcomeMissingFP
				return res
			}
		} else {
			if len(newFailpoints) > 0 && isMissingNewFailpoint(strings.Join(unattributedPanicLines, "\n"), newFailpoints) {
				res.Outcome = pkgOutcomeMissingFP
				return res
			}
			res.Outcome = pkgOutcomeRed
			res.FailedTests = append([]string{"panic"}, sortedKeysBool(activeExactSet)...)
			return res
		}
	}
	if hasMissingFPTest {
		res.Outcome = pkgOutcomeMissingFP
		return res
	}
	if len(ranSet) == 0 || (len(activeExactSet) == 0 && (len(passedSet) > 0 || len(skippedSet) > 0)) {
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

func isMissingNewFailpoint(out string, newFailpoints []string) bool {
	if len(newFailpoints) == 0 {
		return false
	}
	lower := strings.ToLower(out)
	if !strings.Contains(lower, "failpoint") {
		return false
	}
	if !strings.Contains(lower, "not exist") && !strings.Contains(lower, "not found") {
		return false
	}
	for _, fp := range newFailpoints {
		if strings.Contains(out, fp) {
			return true
		}
	}
	return false
}

func evaluateVerdict(results []pkgBaseResult, newFailpoints []string) verdict {
	var redTests []string
	var compilePkgs []string
	var missingFPPkgs []string
	var setupFailPkgs []string
	var passedPkgs []string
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
		case pkgOutcomeMissingFP:
			missingFPPkgs = append(missingFPPkgs, r.Pkg)
		case pkgOutcomeSetupFail:
			setupFailPkgs = append(setupFailPkgs, r.Pkg)
		case pkgOutcomePass:
			passedPkgs = append(passedPkgs, r.Pkg)
		}
	}

	if len(redTests) > 0 {
		return verdict{
			Kind:   verdictPass,
			Reason: "REVERT-RED verified",
			Detail: strings.Join(redTests, ", "),
		}
	}
	if noTestsOnly {
		return verdict{
			Kind:   verdictSkip,
			Reason: "NO-TESTS-RAN",
			Detail: "selected tests did not execute under active build constraints",
		}
	}
	if len(passedPkgs) > 0 && len(compilePkgs) == 0 && len(missingFPPkgs) == 0 && len(setupFailPkgs) == 0 && len(passedPkgs) == countNonNoTests(results) {
		return verdict{
			Kind:   verdictFail,
			Reason: "FAKE-GREEN",
			Detail: "all executed changed tests still passed after reverting production files to base",
		}
	}
	if len(missingFPPkgs) > 0 || (len(newFailpoints) > 0 && len(compilePkgs) > 0) {
		return verdict{
			Kind:   verdictSkip,
			Reason: "NEW-FAILPOINT",
			Detail: strings.Join(newFailpoints, ", "),
		}
	}
	if len(compilePkgs) > 0 {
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
