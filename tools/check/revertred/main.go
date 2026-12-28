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
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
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
	pkgOutcomeUnknownFail string      = "UNKNOWN_FAIL"
)

type diffPlan struct {
	prodRestore []string // files to checkout from base (modified, deleted, or old path of rename)
	prodRemove  []string // files to delete when reverting to base (added, or new path of rename)
	prodAll     []string // all non-test .go paths in head/base for failpoint diff scan
	testFiles   []string // non-deleted *_test.go files in head
}

type pkgBaseResult struct {
	Pkg          string
	Tests        []string
	Outcome      string
	FailedTests  []string
	CompileLines []string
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
	reFailTest  = regexp.MustCompile(`(?m)^--- FAIL:\s+(\S+)`)
)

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

	nameStatus, err := gitOutput(repoAbs, "diff", "--name-status", baseSHA+".."+headSHA)
	if err != nil {
		fmt.Fprintf(stderr, "git diff --name-status failed: %v\n", err)
		return 2
	}

	plan := parseDiffStatus(nameStatus)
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

	pkgTests, skippedRealTiKV, err := collectChangedTests(repoAbs, wtDir, baseSHA, headSHA, plan.testFiles)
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
		fmt.Fprintf(stdout, "VERDICT: %s (no runnable changed Test* functions; realtikv_skipped=%v)\n",
			verdictSkip, skippedRealTiKV)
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

	if !opts.skipHead {
		for _, pkg := range pkgs {
			tests := pkgTests[pkg]
			rc, out, dur := runGoTest(wtDir, pkg, tests, opts.tags, opts.timeout)
			fmt.Fprintf(stdout, "  [HEAD] ./%s (%s) -> rc=%d (%s)\n",
				pkg, strings.Join(tests, ","), rc, dur.Round(100*time.Millisecond))
			if rc != 0 {
				fmt.Fprintf(stdout, "    HEAD test failed:\n%s\n", tailLines(out, 12))
				fmt.Fprintf(stdout, "VERDICT: %s (HEAD tests did not pass)\n", verdictError)
				return 2
			}
		}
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

	results := make([]pkgBaseResult, 0, len(pkgs))
	for _, pkg := range pkgs {
		tests := pkgTests[pkg]
		rc, out, dur := runGoTest(wtDir, pkg, tests, opts.tags, opts.timeout)
		r := classifyBaseOutput(pkg, tests, rc, out, dur, newFailpoints)
		results = append(results, r)
		switch r.Outcome {
		case pkgOutcomePass:
			fmt.Fprintf(stdout, "  [BASE] ./%s (%s) -> PASS on base (%s) <-- did not fail!\n",
				pkg, strings.Join(tests, ","), dur.Round(100*time.Millisecond))
		case pkgOutcomeRed:
			fmt.Fprintf(stdout, "  [BASE] ./%s -> RED as expected (%s): failed=%v\n",
				pkg, dur.Round(100*time.Millisecond), r.FailedTests)
		case pkgOutcomeCompileErr:
			fmt.Fprintf(stdout, "  [BASE] ./%s -> COMPILE-COUPLED (%s): %v\n",
				pkg, dur.Round(100*time.Millisecond), r.CompileLines)
		case pkgOutcomeMissingFP:
			fmt.Fprintf(stdout, "  [BASE] ./%s -> NEW-FAILPOINT (%s): %v\n",
				pkg, dur.Round(100*time.Millisecond), newFailpoints)
		default:
			fmt.Fprintf(stdout, "  [BASE] ./%s -> %s (%s)\n",
				pkg, r.Outcome, dur.Round(100*time.Millisecond))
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

func parseDiffStatus(nameStatus string) diffPlan {
	var plan diffPlan
	restoreSet := map[string]bool{}
	removeSet := map[string]bool{}
	prodAllSet := map[string]bool{}
	testSet := map[string]bool{}

	for _, rawLine := range strings.Split(nameStatus, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		parts := strings.Split(line, "\t")
		if len(parts) < 2 {
			continue
		}
		status := parts[0]
		switch {
		case strings.HasPrefix(status, "R") || strings.HasPrefix(status, "C"):
			if len(parts) < 3 {
				continue
			}
			oldPath, newPath := parts[1], parts[2]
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
			path := parts[1]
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

func parseHunkLines(diff string) []int {
	seen := map[int]bool{}
	var lines []int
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
			if start > 0 && !seen[start] {
				seen[start] = true
				lines = append(lines, start)
			}
			continue
		}
		for ln := start; ln < start+count; ln++ {
			if !seen[ln] {
				seen[ln] = true
				lines = append(lines, ln)
			}
		}
	}
	sort.Ints(lines)
	return lines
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

func hasRealTiKVBuildTag(src []byte) bool {
	limit := len(src)
	if limit > 512 {
		limit = 512
	}
	header := string(src[:limit])
	for _, line := range strings.Split(header, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "package ") {
			break
		}
		if (strings.HasPrefix(trimmed, "//go:build ") || strings.HasPrefix(trimmed, "// +build ")) &&
			strings.Contains(trimmed, "realtikv") {
			return true
		}
	}
	return false
}

func extractChangedTestsFromFile(filePath string, changedLines []int) ([]string, bool, error) {
	src, err := os.ReadFile(filePath)
	if err != nil {
		return nil, false, err
	}
	if hasRealTiKVBuildTag(src) {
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
		for _, ln := range changedLines {
			if ln >= startLine && ln <= endLine {
				if !seen[fn.Name.Name] {
					seen[fn.Name.Name] = true
					tests = append(tests, fn.Name.Name)
				}
				break
			}
		}
	}
	sort.Strings(tests)
	return tests, false, nil
}

func collectChangedTests(repo, wtDir, baseSHA, headSHA string, testFiles []string) (map[string][]string, []string, error) {
	pkgTestSets := map[string]map[string]bool{}
	var skippedRealTiKV []string
	for _, tf := range testFiles {
		diff, err := gitOutput(repo, "diff", "-U0", baseSHA+".."+headSHA, "--", tf)
		if err != nil {
			return nil, nil, err
		}
		lines := parseHunkLines(diff)
		if len(lines) == 0 {
			continue
		}
		tests, isRealTiKV, err := extractChangedTestsFromFile(filepath.Join(wtDir, tf), lines)
		if err != nil {
			return nil, nil, fmt.Errorf("parse %s: %w", tf, err)
		}
		if isRealTiKV {
			skippedRealTiKV = append(skippedRealTiKV, tf)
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
	return result, skippedRealTiKV, nil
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

func classifyBaseOutput(pkg string, tests []string, rc int, out string, dur time.Duration, newFailpoints []string) pkgBaseResult {
	res := pkgBaseResult{
		Pkg:      pkg,
		Tests:    tests,
		Duration: dur,
	}
	if rc == 0 {
		res.Outcome = pkgOutcomePass
		return res
	}
	if isCompileError(out) {
		res.Outcome = pkgOutcomeCompileErr
		res.CompileLines = extractCompileLines(out, 3)
		return res
	}
	if isMissingNewFailpoint(out, newFailpoints) {
		res.Outcome = pkgOutcomeMissingFP
		return res
	}
	matches := reFailTest.FindAllStringSubmatch(out, -1)
	seen := map[string]bool{}
	for _, m := range matches {
		if len(m) >= 2 && !seen[m[1]] {
			seen[m[1]] = true
			res.FailedTests = append(res.FailedTests, m[1])
		}
	}
	if len(res.FailedTests) > 0 || strings.Contains(out, "panic:") {
		res.Outcome = pkgOutcomeRed
		if len(res.FailedTests) == 0 {
			res.FailedTests = []string{"panic"}
		}
		return res
	}
	res.Outcome = pkgOutcomeUnknownFail
	return res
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

func isCompileError(out string) bool {
	markers := []string{
		"[build failed]",
		"undefined:",
		"cannot use ",
		"too many arguments",
		"not enough arguments",
		"has no field or method",
		"unknown field ",
		"cannot find package",
	}
	for _, m := range markers {
		if strings.Contains(out, m) {
			return true
		}
	}
	return false
}

func extractCompileLines(out string, limit int) []string {
	var lines []string
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, ".go:") {
			lines = append(lines, strings.TrimSpace(line))
			if len(lines) >= limit {
				break
			}
		}
	}
	return lines
}

func evaluateVerdict(results []pkgBaseResult, newFailpoints []string) verdict {
	var redTests []string
	var compilePkgs []string
	allPassed := len(results) > 0

	for _, r := range results {
		switch r.Outcome {
		case pkgOutcomeRed:
			allPassed = false
			redTests = append(redTests, r.FailedTests...)
		case pkgOutcomeCompileErr:
			allPassed = false
			compilePkgs = append(compilePkgs, r.Pkg)
		case pkgOutcomePass:
			// keep allPassed true unless another package failed
		default:
			allPassed = false
		}
	}

	if len(redTests) > 0 {
		return verdict{
			Kind:   verdictPass,
			Reason: "REVERT-RED verified",
			Detail: strings.Join(redTests, ", "),
		}
	}
	if allPassed {
		return verdict{
			Kind:   verdictFail,
			Reason: "FAKE-GREEN",
			Detail: "all changed tests still passed after reverting production files to base",
		}
	}
	if len(newFailpoints) > 0 {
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
	return verdict{
		Kind:   verdictSkip,
		Reason: "INCONCLUSIVE",
		Detail: "non-standard failure on base; inspect logs",
	}
}

func runGoTest(wtDir, pkg string, tests []string, tags string, timeout time.Duration) (int, string, time.Duration) {
	escaped := make([]string, len(tests))
	for i, t := range tests {
		escaped[i] = regexp.QuoteMeta(t)
	}
	pattern := "^(" + strings.Join(escaped, "|") + ")$"
	args := []string{"test", "-count=1", "-v", "-timeout=" + timeout.String(), "-run", pattern}
	if strings.TrimSpace(tags) != "" {
		args = append(args, "-tags="+tags)
	}
	args = append(args, "./"+pkg)

	ctx, cancel := context.WithTimeout(context.Background(), timeout+3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Dir = wtDir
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
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%w: %s", err, tailLines(string(out), 10))
	}
	return nil
}

func gitOutput(dir string, args ...string) (string, error) {
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("git %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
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
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) <= n {
		return strings.Join(lines, "\n")
	}
	return strings.Join(lines[len(lines)-n:], "\n")
}
