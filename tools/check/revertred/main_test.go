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
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestParseDiffStatus(t *testing.T) {
	input := strings.Join([]string{
		"M\tpkg/ddl/index.go",
		"A\tpkg/ddl/new_helper.go",
		"D\tpkg/ddl/old_helper.go",
		"R100\tpkg/ddl/before.go\tpkg/ddl/after.go",
		"M\tpkg/ddl/index_test.go",
		"D\tpkg/ddl/deleted_test.go",
		"M\tREADME.md",
	}, "\n")

	plan := parseDiffStatus(input)
	wantRestore := []string{"pkg/ddl/before.go", "pkg/ddl/index.go", "pkg/ddl/old_helper.go"}
	wantRemove := []string{"pkg/ddl/after.go", "pkg/ddl/new_helper.go"}
	wantTests := []string{"pkg/ddl/index_test.go"}

	if !reflect.DeepEqual(plan.prodRestore, wantRestore) {
		t.Fatalf("prodRestore = %v, want %v", plan.prodRestore, wantRestore)
	}
	if !reflect.DeepEqual(plan.prodRemove, wantRemove) {
		t.Fatalf("prodRemove = %v, want %v", plan.prodRemove, wantRemove)
	}
	if !reflect.DeepEqual(plan.testFiles, wantTests) {
		t.Fatalf("testFiles = %v, want %v", plan.testFiles, wantTests)
	}
}

func TestParseHunkLines(t *testing.T) {
	diff := strings.Join([]string{
		"@@ -10,0 +11,3 @@",
		"+line1",
		"+line2",
		"+line3",
		"@@ -20 +23 @@",
		"-old",
		"+new",
		"@@ -30,2 +33,0 @@",
		"-del1",
		"-del2",
	}, "\n")

	got := parseHunkLines(diff)
	want := []int{11, 12, 13, 23, 33}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("parseHunkLines = %v, want %v", got, want)
	}
}

func TestExtractChangedTestsFromFile(t *testing.T) {
	dir := t.TempDir()

	normalPath := filepath.Join(dir, "sample_test.go")
	normalSrc := `package sample

import "testing"

func TestMain(m *testing.M) {}

func helper() {}

func TestFirst(t *testing.T) {
	helper()
}

func TestSecond(t *testing.T) {
	t.Run("sub", func(t *testing.T) {
		helper()
	})
}
`
	if err := os.WriteFile(normalPath, []byte(normalSrc), 0o644); err != nil {
		t.Fatal(err)
	}

	tests, isRealTiKV, err := extractChangedTestsFromFile(normalPath, []int{5, 15})
	if err != nil {
		t.Fatal(err)
	}
	if isRealTiKV {
		t.Fatalf("expected normal file not to be flagged as realtikv")
	}
	if !reflect.DeepEqual(tests, []string{"TestSecond"}) {
		t.Fatalf("tests = %v, want [TestSecond]", tests)
	}

	rtPath := filepath.Join(dir, "rt_test.go")
	rtSrc := "//go:build realtikv\n\npackage sample\nimport \"testing\"\nfunc TestRT(t *testing.T) {}\n"
	if err := os.WriteFile(rtPath, []byte(rtSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	tests, isRealTiKV, err = extractChangedTestsFromFile(rtPath, []int{5})
	if err != nil {
		t.Fatal(err)
	}
	if !isRealTiKV || len(tests) != 0 {
		t.Fatalf("expected realtikv skip, got isRealTiKV=%v tests=%v", isRealTiKV, tests)
	}
}

func TestDetectNewFailpoints(t *testing.T) {
	diff := strings.Join([]string{
		"+++ b/pkg/ddl/job_worker.go",
		`+	failpoint.Inject("newInjectPoint", func() {})`,
		`+	failpoint.InjectCall("newInjectCall", job)`,
		`-	failpoint.Inject("removedPoint", func() {})`,
	}, "\n")
	got := detectNewFailpoints(diff)
	want := []string{"newInjectCall", "newInjectPoint"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("detectNewFailpoints = %v, want %v", got, want)
	}
}

func TestClassifyAndEvaluateVerdict(t *testing.T) {
	red := classifyBaseOutput("pkg/ddl", []string{"TestBug"}, 1, "=== RUN TestBug\n--- FAIL: TestBug (0.01s)\nFAIL\n", time.Second, nil)
	if red.Outcome != pkgOutcomeRed || !reflect.DeepEqual(red.FailedTests, []string{"TestBug"}) {
		t.Fatalf("unexpected red classification: %+v", red)
	}

	pass := classifyBaseOutput("pkg/ddl", []string{"TestOther"}, 0, "PASS\nok\n", time.Second, nil)
	if pass.Outcome != pkgOutcomePass {
		t.Fatalf("unexpected pass classification: %+v", pass)
	}

	cc := classifyBaseOutput("pkg/infoschema", []string{"TestWhiteBox"}, 2,
		"# github.com/pingcap/tidb/pkg/infoschema\npkg/infoschema/builder_test.go:10: undefined: newFunc\nFAIL [build failed]\n", time.Second, nil)
	if cc.Outcome != pkgOutcomeCompileErr {
		t.Fatalf("unexpected compile-coupled classification: %+v", cc)
	}

	fpMissing := classifyBaseOutput("pkg/ddl", []string{"TestNewFP"}, 1,
		"--- FAIL: TestNewFP (0.00s)\nfailpoint: failpoint \"pkg/ddl/newFP\" does not exist\nFAIL\n", time.Second, []string{"newFP"})
	if fpMissing.Outcome != pkgOutcomeMissingFP {
		t.Fatalf("unexpected missing-failpoint classification: %+v", fpMissing)
	}

	// At-Least-One-Red: one red + one compile-coupled => PASS
	if v := evaluateVerdict([]pkgBaseResult{red, cc}, nil); v.Kind != verdictPass {
		t.Fatalf("expected PASS for red+compile-coupled, got %+v", v)
	}
	// At-Least-One-Red: one red + one pass => PASS
	if v := evaluateVerdict([]pkgBaseResult{red, pass}, nil); v.Kind != verdictPass {
		t.Fatalf("expected PASS for red+pass, got %+v", v)
	}
	// All pass on base => FAIL (FAKE-GREEN)
	if v := evaluateVerdict([]pkgBaseResult{pass}, nil); v.Kind != verdictFail {
		t.Fatalf("expected FAIL for all-pass, got %+v", v)
	}
	// Only compile-coupled => SKIP
	if v := evaluateVerdict([]pkgBaseResult{cc}, nil); v.Kind != verdictSkip || v.Reason != "COMPILE-COUPLED" {
		t.Fatalf("expected SKIP(COMPILE-COUPLED), got %+v", v)
	}
	// New failpoint missing on base => SKIP(NEW-FAILPOINT), NOT false PASS
	if v := evaluateVerdict([]pkgBaseResult{fpMissing}, []string{"newFP"}); v.Kind != verdictSkip || v.Reason != "NEW-FAILPOINT" {
		t.Fatalf("expected SKIP(NEW-FAILPOINT) for missing failpoint, got %+v", v)
	}
	// New failpoint with compile failure => SKIP(NEW-FAILPOINT)
	if v := evaluateVerdict([]pkgBaseResult{cc}, []string{"newFP"}); v.Kind != verdictSkip || v.Reason != "NEW-FAILPOINT" {
		t.Fatalf("expected SKIP(NEW-FAILPOINT), got %+v", v)
	}
}

func TestRunCLIEndToEnd(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not available in PATH")
	}
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go not available in PATH")
	}

	repo := t.TempDir()
	mustWrite := func(rel, content string) {
		t.Helper()
		full := filepath.Join(repo, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	mustGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repo}, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
		return strings.TrimSpace(string(out))
	}

	mustWrite("go.mod", "module example.com/demo\n\ngo 1.21\n")
	mustWrite("calc/calc.go", "package calc\n\nfunc Add(a, b int) int { return a - b }\n")
	mustWrite("calc/calc_test.go", "package calc\n\nimport \"testing\"\n\nfunc TestExisting(t *testing.T) {}\n")
	mustGit("init", "-q")
	mustGit("config", "user.name", "test")
	mustGit("config", "user.email", "test@example.com")
	mustGit("add", ".")
	mustGit("commit", "-q", "-m", "base")
	baseSHA := mustGit("rev-parse", "HEAD")

	// 1. Real fix + real regression test => PASS (REVERT-RED)
	mustWrite("calc/calc.go", "package calc\n\nfunc Add(a, b int) int { return a + b }\n")
	mustWrite("calc/calc_test.go", "package calc\n\nimport \"testing\"\n\nfunc TestExisting(t *testing.T) {}\nfunc TestAddFix(t *testing.T) {\n\tif Add(2, 3) != 5 { t.Fatalf(\"got %d\", Add(2, 3)) }\n}\n")
	mustGit("add", ".")
	mustGit("commit", "-q", "-m", "real fix")
	realFixSHA := mustGit("rev-parse", "HEAD")

	var out, errBuf bytes.Buffer
	code := runCLI(options{repo: repo, base: baseSHA, head: realFixSHA, timeout: 30 * time.Second}, &out, &errBuf)
	if code != 0 || !strings.Contains(out.String(), "VERDICT: PASS") {
		t.Fatalf("expected PASS (exit 0), got code=%d\nout:\n%s\nerr:\n%s", code, out.String(), errBuf.String())
	}

	// 2. Weak fake-green test => FAIL (FAKE-GREEN)
	mustGit("checkout", "-q", baseSHA)
	mustWrite("calc/calc.go", "package calc\n\nfunc Add(a, b int) int { return a + b }\n")
	mustWrite("calc/calc_test.go", "package calc\n\nimport \"testing\"\n\nfunc TestExisting(t *testing.T) {}\nfunc TestFakeGreen(t *testing.T) {\n\tif Add(2, 0) != 2 { t.Fatal(\"fail\") }\n}\n")
	mustGit("add", ".")
	mustGit("commit", "-q", "-m", "fake green")
	fakeSHA := mustGit("rev-parse", "HEAD")

	out.Reset()
	errBuf.Reset()
	code = runCLI(options{repo: repo, base: baseSHA, head: fakeSHA, timeout: 30 * time.Second}, &out, &errBuf)
	if code != 1 || !strings.Contains(out.String(), "VERDICT: FAIL (FAKE-GREEN") {
		t.Fatalf("expected FAIL(FAKE-GREEN) (exit 1), got code=%d\nout:\n%s\nerr:\n%s", code, out.String(), errBuf.String())
	}

	// 3. White-box test calling newly added symbol => SKIP (COMPILE-COUPLED)
	mustGit("checkout", "-q", baseSHA)
	mustWrite("calc/calc.go", "package calc\n\nfunc Add(a, b int) int { return a + b }\nfunc NewHelper() int { return 42 }\n")
	mustWrite("calc/calc_test.go", "package calc\n\nimport \"testing\"\n\nfunc TestExisting(t *testing.T) {}\nfunc TestWhiteBox(t *testing.T) {\n\tif NewHelper() != 42 { t.Fatal(\"fail\") }\n}\n")
	mustGit("add", ".")
	mustGit("commit", "-q", "-m", "white box")
	wbSHA := mustGit("rev-parse", "HEAD")

	out.Reset()
	errBuf.Reset()
	code = runCLI(options{repo: repo, base: baseSHA, head: wbSHA, timeout: 30 * time.Second}, &out, &errBuf)
	if code != 0 || !strings.Contains(out.String(), "VERDICT: SKIP (COMPILE-COUPLED") {
		t.Fatalf("expected SKIP(COMPILE-COUPLED) (exit 0), got code=%d\nout:\n%s\nerr:\n%s", code, out.String(), errBuf.String())
	}
}
