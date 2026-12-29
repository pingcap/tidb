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
	"go/build"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestParseDiffStatusZ(t *testing.T) {
	raw := bytes.Join([][]byte{
		[]byte("M"), []byte("pkg/ddl/index.go"),
		[]byte("M"), []byte("pkg/ddl/café.go"),
		[]byte("A"), []byte("pkg/ddl/new_helper.go"),
		[]byte("D"), []byte("pkg/ddl/old_helper.go"),
		[]byte("R100"), []byte("pkg/ddl/before.go"), []byte("pkg/ddl/after.go"),
		[]byte("M"), []byte("pkg/ddl/café_test.go"),
		[]byte("D"), []byte("pkg/ddl/deleted_test.go"),
		[]byte("M"), []byte("README.md"),
	}, []byte{0})

	plan := parseDiffStatusZ(raw)
	wantRestore := []string{"pkg/ddl/before.go", "pkg/ddl/café.go", "pkg/ddl/index.go", "pkg/ddl/old_helper.go"}
	wantRemove := []string{"pkg/ddl/after.go", "pkg/ddl/new_helper.go"}
	wantTests := []string{"pkg/ddl/café_test.go"}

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

func TestParseHunkChangesAndWholeTestDeletion(t *testing.T) {
	diff := strings.Join([]string{
		"@@ -10,0 +11,3 @@",
		"+line1",
		"+line2",
		"+line3",
		"@@ -20 +23 @@",
		"-old",
		"+new",
		"@@ -30,2 +10,0 @@",
		"-del1",
		"-del2",
	}, "\n")

	hc := parseHunkChanges(diff)
	if !reflect.DeepEqual(hc.modified, []int{11, 12, 13, 23}) {
		t.Fatalf("modified = %v, want [11 12 13 23]", hc.modified)
	}
	if !reflect.DeepEqual(hc.pureDeletes, []int{10}) {
		t.Fatalf("pureDeletes = %v, want [10]", hc.pureDeletes)
	}

	// Verify deleting a whole TestDeleted right after TestExisting's closing '}' (line 10)
	// does NOT select TestExisting, whereas deleting a line inside TestExisting (line 9) DOES.
	dir := t.TempDir()
	path := filepath.Join(dir, "sample_test.go")
	src := `package sample

import "testing"

func TestMain(m *testing.M) {}

func TestExisting(t *testing.T) {
	// line 8
	// line 9
}
`
	if err := os.WriteFile(path, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}

	tags := buildTagSet("intest")
	tests, _, err := extractChangedTestsFromFile(path, hunkChanges{pureDeletes: []int{10}}, tags)
	if err != nil {
		t.Fatal(err)
	}
	if len(tests) != 0 {
		t.Fatalf("expected deletion after closing brace not to select TestExisting, got %v", tests)
	}

	tests, _, err = extractChangedTestsFromFile(path, hunkChanges{pureDeletes: []int{9}}, tags)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(tests, []string{"TestExisting"}) {
		t.Fatalf("expected deletion inside body to select TestExisting, got %v", tests)
	}

	// Deleting the first statement in TestExisting anchors on the opening line (line 7).
	tests, _, err = extractChangedTestsFromFile(path, hunkChanges{pureDeletes: []int{7}}, tags)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(tests, []string{"TestExisting"}) {
		t.Fatalf("expected deletion on opening line to select TestExisting, got %v", tests)
	}
}

func TestBuildConstraintEvaluation(t *testing.T) {
	dir := t.TempDir()
	longHeader := strings.Repeat("// Copyright license header padding line for >512 bytes.\n", 15)
	tags := buildTagSet("intest")

	// 1. //go:build realtikv after a >512-byte license header must be skipped when realtikv tag is absent.
	rtPath := filepath.Join(dir, "rt_test.go")
	rtSrc := longHeader + "\n//go:build realtikv\n\npackage sample\nimport \"testing\"\nfunc TestRT(t *testing.T) {}\n"
	if err := os.WriteFile(rtPath, []byte(rtSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	tests, skipped, err := extractChangedTestsFromFile(rtPath, hunkChanges{modified: []int{21}}, tags)
	if err != nil || !skipped || len(tests) != 0 {
		t.Fatalf("expected realtikv after long header to skip, got tests=%v skipped=%v err=%v", tests, skipped, err)
	}

	// 1b. //go:build realtikv MUST still be skipped even when --tags includes realtikv.
	rtTags := buildTagSet("intest,realtikv")
	tests, skipped, err = extractChangedTestsFromFile(rtPath, hunkChanges{modified: []int{21}}, rtTags)
	if err != nil || !skipped || len(tests) != 0 {
		t.Fatalf("expected realtikv file to skip even with --tags realtikv, got tests=%v skipped=%v err=%v", tests, skipped, err)
	}

	// 2. //go:build !realtikv MUST NOT be skipped when realtikv is absent.
	notRTPath := filepath.Join(dir, "not_rt_test.go")
	notRTSrc := longHeader + "\n//go:build !realtikv\n\npackage sample\nimport \"testing\"\nfunc TestNotRT(t *testing.T) {}\n"
	if err := os.WriteFile(notRTPath, []byte(notRTSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	tests, skipped, err = extractChangedTestsFromFile(notRTPath, hunkChanges{modified: []int{21}}, tags)
	if err != nil || skipped || !reflect.DeepEqual(tests, []string{"TestNotRT"}) {
		t.Fatalf("expected !realtikv to match, got tests=%v skipped=%v err=%v", tests, skipped, err)
	}

	// 3. Mismatched OS build constraint must be skipped.
	otherOS := "windows"
	if runtime.GOOS == "windows" {
		otherOS = "linux"
	}
	osPath := filepath.Join(dir, "os_test.go")
	osSrc := "//go:build " + otherOS + "\n\npackage sample\nimport \"testing\"\nfunc TestOtherOS(t *testing.T) {}\n"
	if err := os.WriteFile(osPath, []byte(osSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	tests, skipped, err = extractChangedTestsFromFile(osPath, hunkChanges{modified: []int{5}}, tags)
	if err != nil || !skipped || len(tests) != 0 {
		t.Fatalf("expected mismatched OS file to skip, got tests=%v skipped=%v err=%v", tests, skipped, err)
	}

	// 4. Toolchain feature tags (build.Default.ToolTags) must be included in buildTagSet.
	if len(build.Default.ToolTags) > 0 {
		tt := build.Default.ToolTags[0]
		if !tags[tt] {
			t.Fatalf("expected ToolTag %q in active buildTagSet", tt)
		}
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

func TestClassifyGoTestJSONAndEvaluateVerdict(t *testing.T) {
	// 1. Assertion text containing "cannot use result" must be classified as RED, NOT COMPILE_COUPLED.
	redJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestBug"}`,
		`{"Action":"output","Package":"example/p","Test":"TestBug","Output":"    bug_test.go:12: cannot use result\n"}`,
		`{"Action":"fail","Package":"example/p","Test":"TestBug"}`,
		`{"Action":"fail","Package":"example/p"}`,
	}, "\n")
	red := classifyGoTestJSON("pkg/ddl", []string{"TestBug"}, 1, redJSON, time.Second, nil)
	if red.Outcome != pkgOutcomeRed || !reflect.DeepEqual(red.FailedTests, []string{"TestBug"}) {
		t.Fatalf("expected RED for assertion with 'cannot use', got %+v", red)
	}

	// 2. Real build-fail event is classified as COMPILE_COUPLED.
	buildFailJSON := strings.Join([]string{
		`{"Action":"build-output","Package":"example/p","Output":"# example/p\n"}`,
		`{"Action":"build-output","Package":"example/p","Output":"pkg/infoschema/builder_test.go:10: undefined: newFunc\n"}`,
		`{"Action":"build-fail","Package":"example/p"}`,
	}, "\n")
	cc := classifyGoTestJSON("pkg/infoschema", []string{"TestWhiteBox"}, 1, buildFailJSON, time.Second, nil)
	if cc.Outcome != pkgOutcomeCompileErr || len(cc.CompileLines) == 0 {
		t.Fatalf("expected COMPILE_COUPLED, got %+v", cc)
	}

	// 3. TestMain panic before any selected test runs must be SETUP_FAIL, NOT RED.
	setupPanicJSON := strings.Join([]string{
		`{"Action":"output","Package":"example/p","Output":"panic: setup failed\n"}`,
		`{"Action":"fail","Package":"example/p"}`,
	}, "\n")
	setupFail := classifyGoTestJSON("pkg/ddl", []string{"TestFakeGreen"}, 1, setupPanicJSON, time.Second, nil)
	if setupFail.Outcome != pkgOutcomeSetupFail || !strings.Contains(setupFail.TailOutput, "setup failed") {
		t.Fatalf("expected SETUP_FAIL with tail output, got %+v", setupFail)
	}
	if v := evaluateVerdict([]pkgBaseResult{setupFail}, nil); v.Kind != verdictSkip || v.Reason != "SETUP-FAIL" {
		t.Fatalf("expected SKIP(SETUP-FAIL), got %+v", v)
	}

	// 4. Exit 0 when no selected test actually executed must be NO_TESTS_RAN, NOT FAKE-GREEN.
	noRunJSON := `{"Action":"output","Package":"example/p","Output":"testing: warning: no tests to run\n"}` + "\n" + `{"Action":"pass","Package":"example/p"}`
	noRun := classifyGoTestJSON("pkg/ddl", []string{"TestWinOnly"}, 0, noRunJSON, time.Second, nil)
	if noRun.Outcome != pkgOutcomeNoTestsRan {
		t.Fatalf("expected NO_TESTS_RAN, got %+v", noRun)
	}
	if v := evaluateVerdict([]pkgBaseResult{noRun}, nil); v.Kind != verdictSkip || v.Reason != "NO-TESTS-RAN" {
		t.Fatalf("expected SKIP(NO-TESTS-RAN), got %+v", v)
	}

	// 5. Real pass on base => FAIL (FAKE-GREEN).
	passJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestWeak"}`,
		`{"Action":"pass","Package":"example/p","Test":"TestWeak"}`,
		`{"Action":"pass","Package":"example/p"}`,
	}, "\n")
	pass := classifyGoTestJSON("pkg/ddl", []string{"TestWeak"}, 0, passJSON, time.Second, nil)
	if pass.Outcome != pkgOutcomePass {
		t.Fatalf("expected PASS, got %+v", pass)
	}
	if v := evaluateVerdict([]pkgBaseResult{pass}, nil); v.Kind != verdictFail {
		t.Fatalf("expected FAIL(FAKE-GREEN), got %+v", v)
	}

	// 6. At-Least-One-Red: one red + one compile-coupled => PASS.
	if v := evaluateVerdict([]pkgBaseResult{red, cc}, nil); v.Kind != verdictPass {
		t.Fatalf("expected PASS for red+compile-coupled, got %+v", v)
	}

	// 7. Missing newly added failpoint => SKIP(NEW-FAILPOINT).
	fpMissingJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestNewFP"}`,
		`{"Action":"output","Package":"example/p","Test":"TestNewFP","Output":"failpoint: failpoint \"pkg/ddl/newFP\" does not exist\n"}`,
		`{"Action":"fail","Package":"example/p","Test":"TestNewFP"}`,
	}, "\n")
	fpMissing := classifyGoTestJSON("pkg/ddl", []string{"TestNewFP"}, 1, fpMissingJSON, time.Second, []string{"newFP"})
	if fpMissing.Outcome != pkgOutcomeMissingFP {
		t.Fatalf("expected NEW_FAILPOINT, got %+v", fpMissing)
	}
	if v := evaluateVerdict([]pkgBaseResult{fpMissing}, []string{"newFP"}); v.Kind != verdictSkip || v.Reason != "NEW-FAILPOINT" {
		t.Fatalf("expected SKIP(NEW-FAILPOINT), got %+v", v)
	}

	// 8. Independent failure in same package alongside a missing-failpoint test must stay RED.
	mixedFPJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestReal"}`,
		`{"Action":"output","Package":"example/p","Test":"TestReal","Output":"    real_test.go:10: wrong result\n"}`,
		`{"Action":"fail","Package":"example/p","Test":"TestReal"}`,
		`{"Action":"run","Package":"example/p","Test":"TestNewFP"}`,
		`{"Action":"output","Package":"example/p","Test":"TestNewFP","Output":"failpoint: failpoint \"pkg/ddl/newFP\" does not exist\n"}`,
		`{"Action":"fail","Package":"example/p","Test":"TestNewFP"}`,
	}, "\n")
	mixedFP := classifyGoTestJSON("pkg/ddl", []string{"TestReal", "TestNewFP"}, 1, mixedFPJSON, time.Second, []string{"newFP"})
	if mixedFP.Outcome != pkgOutcomeRed || !reflect.DeepEqual(mixedFP.FailedTests, []string{"TestReal"}) {
		t.Fatalf("expected independent TestReal failure to stay RED, got %+v", mixedFP)
	}

	// 9. Skipped test on base (rc=0, skip event, 0 passed) must be NO_TESTS_RAN, NOT FAKE-GREEN.
	skipJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestSkippedOnBase"}`,
		`{"Action":"skip","Package":"example/p","Test":"TestSkippedOnBase"}`,
		`{"Action":"pass","Package":"example/p"}`,
	}, "\n")
	skippedRes := classifyGoTestJSON("pkg/ddl", []string{"TestSkippedOnBase"}, 0, skipJSON, time.Second, nil)
	if skippedRes.Outcome != pkgOutcomeNoTestsRan {
		t.Fatalf("expected NO_TESTS_RAN for skipped test, got %+v", skippedRes)
	}
	if v := evaluateVerdict([]pkgBaseResult{skippedRes}, nil); v.Kind != verdictSkip {
		t.Fatalf("expected SKIP for skipped test, got %+v", v)
	}

	// 10. Teardown panic in TestMain AFTER selected test already passed must be SETUP_FAIL, NOT RED.
	teardownPanicJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestWeak"}`,
		`{"Action":"pass","Package":"example/p","Test":"TestWeak"}`,
		`{"Action":"output","Package":"example/p","Output":"panic: teardown failed\n"}`,
		`{"Action":"fail","Package":"example/p"}`,
	}, "\n")
	teardownRes := classifyGoTestJSON("pkg/ddl", []string{"TestWeak"}, 1, teardownPanicJSON, time.Second, nil)
	if teardownRes.Outcome != pkgOutcomeSetupFail {
		t.Fatalf("expected SETUP_FAIL for teardown panic after test passed, got %+v", teardownRes)
	}
	if v := evaluateVerdict([]pkgBaseResult{teardownRes}, nil); v.Kind != verdictSkip || v.Reason != "SETUP-FAIL" {
		t.Fatalf("expected SKIP(SETUP-FAIL) for teardown panic, got %+v", v)
	}

	// 11. PassedTests must exclude skipped sibling tests in the same package.
	mixedPassSkipJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestA"}`,
		`{"Action":"pass","Package":"example/p","Test":"TestA"}`,
		`{"Action":"run","Package":"example/p","Test":"TestB"}`,
		`{"Action":"skip","Package":"example/p","Test":"TestB"}`,
		`{"Action":"pass","Package":"example/p"}`,
	}, "\n")
	mixedPassSkip := classifyGoTestJSON("pkg/ddl", []string{"TestA", "TestB"}, 0, mixedPassSkipJSON, time.Second, nil)
	if mixedPassSkip.Outcome != pkgOutcomePass || !reflect.DeepEqual(mixedPassSkip.PassedTests, []string{"TestA"}) {
		t.Fatalf("expected PassedTests=[TestA] excluding skipped TestB, got %+v", mixedPassSkip)
	}

	// 12. Sibling subtests: subA missing new failpoint must not exempt subB's real assertion failure.
	mixedSubJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestX"}`,
		`{"Action":"run","Package":"example/p","Test":"TestX/subA"}`,
		`{"Action":"output","Package":"example/p","Test":"TestX/subA","Output":"failpoint: newFP does not exist\n"}`,
		`{"Action":"fail","Package":"example/p","Test":"TestX/subA"}`,
		`{"Action":"run","Package":"example/p","Test":"TestX/subB"}`,
		`{"Action":"output","Package":"example/p","Test":"TestX/subB","Output":"real mismatch\n"}`,
		`{"Action":"fail","Package":"example/p","Test":"TestX/subB"}`,
		`{"Action":"fail","Package":"example/p","Test":"TestX"}`,
	}, "\n")
	mixedSub := classifyGoTestJSON("pkg/ddl", []string{"TestX"}, 1, mixedSubJSON, time.Second, []string{"newFP"})
	if mixedSub.Outcome != pkgOutcomeRed || !reflect.DeepEqual(mixedSub.FailedTests, []string{"TestX", "TestX/subB"}) {
		t.Fatalf("expected RED preserving TestX/subB, got %+v", mixedSub)
	}

	// 13. Worker-goroutine panic caused by missing new failpoint (no test fail event) => NEW_FAILPOINT.
	workerPanicFPJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestWorkerFP"}`,
		`{"Action":"output","Package":"example/p","Test":"TestWorkerFP","Output":"panic: failpoint: newFP does not exist\n"}`,
		`{"Action":"fail","Package":"example/p"}`,
	}, "\n")
	workerPanicFP := classifyGoTestJSON("pkg/ddl", []string{"TestWorkerFP"}, 1, workerPanicFPJSON, time.Second, []string{"newFP"})
	if workerPanicFP.Outcome != pkgOutcomeMissingFP {
		t.Fatalf("expected NEW_FAILPOINT for worker panic on missing failpoint, got %+v", workerPanicFP)
	}

	// 14. Multi-level subtest (TestParent/sub/leaf) missing new failpoint with ordinary parent t.Log
	// propagates exemption deepest-first to avoid false PASS (REVERT-RED).
	nestedFPJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestParent"}`,
		`{"Action":"output","Package":"example/p","Test":"TestParent","Output":"    parent_test.go:10: starting subtest\n"}`,
		`{"Action":"run","Package":"example/p","Test":"TestParent/sub"}`,
		`{"Action":"run","Package":"example/p","Test":"TestParent/sub/leaf"}`,
		`{"Action":"output","Package":"example/p","Test":"TestParent/sub/leaf","Output":"failpoint: newFP does not exist\n"}`,
		`{"Action":"fail","Package":"example/p","Test":"TestParent/sub/leaf"}`,
		`{"Action":"fail","Package":"example/p","Test":"TestParent/sub"}`,
		`{"Action":"fail","Package":"example/p","Test":"TestParent"}`,
	}, "\n")
	nestedFP := classifyGoTestJSON("pkg/ddl", []string{"TestParent"}, 1, nestedFPJSON, time.Second, []string{"newFP"})
	if nestedFP.Outcome != pkgOutcomeMissingFP {
		t.Fatalf("expected NEW_FAILPOINT for multi-level exempt subtest with parent log, got %+v", nestedFP)
	}

	// 15. Passing sibling logging "panic: failpoint: newFP does not exist" must NOT exempt an unrelated active panic.
	unrelatedPanicJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestPassingSibling"}`,
		`{"Action":"output","Package":"example/p","Test":"TestPassingSibling","Output":"    sib_test.go:8: panic: failpoint: newFP does not exist\n"}`,
		`{"Action":"pass","Package":"example/p","Test":"TestPassingSibling"}`,
		`{"Action":"run","Package":"example/p","Test":"TestActive"}`,
		`{"Action":"run","Package":"example/p","Test":"TestActive/subFP"}`,
		`{"Action":"output","Package":"example/p","Test":"TestActive/subFP","Output":"failpoint: newFP does not exist\n"}`,
		`{"Action":"fail","Package":"example/p","Test":"TestActive/subFP"}`,
		`{"Action":"output","Package":"example/p","Test":"TestActive","Output":"panic: real behavior mismatch\n"}`,
		`{"Action":"fail","Package":"example/p"}`,
	}, "\n")
	unrelatedPanic := classifyGoTestJSON("pkg/ddl", []string{"TestPassingSibling", "TestActive"}, 1, unrelatedPanicJSON, time.Second, []string{"newFP"})
	if unrelatedPanic.Outcome != pkgOutcomeRed || !reflect.DeepEqual(unrelatedPanic.FailedTests, []string{"panic", "TestActive"}) {
		t.Fatalf("expected RED for unrelated active panic despite passing sibling log, got %+v", unrelatedPanic)
	}

	// 16. Parent with its own structured error (OutputType: "error") alongside exempt subtest stays RED.
	parentErrJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestParentErr"}`,
		`{"Action":"output","Package":"example/p","Test":"TestParentErr","Output":"    p_test.go:10: parent err\n","OutputType":"error"}`,
		`{"Action":"run","Package":"example/p","Test":"TestParentErr/subFP"}`,
		`{"Action":"output","Package":"example/p","Test":"TestParentErr/subFP","Output":"failpoint: newFP does not exist\n","OutputType":"error"}`,
		`{"Action":"fail","Package":"example/p","Test":"TestParentErr/subFP"}`,
		`{"Action":"fail","Package":"example/p","Test":"TestParentErr"}`,
	}, "\n")
	parentErrRes := classifyGoTestJSON("pkg/ddl", []string{"TestParentErr"}, 1, parentErrJSON, time.Second, []string{"newFP"})
	if parentErrRes.Outcome != pkgOutcomeRed || !reflect.DeepEqual(parentErrRes.FailedTests, []string{"TestParentErr"}) {
		t.Fatalf("expected RED for parent with OutputType=error, got %+v", parentErrRes)
	}

	// 17. Subtest name containing '/' (no intermediate TestSlash/group event) propagates exemption to TestSlash.
	slashSubJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestSlash"}`,
		`{"Action":"run","Package":"example/p","Test":"TestSlash/group/leaf"}`,
		`{"Action":"output","Package":"example/p","Test":"TestSlash/group/leaf","Output":"failpoint: newFP does not exist\n","OutputType":"error"}`,
		`{"Action":"fail","Package":"example/p","Test":"TestSlash/group/leaf"}`,
		`{"Action":"fail","Package":"example/p","Test":"TestSlash"}`,
	}, "\n")
	slashSubRes := classifyGoTestJSON("pkg/ddl", []string{"TestSlash"}, 1, slashSubJSON, time.Second, []string{"newFP"})
	if slashSubRes.Outcome != pkgOutcomeMissingFP {
		t.Fatalf("expected NEW_FAILPOINT for slash-named subtest, got %+v", slashSubRes)
	}

	// 18. Active subtest panic on missing new failpoint alongside an innocent parallel test => NEW_FAILPOINT.
	parallelSubPanicJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestBlocked"}`,
		`{"Action":"run","Package":"example/p","Test":"TestNested"}`,
		`{"Action":"run","Package":"example/p","Test":"TestNested/worker"}`,
		`{"Action":"output","Package":"example/p","Test":"TestNested/worker","Output":"panic: failpoint: newFP does not exist\n"}`,
		`{"Action":"fail","Package":"example/p"}`,
	}, "\n")
	parallelSubPanicRes := classifyGoTestJSON("pkg/ddl", []string{"TestBlocked", "TestNested"}, 1, parallelSubPanicJSON, time.Second, []string{"newFP"})
	if parallelSubPanicRes.Outcome != pkgOutcomeMissingFP {
		t.Fatalf("expected NEW_FAILPOINT for active subtest panic with innocent parallel TestBlocked, got %+v", parallelSubPanicRes)
	}

	// 19. Sibling subtests t.Run("a/b/c") followed by t.Run("a"): exemption on a/b/c must NOT exempt sibling "a".
	siblingPrefixJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestSib"}`,
		`{"Action":"run","Package":"example/p","Test":"TestSib/a/b/c"}`,
		`{"Action":"output","Package":"example/p","Test":"TestSib/a/b/c","Output":"failpoint: newFP does not exist\n","OutputType":"error"}`,
		`{"Action":"fail","Package":"example/p","Test":"TestSib/a/b/c"}`,
		`{"Action":"run","Package":"example/p","Test":"TestSib/a"}`,
		`{"Action":"fail","Package":"example/p","Test":"TestSib/a"}`,
		`{"Action":"fail","Package":"example/p","Test":"TestSib"}`,
	}, "\n")
	siblingPrefixRes := classifyGoTestJSON("pkg/ddl", []string{"TestSib"}, 1, siblingPrefixJSON, time.Second, []string{"newFP"})
	if siblingPrefixRes.Outcome != pkgOutcomeRed || !reflect.DeepEqual(siblingPrefixRes.FailedTests, []string{"TestSib", "TestSib/a"}) {
		t.Fatalf("expected RED preserving sibling TestSib/a, got %+v", siblingPrefixRes)
	}

	// 20. Active sibling with recorded OutputType=error alongside missing-failpoint panic => RED.
	activeErrWithPanicJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestA"}`,
		`{"Action":"output","Package":"example/p","Test":"TestA","Output":"    a_test.go:5: mismatch\n","OutputType":"error"}`,
		`{"Action":"run","Package":"example/p","Test":"TestB"}`,
		`{"Action":"output","Package":"example/p","Test":"TestB","Output":"panic: failpoint: newFP does not exist\n"}`,
		`{"Action":"fail","Package":"example/p"}`,
	}, "\n")
	activeErrWithPanicRes := classifyGoTestJSON("pkg/ddl", []string{"TestA", "TestB"}, 1, activeErrWithPanicJSON, time.Second, []string{"newFP"})
	if activeErrWithPanicRes.Outcome != pkgOutcomeRed || !reflect.DeepEqual(activeErrWithPanicRes.FailedTests, []string{"TestA"}) {
		t.Fatalf("expected RED preserving TestA recorded error, got %+v", activeErrWithPanicRes)
	}
}

func TestResolveModuleAndPkg(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "go.mod"), []byte("module root\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	nested := filepath.Join(root, "pkg", "parser", "ast")
	if err := os.MkdirAll(nested, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "pkg", "parser", "go.mod"), []byte("module root/pkg/parser\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	modDir, pkgArg := resolveModuleAndPkg(root, "pkg/parser/ast")
	if modDir != filepath.Join(root, "pkg", "parser") || pkgArg != "./ast" {
		t.Fatalf("nested subpkg = (%q, %q), want (%q, ./ast)", modDir, pkgArg, filepath.Join(root, "pkg", "parser"))
	}
	modDir, pkgArg = resolveModuleAndPkg(root, "pkg/parser")
	if modDir != filepath.Join(root, "pkg", "parser") || pkgArg != "." {
		t.Fatalf("nested root = (%q, %q), want (%q, .)", modDir, pkgArg, filepath.Join(root, "pkg", "parser"))
	}
	modDir, pkgArg = resolveModuleAndPkg(root, "pkg/ddl")
	if modDir != root || pkgArg != "./pkg/ddl" {
		t.Fatalf("root subpkg = (%q, %q), want (%q, ./pkg/ddl)", modDir, pkgArg, root)
	}
}

func TestSanitizedGitEnv(t *testing.T) {
	env := []string{
		"PATH=/usr/bin",
		"GIT_DIR=/tmp/caller/.git",
		"GIT_WORK_TREE=/tmp/caller",
		"GIT_INDEX_FILE=/tmp/caller/.git/index",
		"HOME=/home/test",
	}
	got := sanitizedGitEnv(env)
	want := []string{"PATH=/usr/bin", "HOME=/home/test"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("sanitizedGitEnv = %v, want %v", got, want)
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
		cmd.Env = sanitizedGitEnv(os.Environ())
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
		return strings.TrimSpace(string(out))
	}

	mustWrite("go.mod", "module example.com/demo\n\ngo 1.21\n")
	mustWrite("calc/café.go", "package calc\n\nfunc Add(a, b int) int { return a - b }\n")
	mustWrite("calc/calc_test.go", "package calc\n\nimport \"testing\"\n\nfunc TestExisting(t *testing.T) {}\n")
	// Nested Go module (like pkg/parser)
	mustWrite("submod/go.mod", "module example.com/submod\n\ngo 1.21\n")
	mustWrite("submod/sub.go", "package submod\n\nfunc Double(x int) int { return x }\n")
	mustWrite("submod/sub_test.go", "package submod\n\nimport \"testing\"\n\nfunc TestSubBase(t *testing.T) {}\n")
	mustGit("init", "-q")
	mustGit("config", "user.name", "test")
	mustGit("config", "user.email", "test@example.com")
	mustGit("add", ".")
	mustGit("commit", "-q", "-m", "base")
	baseSHA := mustGit("rev-parse", "HEAD")

	// Export poisoned GIT_DIR / GIT_WORK_TREE pointing at repo to verify caller isolation.
	t.Setenv("GIT_DIR", filepath.Join(repo, ".git"))
	t.Setenv("GIT_WORK_TREE", repo)

	// 1. Real fix on non-ASCII file + nested module => PASS (REVERT-RED)
	mustWrite("calc/café.go", "package calc\n\nfunc Add(a, b int) int { return a + b }\n")
	mustWrite("calc/calc_test.go", "package calc\n\nimport \"testing\"\n\nfunc TestExisting(t *testing.T) {}\nfunc TestAddFix(t *testing.T) {\n\tif Add(2, 3) != 5 { t.Fatalf(\"cannot use result %d\", Add(2, 3)) }\n}\n")
	mustWrite("submod/sub.go", "package submod\n\nfunc Double(x int) int { return x * 2 }\n")
	mustWrite("submod/sub_test.go", "package submod\n\nimport \"testing\"\n\nfunc TestSubBase(t *testing.T) {}\nfunc TestDoubleFix(t *testing.T) {\n\tif Double(3) != 6 { t.Fatalf(\"got %d\", Double(3)) }\n}\n")
	mustGit("add", ".")
	mustGit("commit", "-q", "-m", "real fix")
	realFixSHA := mustGit("rev-parse", "HEAD")

	// Leave an uncommitted edit in caller repo to verify GIT_DIR/GIT_WORK_TREE does not clobber it.
	mustWrite("calc/café.go", "package calc\n\n// uncommitted caller edit\nfunc Add(a, b int) int { return a + b }\n")

	var out, errBuf bytes.Buffer
	code := runCLI(options{repo: repo, base: baseSHA, head: realFixSHA, timeout: 30 * time.Second}, &out, &errBuf)
	if code != 0 || !strings.Contains(out.String(), "VERDICT: PASS") {
		t.Fatalf("expected PASS (exit 0), got code=%d\nout:\n%s\nerr:\n%s", code, out.String(), errBuf.String())
	}
	callerBytes, err := os.ReadFile(filepath.Join(repo, "calc/café.go"))
	if err != nil || !strings.Contains(string(callerBytes), "uncommitted caller edit") {
		t.Fatalf("caller worktree was clobbered: %q (err=%v)", string(callerBytes), err)
	}
	mustGit("checkout", "--", "calc/café.go")

	// 2. Weak fake-green test => FAIL (FAKE-GREEN)
	mustGit("checkout", "-q", baseSHA)
	mustWrite("calc/café.go", "package calc\n\nfunc Add(a, b int) int { return a + b }\n")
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
	mustWrite("calc/café.go", "package calc\n\nfunc Add(a, b int) int { return a + b }\nfunc NewHelper() int { return 42 }\n")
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
