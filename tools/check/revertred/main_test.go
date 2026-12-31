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
	"fmt"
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
		"--- a/pkg/ddl/job_worker.go",
		"+++ b/pkg/ddl/job_worker.go",
		`+	failpoint.Inject("newInjectPoint", func() {})`,
		`+	failpoint.InjectCall("newInjectCall", job)`,
		`-	failpoint.Inject("editedExisting", func() { old() })`,
		`+	failpoint.Inject("editedExisting", func() { updated() })`,
		`-	failpoint.Inject("removedPoint", func() {})`,
		`-	failpoint.Inject("sharedFP", func() {})`,
		"--- a/pkg/dxf/planner.go",
		"+++ b/pkg/dxf/planner.go",
		`+	failpoint.Inject("sharedFP", func() {})`,
	}, "\n")
	got := detectAddedFailpointsInDiff(diff)
	want := []failpointRef{
		{pkg: "pkg/ddl", name: "newInjectCall"},
		{pkg: "pkg/ddl", name: "newInjectPoint"},
		{pkg: "pkg/dxf", name: "sharedFP"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("detectAddedFailpointsInDiff = %+v, want %+v", got, want)
	}

	// Per-test dependency filtering must skip tests referencing a new failpoint
	// via helpers/constants (including implicitly repeated const expressions) while
	// keeping independent sibling tests eligible, even if an unused helper or an
	// excluded platform file's init() contains the literal.
	dir := t.TempDir()
	otherOS := "windows"
	if runtime.GOOS == "windows" {
		otherOS = "linux"
	}
	excludedPlatformPath := filepath.Join(dir, "platform_"+otherOS+"_test.go")
	excludedPlatformSrc := `package ddl

func init() { _ = "github.com/pingcap/tidb/pkg/ddl/newInjectPoint" }
`
	if err := os.WriteFile(excludedPlatformPath, []byte(excludedPlatformSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	helperPath := filepath.Join(dir, "helper_test.go")
	helperSrc := `package ddl

import "testing"

const (
	fpName = "github.com/pingcap/tidb/pkg/ddl/newInjectPoint"
	fpInherited
)

func enableHelper() string { return fpName }
func unusedHelper() string { return "github.com/pingcap/tidb/pkg/ddl/newInjectCall" }

func TestUsesHelper(t *testing.T) { _ = enableHelper() }
func TestUsesInheritedConst(t *testing.T) { _ = fpInherited }
func TestIndependent(t *testing.T) {}
`
	if err := os.WriteFile(helperPath, []byte(helperSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	remaining, skipped := filterTestsReferencingNewFailpoints(
		dir, "pkg/ddl", []string{"TestUsesHelper", "TestUsesInheritedConst", "TestIndependent"}, got, buildTagSet("intest"),
	)
	if !reflect.DeepEqual(remaining, []string{"TestIndependent"}) {
		t.Fatalf("remaining = %v, want [TestIndependent]", remaining)
	}
	wantSkipped := map[string][]string{
		"TestUsesHelper":         {"pkg/ddl/newInjectPoint"},
		"TestUsesInheritedConst": {"pkg/ddl/newInjectPoint"},
	}
	if !reflect.DeepEqual(skipped, wantSkipped) {
		t.Fatalf("skipped = %v, want %v", skipped, wantSkipped)
	}

	// Executable named package-level var initializer (var reg = enableHelper()) must
	// count as package-wide init dependency, whereas inert conversions and uncalled
	// closures do not.
	varInitDir := t.TempDir()
	varInitSrc := `package ddl

import "testing"

var reg = enableFP()

func enableFP() string { return "github.com/pingcap/tidb/pkg/ddl/newInjectPoint" }
func TestReliesOnVarInit(t *testing.T) {}
`
	if err := os.WriteFile(filepath.Join(varInitDir, "varinit_test.go"), []byte(varInitSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	remVar, skipVar := filterTestsReferencingNewFailpoints(
		varInitDir, "pkg/ddl", []string{"TestReliesOnVarInit"}, got, buildTagSet("intest"),
	)
	if len(remVar) != 0 || !reflect.DeepEqual(skipVar, map[string][]string{"TestReliesOnVarInit": {"pkg/ddl/newInjectPoint"}}) {
		t.Fatalf("var init filter = (rem=%v, skip=%v), want empty rem and skipped TestReliesOnVarInit", remVar, skipVar)
	}

	// Uncalled closure var and inert type conversions must NOT promote to package-wide <init>.
	inertDir := t.TempDir()
	inertSrc := `package ddl

import "testing"

type namedStr string

var (
	unusedClosure = func() { _ = enableFP() }
	unusedStrConv = string("github.com/pingcap/tidb/pkg/ddl/newInjectPoint")
	unusedBytes   = []byte("github.com/pingcap/tidb/pkg/ddl/newInjectPoint")
	unusedNamed   = namedStr("github.com/pingcap/tidb/pkg/ddl/newInjectPoint")
)

func enableFP() string { return "github.com/pingcap/tidb/pkg/ddl/newInjectPoint" }
func TestIndependentInert(t *testing.T) {}
`
	if err := os.WriteFile(filepath.Join(inertDir, "inert_test.go"), []byte(inertSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	remInert, skipInert := filterTestsReferencingNewFailpoints(
		inertDir, "pkg/ddl", []string{"TestIndependentInert"}, got, buildTagSet("intest"),
	)
	if !reflect.DeepEqual(remInert, []string{"TestIndependentInert"}) || len(skipInert) != 0 {
		t.Fatalf("inert var filter = (rem=%v, skip=%v), want [TestIndependentInert] and empty skip", remInert, skipInert)
	}

	// Shadowed predeclared type name (func string), dereferenced function pointer (*ptr)(...),
	// and cross-package-clause name collision (type X in ddl vs func X in ddl_test) must all
	// be recognized as executable calls.
	shadowDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(shadowDir, "prod.go"), []byte("package ddl\n\ntype X string\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	shadowSrc := `package ddl_test

import "testing"

func string(s string) string { return s }
func X(fn func()) int { fn(); return 1 }

var (
	regShadow = string("github.com/pingcap/tidb/pkg/ddl/newInjectPoint")
	regCross  = X(func() { _ = "github.com/pingcap/tidb/pkg/ddl/newInjectCall" })
)

func TestUnderShadowedInit(t *testing.T) {}
`
	if err := os.WriteFile(filepath.Join(shadowDir, "shadow_test.go"), []byte(shadowSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	remShadow, skipShadow := filterTestsReferencingNewFailpoints(
		shadowDir, "pkg/ddl", []string{"TestUnderShadowedInit"}, got, buildTagSet("intest"),
	)
	if len(remShadow) != 0 || !reflect.DeepEqual(skipShadow, map[string][]string{"TestUnderShadowedInit": {"pkg/ddl/newInjectCall", "pkg/ddl/newInjectPoint"}}) {
		t.Fatalf("shadow init filter = (rem=%v, skip=%v), want empty rem and both failpoints skipped", remShadow, skipShadow)
	}

	// Same-named helpers in separate package clauses (p vs p_test) must not bleed
	// failpoint dependencies across clauses.
	clauseDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(clauseDir, "internal_test.go"), []byte(`package ddl
func helper() string { return "github.com/pingcap/tidb/pkg/ddl/newInjectPoint" }
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(clauseDir, "external_test.go"), []byte(`package ddl_test
import "testing"
func helper() string { return "unrelated" }
func TestExternalWeak(t *testing.T) { _ = helper() }
`), 0o644); err != nil {
		t.Fatal(err)
	}
	remClause, skipClause := filterTestsReferencingNewFailpoints(
		clauseDir, "pkg/ddl", []string{"TestExternalWeak"}, got, buildTagSet("intest"),
	)
	if !reflect.DeepEqual(remClause, []string{"TestExternalWeak"}) || len(skipClause) != 0 {
		t.Fatalf("cross-clause filter = (rem=%v, skip=%v), want [TestExternalWeak] and empty skip", remClause, skipClause)
	}

	// Immediately invoked closure and conversion wrapping a real call MUST promote to <init>.
	iifeDir := t.TempDir()
	iifeSrc := `package ddl

import "testing"

var iife = func() string { return "github.com/pingcap/tidb/pkg/ddl/newInjectPoint" }()
func TestUnderIIFE(t *testing.T) {}
`
	if err := os.WriteFile(filepath.Join(iifeDir, "iife_test.go"), []byte(iifeSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	remIIFE, skipIIFE := filterTestsReferencingNewFailpoints(
		iifeDir, "pkg/ddl", []string{"TestUnderIIFE"}, got, buildTagSet("intest"),
	)
	if len(remIIFE) != 0 || !reflect.DeepEqual(skipIIFE, map[string][]string{"TestUnderIIFE": {"pkg/ddl/newInjectPoint"}}) {
		t.Fatalf("iife var filter = (rem=%v, skip=%v), want empty rem and skipped TestUnderIIFE", remIIFE, skipIIFE)
	}

	// Qualified external selector call/conversion (e.g. pkg.HandlerFunc(...)) is
	// intentionally treated conservatively as an executable init call in AST-only mode.
	qualDir := t.TempDir()
	qualSrc := `package ddl

import "testing"

var qual = ext.HandlerFunc(func() { _ = "github.com/pingcap/tidb/pkg/ddl/newInjectPoint" })
func TestUnderQual(t *testing.T) {}
`
	if err := os.WriteFile(filepath.Join(qualDir, "qual_test.go"), []byte(qualSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	remQual, skipQual := filterTestsReferencingNewFailpoints(
		qualDir, "pkg/ddl", []string{"TestUnderQual"}, got, buildTagSet("intest"),
	)
	if len(remQual) != 0 || !reflect.DeepEqual(skipQual, map[string][]string{"TestUnderQual": {"pkg/ddl/newInjectPoint"}}) {
		t.Fatalf("qualified var filter = (rem=%v, skip=%v), want empty rem and skipped TestUnderQual", remQual, skipQual)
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
	red := classifyGoTestJSON("pkg/ddl", []string{"TestBug"}, 1, redJSON, time.Second)
	if red.Outcome != pkgOutcomeRed || !reflect.DeepEqual(red.FailedTests, []string{"TestBug"}) {
		t.Fatalf("expected RED for assertion with 'cannot use', got %+v", red)
	}

	// 2. Real build-fail event is classified as COMPILE_COUPLED.
	buildFailJSON := strings.Join([]string{
		`{"Action":"build-output","Package":"example/p","Output":"# example/p\n"}`,
		`{"Action":"build-output","Package":"example/p","Output":"pkg/infoschema/builder_test.go:10: undefined: newFunc\n"}`,
		`{"Action":"build-fail","Package":"example/p"}`,
	}, "\n")
	cc := classifyGoTestJSON("pkg/infoschema", []string{"TestWhiteBox"}, 1, buildFailJSON, time.Second)
	if cc.Outcome != pkgOutcomeCompileErr || len(cc.CompileLines) == 0 {
		t.Fatalf("expected COMPILE_COUPLED, got %+v", cc)
	}

	// 3. TestMain panic before any selected test runs must be SETUP_FAIL, NOT RED.
	setupPanicJSON := strings.Join([]string{
		`{"Action":"output","Package":"example/p","Output":"panic: setup failed\n"}`,
		`{"Action":"fail","Package":"example/p"}`,
	}, "\n")
	setupFail := classifyGoTestJSON("pkg/ddl", []string{"TestFakeGreen"}, 1, setupPanicJSON, time.Second)
	if setupFail.Outcome != pkgOutcomeSetupFail || !strings.Contains(setupFail.TailOutput, "setup failed") {
		t.Fatalf("expected SETUP_FAIL with tail output, got %+v", setupFail)
	}
	if v := evaluateVerdict([]pkgBaseResult{setupFail}, nil, nil); v.Kind != verdictSkip || v.Reason != "SETUP-FAIL" {
		t.Fatalf("expected SKIP(SETUP-FAIL), got %+v", v)
	}

	// 4. Exit 0 when no selected test actually executed must be NO_TESTS_RAN, NOT FAKE-GREEN.
	noRunJSON := `{"Action":"output","Package":"example/p","Output":"testing: warning: no tests to run\n"}` + "\n" + `{"Action":"pass","Package":"example/p"}`
	noRun := classifyGoTestJSON("pkg/ddl", []string{"TestWinOnly"}, 0, noRunJSON, time.Second)
	if noRun.Outcome != pkgOutcomeNoTestsRan {
		t.Fatalf("expected NO_TESTS_RAN, got %+v", noRun)
	}
	if v := evaluateVerdict([]pkgBaseResult{noRun}, nil, nil); v.Kind != verdictSkip || v.Reason != "NO-TESTS-RAN" {
		t.Fatalf("expected SKIP(NO-TESTS-RAN), got %+v", v)
	}

	// 5. Real pass on base => FAIL (FAKE-GREEN).
	passJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestWeak"}`,
		`{"Action":"pass","Package":"example/p","Test":"TestWeak"}`,
		`{"Action":"pass","Package":"example/p"}`,
	}, "\n")
	pass := classifyGoTestJSON("pkg/ddl", []string{"TestWeak"}, 0, passJSON, time.Second)
	if pass.Outcome != pkgOutcomePass {
		t.Fatalf("expected PASS, got %+v", pass)
	}
	if v := evaluateVerdict([]pkgBaseResult{pass}, nil, nil); v.Kind != verdictFail {
		t.Fatalf("expected FAIL(FAKE-GREEN), got %+v", v)
	}

	// 6. At-Least-One-Red: one red + one compile-coupled => PASS; one red + skipped new-failpoint test => PASS.
	if v := evaluateVerdict([]pkgBaseResult{red, cc}, nil, nil); v.Kind != verdictPass {
		t.Fatalf("expected PASS for red+compile-coupled, got %+v", v)
	}
	if v := evaluateVerdict([]pkgBaseResult{red}, []string{"newFP"}, []string{"TestWithNewFP"}); v.Kind != verdictPass {
		t.Fatalf("expected PASS when independent test is RED alongside skipped new-failpoint test, got %+v", v)
	}

	// 7. Only skipped new-failpoint test + passing sibling => SKIP(NEW-FAILPOINT), NOT false FAKE-GREEN.
	if v := evaluateVerdict([]pkgBaseResult{pass}, []string{"newFP"}, []string{"TestWithNewFP"}); v.Kind != verdictSkip || v.Reason != "NEW-FAILPOINT" {
		t.Fatalf("expected SKIP(NEW-FAILPOINT), got %+v", v)
	}

	// 8. Skipped test on base (rc=0, skip event, 0 passed) must be NO_TESTS_RAN, NOT FAKE-GREEN.
	skipJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestSkippedOnBase"}`,
		`{"Action":"skip","Package":"example/p","Test":"TestSkippedOnBase"}`,
		`{"Action":"pass","Package":"example/p"}`,
	}, "\n")
	skippedRes := classifyGoTestJSON("pkg/ddl", []string{"TestSkippedOnBase"}, 0, skipJSON, time.Second)
	if skippedRes.Outcome != pkgOutcomeNoTestsRan {
		t.Fatalf("expected NO_TESTS_RAN for skipped test, got %+v", skippedRes)
	}

	// 9. Teardown panic in TestMain AFTER selected test already passed must be SETUP_FAIL, NOT RED.
	teardownPanicJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestWeak"}`,
		`{"Action":"pass","Package":"example/p","Test":"TestWeak"}`,
		`{"Action":"output","Package":"example/p","Output":"panic: teardown failed\n"}`,
		`{"Action":"fail","Package":"example/p"}`,
	}, "\n")
	teardownRes := classifyGoTestJSON("pkg/ddl", []string{"TestWeak"}, 1, teardownPanicJSON, time.Second)
	if teardownRes.Outcome != pkgOutcomeSetupFail {
		t.Fatalf("expected SETUP_FAIL for teardown panic after test passed, got %+v", teardownRes)
	}

	// 10. Partial execution (TestA passes, selected TestB skips) must be PARTIAL_PASS / SKIP(PARTIAL-EXECUTION), NOT FAKE-GREEN.
	mixedPassSkipJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestA"}`,
		`{"Action":"pass","Package":"example/p","Test":"TestA"}`,
		`{"Action":"run","Package":"example/p","Test":"TestB"}`,
		`{"Action":"skip","Package":"example/p","Test":"TestB"}`,
		`{"Action":"pass","Package":"example/p"}`,
	}, "\n")
	mixedPassSkip := classifyGoTestJSON("pkg/ddl", []string{"TestA", "TestB"}, 0, mixedPassSkipJSON, time.Second)
	if mixedPassSkip.Outcome != pkgOutcomePartialPass || !reflect.DeepEqual(mixedPassSkip.PassedTests, []string{"TestA"}) || !reflect.DeepEqual(mixedPassSkip.SkippedTests, []string{"TestB"}) {
		t.Fatalf("expected PARTIAL_PASS with PassedTests=[TestA] SkippedTests=[TestB], got %+v", mixedPassSkip)
	}
	if v := evaluateVerdict([]pkgBaseResult{mixedPassSkip}, nil, nil); v.Kind != verdictSkip || v.Reason != "PARTIAL-EXECUTION" || !strings.Contains(v.Detail, "TestB") {
		t.Fatalf("expected SKIP(PARTIAL-EXECUTION) mentioning TestB, got %+v", v)
	}

	// 11. Panic attributed to already-completed TestA must NOT mark unfinished TestB as RED.
	leakedPanicJSON := strings.Join([]string{
		`{"Action":"run","Package":"example/p","Test":"TestA"}`,
		`{"Action":"pass","Package":"example/p","Test":"TestA"}`,
		`{"Action":"run","Package":"example/p","Test":"TestB"}`,
		`{"Action":"output","Package":"example/p","Test":"TestA","Output":"panic: leaked goroutine from TestA\n"}`,
		`{"Action":"fail","Package":"example/p"}`,
	}, "\n")
	leakedPanic := classifyGoTestJSON("pkg/ddl", []string{"TestA", "TestB"}, 1, leakedPanicJSON, time.Second)
	if leakedPanic.Outcome != pkgOutcomeUnknownFail {
		t.Fatalf("expected UNKNOWN_FAIL (not RED) when completed TestA panics while TestB is active, got %+v", leakedPanic)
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

	// 4. --pkgs filter must exclude out-of-scope packages with new failpoints so calc FAKE-GREEN still fails.
	mustGit("checkout", "-q", baseSHA)
	mustWrite("calc/café.go", "package calc\n\nfunc Add(a, b int) int { return a + b }\n")
	mustWrite("calc/calc_test.go", "package calc\n\nimport \"testing\"\n\nfunc TestExisting(t *testing.T) {}\nfunc TestWeak(t *testing.T) { if Add(2, 0) != 2 { t.Fatal(\"fail\") } }\n")
	mustWrite("submod/sub.go", "package submod\n\n// failpoint.Inject(\"brandNewFP\", func() {})\nfunc Double(x int) int { return x * 2 }\n")
	mustWrite("submod/sub_test.go", "package submod\n\nimport \"testing\"\n\nconst fp = \"brandNewFP\"\nfunc TestSubBase(t *testing.T) {}\nfunc TestSubFP(t *testing.T) { _ = fp }\n")
	mustGit("add", ".")
	mustGit("commit", "-q", "-m", "pkgs filter with new failpoint in other pkg")
	fpOtherSHA := mustGit("rev-parse", "HEAD")

	out.Reset()
	errBuf.Reset()
	code = runCLI(options{repo: repo, base: baseSHA, head: fpOtherSHA, pkgs: "calc", timeout: 30 * time.Second}, &out, &errBuf)
	if code != 1 || !strings.Contains(out.String(), "VERDICT: FAIL (FAKE-GREEN") {
		t.Fatalf("expected FAIL(FAKE-GREEN) when --pkgs=calc excludes submod's new failpoint, got code=%d\nout:\n%s\nerr:\n%s", code, out.String(), errBuf.String())
	}

	// 5. Unused helper referencing a new failpoint must NOT exclude an independent weak test in the same package.
	mustGit("checkout", "-q", baseSHA)
	mustWrite("calc/café.go", "package calc\n\n// failpoint.Inject(\"onlyInUnusedHelper\", func() {})\nfunc Add(a, b int) int { return a + b }\n")
	mustWrite("calc/calc_test.go", "package calc\n\nimport \"testing\"\n\nfunc unusedHelper() string { return \"onlyInUnusedHelper\" }\nfunc TestExisting(t *testing.T) {}\nfunc TestWeak(t *testing.T) { if Add(2, 0) != 2 { t.Fatal(\"fail\") } }\n")
	mustGit("add", ".")
	mustGit("commit", "-q", "-m", "unused helper with new failpoint")
	unusedHelperSHA := mustGit("rev-parse", "HEAD")

	out.Reset()
	errBuf.Reset()
	code = runCLI(options{repo: repo, base: baseSHA, head: unusedHelperSHA, timeout: 30 * time.Second}, &out, &errBuf)
	if code != 1 || !strings.Contains(out.String(), "VERDICT: FAIL (FAKE-GREEN") {
		t.Fatalf("expected FAIL(FAKE-GREEN) when only unused helper references new failpoint, got code=%d\nout:\n%s\nerr:\n%s", code, out.String(), errBuf.String())
	}

	// 6. Failpoint already defined in an UNCHANGED base production file in the same package must NOT be classified as new.
	mustGit("checkout", "-q", baseSHA)
	mustWrite("calc/unchanged_fp.go", "package calc\n\n// failpoint.Inject(\"alreadyInBasePkg\", func() {})\n")
	mustGit("add", "calc/unchanged_fp.go")
	mustGit("commit", "-q", "-m", "base with unchanged failpoint file")
	baseWithFPSHA := mustGit("rev-parse", "HEAD")

	mustWrite("calc/café.go", "package calc\n\n// failpoint.Inject(\"alreadyInBasePkg\", func() {})\nfunc Add(a, b int) int { return a + b }\n")
	mustWrite("calc/calc_test.go", "package calc\n\nimport \"testing\"\n\nfunc TestExisting(t *testing.T) {}\nfunc TestWeakWithExistingFP(t *testing.T) { _ = \"alreadyInBasePkg\"; if Add(2, 0) != 2 { t.Fatal(\"fail\") } }\n")
	mustGit("add", ".")
	mustGit("commit", "-q", "-m", "reuse existing pkg failpoint in changed file")
	reuseFPSHA := mustGit("rev-parse", "HEAD")

	out.Reset()
	errBuf.Reset()
	code = runCLI(options{repo: repo, base: baseWithFPSHA, head: reuseFPSHA, timeout: 30 * time.Second}, &out, &errBuf)
	if code != 1 || !strings.Contains(out.String(), "VERDICT: FAIL (FAKE-GREEN") {
		t.Fatalf("expected FAIL(FAKE-GREEN) when failpoint already exists in unchanged base file, got code=%d\nout:\n%s\nerr:\n%s", code, out.String(), errBuf.String())
	}

	// 7. A test that skips on HEAD must NOT run on base and falsely verify REVERT-RED by failing on base.
	mustGit("checkout", "-q", baseSHA)
	mustWrite("calc/café.go", "package calc\n\nfunc Add(a, b int) int { return a + b }\n")
	mustWrite("calc/calc_test.go", strings.Join([]string{
		"package calc",
		"import \"testing\"",
		"func TestExisting(t *testing.T) {}",
		"func TestPassWeak(t *testing.T) { if Add(2, 0) != 2 { t.Fatal(\"fail\") } }",
		"func TestSkipOnHeadFailOnBase(t *testing.T) { if Add(2, 3) == 5 { t.Skip(\"skipped on head\") }; t.Fatal(\"base fail\") }",
	}, "\n")+"\n")
	mustGit("add", ".")
	mustGit("commit", "-q", "-m", "head partial pass with skipped test")
	partialHeadSHA := mustGit("rev-parse", "HEAD")

	out.Reset()
	errBuf.Reset()
	code = runCLI(options{repo: repo, base: baseSHA, head: partialHeadSHA, timeout: 30 * time.Second}, &out, &errBuf)
	if code != 1 || !strings.Contains(out.String(), "VERDICT: FAIL (FAKE-GREEN") || !strings.Contains(out.String(), "HEAD skipped [TestSkipOnHeadFailOnBase]") {
		t.Fatalf("expected FAIL(FAKE-GREEN) restricting base to HEAD-passing tests, got code=%d\nout:\n%s\nerr:\n%s", code, out.String(), errBuf.String())
	}

	// 8. Order-dependent test that only passed on HEAD because a skipped sibling ran setup must NOT falsely claim REVERT-RED.
	mustGit("checkout", "-q", baseSHA)
	mustWrite("calc/café.go", "package calc\n\nfunc Add(a, b int) int { return a + b }\n")
	mustWrite("calc/calc_test.go", strings.Join([]string{
		"package calc",
		"import \"testing\"",
		"var ready bool",
		"func TestExisting(t *testing.T) {}",
		"func TestASetupSkip(t *testing.T) { ready = true; t.Skip(\"setup then skip\") }",
		"func TestBNeedsSetup(t *testing.T) { if !ready { t.Fatal(\"setup omitted\") } }",
	}, "\n")+"\n")
	mustGit("add", ".")
	mustGit("commit", "-q", "-m", "order-dependent test after skipped setup")
	orderDepSHA := mustGit("rev-parse", "HEAD")

	out.Reset()
	errBuf.Reset()
	code = runCLI(options{repo: repo, base: baseSHA, head: orderDepSHA, timeout: 30 * time.Second}, &out, &errBuf)
	if code != 0 || !strings.Contains(out.String(), "VERDICT: SKIP (no selected tests executed on HEAD)") {
		t.Fatalf("expected SKIP when reduced HEAD set fails without skipped setup test, got code=%d\nout:\n%s\nerr:\n%s", code, out.String(), errBuf.String())
	}

	// 9. External-cluster test files (e.g. tests/realtikvtest/...) without realtikv build tags
	// must be skipped while sibling unit tests in the same PR still run and verify REVERT-RED.
	mustGit("checkout", "-q", baseSHA)
	mustWrite("calc/café.go", "package calc\n\nfunc Add(a, b int) int { return a + b }\n")
	mustWrite("tests/realtikvtest/addindextest3/ingest_test.go", "package addindextest_test\n\nimport \"testing\"\n\nfunc TestNeedsRealTiKV(t *testing.T) { t.Fatal(\"no real tikv cluster\") }\n")
	mustGit("add", ".")
	mustGit("commit", "-q", "-m", "only realtikvtest changed")
	onlyRealTiKVSHA := mustGit("rev-parse", "HEAD")

	out.Reset()
	errBuf.Reset()
	code = runCLI(options{repo: repo, base: baseSHA, head: onlyRealTiKVSHA, timeout: 30 * time.Second}, &out, &errBuf)
	if code != 0 || !strings.Contains(out.String(), "VERDICT: SKIP") || !strings.Contains(out.String(), "external_cluster_skipped=[tests/realtikvtest/addindextest3/ingest_test.go]") {
		t.Fatalf("expected SKIP when only tests/realtikvtest changed, got code=%d\nout:\n%s\nerr:\n%s", code, out.String(), errBuf.String())
	}

	mustWrite("calc/calc_test.go", "package calc\n\nimport \"testing\"\n\nfunc TestExisting(t *testing.T) {}\nfunc TestAddFixed(t *testing.T) { if Add(2, 3) != 5 { t.Fatalf(\"got %d\", Add(2, 3)) } }\n")
	mustGit("add", ".")
	mustGit("commit", "-q", "-m", "unit test plus realtikvtest")
	mixedRealTiKVSHA := mustGit("rev-parse", "HEAD")

	out.Reset()
	errBuf.Reset()
	code = runCLI(options{repo: repo, base: baseSHA, head: mixedRealTiKVSHA, timeout: 30 * time.Second}, &out, &errBuf)
	if code != 0 || !strings.Contains(out.String(), "VERDICT: PASS (REVERT-RED verified") || !strings.Contains(out.String(), "Skipped external-cluster test files: [tests/realtikvtest/addindextest3/ingest_test.go]") {
		t.Fatalf("expected PASS skipping realtikvtest while running unit test, got code=%d\nout:\n%s\nerr:\n%s", code, out.String(), errBuf.String())
	}

	// 10. External-cluster test files must also be reported when all remaining tests skip via NEW-FAILPOINT.
	mustGit("checkout", "-q", baseSHA)
	mustWrite("calc/café.go", "package calc\n\n// failpoint.Inject(\"extPlusNewFP\", func() {})\nfunc Add(a, b int) int { return a + b }\n")
	mustWrite("tests/realtikvtest/addindextest3/ingest_test.go", "package addindextest_test\n\nimport \"testing\"\n\nfunc TestNeedsRealTiKV(t *testing.T) { t.Fatal(\"no real tikv cluster\") }\n")
	mustWrite("calc/calc_test.go", "package calc\n\nimport \"testing\"\n\nfunc TestExisting(t *testing.T) {}\nfunc TestOnlyNewFP(t *testing.T) { _ = \"extPlusNewFP\" }\n")
	mustGit("add", ".")
	mustGit("commit", "-q", "-m", "external cluster test plus new-failpoint-only unit test")
	extPlusNewFPSHA := mustGit("rev-parse", "HEAD")

	out.Reset()
	errBuf.Reset()
	code = runCLI(options{repo: repo, base: baseSHA, head: extPlusNewFPSHA, timeout: 30 * time.Second}, &out, &errBuf)
	if code != 0 || !strings.Contains(out.String(), "VERDICT: SKIP (NEW-FAILPOINT") || !strings.Contains(out.String(), "Skipped external-cluster test files: [tests/realtikvtest/addindextest3/ingest_test.go]") {
		t.Fatalf("expected NEW-FAILPOINT SKIP to also report skipped external-cluster files, got code=%d\nout:\n%s\nerr:\n%s", code, out.String(), errBuf.String())
	}
}

func TestIsExternalClusterTestFile(t *testing.T) {
	cases := []struct {
		path string
		want bool
	}{
		{"tests/realtikvtest/addindextest3/ingest_test.go", true},
		{"tests/clusterintegrationtest/foo_test.go", true},
		{"tests/globalkilltest/global_kill_test.go", true},
		{"tests/graceshutdown/graceshutdown_test.go", true},
		{"tests/readonlytest/readonly_test.go", true},
		{"tests/cncheckcert/cert_test.go", true},
		{"tests/llmtest/llm_test.go", true},
		{"pkg/ddl/tests/indexmerge/merge_test.go", false},
		{"pkg/executor/test/fktest/foreign_key_test.go", false},
		{"pkg/table/tables/index_test.go", false},
	}
	for _, tc := range cases {
		if got := isExternalClusterTestFile(tc.path); got != tc.want {
			t.Errorf("isExternalClusterTestFile(%q) = %v, want %v", tc.path, got, tc.want)
		}
	}
}

func TestFormatFailureOutputPreservesErrorHeader(t *testing.T) {
	lines := []string{
		"=== RUN   TestAddIndex",
		"    Error Trace: /repo/tests/foo_test.go:42",
		"    Error:       Received unexpected error:",
		"                 [pd] failed to get cluster id: connection refused",
	}
	for i := range 60 {
		lines = append(lines, fmt.Sprintf("                 stack.frame.%d()", i))
	}
	lines = append(lines, "--- FAIL: TestAddIndex (100.00s)", "FAIL")

	got := formatFailureOutput(lines, 40)
	for _, want := range []string{
		"Error Trace: /repo/tests/foo_test.go:42",
		"Error:       Received unexpected error:",
		"[pd] failed to get cluster id: connection refused",
		"... (truncated) ...",
		"stack.frame.59()",
		"--- FAIL: TestAddIndex (100.00s)",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("expected formatted failure output to contain %q, got:\n%s", want, got)
		}
	}
}
