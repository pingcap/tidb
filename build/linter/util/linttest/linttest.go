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

// Package linttest runs analysistest for the analyzers under build/linter,
// both with `go test` and with Bazel.
package linttest

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/bazelbuild/rules_go/go/runfiles"
	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/analysistest"
)

// goBinEnv names the environment variable that a Bazel go_test sets to the
// runfiles location of the go command, along with the testdata as runfiles:
//
//	data = glob(["testdata/**"]) + ["@io_bazel_rules_go//go"],
//	env = {"GO_BIN_RLOCATIONPATH": "$(rlocationpath @io_bazel_rules_go//go)"},
//
// @io_bazel_rules_go//go runs the go command of the Go SDK that Bazel
// registered for the host, with GOROOT set to that SDK.
const goBinEnv = "GO_BIN_RLOCATIONPATH"

// Run is analysistest.Run with two differences that make it work under Bazel.
//
// First, when goBinEnv is set, it puts the go command from the test's runfiles
// first in PATH and points GOCACHE at a temporary directory, because the Bazel
// test environment has neither a go command nor a writable Go build cache.
// analysistest needs the go command to load the testdata packages through
// go/packages.
//
// Second, a missing or mismatched go command fails the test instead of
// skipping it. analysistest.Run skips a testing.TB test unless
// `go env GOROOT` equals runtime.GOROOT(), and a binary built by rules_go
// reports a placeholder GOROOT, so under Bazel the test was always skipped and
// Bazel reported the skip as a pass. Run passes analysistest a reporter that is
// not a testing.TB, so that check does not apply.
func Run(t testing.TB, dir string, a *analysis.Analyzer, patterns ...string) []*analysistest.Result {
	t.Helper()
	useBazelGoSDK(t)
	return analysistest.Run(errorReporter{t}, dir, a, patterns...)
}

func useBazelGoSDK(t testing.TB) {
	t.Helper()
	rlocationPath := os.Getenv(goBinEnv)
	if rlocationPath == "" {
		return
	}
	goBin, err := runfiles.Rlocation(rlocationPath)
	if err != nil {
		t.Fatalf("locate %s=%q in runfiles: %v", goBinEnv, rlocationPath, err)
	}
	// os/exec ignores relative PATH entries, so the directory must be absolute.
	goBin, err = filepath.Abs(goBin)
	if err != nil {
		t.Fatalf("resolve go command path %q: %v", goBin, err)
	}
	t.Setenv("PATH", filepath.Dir(goBin)+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("GOCACHE", t.TempDir())
}

// errorReporter implements analysistest.Testing without being a testing.TB.
type errorReporter struct {
	t testing.TB
}

func (r errorReporter) Errorf(format string, args ...any) {
	r.t.Helper()
	r.t.Errorf(format, args...)
}
