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

//go:build !intest

package readerclose

import (
	"testing"

	"github.com/pingcap/tidb/build/linter/util"
	"golang.org/x/tools/go/analysis/analysistest"
)

// The Bazel CI environment does not have the `go` binary in $PATH,
// which analysistest.Run requires. Keep the test gated behind !intest
// like build/linter/printexpression and build/linter/constructor.
func TestAnalyzer(t *testing.T) {
	a := newAnalyzer()
	util.SkipAnalyzer(a)
	testdata := analysistest.TestData()
	analysistest.Run(t, testdata, a, "t")
}
