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

package bannedimport

import (
	"testing"

	"github.com/pingcap/tidb/build/linter/util/linttest"
	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/analysistest"
)

func TestAnalyzer(t *testing.T) {
	// Analyzer.Run is wrapped by util.SkipAnalyzerByConfig, and nogo_config.json
	// excludes this package's testdata so that nogo does not fail the build on
	// it. Use the unwrapped run function so the exclusion does not apply here.
	unfiltered := &analysis.Analyzer{
		Name: Analyzer.Name,
		Doc:  Analyzer.Doc,
		Run:  run,
	}
	linttest.Run(t, analysistest.TestData(), unfiltered, "t")
}
