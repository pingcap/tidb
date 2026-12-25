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
	"strconv"

	"github.com/pingcap/tidb/build/linter/util"
	"golang.org/x/tools/go/analysis"
)

// Analyzer reports imports of packages that must not be used directly.
var Analyzer = &analysis.Analyzer{
	Name: "bannedimport",
	Doc:  "Check that banned packages are not imported",
	Run:  run,
}

// bannedImports maps a banned import path to the reason shown to the user.
var bannedImports = map[string]string{
	"github.com/cockroachdb/errors": "use github.com/pingcap/errors instead",
	"github.com/pkg/errors":         "use github.com/pingcap/errors instead",
}

func run(pass *analysis.Pass) (any, error) {
	for _, file := range pass.Files {
		for _, spec := range file.Imports {
			path, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				continue
			}
			if reason, ok := bannedImports[path]; ok {
				pass.Reportf(spec.Pos(), "import of %q is not allowed: %s", path, reason)
			}
		}
	}
	return nil, nil
}

func init() {
	util.SkipAnalyzerByConfig(Analyzer)
}
