// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package constructor

import "golang.org/x/tools/go/analysis"

// UnfilteredAnalyzer is Analyzer without the file filter that init installs
// through util.SkipAnalyzerByConfig. nogo_config.json excludes this package's
// testdata, so the filtered Analyzer would not report anything for it.
var UnfilteredAnalyzer = &analysis.Analyzer{
	Name:     Analyzer.Name,
	Doc:      Analyzer.Doc,
	Requires: Analyzer.Requires,
	Run:      run,
}
