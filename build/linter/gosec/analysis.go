// Copyright 2022 PingCAP, Inc.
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

package gosec

import (
	"fmt"
	"go/token"
	"io"
	"log"
	"strconv"

	"github.com/golangci/golangci-lint/v2/pkg/result"
	"github.com/pingcap/tidb/build/linter/util"
	"github.com/securego/gosec/v2"
	"github.com/securego/gosec/v2/issue"
	"github.com/securego/gosec/v2/rules"
	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/packages"
)

// Name is the name of the analyzer.
const Name = "gosec"

// Analyzer is the analyzer struct of gosec.
var Analyzer = &analysis.Analyzer{
	Name: Name,
	Doc:  "Inspects source code for security problems",
	Run:  run,
}

func init() {
	util.SkipAnalyzerByConfig(Analyzer)
	util.SkipAnalyzer(Analyzer)
}

// enabledRules are the rules the previous github.com/golangci/gosec based
// analyzer ran, minus G304 and G404, whose securego/gosec versions match far
// more calls, plus G405 from newer gosec versions. Other newer rules are not
// enabled yet.
var enabledRules = []string{
	"G102", "G106", "G202", "G203", "G204", "G301", "G302", "G303", "G305",
	"G401", "G402", "G403", "G405", "G501", "G502", "G503", "G504", "G505",
}

func run(pass *analysis.Pass) (any, error) {
	logger := log.New(io.Discard, "", 0)
	analyzer := gosec.NewAnalyzer(gosec.NewConfig(), true, false, false, 1, logger)
	analyzer.LoadRules(rules.Generate(false, rules.NewRuleFilter(false, enabledRules...)).RulesInfo())

	pkg := &packages.Package{
		Fset:      pass.Fset,
		Syntax:    pass.Files,
		Types:     pass.Pkg,
		TypesInfo: pass.TypesInfo,
	}
	analyzer.CheckRules(pkg)

	issues, _, _ := analyzer.Report()
	if len(issues) == 0 {
		return nil, nil
	}
	severity, confidence := issue.Low, issue.Low
	issues = filterIssues(issues, severity, confidence)
	for _, i := range issues {
		fileContent, tf, err := util.ReadFile(pass.Fset, i.File)
		if err != nil {
			panic(err)
		}
		var r *result.Range
		line, err := strconv.Atoi(i.Line)
		if err != nil {
			r = &result.Range{}
			if n, rerr := fmt.Sscanf(i.Line, "%d-%d", &r.From, &r.To); rerr != nil || n != 2 {
				continue
			}
			line = r.From
		}
		pass.Reportf(token.Pos(tf.Base()+util.FindOffset(string(fileContent), line, 1)),
			"[%s] %s: %s", Name, i.RuleID, i.What) // TODO: use severity and confidence
	}

	return nil, nil
}

func filterIssues(issues []*issue.Issue, severity, confidence issue.Score) []*issue.Issue {
	res := make([]*issue.Issue, 0)
	for _, i := range issues {
		if i.Severity >= severity && i.Confidence >= confidence {
			res = append(res, i)
		}
	}
	return res
}
