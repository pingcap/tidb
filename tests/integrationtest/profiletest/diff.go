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
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// category says how one statement's output under the profile relates to its
// output under the default settings.
type category int

const (
	catSame category = iota
	// catUnordered: same rows in a different order, and no ORDER BY.
	catUnordered
	// catPlan: EXPLAIN or other plan output differs. Expected.
	catPlan
	// catReadsVar: the statement reads a variable the profile sets. Expected.
	catReadsVar
	// catOrderTies: same rows in a different order although there is an ORDER BY.
	catOrderTies
	// catLimit: different rows from a LIMIT without ORDER BY.
	catLimit
	// catWarnings: same rows, different warnings. Plan changes legitimately add
	// and remove warnings, so this needs review until there is an allow-list.
	catWarnings
	// catError: one side returned an error the other did not, or a different one.
	catError
	// catRows: different rows.
	catRows
	numCategories
)

var categoryNames = [numCategories]string{
	"same", "same rows, different order (no ORDER BY)", "plan output differs",
	"reads a profiled variable", "row order differs despite ORDER BY",
	"LIMIT without ORDER BY returns different rows", "warnings differ",
	"error differs", "rows differ",
}

// needsReview is true for differences that may be legitimate but need a person
// to decide.
func (c category) needsReview() bool { return c == catOrderTies || c == catLimit || c == catWarnings }

// isFailure is true for differences that a result-neutral variable must not cause.
func (c category) isFailure() bool { return c >= catError }

type finding struct {
	stmt     stmt
	cat      category
	baseline string
	actual   string
}

type fileResult struct {
	test string
	// problem is set when the file could not be compared statement by statement.
	problem  string
	counts   [numCategories]int
	findings []finding
}

type report struct {
	profile *profile
	files   []fileResult
}

func diffSuite(p *profile, testDir, baseDir, actualDir, testerLog string, tests []string) (*report, error) {
	if len(tests) == 0 {
		err := filepath.WalkDir(testDir, func(path string, d fs.DirEntry, err error) error {
			if err == nil && !d.IsDir() && strings.HasSuffix(path, ".test") {
				rel, _ := filepath.Rel(testDir, path)
				tests = append(tests, strings.TrimSuffix(rel, ".test"))
			}
			return err
		})
		if err != nil {
			return nil, err
		}
	}
	sort.Strings(tests)
	aborted := abortReasons(testerLog)
	rep := &report{profile: p}
	for _, test := range tests {
		stmts, err := loadStmts(filepath.Join(testDir, test+".test"))
		if err != nil {
			return nil, err
		}
		found := false
		// Tests named collation* have one result file per new-collation setting.
		for _, suffix := range []string{"", "_enabled", "_disabled"} {
			actual, err := os.ReadFile(filepath.Join(actualDir, test+suffix+".result"))
			if err != nil {
				continue
			}
			found = true
			fr := fileResult{test: test + suffix}
			baseline, err := os.ReadFile(filepath.Join(baseDir, test+suffix+".result"))
			if err != nil {
				fr.problem = "no default result file: " + err.Error()
			} else {
				diffFile(p, &fr, stmts, string(baseline), string(actual))
			}
			rep.files = append(rep.files, fr)
		}
		if !found {
			reason := aborted[test]
			if reason == "" {
				reason = "no result was recorded under the profile"
			}
			rep.files = append(rep.files, fileResult{test: test, problem: "aborted: " + reason})
		}
	}
	return rep, nil
}

func diffFile(p *profile, fr *fileResult, stmts []stmt, baseline, actual string) {
	if baseline == actual {
		fr.counts[catSame] = len(stmts)
		return
	}
	baseOut, ok1 := segment(baseline, stmts)
	actOut, ok2 := segment(actual, stmts)
	if !ok1 || !ok2 {
		fr.problem = "results differ, but the result file could not be split into statements"
		return
	}
	for i, s := range stmts {
		c := classify(p, s, baseOut[i], actOut[i])
		fr.counts[c]++
		if c.isFailure() || c.needsReview() {
			fr.findings = append(fr.findings, finding{stmt: s, cat: c, baseline: baseOut[i], actual: actOut[i]})
		}
	}
}

var (
	// RECOMMEND INDEX reports cost-based estimates, so it counts as plan output.
	planStmtRe = regexp.MustCompile(`(?is)^(explain\b|trace\b|plan\s+replayer\b|recommend\s+index\b|(desc|describe)\s+(select|insert|update|delete|replace|with|table|format|analyze|\())`)
	// leadingCommentRe matches comments and white space before a statement.
	leadingCommentRe = regexp.MustCompile(`(?s)^(\s+|/\*.*?\*/|--[^\n]*\n|#[^\n]*\n)+`)
	orderByRe        = regexp.MustCompile(`(?i)\border\s+by\b`)
	limitRe          = regexp.MustCompile(`(?i)\blimit\b`)
	errorRe          = regexp.MustCompile(`(?m)^Error \d+ \(\w+\): `)
	showVarsRe       = regexp.MustCompile(`(?i)\bshow\s+(global\s+|session\s+)?variables\b`)
)

const warningsHeader = "Level\tCode\tMessage\n"

func classify(p *profile, s stmt, baseline, actual string) category {
	if baseline == actual {
		return catSame
	}
	if s.isEcho {
		// An --echo has no output; text here belongs to an unechoed statement.
		return catRows
	}
	query := leadingCommentRe.ReplaceAllString(s.echo, "")
	if planStmtRe.MatchString(query) {
		return catPlan
	}
	if readsProfiledVar(p, query) {
		return catReadsVar
	}
	if errorRe.MatchString(baseline) != errorRe.MatchString(actual) ||
		(errorRe.MatchString(baseline) && errorLine(baseline) != errorLine(actual)) {
		return catError
	}
	baseRows, baseWarn := splitWarnings(baseline)
	actRows, actWarn := splitWarnings(actual)
	if baseRows == actRows {
		return catWarnings
	}
	if sortedRows(baseRows) == sortedRows(actRows) {
		if orderByRe.MatchString(query) {
			return catOrderTies
		}
		if baseWarn != actWarn {
			return catWarnings
		}
		return catUnordered
	}
	if limitRe.MatchString(query) && !orderByRe.MatchString(query) {
		return catLimit
	}
	return catRows
}

func readsProfiledVar(p *profile, query string) bool {
	if showVarsRe.MatchString(query) {
		return true
	}
	lower := strings.ToLower(query)
	if !strings.Contains(lower, "@@") && !strings.Contains(lower, "variables") {
		return false
	}
	for name := range p.vars {
		if strings.Contains(lower, name) {
			return true
		}
	}
	return false
}

func errorLine(output string) string {
	loc := errorRe.FindStringIndex(output)
	if loc == nil {
		return ""
	}
	line, _, _ := strings.Cut(output[loc[0]:], "\n")
	return line
}

// splitWarnings separates a statement's rows from the SHOW WARNINGS output
// that mysql-tester appends to it.
func splitWarnings(output string) (rows, warnings string) {
	at := strings.LastIndex(output, warningsHeader)
	if at < 0 || (at > 0 && output[at-1] != '\n') {
		return output, ""
	}
	return output[:at], output[at:]
}

// sortedRows keeps the header line first and sorts the rest.
func sortedRows(rows string) string {
	lines := strings.Split(strings.TrimSuffix(rows, "\n"), "\n")
	if len(lines) > 2 {
		sort.Strings(lines[1:])
	}
	return strings.Join(lines, "\n")
}

var abortRe = regexp.MustCompile(`run test \[([^\]]+)\] err: (.*)`)

// abortReasons extracts, from mysql-tester's output, why each failed test stopped.
func abortReasons(path string) map[string]string {
	reasons := map[string]string{}
	if path == "" {
		return reasons
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return reasons
	}
	for _, m := range abortRe.FindAllStringSubmatch(string(data), -1) {
		if _, seen := reasons[m[1]]; !seen {
			reasons[m[1]] = truncate(strings.ReplaceAll(m[2], `\n`, " "), 400)
		}
	}
	return reasons
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + " ..."
}

func (r *report) totals() (counts [numCategories]int, problems int) {
	for _, f := range r.files {
		if f.problem != "" {
			problems++
		}
		for c, n := range f.counts {
			counts[c] += n
		}
	}
	return counts, problems
}

func (r *report) failed() bool {
	counts, problems := r.totals()
	if problems > 0 {
		return true
	}
	for c, n := range counts {
		if n > 0 && category(c).isFailure() {
			return true
		}
	}
	return false
}

func (r *report) summary() string {
	counts, problems := r.totals()
	var sb strings.Builder
	fmt.Fprintf(&sb, "\nprofile %s: %d test files compared with the default results\n", r.profile.name, len(r.files))
	for c, n := range counts {
		if n == 0 {
			continue
		}
		mark := "ok    "
		if category(c).isFailure() {
			mark = "FAIL  "
		} else if category(c).needsReview() {
			mark = "review"
		}
		fmt.Fprintf(&sb, "  %s %7d  %s\n", mark, n, categoryNames[c])
	}
	if problems > 0 {
		fmt.Fprintf(&sb, "  FAIL   %7d  test files aborted or not comparable\n", problems)
	}
	return sb.String()
}

const (
	maxFindingsPerFile = 20
	maxOutputLines     = 15
)

func (r *report) markdown() string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "# Integration tests under profile `%s`\n\n", r.profile.name)
	sb.WriteString("Settings:\n\n")
	for _, n := range r.profile.names() {
		fmt.Fprintf(&sb, "- `%s = %s`\n", n, r.profile.raw[n])
	}
	for _, w := range r.profile.warnings() {
		fmt.Fprintf(&sb, "\nWarning: %s\n", w)
	}
	sb.WriteString("\n```\n" + strings.TrimPrefix(r.summary(), "\n") + "```\n")

	sb.WriteString("\n## Test files that aborted or could not be compared\n\n")
	none := true
	for _, f := range r.files {
		if f.problem != "" {
			none = false
			fmt.Fprintf(&sb, "- `%s`: %s\n", f.test, f.problem)
		}
	}
	if none {
		sb.WriteString("None.\n")
	}

	sb.WriteString("\n## Statements whose results differ\n")
	none = true
	for _, f := range r.files {
		if len(f.findings) == 0 {
			continue
		}
		none = false
		fmt.Fprintf(&sb, "\n### %s (%d)\n", f.test, len(f.findings))
		for i, fd := range f.findings {
			if i == maxFindingsPerFile {
				fmt.Fprintf(&sb, "\n... %d more in this file.\n", len(f.findings)-i)
				break
			}
			fmt.Fprintf(&sb, "\n**%s** at line %d of `t/%s.test`\n\n", categoryNames[fd.cat],
				fd.stmt.line, strings.TrimSuffix(strings.TrimSuffix(f.test, "_enabled"), "_disabled"))
			fmt.Fprintf(&sb, "```sql\n%s```\n\nDefault:\n\n```\n%s```\n\nProfile:\n\n```\n%s```\n",
				clip(fd.stmt.echo), clip(fd.baseline), clip(fd.actual))
		}
	}
	if none {
		sb.WriteString("\nNone.\n")
	}

	sb.WriteString("\n## Per-file counts of expected differences\n\n")
	sb.WriteString("| Test | Plan output | Reads profiled variable | Different order, no ORDER BY |\n|---|---|---|---|\n")
	for _, f := range r.files {
		if f.counts[catPlan]+f.counts[catReadsVar]+f.counts[catUnordered] > 0 {
			fmt.Fprintf(&sb, "| %s | %d | %d | %d |\n", f.test, f.counts[catPlan], f.counts[catReadsVar], f.counts[catUnordered])
		}
	}
	return sb.String()
}

func clip(s string) string {
	lines := strings.SplitAfter(s, "\n")
	if len(lines) <= maxOutputLines+1 {
		return s
	}
	return strings.Join(lines[:maxOutputLines], "") + fmt.Sprintf("... (%d more lines)\n", len(lines)-1-maxOutputLines)
}
