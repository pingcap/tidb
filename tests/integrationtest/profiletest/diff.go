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
	// test names the result file, and source the .test file it was recorded from.
	test   string
	source string
	// problem is set when the file could not be compared statement by statement.
	problem string
	// pinned is set when the test has a result file recorded for this profile.
	// That file replaces the default result as the expected output.
	pinned   bool
	counts   [numCategories]int
	findings []finding
}

type report struct {
	profile *profile
	files   []fileResult
}

// listTests names every test under testDir. With collationOnly set it keeps
// the tests whose file name starts with "collation", which are the only ones
// mysql-tester runs by default when the new collation is disabled.
func listTests(testDir string, collationOnly bool) ([]string, error) {
	var tests []string
	err := filepath.WalkDir(testDir, func(path string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(path, ".test") {
			if collationOnly && !strings.HasPrefix(filepath.Base(path), "collation") {
				return nil
			}
			rel, _ := filepath.Rel(testDir, path)
			tests = append(tests, strings.TrimSuffix(rel, ".test"))
		}
		return err
	})
	return tests, err
}

// resultNames lists the result files of a test, without the extension.
// mysql-tester records a test whose file name starts with "collation" once
// per new-collation setting, under a name that ends in that setting.
func resultNames(test string) []string {
	if strings.HasPrefix(filepath.Base(test), "collation") {
		return []string{test + "_enabled", test + "_disabled"}
	}
	return []string{test}
}

// checkProfileName rejects a profile whose result files could be taken for
// the default result of another test: the profile result of "a" under profile
// "p" is r/a.p.result, which is also the default result of a test named "a.p".
func checkProfileName(p *profile, testDir string) error {
	tests, err := listTests(testDir, false)
	if err != nil {
		return err
	}
	for _, test := range tests {
		for _, name := range resultNames(test) {
			if strings.HasSuffix(name, "."+p.name) {
				return fmt.Errorf("profile name %q cannot be used with test %s: the result file of that test would be taken for a profile result file; rename the profile file",
					p.name, test)
			}
		}
	}
	return nil
}

func diffSuite(p *profile, testDir, baseDir, actualDir, testerLog string, tests []string) (*report, error) {
	if err := checkProfileName(p, testDir); err != nil {
		return nil, err
	}
	if len(tests) == 0 {
		var err error
		if tests, err = listTests(testDir, false); err != nil {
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
		for _, name := range resultNames(test) {
			actual, err := os.ReadFile(filepath.Join(actualDir, name+".result"))
			if err != nil {
				continue
			}
			found = true
			fr := fileResult{test: name, source: test}
			// A result file recorded for this profile replaces the default one.
			baseline, err := os.ReadFile(profileResultPath(baseDir, name, p.name))
			if err == nil {
				fr.pinned = true
			} else {
				baseline, err = os.ReadFile(filepath.Join(baseDir, name+".result"))
			}
			if err != nil {
				fr.problem = "no default result file: " + err.Error()
			} else {
				diffFile(p, &fr, stmts, string(baseline), string(actual))
			}
			rep.files = append(rep.files, fr)
		}
		// A test can run more than once (one run per new-collation setting), so
		// a recorded result does not prove that every run finished.
		if reason := aborted[test]; reason != "" {
			rep.files = append(rep.files, fileResult{test: test, problem: "aborted: " + reason})
		} else if !found {
			rep.files = append(rep.files, fileResult{test: test, problem: "aborted: no result was recorded under the profile"})
		}
	}
	return rep, nil
}

// profileResultPath names the result file of a test recorded for one profile:
// r/<test>.<profile>.result, next to the default r/<test>.result.
func profileResultPath(baseDir, test, profileName string) string {
	return filepath.Join(baseDir, test+"."+profileName+".result")
}

func diffFile(p *profile, fr *fileResult, stmts []stmt, baseline, actual string) {
	if baseline == actual {
		fr.counts[catSame] = len(stmts)
		return
	}
	against := "results differ"
	if fr.pinned {
		against = "results differ from the profile result file"
	}
	if len(stmts) == 0 {
		fr.problem = against + ", and the test echoes no statement to compare them by"
		return
	}
	base, ok1 := segment(baseline, stmts)
	act, ok2 := segment(actual, stmts)
	if !ok1 || !ok2 {
		fr.problem = against + ", but the result file could not be split into statements"
		return
	}
	if base.prefix != act.prefix {
		fr.counts[catRows]++
		fr.findings = append(fr.findings, finding{
			stmt: stmt{echo: "(output before the first echoed statement)\n", line: 1},
			cat:  catRows, baseline: base.prefix, actual: act.prefix,
		})
	}
	for i, s := range stmts {
		// With an uncertain boundary, or output of unechoed queries mixed in,
		// the text may not belong to this statement, so no exemption applies.
		strict := s.hasUnechoed || base.ambiguous[i] || act.ambiguous[i]
		c := classify(p, s, base.outputs[i], act.outputs[i], strict)
		fr.counts[c]++
		if c.isFailure() || c.needsReview() {
			fr.findings = append(fr.findings, finding{stmt: s, cat: c, baseline: base.outputs[i], actual: act.outputs[i]})
		}
	}
}

var (
	// RECOMMEND INDEX reports cost-based estimates, so it counts as plan output.
	planStmtRe = regexp.MustCompile(`(?is)^(explain\b|trace\b|plan\s+replayer\b|recommend\s+index\b|(desc|describe)\s+(select|insert|update|delete|replace|with|table|format|analyze|\())`)
	// leadingCommentRe matches comments and white space before a statement.
	leadingCommentRe = regexp.MustCompile(`(?s)^(\s+|/\*.*?\*/|--[^\n]*\n|#[^\n]*\n)+`)
	orderByRe        = regexp.MustCompile(`(?i)\border\s+by\b`)
	errorRe          = regexp.MustCompile(`(?m)^Error \d+ \(\w+\): `)
)

const warningsHeader = "Level\tCode\tMessage\n"

// classify names the difference between a statement's output under the
// defaults and under the profile. With strict set, the output may include
// text of other statements, so nothing is exempted as expected.
func classify(p *profile, s stmt, baseline, actual string, strict bool) category {
	if baseline == actual {
		return catSame
	}
	if s.isEcho || strict {
		// An --echo has no output; text here belongs to an unechoed statement.
		return catRows
	}
	sql := s.query
	if sql == "" {
		sql = s.echo
	}
	sh := parseShape(sql)
	query := leadingCommentRe.ReplaceAllString(sql, "")
	// Errors come first: an accepted error code with a changed message must
	// not hide behind the plan and variable exemptions below.
	if errorRe.MatchString(baseline) != errorRe.MatchString(actual) ||
		(errorRe.MatchString(baseline) && errorLine(baseline) != errorLine(actual)) {
		return catError
	}
	if !sh.single {
		// Several statements on one line, or text that does not parse: which
		// part of the output belongs to what is unknown, so nothing is exempted.
		return catRows
	}
	if planStmtRe.MatchString(query) {
		// The warnings that mysql-tester appends are not plan output: a changed
		// warning stays a review item, whether or not the plan changed.
		if _, baseWarn := splitWarnings(sh, baseline); baseWarn != "" || strings.Contains(actual, warningsHeader) {
			if _, actWarn := splitWarnings(sh, actual); baseWarn != actWarn {
				return catWarnings
			}
		}
		return catPlan
	}
	if onlyProfiledValuesDiffer(p, sh, query, baseline, actual) {
		return catReadsVar
	}
	if sh.showWarnings {
		return catWarnings
	}
	baseRows, baseWarn := splitWarnings(sh, baseline)
	actRows, actWarn := splitWarnings(sh, actual)
	if baseRows == actRows {
		return catWarnings
	}
	if oneLinePerRow(baseRows) && oneLinePerRow(actRows) && sortedRows(baseRows) == sortedRows(actRows) {
		if orderByRe.MatchString(query) {
			return catOrderTies
		}
		if baseWarn != actWarn {
			return catWarnings
		}
		return catUnordered
	}
	if sh.limitNoOrder {
		return catLimit
	}
	return catRows
}

// varItem matches one system variable in a select list, with an optional
// alias, which may be quoted: "@@a", "@@session.b as x", "@@c y", "@@d `my d`".
const varItem = "@@[\\w.`]+(\\s+(as\\s+)?(\\w+|`[^`]+`|\"[^\"]*\"|'[^']*'))?"

// varSelectRe matches a SELECT of system variables only, such as
// "select @@a, @@session.b as x;", and varRefRe one variable in its list.
var (
	varSelectRe = regexp.MustCompile("(?is)^select\\s+(" + varItem + "(\\s*,\\s*" + varItem + ")*)\\s*;?\\s*$")
	varRefRe    = regexp.MustCompile("@@[\\w.`]+")
)

// expectedToChange reports whether the value of a system variable is expected
// to differ under the profile: the profile sets it, or it reports something
// the profile controls.
func expectedToChange(p *profile, name string) bool {
	if _, ok := p.vars[name]; ok {
		return true
	}
	if name == "last_plan_from_cache" {
		// Whether a plan came from the plan cache depends on the plan cache settings.
		for v := range p.vars {
			if strings.Contains(v, "plan_cache") {
				return true
			}
		}
	}
	return false
}

// onlyProfiledValuesDiffer reports whether the two outputs of a statement
// that reads system variables differ only in values the profile is expected
// to change. Everything else the statement returns must still match.
func onlyProfiledValuesDiffer(p *profile, sh shape, query, baseline, actual string) bool {
	if m := varSelectRe.FindStringSubmatch(query); m != nil {
		refs := varRefRe.FindAllString(m[1], -1)
		baseLines := strings.Split(baseline, "\n")
		actLines := strings.Split(actual, "\n")
		if len(baseLines) != len(actLines) || len(baseLines) < 2 {
			return false
		}
		// The output is the header, one row of values, and then whatever
		// mysql-tester appended (warnings). Only the row of values may differ.
		const valueRow = 1
		for i := range baseLines {
			if i != valueRow && baseLines[i] != actLines[i] {
				return false
			}
		}
		baseCells := strings.Split(baseLines[valueRow], "\t")
		actCells := strings.Split(actLines[valueRow], "\t")
		if len(baseCells) != len(refs) || len(actCells) != len(refs) {
			return false
		}
		for c, ref := range refs {
			name := strings.ToLower(strings.ReplaceAll(ref[strings.LastIndexAny(ref, "@.")+1:], "`", ""))
			if baseCells[c] != actCells[c] && !expectedToChange(p, name) {
				return false
			}
		}
		return true
	}
	if !sh.listsVariables {
		return false
	}
	// SHOW VARIABLES, or a query on a table of variables: a row that names a
	// profiled variable may differ in its other columns. Every row must still
	// be there, in the same place and under the same name.
	baseLines := strings.Split(baseline, "\n")
	actLines := strings.Split(actual, "\n")
	if len(baseLines) != len(actLines) {
		return false
	}
	for i := range baseLines {
		if baseLines[i] != actLines[i] && !sameProfiledVariableRow(p, baseLines[i], actLines[i]) {
			return false
		}
	}
	return true
}

// sameProfiledVariableRow reports whether two rows have the same number of
// columns and name, in the same column, one variable that is expected to change.
func sameProfiledVariableRow(p *profile, baseLine, actLine string) bool {
	baseCells := strings.Split(baseLine, "\t")
	actCells := strings.Split(actLine, "\t")
	if len(baseCells) != len(actCells) {
		return false
	}
	for c := range baseCells {
		if baseCells[c] == actCells[c] && expectedToChange(p, strings.ToLower(baseCells[c])) {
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

// splitWarnings separates a statement's output from the SHOW WARNINGS output
// that mysql-tester appends to it. A statement that returns rows of its own is
// never split: mysql-tester writes cell values as they are, so a row can hold
// the text of the warnings header, and its rows cannot be told from warnings.
// Its whole output is compared as rows.
func splitWarnings(sh shape, output string) (rows, warnings string) {
	if sh.ownColumns {
		return output, ""
	}
	at := strings.LastIndex(output, warningsHeader)
	if at < 0 || (at > 0 && output[at-1] != '\n') {
		return output, ""
	}
	return output[:at], output[at:]
}

// oneLinePerRow reports whether every line of a result has as many cells as
// its header line. A cell that holds a line break splits its row over lines
// with fewer cells, and then sorting the lines says nothing about the rows.
// A result of one column cannot be checked this way.
func oneLinePerRow(rows string) bool {
	lines := strings.Split(strings.TrimSuffix(rows, "\n"), "\n")
	cells := strings.Count(lines[0], "\t")
	for _, line := range lines[1:] {
		if strings.Count(line, "\t") != cells {
			return false
		}
	}
	return true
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
	pinned := 0
	for _, f := range r.files {
		if f.pinned {
			pinned++
		}
	}
	fmt.Fprintf(&sb, "\nprofile %s: %d test files compared with the default results", r.profile.name, len(r.files)-pinned)
	if pinned > 0 {
		fmt.Fprintf(&sb, ", %d with their result files for this profile", pinned)
	}
	sb.WriteString("\n")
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
				fd.stmt.line, f.source)
			expected, got := "Default", "Profile"
			if f.pinned {
				expected, got = "Profile result file", "This run"
			}
			fmt.Fprintf(&sb, "```sql\n%s```\n\n%s:\n\n```\n%s```\n\n%s:\n\n```\n%s```\n",
				clip(fd.stmt.echo), expected, clip(fd.baseline), got, clip(fd.actual))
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

// pinResults keeps, next to the default result files, the results recorded
// under the profile whose rows, errors or warnings differ from the default:
// r/<test>.<profile>.result. Differences that are expected under any profile,
// such as plan output, need no such file, and a stale one is removed. Later
// runs under the profile compare these tests with their own file instead of
// the default one. tests names the tests that were to run; with none it is
// every test in testDir. Nothing is changed unless each of them has a result.
func pinResults(p *profile, testDir, baseDir, actualDir, testerLog string, tests []string) (written, notNeeded []string, err error) {
	if err := checkProfileName(p, testDir); err != nil {
		return nil, nil, err
	}
	aborted := abortReasons(testerLog)
	if len(aborted) > 0 {
		names := make([]string, 0, len(aborted))
		for name := range aborted {
			names = append(names, name)
		}
		sort.Strings(names)
		return nil, nil, fmt.Errorf("no result file was written, because these tests did not finish under the profile: %s (%s)",
			strings.Join(names, ", "), aborted[names[0]])
	}
	if len(tests) == 0 {
		if tests, err = listTests(testDir, false); err != nil {
			return nil, nil, err
		}
	}
	sort.Strings(tests)
	// Decide everything first: a test without a result must leave every
	// profile result file as it was.
	type decision struct {
		name   string
		actual []byte
		needed bool
	}
	var decisions []decision
	var missing []string
	for _, test := range tests {
		stmts, err := loadStmts(filepath.Join(testDir, test+".test"))
		if err != nil {
			return nil, nil, err
		}
		found := false
		for _, name := range resultNames(test) {
			actual, err := os.ReadFile(filepath.Join(actualDir, name+".result"))
			if err != nil {
				continue
			}
			found = true
			d := decision{name: name, actual: actual, needed: true}
			if baseline, err := os.ReadFile(filepath.Join(baseDir, name+".result")); err == nil {
				var fr fileResult
				diffFile(p, &fr, stmts, string(baseline), string(actual))
				// findings holds only failures and differences that need review.
				d.needed = fr.problem != "" || len(fr.findings) > 0
			}
			decisions = append(decisions, d)
		}
		if !found {
			missing = append(missing, test)
		}
	}
	if len(missing) > 0 {
		return nil, nil, fmt.Errorf("no result file was written, because these tests recorded no result under the profile: %s",
			strings.Join(missing, ", "))
	}
	for _, d := range decisions {
		target := profileResultPath(baseDir, d.name, p.name)
		if !d.needed {
			notNeeded = append(notNeeded, d.name)
			if err := os.Remove(target); err != nil && !os.IsNotExist(err) {
				return written, notNeeded, err
			}
			continue
		}
		written = append(written, d.name)
		if err := os.MkdirAll(filepath.Dir(target), 0o750); err != nil {
			return written, notNeeded, err
		}
		if err := os.WriteFile(target, d.actual, 0o644); err != nil {
			return written, notNeeded, err
		}
	}
	return written, notNeeded, nil
}
