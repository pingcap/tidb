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
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func writeFile(t *testing.T, name, content string) string {
	path := filepath.Join(t.TempDir(), name)
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
	return path
}

func TestLoadStmtsAndSegment(t *testing.T) {
	path := writeFile(t, "a.test", strings.Join([]string{
		"# a comment",
		"create table t (a int);",
		"--echo hello",
		"--sorted_result",
		"select a",
		"from t;",
		"--error 1146",
		"select * from missing;",
		"",
	}, "\n"))
	stmts, err := loadStmts(path)
	require.NoError(t, err)
	require.Len(t, stmts, 4)
	require.Equal(t, "create table t (a int);\n", stmts[0].echo)
	require.True(t, stmts[1].isEcho)
	require.Equal(t, "hello\n", stmts[1].echo)
	require.True(t, stmts[2].sorted)
	require.Equal(t, "select a\nfrom t;\n", stmts[2].echo)
	require.Equal(t, 6, stmts[2].line)
	require.False(t, stmts[3].sorted)

	result := "create table t (a int);\n" +
		"hello\n" +
		"select a\nfrom t;\na\n1\n2\n" +
		"select * from missing;\nError 1146 (42S02): Table 'test.missing' doesn't exist\n"
	seg, ok := segment(result, stmts)
	require.True(t, ok)
	require.Empty(t, seg.prefix)
	require.Equal(t, []bool{false, false, false, false}, seg.ambiguous)
	require.Equal(t, []string{
		"",
		"",
		"a\n1\n2\n",
		"Error 1146 (42S02): Table 'test.missing' doesn't exist\n",
	}, seg.outputs)

	// A result file that lacks a statement cannot be segmented.
	_, ok = segment("create table t (a int);\n", stmts)
	require.False(t, ok)
}

func TestSegmentMatchesOnlyAtLineStart(t *testing.T) {
	stmts := []stmt{{echo: "a;\n"}, {echo: "b;\n"}}
	seg, ok := segment("a;\nxb;\nb;\n1\n", stmts)
	require.True(t, ok)
	require.Equal(t, []string{"xb;\n", "1\n"}, seg.outputs)
}

func TestClassify(t *testing.T) {
	p := &profile{vars: map[string]string{"tidb_executor_concurrency": "2"}}
	warn := warningsHeader + "Warning\t1105\tsomething\n"
	cases := []struct {
		name     string
		query    string
		baseline string
		actual   string
		want     category
	}{
		{"same", "select a from t;", "a\n1\n", "a\n1\n", catSame},
		{"unordered", "select a from t;", "a\n1\n2\n", "a\n2\n1\n", catUnordered},
		{"order by ties", "select a, b from t order by a;", "a\tb\n1\t1\n1\t2\n", "a\tb\n1\t2\n1\t1\n", catOrderTies},
		{"limit without order", "select a from t limit 1;", "a\n1\n", "a\n2\n", catLimit},
		{"limit with order", "select a from t order by a limit 1;", "a\n1\n", "a\n2\n", catRows},
		{"rows", "select a from t;", "a\n1\n", "a\n3\n", catRows},
		{"explain", "explain select a from t;", "id\nTableReader\n", "id\nIndexReader\n", catPlan},
		{"explain after comment", "/* q1 */ explain select a from t;", "id\nTableReader\n", "id\nIndexReader\n", catPlan},
		{"recommend index", "recommend index run;", "x\n1\n", "x\n2\n", catPlan},
		{"reads variable", "select @@tidb_executor_concurrency;", "@@x\n5\n", "@@x\n2\n", catReadsVar},
		{"reads session variable", "select @@session.tidb_executor_concurrency as c, @@sql_mode;", "c\t@@sql_mode\n5\tA\n", "c\t@@sql_mode\n2\tA\n", catReadsVar},
		{"implicit alias", "select @@tidb_executor_concurrency c;", "c\n5\n", "c\n2\n", catReadsVar},
		{"other variable changes", "select @@tidb_executor_concurrency, @@sql_mode;", "x\ty\n5\tA\n", "x\ty\n2\tB\n", catRows},
		{"variable mixed with data", "select @@tidb_executor_concurrency, a from t;", "x\ta\n5\t1\n", "x\ta\n2\t3\n", catRows},
		{"plan cache status", "select @@last_plan_from_cache;", "@@last_plan_from_cache\n1\n", "@@last_plan_from_cache\n0\n", catRows},
		{"show variables", "show variables like 'tidb_exec%';", "Variable_name\tValue\ntidb_executor_concurrency\t5\n", "Variable_name\tValue\ntidb_executor_concurrency\t2\n", catReadsVar},
		{"show other variable", "show variables like 'sql_mode';", "Variable_name\tValue\nsql_mode\tA\n", "Variable_name\tValue\nsql_mode\tB\n", catRows},
		{"explain error message changes", "explain select a from t;", "Error 1105 (HY000): boom\n", "Error 1105 (HY000): bang\n", catError},
		{"error appears", "select a from t;", "a\n1\n", "Error 1105 (HY000): boom\n", catError},
		{"error changes", "select a from t;", "Error 1105 (HY000): boom\n", "Error 1146 (42S02): gone\n", catError},
		{"warnings only", "select a from t;", "a\n1\n" + warn, "a\n1\n", catWarnings},
	}
	for _, c := range cases {
		got := classify(p, stmt{echo: c.query + "\n"}, c.baseline, c.actual, false)
		require.Equalf(t, c.want, got, "%s: got %v", c.name, got)
	}

	// Output after an --echo belongs to a statement that was not echoed.
	require.Equal(t, catRows, classify(p, stmt{echo: "hello\n", isEcho: true}, "", "a\n", false))
	// In strict mode a difference in plan output is not exempted.
	require.Equal(t, catRows, classify(p, stmt{echo: "explain select 1;\n"}, "a\n", "b\n", true))

	// @@last_plan_from_cache is expected to change only under a plan cache setting.
	planCache := &profile{vars: map[string]string{"tidb_enable_prepared_plan_cache": "'OFF'"}}
	require.Equal(t, catReadsVar, classify(planCache, stmt{echo: "select @@last_plan_from_cache;\n"},
		"@@last_plan_from_cache\n1\n", "@@last_plan_from_cache\n0\n", false))

	require.False(t, catUnordered.isFailure())
	require.False(t, catPlan.needsReview())
	require.True(t, catWarnings.needsReview())
	require.True(t, catError.isFailure())
	require.True(t, catRows.isFailure())
}

func TestProfile(t *testing.T) {
	path := writeFile(t, "small.toml", `[sysvars]
tidb_opt_prefer_range_scan = "OFF"
tidb_executor_concurrency = 2
sql_mode = ""
tidb_max_chunk_size = 32
`)
	p, err := loadProfile(path)
	require.NoError(t, err)
	require.Equal(t, "small", p.name)
	sql := p.initSQL()
	require.Contains(t, sql, "tidb_opt_prefer_range_scan")
	require.Contains(t, sql, "tidb_executor_concurrency")
	warnings := strings.Join(p.warnings(), "\n")
	require.Contains(t, warnings, "sql_mode")
	require.Contains(t, warnings, "tidb_max_chunk_size")
	require.NotContains(t, warnings, "tidb_executor_concurrency")

	require.True(t, sameValue("ON", "1"))
	require.True(t, sameValue("off", "0"))
	require.True(t, sameValue("5", "5"))
	require.False(t, sameValue("ON", "0"))
	require.False(t, sameValue("5", "6"))
	require.True(t, sameValue("0.9", "0.90"))
	require.True(t, sameValue("1e+06", "1000000"))
	// Equal as float64, but not the same integer.
	require.False(t, sameValue("9223372036854775808", "9223372036854775807"))
}

func TestFromVars(t *testing.T) {
	tabbed := "Variable_name\tValue\n" +
		"tidb_opt_prefer_range_scan\tOFF\n" +
		"tidb_enable_index_merge\tON\n" +
		"sql_mode\tANSI\n" +
		"tidb_max_chunk_size\t32\n" +
		"no_such_variable_xyz\t1\n"
	boxed := `+----------------------------+-------+
| Variable_name              | Value |
+----------------------------+-------+
| tidb_opt_prefer_range_scan | OFF   |
| tidb_enable_index_merge    | ON    |
| sql_mode                   | ANSI  |
| tidb_max_chunk_size        | 32    |
| no_such_variable_xyz       | 1     |
+----------------------------+-------+
`
	vars := parseShowVariables(tabbed)
	require.Equal(t, map[string]string{
		"tidb_opt_prefer_range_scan": "OFF",
		"tidb_enable_index_merge":    "ON",
		"sql_mode":                   "ANSI",
		"tidb_max_chunk_size":        "32",
		"no_such_variable_xyz":       "1",
	}, vars)
	require.Equal(t, vars, parseShowVariables(boxed))

	text, kept := profileFromVariables(vars)
	require.Equal(t, 1, kept)
	require.Contains(t, text, "\ntidb_opt_prefer_range_scan = \"OFF\"")
	// At its default, so left out entirely.
	require.NotContains(t, text, "tidb_enable_index_merge")
	require.Contains(t, text, "\n# sql_mode = \"ANSI\"")
	require.Contains(t, text, "\n# tidb_max_chunk_size = 32 ")
	require.Contains(t, text, "\n# no_such_variable_xyz = 1 ")

	require.Equal(t, `"02"`, quoteTOML("02"))
	require.Equal(t, "2", quoteTOML("2"))
	// mysql -B escapes backslashes and tabs in values.
	require.Equal(t, map[string]string{"init_connect": "a\\b\tc"}, parseShowVariables("init_connect\ta\\\\b\\tc\n"))

	// Control characters must be written in a form the TOML loader accepts.
	require.Equal(t, `"a\u0007\"b\\"`, quoteTOML("a\a\"b\\"))
	withBell, _ := profileFromVariables(map[string]string{"tidb_opt_fix_control": "1:a\ab"})
	_, bellErr := loadProfile(writeFile(t, "bell.toml", withBell))
	require.NoError(t, bellErr)

	// The generated text is itself a loadable profile.
	p, err := loadProfile(writeFile(t, "gen.toml", text))
	require.NoError(t, err)
	require.Equal(t, []string{"tidb_opt_prefer_range_scan"}, p.names())
}

func diffTexts(t *testing.T, test, baseline, actual string) fileResult {
	stmts, err := loadStmts(writeFile(t, "a.test", test))
	require.NoError(t, err)
	fr := fileResult{}
	diffFile(&profile{vars: map[string]string{}}, &fr, stmts, baseline, actual)
	return fr
}

func TestDiffFileUncertainOutput(t *testing.T) {
	// A row equal to the next statement's text makes the boundary uncertain,
	// so a changed row must not be exempted as plan output.
	test := "select 'explain select 2;' as v union all select 'A';\nexplain select 2;\n"
	result := func(row string) string {
		return "select 'explain select 2;' as v union all select 'A';\nv\nexplain select 2;\n" + row +
			"\nexplain select 2;\nid\nProjection\n"
	}
	fr := diffTexts(t, test, result("A"), result("B"))
	require.Equal(t, 1, fr.counts[catRows])
	require.Equal(t, 0, fr.counts[catPlan])

	// Output before the first echoed statement is compared too.
	test = "--disable_query_log\nselect 1;\n--enable_query_log\nselect 2;\n"
	fr = diffTexts(t, test, "1\n1\nselect 2;\n2\n2\n", "1\n9\nselect 2;\n2\n2\n")
	require.Equal(t, 1, fr.counts[catRows])
	require.Len(t, fr.findings, 1)
	require.Equal(t, "1\n9\n", fr.findings[0].actual)

	// A test that echoes nothing cannot be compared statement by statement.
	test = "--disable_query_log\nselect 1;\n"
	fr = diffTexts(t, test, "1\n1\n", "1\n9\n")
	require.NotEmpty(t, fr.problem)

	// Output of unechoed queries after an EXPLAIN is not exempted with it.
	test = "explain select 1;\n--disable_query_log\nselect 1;\n"
	fr = diffTexts(t, test, "explain select 1;\nid\nP\n1\n1\n", "explain select 1;\nid\nP\n1\n9\n")
	require.Equal(t, 1, fr.counts[catRows])

	// The same for SQL run through the query command.
	test = "explain select 1;\n--query select 1;\n"
	fr = diffTexts(t, test, "explain select 1;\nid\nP\n1\n1\n", "explain select 1;\nid\nP\n1\n9\n")
	require.Equal(t, 1, fr.counts[catRows])
	require.Equal(t, 0, fr.counts[catPlan])
}

func TestAbortNotHiddenByOtherRun(t *testing.T) {
	dir := t.TempDir()
	for name, content := range map[string]string{
		"t/collation_x.test":             "select 1;\n",
		"r/collation_x_enabled.result":   "select 1;\n1\n1\n",
		"r/collation_x_disabled.result":  "select 1;\n1\n1\n",
		"out/collation_x_enabled.result": "select 1;\n1\n1\n",
		"tester.log":                     "time=x level=error msg=\"run test [collation_x] err: sql:select 1;: boom\"\n",
	} {
		path := filepath.Join(dir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
	}
	rep, err := diffSuite(&profile{vars: map[string]string{}}, filepath.Join(dir, "t"), filepath.Join(dir, "r"),
		filepath.Join(dir, "out"), filepath.Join(dir, "tester.log"), nil)
	require.NoError(t, err)
	require.True(t, rep.failed())
	require.Len(t, rep.files, 2)
	require.Contains(t, rep.files[1].problem, "aborted")
}

func TestProfileResultFiles(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) {
		path := filepath.Join(dir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
	}
	read := func(name string) string {
		data, err := os.ReadFile(filepath.Join(dir, name))
		require.NoError(t, err)
		return string(data)
	}
	rows := "explain select 1;\nid\nA\nselect a from t;\na\n1\n"
	write("t/a/same.test", "select 1;\n")
	write("t/a/plan.test", "explain select 1;\n")
	write("t/a/rows.test", "explain select 1;\nselect a from t;\n")
	write("r/a/same.result", "select 1;\n1\n1\n")
	write("r/a/plan.result", "explain select 1;\nid\nA\n")
	write("r/a/rows.result", rows)
	write("r/a/plan.p7.result", "stale\n")
	write("out/a/same.result", "select 1;\n1\n1\n")
	write("out/a/plan.result", "explain select 1;\nid\nB\n")
	write("out/a/rows.result", "explain select 1;\nid\nB\nselect a from t;\na\n2\n")
	p := &profile{name: "p7", vars: map[string]string{}}
	tDir, rDir, outDir := filepath.Join(dir, "t"), filepath.Join(dir, "r"), filepath.Join(dir, "out")

	// Only a test whose rows, errors or warnings differ gets a file; a plan
	// difference alone does not, and its stale file is removed.
	written, notNeeded, err := pinResults(p, tDir, rDir, outDir, "")
	require.NoError(t, err)
	require.Equal(t, []string{"a/rows"}, written)
	require.Equal(t, []string{"a/plan", "a/same"}, notNeeded)
	require.NoFileExists(t, filepath.Join(rDir, "a/plan.p7.result"))
	require.NoFileExists(t, filepath.Join(rDir, "a/same.p7.result"))
	require.Equal(t, read("out/a/rows.result"), read("r/a/rows.p7.result"))
	// The default result is untouched.
	require.Equal(t, rows, read("r/a/rows.result"))

	rep, err := diffSuite(p, tDir, rDir, outDir, "", nil)
	require.NoError(t, err)
	require.False(t, rep.failed())
	require.Contains(t, rep.summary(), "2 test files compared with the default results, 1 with their result files for this profile")

	// Against the profile's file, plan output may still differ, rows may not.
	write("out/a/rows.result", "explain select 1;\nid\nC\nselect a from t;\na\n2\n")
	rep, err = diffSuite(p, tDir, rDir, outDir, "", nil)
	require.NoError(t, err)
	require.False(t, rep.failed())
	write("out/a/rows.result", "explain select 1;\nid\nC\nselect a from t;\na\n3\n")
	rep, err = diffSuite(p, tDir, rDir, outDir, "", nil)
	require.NoError(t, err)
	require.True(t, rep.failed())
	require.Contains(t, rep.markdown(), "Profile result file:")

	// Another profile does not use this profile's file.
	rep, err = diffSuite(&profile{name: "p8", vars: map[string]string{}}, tDir, rDir, outDir, "", nil)
	require.NoError(t, err)
	require.True(t, rep.failed())
	require.NotContains(t, rep.markdown(), "Profile result file:")

	// Nothing is written when a test did not finish.
	write("tester.log", "time=x level=error msg=\"run test [a/plan] err: sql:select 1;: boom\"\n")
	_, _, err = pinResults(p, tDir, rDir, outDir, filepath.Join(dir, "tester.log"))
	require.ErrorContains(t, err, "a/plan")
}

func TestListTestsCollationOnly(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"a/collation_x.test", "a/other.test", "collation.test", "collation_dir/plain.test"} {
		path := filepath.Join(dir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte("select 1;\n"), 0o644))
	}
	all, err := listTests(dir, false)
	require.NoError(t, err)
	require.Len(t, all, 4)
	only, err := listTests(dir, true)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"a/collation_x", "collation"}, only)
}
