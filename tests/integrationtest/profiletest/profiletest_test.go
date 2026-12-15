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
	outputs, ok := segment(result, stmts)
	require.True(t, ok)
	require.Equal(t, []string{
		"",
		"",
		"a\n1\n2\n",
		"Error 1146 (42S02): Table 'test.missing' doesn't exist\n",
	}, outputs)

	// A result file that lacks a statement cannot be segmented.
	_, ok = segment("create table t (a int);\n", stmts)
	require.False(t, ok)
}

func TestSegmentMatchesOnlyAtLineStart(t *testing.T) {
	stmts := []stmt{{echo: "a;\n"}, {echo: "b;\n"}}
	outputs, ok := segment("a;\nxb;\nb;\n1\n", stmts)
	require.True(t, ok)
	require.Equal(t, []string{"xb;\n", "1\n"}, outputs)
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
		{"show variables", "show variables like 'tidb_opt%';", "a\n1\n", "a\n2\n", catReadsVar},
		{"error appears", "select a from t;", "a\n1\n", "Error 1105 (HY000): boom\n", catError},
		{"error changes", "select a from t;", "Error 1105 (HY000): boom\n", "Error 1146 (42S02): gone\n", catError},
		{"warnings only", "select a from t;", "a\n1\n" + warn, "a\n1\n", catWarnings},
	}
	for _, c := range cases {
		got := classify(p, stmt{echo: c.query + "\n"}, c.baseline, c.actual)
		require.Equalf(t, c.want, got, "%s: got %v", c.name, got)
	}

	// Output after an --echo belongs to a statement that was not echoed.
	require.Equal(t, catRows, classify(p, stmt{echo: "hello\n", isEcho: true}, "", "a\n"))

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

	// The generated text is itself a loadable profile.
	p, err := loadProfile(writeFile(t, "gen.toml", text))
	require.NoError(t, err)
	require.Equal(t, []string{"tidb_opt_prefer_range_scan"}, p.names())
}
