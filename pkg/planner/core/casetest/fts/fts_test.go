// Copyright 2024 PingCAP, Inc.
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

package fts

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/planner/core/rule"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/stretchr/testify/require"
)

func runFTSExplainCases(t *testing.T, tk *testkit.TestKit, caseName string) {
	var input []string
	var output []struct {
		SQL  string
		Plan []string
		Warn []string
	}
	integrationSuiteData := GetFTSIndexSuiteData()
	integrationSuiteData.LoadTestCasesByName(caseName, t, &input, &output)
	for i, sql := range input {
		testdata.OnRecord(func() {
			output[i].SQL = sql
			output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(sql).Rows())
			output[i].Warn = testdata.ConvertSQLWarnToStrings(tk.Session().GetSessionVars().StmtCtx.GetWarnings())
		})
		tk.MustQuery(sql).Check(testkit.Rows(output[i].Plan...))
		require.Equal(t, output[i].Warn, testdata.ConvertSQLWarnToStrings(tk.Session().GetSessionVars().StmtCtx.GetWarnings()))
	}
}

const unresolvedFTSWhereErr = "[planner:1221]All FTS_MATCH_WORD() predicates in WHERE must be fully executable by a single full-text index."

func TestTiFlashFTSIndexWhere(t *testing.T) {
	setupStarterFTSTest(t)
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", `return(1)`))
	defer func() {
		err := failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess")
		require.NoError(t, err)
	}()

	store := testkit.CreateMockStoreWithSchemaLease(t, 1*time.Second, mockstore.WithMockTiFlash(2))

	tk := testkit.NewTestKit(t, store)

	tiflash := infosync.NewMockTiFlash()
	infosync.SetMockTiFlash(tiflash)
	defer func() {
		tiflash.Lock()
		tiflash.StatusServer.Close()
		tiflash.Unlock()
	}()

	tk.MustExec("use test")
	tk.MustExec(`create table t1(
		id INT PRIMARY KEY, title TEXT, body TEXT,
		FULLTEXT KEY (title),
		FULLTEXT KEY (body)
	)`)
	tk.MustExec("insert into t1 values (1, 'this is title', 'this is body')")
	dom := domain.GetDomain(tk.Session())
	testkit.SetTiFlashReplica(t, dom, "test", "t1")
	t.Run("score request matches the pruned scan schema", func(t *testing.T) {
		const match = "fts_match_word('starter', title)"
		for _, tc := range []struct {
			sql  string
			want tipb.FTSQueryType
		}{
			{"select count(*) from t1 where " + match, tipb.FTSQueryType_FTSQueryTypeNoScore},
			{"select * from t1 where " + match, tipb.FTSQueryType_FTSQueryTypeNoScore},
			{"select id from t1 where " + match + " and fts_match_word('second', title)", tipb.FTSQueryType_FTSQueryTypeNoScore},
			{"select " + match + " from t1 where " + match, tipb.FTSQueryType_FTSQueryTypeWithScore},
			{"select id from t1 where " + match + " order by " + match + " desc limit 1", tipb.FTSQueryType_FTSQueryTypeWithScore},
			{"select fts_score() from t1 where " + match, tipb.FTSQueryType_FTSQueryTypeWithScore},
			{"select id from t1 where " + match + " order by fts_score() desc limit 1", tipb.FTSQueryType_FTSQueryTypeWithScore},
			{"select id from (select id, fts_score() as s from t1 where " + match + ") t", tipb.FTSQueryType_FTSQueryTypeNoScore},
		} {
			tk.MustQuery("explain " + tc.sql)
			explain, ok := tk.Session().GetSessionVars().StmtCtx.GetPlan().(*core.Explain)
			require.True(t, ok)
			var scan *physicalop.PhysicalTableScan
			for _, op := range core.FlattenPhysicalPlan(explain.TargetPlan, false).Main {
				if ts, ok := op.Origin.(*physicalop.PhysicalTableScan); ok {
					scan = ts
					break
				}
			}
			require.NotNil(t, scan, tc.sql)
			require.Len(t, scan.UsedColumnarIndexes, 1)
			query := scan.UsedColumnarIndexes[0].QueryInfo.GetFtsQueryInfo()
			require.NotNil(t, query)
			require.Equal(t, tc.want, query.QueryType, tc.sql)
			require.NotEmpty(t, scan.Columns)
			hasScore := scan.Columns[len(scan.Columns)-1].ID == model.VirtualColFTSScoreID
			require.Equal(t, tc.want == tipb.FTSQueryType_FTSQueryTypeWithScore, hasScore, tc.sql)
			if hasScore {
				require.Equal(t, 1, explain.TargetPlan.Schema().Len(), tc.sql)
				require.Equal(t, *logicalop.NewFTSScoreFieldType(), scan.Columns[len(scan.Columns)-1].FieldType)
			}
		}
	})
	t.Run("score one conjunct of a full-text AND", func(t *testing.T) {
		tk := testkit.NewTestKitWithSession(t, store, tk.Session())
		const a = "fts_match_word('hello', title)"
		const b = "fts_match_word('world', title)"
		const from = " from t1 where " + a + " and " + b
		const scoreA = "(hello IN test.t1.title AND filter(world IN test.t1.title))->_FTS_SCORE"
		const scoreB = "(filter(hello IN test.t1.title) AND world IN test.t1.title)->_FTS_SCORE"
		for _, tc := range []struct {
			sql  string
			want string
		}{
			{"select " + a + from, scoreA},
			{"select " + a + ", " + a + from, scoreA},
			{"select id" + from + " order by " + b + " desc limit 1", "top1 " + scoreB},
			{"select " + a + from + " order by " + a + " desc limit 1", "top1 " + scoreA},
		} {
			tk.MustQuery("explain format='brief' " + tc.sql).CheckContain("ftsIndex:" + tc.want)
		}
		const mismatch = "in SELECT must match the one in WHERE"
		tk.MustContainErrMsg("explain select "+a+", "+b+from, mismatch)
		tk.MustContainErrMsg("explain select "+a+from+" order by "+b+" desc limit 1", mismatch)
		tk.MustContainErrMsg("explain select s, "+a+" from (select title, fts_score() as s"+from+") q", "FTS_SCORE()")
		tk.MustContainErrMsg("explain select s from (select title, fts_score() as s"+from+") q order by "+a+" desc limit 1", "FTS_SCORE()")
	})
	tk.MustExec(`create table t_multi(
		id int primary key, a text, b text collate utf8mb4_bin, c text, d text collate utf8mb4_0900_bin,
		fulltext key ft_multi(
			a with (standard),
			b with (ngram(min_gram=3)),
			c with (path_hierarchy(delimiter='/')),
			d with (exact)
		)
	)`)
	testkit.SetTiFlashReplica(t, dom, "test", "t_multi")
	t.Run("WHERE errors take precedence over score diagnostics", func(t *testing.T) {
		const title = "fts_match_word('hello', title)"
		const apple = "fts_match_word('apple', a with parser standard)"
		const berry = "fts_match_word('berry', b with parser ngram)"
		for _, tc := range []struct{ name, score, from, want string }{
			// RAND() leaves the entire OR, including the second match, in a selection.
			{"residual OR", apple, " from t_multi where " + apple + " and (" + berry + " or rand() < 0.5)", unresolvedFTSWhereErr},
			// The two separate full-text indexes cannot cover both matches together.
			{"separate indexes", title, " from t1 where " + title + " and fts_match_word('world', body)", unresolvedFTSWhereErr},
			{"missing parser", apple, " from t_multi where " + apple + " and fts_match_word('berry', b with parser standard)",
				"[planner:1221]full-text index ft_multi does not provide parser STANDARD_V1 for column test.t_multi.b"},
		} {
			for _, query := range []struct{ name, sql string }{
				{"filter", "select id" + tc.from},
				{"projection", "select " + tc.score + tc.from},
				{"total score", "select fts_score()" + tc.from},
				{"ordering", "select id" + tc.from + " order by " + tc.score + " desc limit 1"},
				{"alias", "select " + tc.score + " as score" + tc.from + " order by score desc limit 1"},
			} {
				t.Run(tc.name+"/"+query.name, func(t *testing.T) {
					tk := testkit.NewTestKitWithSession(t, store, tk.Session())
					tk.MustGetErrMsg("explain "+query.sql, tc.want)
				})
			}
		}
	})
	t.Run("score equivalent full-text conjuncts retained by the optimizer", func(t *testing.T) {
		const a = "fts_match_word('apple', a)"
		const match = "apple IN test.t_multi.a"
		const both = "(" + match + " AND " + match + ")"
		for _, tc := range []struct{ name, rhs, tree string }{
			{"deduplicated conjunct", a, match},
			{"repeated OR branch", "(" + a + " or " + a + ")", both},
			{"double negation", "not not " + a, both},
			{"explicit default parser", "fts_match_word('apple', a with parser standard)", both},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tk := testkit.NewTestKitWithSession(t, store, tk.Session())
				from := " from t_multi where " + a + " and " + tc.rhs
				score := tc.tree + "->_FTS_SCORE"
				tk.MustQuery("explain format='brief' select " + a + from).CheckContain("ftsIndex:" + score)
				tk.MustQuery("explain format='brief' select " + a + " as score" + from +
					" order by score desc limit 1").CheckContain("ftsIndex:top1 " + score)
			})
		}
	})
	t.Run("boolean predicates on a multi-column index", func(t *testing.T) {
		tk := testkit.NewTestKitWithSession(t, store, tk.Session())
		const (
			a      = "fts_match_word('apple', a with parser standard)"
			b      = "fts_match_word('berry', b with parser ngram)"
			c      = "fts_match_word('citrus', a)"
			d      = "fts_match_word('date', b with parser ngram)"
			both   = a + " and " + b
			tenant = "d = 'tenant'"
		)
		abbreviate := strings.NewReplacer(
			"apple IN test.t_multi.a", "A",
			"berry IN test.t_multi.b", "B",
			"citrus IN test.t_multi.a", "C",
			"date IN test.t_multi.b", "D",
			"filter(tenant IN test.t_multi.d)", "T",
			"filter(abcd wxyz IN test.t_multi.b)", "LIKE",
		)
		const query = "explain format='brief' select id from t_multi where "
		const matchAndDisjunction = a + " and (" + b + " or " + c + ")"
		const twoDisjunctions = "(" + a + " or " + b + ") and (" + c + " or " + d + ")"
		for _, tc := range []struct{ predicate, tree string }{
			{twoDisjunctions, "((A OR B) AND (C OR D))"},
			{"(" + a + " or not " + b + ") and (" + c + " or not " + d + ")", "((A OR NOT(B)) AND (C OR NOT(D)))"},
			{a + " and (" + b + " or " + b + ")", "(A AND B)"},
			{a + " and " + a + " and " + tenant + " and " + tenant, "(A AND T)"},
			{a + " and not (" + b + " and " + c + ")", "(A AND (NOT(B) OR NOT(C)))"},
			{a + " and not (" + b + " or " + c + ")", "(A AND (NOT(B) AND NOT(C)))"},
			{a + " and not (" + b + " and not " + c + ")", "(A AND (NOT(B) OR C))"},
			{tenant + " and " + both, "(T AND (A AND B))"},
			{a + " and (" + b + " or " + tenant + ")", "(A AND (B OR T))"},
			{"(" + a + " or " + tenant + ") and " + b, "((A OR T) AND B)"},
		} {
			plan := tk.MustQuery(query + tc.predicate).String()
			require.Contains(t, abbreviate.Replace(plan), "ftsIndex:"+tc.tree, tc.predicate)
		}
		tk.MustQuery(query + both + " and false").CheckContain("TableDual")
		tk.MustContainErrMsg(query+"not ("+a+" or "+b+")", "pure-negative")
		// A lossy LIKE cannot be rechecked independently of the other OR branch.
		tk.MustContainErrMsg(query+a+" and ("+b+" or b like 'abcd%wxyz')", "matching current TiFlash full-text index path")

		// The same word occurs on two columns. Only the middle conjunct supplies the score.
		const appleOnB = "fts_match_word('apple', b with parser ngram)"
		tk.MustQuery("explain format='brief' select " + appleOnB + " from t_multi where " +
			a + " and " + appleOnB + " and " + c + " order by " + appleOnB + " desc limit 10").
			CheckContain("ftsIndex:top10 (filter(apple IN test.t_multi.a) AND (apple IN test.t_multi.b AND filter(citrus IN test.t_multi.a)))->_FTS_SCORE")

		// The score alias ranks by A alone, even when both B and C match.
		scorePlan := tk.MustQuery("explain format='brief' select id, " + a + " as score from t_multi where " +
			matchAndDisjunction + " order by score desc limit 10").String()
		require.Contains(t, abbreviate.Replace(scorePlan), "ftsIndex:top10 (A AND filter((B OR C)))->_FTS_SCORE")
		require.Contains(t, scorePlan, "_FTS_SCORE:desc, offset:0, count:10")

		// The total score retains every scoring branch of the optimized query.
		const from = " from t_multi where "
		const total = "select id, fts_score() as score" + from
		const order = " order by fts_score() desc limit 7 offset 3"
		for _, tc := range []struct{ sql, tree string }{
			{total + a, "A"},
			{total + both, "(A AND B)"},
			{"select fts_score(), fts_score()" + from + a + " or " + b, "(A OR B)"},
			{total + a + " or not " + b, "(A OR NOT(B))"},
			{total + a + " and (" + b + " or " + tenant + ")", "(A AND (B OR T))"},
			{total + matchAndDisjunction + " order by score desc limit 10", "top10 (A AND (B OR C))"},
			{total + both + order, "top10 (A AND B)"},
			{"select id" + from + twoDisjunctions + order, "top10 ((A OR B) AND (C OR D))"},
			{total + both + " order by score desc, id limit 10", "(A AND B)"},
			{total + both + " order by score asc limit 10", "(A AND B)"},
			{total + both + " order by 2 desc limit 10", "top10 (A AND B)"},
		} {
			plan := tk.MustQuery("explain format='brief' " + tc.sql).String()
			require.Contains(t, abbreviate.Replace(plan), "ftsIndex:"+tc.tree+"->_FTS_SCORE", tc.sql)
		}
		plan := tk.MustQuery(query + both + " and b like 'abcd%wxyz'" + order).String()
		require.Contains(t, abbreviate.Replace(plan), "ftsIndex:(A AND (B AND LIKE))->_FTS_SCORE")
		require.Contains(t, plan, `like(test.t_multi.b, "abcd%wxyz"`)
		require.Contains(t, plan, "_FTS_SCORE:desc, offset:3, count:7")

		for _, sql := range []string{
			"select fts_score() from t_multi",
			"select id from t_multi" + order,
			"select " + a + ", fts_score()" + from + both,
			"select " + a + from + both + order,
			total + both + " order by " + a + " desc limit 10",
			"select id" + from + both + " order by fts_score() desc",
			total + both + " order by score desc",
			total + both + " order by id, score desc limit 10",
			total + both + " order by 2 desc",
			total + both + " order by score + 1 limit 10",
			total + both + " order by score is null limit 10",
			"select * from (" + total + both + " order by score) t",
			"select * from (select id" + from + a + " order by fts_score()) t",
			"select * from (select id" + from + a + " order by fts_score() + 1) t",
			"select fts_score() from (select id" + from + a + ") t",
			"select fts_score() from t_multi join t1 on t_multi.id = t1.id where " + a,
			"select sum(fts_score())" + from + a,
			"select sum(fts_score()) over ()" + from + a,
			"select id" + from + both + " order by id, fts_score() desc limit 10",
			"select id" + from + both + " and fts_score() > 0",
			"select fts_score() + 1" + from + both,
			"select id" + from + both + " order by fts_score() + 1 limit 10",
		} {
			tk.MustContainErrMsg("explain "+sql, "FTS_SCORE()")
		}
		tk.MustContainErrMsg("explain select fts_score(a)"+from+both, "Incorrect parameter count")
		tk.MustQuery("explain " + total + both + " and false").CheckContain("TableDual")
		tk.MustExec("prepare total_score from \"explain " + total + both + " and ?\"")
		tk.MustExec("set @enabled = 1")
		tk.MustQuery("execute total_score using @enabled").CheckContain("->_FTS_SCORE")
		tk.MustExec("deallocate prepare total_score")

		// A match inside OR cannot supply an individual score in either clause.
		for _, tc := range []struct {
			predicate string
			nested    []string
		}{
			{matchAndDisjunction, []string{b, c}},
			{twoDisjunctions, []string{a, b, c, d}},
		} {
			for _, match := range tc.nested {
				tk.MustContainErrMsg("explain select "+match+" from t_multi where "+tc.predicate,
					"'FTS_MATCH_WORD()' in SELECT must match the one in WHERE")
				tk.MustContainErrMsg(query+tc.predicate+" order by "+match+" desc limit 10",
					"'FTS_MATCH_WORD()' in ORDER BY must match the one in WHERE")
			}
		}

		// Only A scores. All filters must be applied before limiting the candidates.
		const rank = " order by " + a + " desc limit 10"
		for _, tc := range []struct{ clause, tree, restriction string }{
			{both + " order by " + a + " desc limit 7 offset 3", "top10 (A AND filter(B))", ""},
			{both + " and " + tenant + rank, "top10 (A AND filter((filter(B) AND T)))", ""},
			{matchAndDisjunction + rank, "top10 (A AND filter((B OR C)))", ""},
			{a + " and not (" + b + " or " + tenant + ")" + rank, "(A AND filter(NOT(B)))", `ne(test.t_multi.d, "tenant")`},
			{both + " and id > 5" + rank, "(A AND filter(B))", "range:(5,+inf]"},
			{both + " and length(c) > 5" + rank, "(A AND filter(B))", "gt(length(test.t_multi.c), 5)"},
			{both + " and b like 'abcd%wxyz'" + rank, "(A AND filter((filter(B) AND LIKE)))", `like(test.t_multi.b, "abcd%wxyz"`},
			{both + " order by " + a + " asc limit 10", "(A AND filter(B))", ""},
			{both + " order by " + a + " desc, id limit 10", "(A AND filter(B))", ""},
		} {
			plan := tk.MustQuery(query + tc.clause).String()
			require.Contains(t, abbreviate.Replace(plan), "ftsIndex:"+tc.tree+"->_FTS_SCORE", tc.clause)
			if tc.restriction != "" {
				require.Contains(t, plan, tc.restriction, tc.clause)
			}
		}
	})
	// An explicit COLLATE can override the column's bytewise equality.
	for _, predicate := range []string{
		"d = 'ABC' collate utf8mb4_general_ci",
		"d in ('ABC' collate utf8mb4_general_ci, 'DEF')",
		"d = 'ABC' collate utf8mb4_bin",
	} {
		rows := tk.MustQuery("explain format='brief' select id from t_multi where fts_match_word('foo', a) and " +
			predicate + " order by fts_match_word('foo', a) desc limit 10")
		plan := strings.Join(testdata.ConvertRowsToStrings(rows.Rows()), "\n")
		require.Contains(t, plan, "Selection", predicate)
		require.NotContains(t, plan, " IN test.t_multi.d", predicate)
		require.NotContains(t, plan, "ftsIndex:top10", predicate)
	}
	tk.MustExec("create table t2(id int primary key, title text, fulltext key (title))")
	testkit.SetTiFlashReplica(t, dom, "test", "t2")
	tk.MustExec("create table t_common(a int, b int, title text, primary key(a,b) clustered, fulltext key (title))")
	tk.MustExec("create table t_rowid(title text, fulltext key (title))")
	testkit.SetTiFlashReplica(t, dom, "test", "t_common")
	testkit.SetTiFlashReplica(t, dom, "test", "t_rowid")

	plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(
		"explain format='brief' select id from t_multi where fts_match_word('foo',a) and b like 'abcd%wxyz' order by fts_match_word('foo',a) desc limit 10",
	).Rows()), "\n")
	require.Contains(t, plan, "Selection")
	require.Contains(t, plan, "abcd")
	require.NotContains(t, plan, "ftsIndex:top10", "lossy inverted access needs a table recheck")
	runFTSExplainCases(t, tk, "TestTiFlashFTSIndexWhere")

	tk.MustExec(`prepare fts_exact_parameter from "explain format='brief'
		select * from t_multi where fts_match_word('foo', a) and d = ?"`)
	tk.MustExec("set @fts_exact_value = 'first'")
	preparedPlan := strings.Join(testdata.ConvertRowsToStrings(
		tk.MustQuery("execute fts_exact_parameter using @fts_exact_value").Rows(),
	), "\n")
	require.Contains(t, preparedPlan, "first IN test.t_multi.d")
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec("set @fts_exact_value = 'second'")
	preparedPlan = strings.Join(testdata.ConvertRowsToStrings(
		tk.MustQuery("execute fts_exact_parameter using @fts_exact_value").Rows(),
	), "\n")
	require.Contains(t, preparedPlan, "second IN test.t_multi.d")
	require.NotContains(t, preparedPlan, "first IN test.t_multi.d")
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec("deallocate prepare fts_exact_parameter")

	tk.MustExec(`prepare fts_score_explain_parameter from "explain format='brief'
		select id, d, fts_match_word('foo', a) as score from t_multi
		where fts_match_word('foo', a) and d = ?
		order by score desc limit 10"`)
	for _, value := range []string{"first", "second"} {
		tk.MustExec("set @fts_score_value = '" + value + "'")
		preparedPlan = strings.Join(testdata.ConvertRowsToStrings(
			tk.MustQuery("execute fts_score_explain_parameter using @fts_score_value").Rows(),
		), "\n")
		require.Contains(t, preparedPlan, "ftsIndex:top10 ")
		require.Contains(t, preparedPlan, value+" IN test.t_multi.d")
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	}
	tk.MustExec("deallocate prepare fts_score_explain_parameter")

	tk.MustExec(`prepare fts_path_parameter from "explain format='brief'
		select * from t_multi where fts_match_word('foo', a) and c like ?"`)
	tk.MustExec("set @fts_path_value = '/first/path/%'")
	preparedPlan = strings.Join(testdata.ConvertRowsToStrings(
		tk.MustQuery("execute fts_path_parameter using @fts_path_value").Rows(),
	), "\n")
	require.Contains(t, preparedPlan, "/first/path/ IN test.t_multi.c")
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec("set @fts_path_value = '/second/path/%'")
	preparedPlan = strings.Join(testdata.ConvertRowsToStrings(
		tk.MustQuery("execute fts_path_parameter using @fts_path_value").Rows(),
	), "\n")
	require.Contains(t, preparedPlan, "/second/path/ IN test.t_multi.c")
	require.NotContains(t, preparedPlan, "/first/path/ IN test.t_multi.c")
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec("deallocate prepare fts_path_parameter")

	for _, testCase := range []struct {
		sql         string
		errContains string
	}{
		{"select * from t1 where fts_match_word('hello', title) or id=1", "does not cover column"},
		{"select * from t1 where not fts_match_word('hello', title)", "scored pure-negative FTS match expression is not supported"},
		{"select * from t1 where not fts_match_word('hello', title) and not fts_match_word('world', title)", "scored pure-negative FTS match expression is not supported"},
		{"select * from t1 where fts_match_word('hello', title)=1", "matching current TiFlash full-text index path"},
		{"select count(*) from t1 group by fts_match_word('hello', title)", "GROUP BY"},
		{"select sum(fts_match_word('hello', title)) from t1", "aggregate function arguments"},
		{"select sum(fts_match_word('hello', title)) over () from t1", "requires a matching 'FTS_MATCH_WORD()' in WHERE"},
	} {
		tk.MustContainErrMsg("explain "+testCase.sql, testCase.errContains)
	}

	tk.MustContainErrMsg("explain select * from t1 force index(primary) where fts_match_word('hello', title)", "matching current TiFlash full-text index path")
	tk.MustContainErrMsg("explain select * from t1 ignore index(title) where fts_match_word('hello', title)", "matching current TiFlash full-text index path")
	tk.MustContainErrMsg("explain select /*+ read_from_storage(tikv[t1]) */ * from t1 where fts_match_word('hello', title)", "TiKV-only storage preference")

	tk.MustExec("set @@tidb_isolation_read_engines='tikv'")
	tk.MustContainErrMsg("explain select * from t1 where fts_match_word('hello', title)", "requires TiFlash in tidb_isolation_read_engines")
	tk.MustExec("set @@tidb_isolation_read_engines='tikv,tiflash'")
	tk.MustExec("create table t_no_replica(id int primary key, title text, fulltext key (title))")
	tk.MustContainErrMsg("explain select * from t_no_replica where fts_match_word('hello', title)", "requires an available TiFlash replica")

	tk.MustExec("set @@tidb_enable_prepared_plan_cache=1")
	tk.MustExec("prepare fts_stmt from \"select * from t2 where fts_match_word('hello', title)\"")
	tk.MustQuery("execute fts_stmt")
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustQuery("execute fts_stmt")
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec("deallocate prepare fts_stmt")

	tk.MustExec("begin")
	tk.MustExec("insert into t1 values (2, 'dirty title', 'dirty body')")
	tk.MustContainErrMsg("explain select * from t1 where fts_match_word('hello', title)", "uncommitted changes")
	tk.MustExec("rollback")
}

func TestTiFlashFTSPathUsesPrimaryIndexForCommonHandleRange(t *testing.T) {
	setupStarterFTSTest(t)
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", `return(1)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess"))
	}()

	store := testkit.CreateMockStoreWithSchemaLease(t, 1*time.Second, mockstore.WithMockTiFlash(2))
	tk := testkit.NewTestKit(t, store)
	tiflash := infosync.NewMockTiFlash()
	infosync.SetMockTiFlash(tiflash)
	defer func() {
		tiflash.Lock()
		tiflash.StatusServer.Close()
		tiflash.Unlock()
	}()

	tk.MustExec("use test")
	tk.MustExec(`create table file_nodes(
		fs_id bigint not null,
		node_id bigint not null,
		path text not null,
		primary key(fs_id, node_id) clustered,
		fulltext key idx_path_fts(
			fs_id with (exact),
			path with (ngram(min_gram=2, max_gram=4, granularity='char'), exact)
		)
	) default charset=utf8mb4 collate=utf8mb4_bin`)
	testkit.SetTiFlashReplica(t, domain.GetDomain(tk.Session()), "test", "file_nodes")

	runFTSExplainCases(t, tk, "TestTiFlashFTSPathUsesPrimaryIndexForCommonHandleRange")
}

func TestTiFlashFTSLikePrefilterExplain(t *testing.T) {
	setupStarterFTSTest(t)
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", `return(1)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess"))
	}()

	store := testkit.CreateMockStoreWithSchemaLease(t, 1*time.Second, mockstore.WithMockTiFlash(2))
	tk := testkit.NewTestKit(t, store)
	tiflash := infosync.NewMockTiFlash()
	infosync.SetMockTiFlash(tiflash)
	defer func() {
		tiflash.Lock()
		tiflash.StatusServer.Close()
		tiflash.Unlock()
	}()

	tk.MustExec("use test")
	tk.MustExec(`create table t(
		id int primary key,
		anchor text,
		char_ngram text collate utf8mb4_bin,
		word_ci text,
		path text,
		fulltext key ft(
			anchor with (standard),
			char_ngram with (ngram(min_gram=3, granularity='char')),
			word_ci with (ngram(min_gram=3, granularity='word', lower_case=true)),
			path with (path_hierarchy(delimiter='/'))
		)
	)`)
	testkit.SetTiFlashReplica(t, domain.GetDomain(tk.Session()), "test", "t")

	runFTSExplainCases(t, tk, "TestTiFlashFTSLikePrefilterExplain")

	// The score belongs to the explicit match even when LIKE generates an identical lookup.
	const match = "fts_match_word('abcd', char_ngram with parser ngram)"
	for _, literal := range []string{"abcd", "wxyz"} {
		rows := tk.MustQuery("explain format='brief' select " + match + " from t where " + match + " and char_ngram like '%" + literal + "%'")
		plan := strings.Join(testdata.ConvertRowsToStrings(rows.Rows()), "\n")
		require.Contains(t, plan, "abcd IN test.t.char_ngram AND filter("+literal+" IN test.t.char_ngram)")
	}

	const query = "explain select id from t where fts_match_word('foo', anchor) and "
	const mismatch = "'FTS_MATCH_WORD()' in ORDER BY must match the one in WHERE"
	tk.MustContainErrMsg(query+"char_ngram like '%abcd%' order by fts_match_word('abcd', char_ngram) desc limit 10", mismatch)
	tk.MustContainErrMsg(query+"path like '/path/to/prefix%' order by fts_match_word('/path/to/', path) desc limit 10", mismatch)
}

func TestTiFlashFTSOrderByWithMultipleCoveredConditions(t *testing.T) {
	setupStarterFTSTest(t)
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", `return(1)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess"))
	}()

	store := testkit.CreateMockStoreWithSchemaLease(t, 1*time.Second, mockstore.WithMockTiFlash(2))
	tk := testkit.NewTestKit(t, store)
	tiflash := infosync.NewMockTiFlash()
	infosync.SetMockTiFlash(tiflash)
	defer func() {
		tiflash.Lock()
		tiflash.StatusServer.Close()
		tiflash.Unlock()
	}()

	tk.MustExec("use test")
	tk.MustExec(`create table t(
		id int primary key,
		anchor text,
		filter_a text collate utf8mb4_0900_bin,
		filter_b text collate utf8mb4_0900_bin,
		filter_c text collate utf8mb4_0900_bin,
		fulltext key ft(
			anchor with (standard),
			filter_a with (exact),
			filter_b with (exact),
			filter_c with (exact)
		)
	)`)
	testkit.SetTiFlashReplica(t, domain.GetDomain(tk.Session()), "test", "t")

	runFTSExplainCases(t, tk, "TestTiFlashFTSOrderByWithMultipleCoveredConditions")
}

func TestTiFlashFTSIndexTopN(t *testing.T) {
	setupStarterFTSTest(t)
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", `return(1)`))
	defer func() {
		err := failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess")
		require.NoError(t, err)
	}()

	store := testkit.CreateMockStoreWithSchemaLease(t, 1*time.Second, mockstore.WithMockTiFlash(2))

	tk := testkit.NewTestKit(t, store)

	tiflash := infosync.NewMockTiFlash()
	infosync.SetMockTiFlash(tiflash)
	defer func() {
		tiflash.Lock()
		tiflash.StatusServer.Close()
		tiflash.Unlock()
	}()

	tk.MustExec("use test")
	tk.MustExec("create table t1(id INT, title TEXT, body TEXT, FULLTEXT KEY (title))")
	tk.MustExec("insert into t1 values (1, 'this is title', 'this is body')")
	dom := domain.GetDomain(tk.Session())
	testkit.SetTiFlashReplica(t, dom, "test", "t1")

	runFTSExplainCases(t, tk, "TestTiFlashFTSIndexTopN")
}

func TestTiFlashFTSIndexJoin(t *testing.T) {
	setupStarterFTSTest(t)
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", `return(1)`))
	defer func() {
		err := failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess")
		require.NoError(t, err)
	}()

	store := testkit.CreateMockStoreWithSchemaLease(t, 1*time.Second, mockstore.WithMockTiFlash(2))

	tk := testkit.NewTestKit(t, store)

	tiflash := infosync.NewMockTiFlash()
	infosync.SetMockTiFlash(tiflash)
	defer func() {
		tiflash.Lock()
		tiflash.StatusServer.Close()
		tiflash.Unlock()
	}()

	tk.MustExec("use test")
	tk.MustExec("create table file_chunks(chunk_id INT, file_id INT, body TEXT, FULLTEXT KEY (body))")
	tk.MustExec("create table files(file_id INT, path TEXT)")
	dom := domain.GetDomain(tk.Session())
	testkit.SetTiFlashReplica(t, dom, "test", "file_chunks")

	runFTSExplainCases(t, tk, "TestTiFlashFTSIndexJoin")
}

// TestTiFlashFTSPredicateContracts checks that index coverage changes execution,
// without hiding logical predicates from range, statistics, or FD reasoning.
func TestTiFlashFTSPredicateContracts(t *testing.T) {
	setupStarterFTSTest(t)
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", `return(1)`))
	t.Cleanup(func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess"))
	})
	store := testkit.CreateMockStoreWithSchemaLease(t, time.Second, mockstore.WithMockTiFlash(2))
	tk := testkit.NewTestKit(t, store)
	tiflash := infosync.NewMockTiFlash()
	infosync.SetMockTiFlash(tiflash)
	t.Cleanup(func() {
		tiflash.Lock()
		tiflash.StatusServer.Close()
		tiflash.Unlock()
	})
	tk.MustExec("use test")
	tk.MustExec(`create table t_int(id bigint primary key clustered, body text, tag bigint,
		fulltext key ft_text(body with (standard)),
		fulltext key ft_cover(body with (standard), id with (exact), tag with (exact)))`)
	tk.MustExec(`create table t_common(k1 bigint not null, k2 bigint not null, body text, tag bigint,
		primary key(k1,k2) clustered,
		fulltext key ft_text(body with (standard)),
		fulltext key ft_cover(body with (standard), k1 with (exact), k2 with (exact), tag with (exact)))`)
	dom := domain.GetDomain(tk.Session())
	testkit.SetTiFlashReplica(t, dom, "test", "t_int")
	testkit.SetTiFlashReplica(t, dom, "test", "t_common")
	for _, tc := range []struct{ table, predicate, expectedRange string }{
		{"t_int", "id=42", "range:[42,42]"},
		{"t_common", "k1=42 and k2=7", "range:[42 7,42 7]"},
	} {
		t.Run(tc.table+" range", func(t *testing.T) {
			for _, index := range []string{"ft_text", "ft_cover"} {
				plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(
					"explain format='brief' select body from "+tc.table+" force index("+index+") where fts_match_word('foo',body) and "+tc.predicate,
				).Rows()), "\n")
				require.Contains(t, plan, "TableRangeScan", index)
				require.Contains(t, plan, tc.expectedRange, index)
			}
		})
		t.Run(tc.table+" estimates", func(t *testing.T) {
			var expected any
			for _, index := range []string{"ft_text", "ft_cover"} {
				rows := tk.MustQuery("explain format='brief' select body from " + tc.table + " force index(" + index + ") where fts_match_word('foo',body) and tag=7").Rows()
				if expected == nil {
					expected = rows[0][1]
				} else {
					require.Equal(t, expected, rows[0][1])
					require.NotContains(t, strings.Join(testdata.ConvertRowsToStrings(rows), "\n"), "Selection")
				}
			}
		})
	}

	t.Run("covered predicates still request column statistics", func(t *testing.T) {
		ctx := context.Background()
		stmts, err := tk.Session().Parse(ctx, "select body from t_int force index(ft_cover) where fts_match_word('foo',body) and tag=7")
		require.NoError(t, err)
		node := resolve.NewNodeW(stmts[0])
		require.NoError(t, core.Preprocess(ctx, tk.Session(), node,
			core.WithPreprocessorReturn(&core.PreprocessorReturn{InfoSchema: dom.InfoSchema()})))
		plan, err := core.BuildLogicalPlanForTest(ctx, tk.Session(), node, dom.InfoSchema())
		require.NoError(t, err)
		logical, _, err := (&core.PPDSolver{}).Optimize(ctx, plan.(base.LogicalPlan))
		require.NoError(t, err)
		columns, _, _, _, _ := rule.CollectColumnStatsUsage(logical)
		// Both body and tag remain predicate columns even though FTS evaluates them.
		require.Len(t, columns, 2)
		for column, fullLoad := range columns {
			require.Contains(t, []int64{2, 3}, column.ID)
			require.True(t, fullLoad)
		}
		_, _, err = core.RecursiveDeriveStats4Test(logical)
		require.NoError(t, err)
		var checkAccessCounts func(base.LogicalPlan)
		checked := false
		checkAccessCounts = func(plan base.LogicalPlan) {
			if ds, ok := plan.(*logicalop.DataSource); ok {
				require.Len(t, ds.PossibleAccessPaths, 1)
				path := ds.PossibleAccessPaths[0]
				require.Empty(t, path.IndexFilters)
				require.Equal(t, path.CountAfterAccess, path.CountAfterIndex, "a fused inverted query is one access stage")
				require.Equal(t, ds.StatsInfo().RowCount, path.CountAfterAccess, "all predicates are covered by access")
				// Without an index binding, the same predicates cannot run as table filters.
				unbound := logicalop.DataSource{AllConds: ds.AllConds}.Init(ds.SCtx(), 0)
				_, _, err := (&core.FullTextIndexResolverRejectRemaining{}).Optimize(ctx, unbound)
				require.EqualError(t, err, unresolvedFTSWhereErr)
				checked = true
			}
			for _, child := range plan.Children() {
				checkAccessCounts(child)
			}
		}
		checkAccessCounts(logical)
		require.True(t, checked)
	})
	tk.MustExec("create table t_outer(id bigint primary key)")
	t.Run("non-null FD permits anti semi join", func(t *testing.T) {
		for _, index := range []string{"ft_text", "ft_cover"} {
			plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(
				"explain format='brief' select l.id from t_outer l left join (select id,tag from t_int force index("+index+") where fts_match_word('foo',body) and tag=7) r on l.id=r.id where r.tag is null",
			).Rows()), "\n")
			require.Contains(t, plan, "anti semi join", index)
			require.NotContains(t, plan, "left outer join", index)
		}
	})
	t.Run("correlated alternatives retain inverted access", func(t *testing.T) {
		for _, mode := range []string{"OFF", "ON"} {
			tk.MustExec("set tidb_opt_enable_alternative_logical_plans=" + mode)
			plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(
				"explain format='brief' select id from t_outer where id<10 and id in (select tag from t_int force index(ft_cover) where fts_match_word('foo',body) and id=42)",
			).Rows()), "\n")
			require.Contains(t, plan, "ftsIndex:")
			require.Contains(t, plan, "42 IN test.t_int.id")
		}
		tk.MustExec("set tidb_opt_enable_alternative_logical_plans=OFF")
	})
	t.Run("TopK waits for handle range classification", func(t *testing.T) {
		for _, tc := range []struct {
			table, index, predicate string
			bounded                 bool
		}{
			{"t_int", "ft_text", "id=42", false},
			{"t_int", "ft_cover", "id=42", true},
			{"t_int", "ft_cover", "id>42", false},
			{"t_common", "ft_text", "k1=42 and k2=7", false},
			{"t_common", "ft_cover", "k1=42 and k2=7", true},
		} {
			plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(
				"explain format='brief' select body from "+tc.table+" force index("+tc.index+") where fts_match_word('foo',body) and "+tc.predicate+" order by fts_match_word('foo',body) desc limit 10",
			).Rows()), "\n")
			require.Contains(t, plan, "TableRangeScan")
			require.NotContains(t, plan, "Selection")
			require.Equal(t, tc.bounded, strings.Contains(plan, "ftsIndex:top10"), plan)
		}
	})
	t.Run("TopK depends on residual execution", func(t *testing.T) {
		for _, predicate := range []string{"tag=7", "tag=7 and tag>1", "tag>7"} {
			plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(
				"explain format='brief' select id,fts_match_word('foo',body) score from t_int force index(ft_cover) where fts_match_word('foo',body) and "+predicate+" order by score desc limit 10",
			).Rows()), "\n")
			if strings.HasPrefix(predicate, "tag=7") {
				require.Contains(t, plan, "ftsIndex:top10")
				require.NotContains(t, plan, "Selection")
			} else {
				require.NotContains(t, plan, "ftsIndex:top10")
				require.Contains(t, plan, "Selection")
			}
		}
	})
}

func setupStarterFTSTest(t *testing.T) {
	t.Helper()
	if !kerneltype.IsNextGen() {
		t.Skip("starter deploy mode is nextgen-only")
	}
	previous := deploymode.Get()
	require.NoError(t, deploymode.Set(deploymode.Starter))
	t.Cleanup(func() { require.NoError(t, deploymode.Set(previous)) })
}
