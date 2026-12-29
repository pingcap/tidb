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
	"github.com/pingcap/tidb/pkg/expression"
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
	t.Run("score projection over an empty result", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		const match = "fts_match_word('hello', title)"
		const query = "select id, " + match + " as score from t1 where "
		for _, predicate := range []string{
			match + " and false",
			"1 = 0 and " + match,
			match + " and null",
			match + " and " + match + " and false",
			"(" + match + " or " + match + ") and false",
			match + " and id = 1 and id = 2",
			"(" + match + " or " + match + ") and id = 1 and id = 2",
		} {
			rs, err := tk.Exec(query + predicate)
			require.NoError(t, err, predicate)
			fields := rs.Fields()
			tk.ResultSetToResult(rs, predicate).Check(testkit.Rows())
			require.Len(t, fields, 2)
			require.Equal(t, "id", fields[0].ColumnAsName.O)
			require.Equal(t, "score", fields[1].ColumnAsName.O)
			require.Equal(t, expression.NewFTSScoreFieldType().GetType(), fields[1].Column.GetType())

			// Projection elimination can move the score into the outer query block.
			tk.MustQuery("select score from (" + query + predicate + ") x").Check(testkit.Rows())
		}
		tk.MustQuery("with x as (" + query + match + " and false) select score from x").Check(testkit.Rows())
		// A correlated field introduces an Apply regardless of its position in SELECT.
		for _, fields := range []string{match + ", (select t1.id)", "(select t1.id), " + match} {
			tk.MustQuery("select " + fields + " from t1 where " + match + " and false").Check(testkit.Rows())
		}
		tk.MustContainErrMsg("select "+match+" from (select title from t1 where "+match+" and false) x",
			"matching 'FTS_MATCH_WORD()' in WHERE")

		tk.MustExec(`prepare fts_empty from "explain format='brief' select score from (` + query + match + ` and ?) x"`)
		for _, tc := range []struct{ value, plan string }{
			{"1", "ftsIndex:"}, {"0", "TableDual"}, {"null", "TableDual"}, {"1", "ftsIndex:"},
		} {
			tk.MustExec("set @enabled = " + tc.value)
			plan := tk.MustQuery("execute fts_empty using @enabled")
			require.Contains(t, strings.Join(testdata.ConvertRowsToStrings(plan.Rows()), "\n"), tc.plan, tc.value)
		}
		tk.MustExec("deallocate prepare fts_empty")

		for _, predicate := range []string{
			"false",
			"fts_match_word('other', title) and false",
			"false and fts_match_word('hello', body)",
			match + " and fts_match_word('other', body) and false",
			"(" + match + " or id = 1) and false",
			"fts_match_word('other', title) and id = 1 and id = 2",
			"(" + match + " or fts_match_word('other', title)) and false",
		} {
			tk.MustContainErrMsg(query+predicate, "matching 'FTS_MATCH_WORD()' in WHERE")
		}
	})
	t.Run("score request matches the pruned scan schema", func(t *testing.T) {
		const match = "fts_match_word('starter', title)"
		for _, tc := range []struct {
			sql  string
			want tipb.FTSQueryType
		}{
			{"select count(*) from t1 where " + match, tipb.FTSQueryType_FTSQueryTypeNoScore},
			{"select * from t1 where " + match, tipb.FTSQueryType_FTSQueryTypeNoScore},
			{"select " + match + " from t1 where " + match, tipb.FTSQueryType_FTSQueryTypeWithScore},
			{"select id from t1 where " + match + " order by " + match + " desc limit 1", tipb.FTSQueryType_FTSQueryTypeWithScore},
			{"select id from t1 where " + match + " and fts_match_word('second', title)", tipb.FTSQueryType_FTSQueryTypeNoScore},
			{"select id, " + match + " as score from t1 where " + match + " limit 3", tipb.FTSQueryType_FTSQueryTypeWithScore},
			{"select id, " + match + " as score from t1 where " + match + " order by " + match + " desc limit 3", tipb.FTSQueryType_FTSQueryTypeWithScore},
			{"select fts_score(), " + match + " from t1 where " + match, tipb.FTSQueryType_FTSQueryTypeWithScore},
			{"select fts_score() from t1 where " + match + " or fts_match_word('second', title)", tipb.FTSQueryType_FTSQueryTypeWithScore},
			{"select id from t1 where " + match + " order by fts_score() desc", tipb.FTSQueryType_FTSQueryTypeWithScore},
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
			require.Len(t, query.MatchExpr, 1, tc.sql)
			require.Equal(t, tc.want, query.QueryType, tc.sql)
			require.NotEmpty(t, scan.Columns)
			hasScore := scan.Columns[len(scan.Columns)-1].ID == model.VirtualColFTSScoreID
			require.Equal(t, tc.want == tipb.FTSQueryType_FTSQueryTypeWithScore, hasScore, tc.sql)
			for _, col := range scan.Columns[:len(scan.Columns)-1] {
				require.NotEqual(t, model.VirtualColFTSScoreID, col.ID, tc.sql)
			}
		}
	})
	t.Run("score type survives projection and TopN", func(t *testing.T) {
		const match = "fts_match_word('hello', title)"
		want := expression.NewFTSScoreFieldType().GetType()
		for _, tc := range []struct{ score, predicate string }{
			{match, match},
			{"fts_score()", match + " or fts_match_word('world', title)"},
		} {
			sql := "explain select id, " + tc.score + " as score from t1 where " + tc.predicate + " order by score desc limit 2"
			tk.MustQuery(sql)
			plan := tk.Session().GetSessionVars().StmtCtx.GetPlan().(*core.Explain).TargetPlan
			ctx := tk.Session().GetExprCtx().GetEvalCtx()
			require.Equal(t, 2, plan.Schema().Len(), sql)
			require.Equal(t, want, plan.Schema().Columns[1].RetType.GetType(), sql)
			var sawScan, sawTopN bool
			for _, op := range core.FlattenPhysicalPlan(plan, false).Main {
				switch p := op.Origin.(type) {
				case *physicalop.PhysicalTableScan:
					require.NotEmpty(t, p.Columns, sql)
					col := p.Columns[len(p.Columns)-1]
					require.Equal(t, model.VirtualColFTSScoreID, col.ID, sql)
					require.Equal(t, want, col.GetType(), sql)
					sawScan = true
				case *physicalop.PhysicalTopN:
					require.Len(t, p.ByItems, 1, sql)
					require.Equal(t, want, p.ByItems[0].Expr.GetType(ctx).GetType(), sql)
					sawTopN = true
				}
			}
			require.True(t, sawScan, "missing score scan for %s", sql)
			require.True(t, sawTopN, "missing TopN for %s", sql)
		}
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
	t.Run("legacy negation and query block score binding", func(t *testing.T) {
		const a = "fts_match_word('apple', a)"
		const standard = "fts_match_word('apple', a with parser standard)"
		tk.MustQuery("select " + a + " from t_multi where " + standard + " and false").Check(testkit.Rows())
		tk.MustQuery("select " + standard + " from t_multi where " + a + " and false").Check(testkit.Rows())
		tk.MustContainErrMsg("select fts_match_word('apple', a with parser ngram) from t_multi where "+a+" and false",
			"matching 'FTS_MATCH_WORD()' in WHERE")
		const b = "fts_match_word('berry', b)"
		const subquery = "(select max(x.id) from t_multi x where x.d=t_multi.d)"
		for _, query := range []string{
			"select id from t_multi where not not " + a,
			"select id from t_multi where not (not " + a + " and not " + b + ")",
			"select id from t_multi where not (" + b + " and not " + a + ")",
			"select id from t_multi where not (not " + a + " or d='tenant')",
			"select id from t_multi where not (not " + a + " or id=1)",
			"select id from t_multi where " + a + " or not (" + b + " or d!='tenant')",
			"select id from t_multi where " + a + " or not (not " + b + " or d!='tenant')",
			"select " + a + " as s from t_multi where not not " + a + " order by s desc limit 1",
			"select id, fts_score(), " + subquery + " from t_multi where " + a,
			"select id, " + subquery + ", fts_score() from t_multi where " + a,
			"select distinct id, fts_score() as s from t_multi where " + a + " order by fts_score() desc",
			"select id, fts_score() as s from t_multi where " + a + " having id>0 order by fts_score() desc",
			"select id from t_multi where " + a + " having id>0 order by fts_score() desc",
			"select id, fts_score() from t_multi where " + a + " order by 2, fts_score()",
			"select fts_score(), (select fts_score() from t_multi where " + b + " limit 1), fts_score() from t_multi where " + a,
		} {
			tk.MustQuery("explain " + query)
		}
		for _, order := range []string{"fts_score(), 2", "2, fts_score()"} {
			tk.MustContainErrMsg("explain select id from t_multi where "+a+" order by "+order, "Unknown column '2'")
		}
		// A group has no single document score. DISTINCT on projected scores is different.
		for _, query := range []string{
			"select count(*), fts_score() from t_multi where " + a,
			"select d from t_multi where " + a + " group by d order by fts_score()",
		} {
			tk.MustContainErrMsg("explain "+query, "FTS_SCORE()")
		}
	})
	t.Run("boolean matches and total score", func(t *testing.T) {
		const (
			a      = "fts_match_word('apple', a with parser standard)"
			b      = "fts_match_word('berry', b with parser ngram)"
			c      = "fts_match_word('citrus', a)"
			d      = "fts_match_word('date', b)"
			both   = a + " and " + b
			either = a + " or " + b
		)
		// A nullable inequality can stay residual in a conjunction, but not inside an OR.
		tk.MustContainErrMsg("explain select id, fts_score() from t_multi where "+a+" and not ("+b+" and d='tenant')", "nullable")
		tk.MustContainErrMsg("explain select id from t_multi where "+a+" or d not in ('other', 'tenant')", "nullable")
		// A second NOT cannot turn UNKNOWN on a missing exact field into a match.
		tk.MustContainErrMsg("explain select id from t_multi where "+a+" or not not ("+b+" or d!='tenant')", "nullable")
		abbreviate := strings.NewReplacer(
			"apple IN test.t_multi.a", "A",
			"berry IN test.t_multi.b", "B",
			"citrus IN test.t_multi.a", "C",
			"date IN test.t_multi.b", "D",
			"filter(tenant IN test.t_multi.d)", "T",
		)
		for _, tc := range []struct{ predicate, tree string }{
			{a, "A"},
			{both, "(A AND B)"},
			{either, "(A OR B)"},
			{a + " and not " + b, "(A AND NOT(B))"},
			{a + " and (" + b + " or " + c + ")", "(A AND (B OR C))"},
			{"(" + both + ") or " + c, "((A AND B) OR C)"},
			{"(" + either + ") and (" + c + " or " + d + ")", "((A OR B) AND (C OR D))"},
			{a + " and (" + b + " or not " + c + ")", "(A AND (B OR NOT(C)))"},
			{"(" + both + ") or (" + c + " and not " + d + ")", "((A AND B) OR (C AND NOT(D)))"},
			{a + " and " + a, "A"},
			{a + " or " + a, "A"},
			{a + " or " + a + " or " + b, "(A OR B)"},
			{"(" + a + " and " + a + ") or " + b, "(A OR B)"},
			{a + " and (" + b + " or " + b + ")", "(A AND B)"},
			{a + " and not (" + b + " and " + c + ")", "(A AND (NOT(B) OR NOT(C)))"},
			{a + " and not (" + b + " or " + c + ")", "(A AND (NOT(B) AND NOT(C)))"},
			{a + " and not (" + b + " and not " + c + ")", "(A AND (NOT(B) OR C))"},
			{a + " and (not " + b + " or " + c + ")", "(A AND (NOT(B) OR C))"},
			{a + " and " + a + " and d = 'tenant' and d = 'tenant'", "(A AND T)"},
			{"d = 'tenant' and " + both, "(T AND (A AND B))"},
			{"(" + either + ") and d = 'tenant'", "((A OR B) AND T)"},
			{a + " or d = 'tenant'", "(A OR T)"},
			{"d = 'tenant' or " + a, "(T OR A)"},
			{a + " and (" + b + " or d = 'tenant')", "(A AND (B OR T))"},
			{"(" + a + " or d = 'tenant') and " + b, "((A OR T) AND B)"},
			{a + " or (d = 'tenant' and not " + b + ")", "(A OR (T AND NOT(B)))"},
			{a + " or not " + b, "(A OR NOT(B))"},
			{a + " or not (d != 'tenant')", "(A OR T)"},
			{a + " or not (" + b + " or d != 'tenant')", "(A OR (NOT(B) AND T))"},
			{a + " or not (not " + b + " or d != 'tenant')", "(A OR (B AND T))"},
			{a + " or (not (" + b + " and not " + c + ") and not (d != 'tenant'))", "(A OR ((NOT(B) OR C) AND T))"},
			{"not " + a + " and d = 'tenant'", "(NOT(A) AND T)"},
			{"not " + a + " or d = 'tenant'", "(NOT(A) OR T)"},
			{"(" + a + " or not " + b + ") and (" + c + " or not " + d + ")", "((A OR NOT(B)) AND (C OR NOT(D)))"},
		} {
			t.Run(tc.predicate, func(t *testing.T) {
				plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(
					"explain format='brief' select id, fts_score() as score from t_multi where "+tc.predicate+" order by score desc limit 10",
				).Rows()), "\n")
				require.Contains(t, abbreviate.Replace(plan), "ftsIndex:top10 "+tc.tree+"->_FTS_SCORE")
			})
		}
		// Even a single remaining match needs the range or residual check before LIMIT.
		for _, tc := range []struct{ predicate, restriction string }{
			{a + " and " + a + " and id > 3", "range:(3,+inf]"},
			{a + " and a = 'apple'", `eq(test.t_multi.a, "apple")`},
		} {
			plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(
				"explain format='brief' select id from t_multi where "+tc.predicate+" order by fts_score() desc limit 10",
			).Rows()), "\n")
			require.Contains(t, plan, tc.restriction)
			require.Contains(t, abbreviate.Replace(plan), "ftsIndex:A->_FTS_SCORE")
		}
		for _, tc := range []struct {
			query    string
			pushTopK bool
		}{
			{both + " order by fts_score() desc limit 7 offset 3", true},
			{both + " and d = 'tenant' order by fts_score() desc limit 10", true},
			{both + " and d not in ('other', 'tenant') order by fts_score() desc limit 10", false},
			{a + " and not (" + b + " or d='tenant') order by fts_score() desc limit 10", false},
			{both + " and id > 5 order by fts_score() desc limit 10", false},
			{"(" + a + " or d = 'tenant') and id > 3 order by fts_score() desc limit 10", false},
			{both + " and length(c) > 5 order by fts_score() desc limit 10", false},
			{"(" + either + ") and length(c) > 5 order by fts_score() desc limit 10", false},
			{both + " and b like 'abcd%wxyz' order by fts_score() desc limit 10", false},
			{both + " order by fts_score() asc limit 10", false},
			{both + " order by fts_score() desc, id limit 10", false},
			{either + " order by fts_score() desc", false},
		} {
			plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(
				"explain format='brief' select id from t_multi where "+tc.query,
			).Rows()), "\n")
			require.Contains(t, plan, "->_FTS_SCORE", tc.query)
			if tc.pushTopK {
				require.Contains(t, plan, "ftsIndex:top10 ", tc.query)
			} else {
				require.NotContains(t, plan, "ftsIndex:top", tc.query)
			}
			explain := tk.Session().GetSessionVars().StmtCtx.GetPlan().(*core.Explain)
			require.Equal(t, 1, explain.TargetPlan.Schema().Len(), tc.query)
		}
		tk.MustContainErrMsg("explain select "+a+", "+b+" from t_multi where "+either, "must match the one in WHERE")
		tk.MustContainErrMsg("explain select id from t_multi where "+either+" order by "+a+" + "+b+" desc limit 10", "FTS_MATCH_WORD()")
		for _, predicate := range []string{both, either, a + " and not " + b, a + " or d = 'tenant'"} {
			tk.MustContainErrMsg("explain select "+a+" from t_multi where "+predicate, "must match the one in WHERE")
			tk.MustContainErrMsg("explain select id from t_multi where "+predicate+" order by "+a+" desc limit 1", "must match the one in WHERE")
		}
		for _, predicate := range []string{
			"not " + a + " and not " + b,
			"not " + a + " or not " + b,
			"not (" + a + " or " + b + ")",
			"not " + a + " and length(c) > 5",
		} {
			tk.MustContainErrMsg("explain select fts_score() from t_multi where "+predicate, "pure-negative")
		}
		for _, sql := range []string{
			"select fts_score() from t_multi",
			"select id from t_multi order by fts_score() desc limit 1",
			"select fts_score() from (select id from t_multi where " + a + ") x",
			"select fts_score(), (select fts_score()) from t_multi where " + a,
			"select id from t_multi where " + a + " and fts_score() > 1",
		} {
			tk.MustContainErrMsg("explain "+sql, "FTS_SCORE()")
		}
		tk.MustContainErrMsg("explain select fts_score(1) from t_multi where "+a, "Incorrect parameter count")
		inner := "(select id, b, fts_score() as score from t_multi where " + a + ") x"
		tk.MustContainErrMsg("explain select score from "+inner+" where "+b, "different query blocks")
		tk.MustQuery("explain select score from " + inner + " where id > 1")
		// The outer copy of the same legacy term may be removed by ordinary SQL deduplication.
		legacy := "(select a, " + a + " as score from t_multi where " + a + ") x"
		tk.MustQuery("explain select score from " + legacy + " where " + a)
		tk.MustContainErrMsg("explain select score from "+legacy+" where "+c, "must match the one in WHERE")
		for _, predicate := range []string{a, both} {
			tk.MustQuery("select fts_score() from t_multi where " + predicate + " and false").Check(testkit.Rows())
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
		{"select * from t1 where fts_match_word('hello', title)=1", "matching current TiFlash full-text index path"},
		{"select * from t1 where fts_match_word('hello', title) and fts_match_word('world', body)", "does not cover column"},
		{"select fts_score() from t1 where fts_match_word('hello', title) or fts_match_word('world', body)", "does not cover column"},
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
	tk.MustExec(`create table t_int(id bigint primary key clustered, body text, tag bigint, active int not null,
		fulltext key ft_text(body with (standard)),
		fulltext key ft_cover(body with (standard), id with (exact), tag with (exact), active with (exact)))`)
	tk.MustExec(`create table t_common(k1 bigint not null, k2 bigint not null, body text, tag bigint,
		primary key(k1,k2) clustered,
		fulltext key ft_text(body with (standard)),
		fulltext key ft_cover(body with (standard), k1 with (exact), k2 with (exact), tag with (exact)))`)
	dom := domain.GetDomain(tk.Session())
	testkit.SetTiFlashReplica(t, dom, "test", "t_int")
	testkit.SetTiFlashReplica(t, dom, "test", "t_common")
	t.Run("mixed matches require one covering index", func(t *testing.T) {
		const a = "fts_match_word('apple', body)"
		// ft_text covers the match alone. Only ft_cover can evaluate the entire OR.
		for _, fields := range []string{"id", "count(*)", "fts_score()"} {
			sql := "explain format='brief' select " + fields + " from t_int where " + a + " or tag=17"
			plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(sql).Rows()), "\n")
			require.Contains(t, plan, "index:ft_cover", sql)
			require.Contains(t, plan, "ftsIndex:(apple IN test.t_int.body OR filter(17 IN test.t_int.tag))", sql)
			require.Equal(t, fields == "fts_score()", strings.Contains(plan, "->_FTS_SCORE"), sql)
		}
		tk.MustContainErrMsg("explain select id from t_int force index(ft_text) where "+a+" or tag=17", "matching current TiFlash full-text index path")
		tk.MustContainErrMsg("explain select id from t_int where "+a+" or tag>16", "matching current TiFlash full-text index path")
	})
	t.Run("NOT pushdown over a non-null exact filter", func(t *testing.T) {
		const a = "fts_match_word('apple', body)"
		const b = "fts_match_word('berry', body)"
		for _, tc := range []struct{ predicate, tree string }{
			{"not (" + b + " and active=0)", "(NOT(B) OR NOT(T))"},
			{"not " + b + " or active<>0", "(NOT(B) OR NOT(T))"},
			{"not (" + b + " or active=0)", "(NOT(B) AND NOT(T))"},
		} {
			sql := "explain format='brief' select id from t_int where " + a + " and (" + tc.predicate + ") order by fts_score() desc limit 2"
			plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(sql).Rows()), "\n")
			abbreviate := strings.NewReplacer("apple IN test.t_int.body", "A", "berry IN test.t_int.body", "B", "filter(0 IN test.t_int.active)", "T")
			require.Contains(t, abbreviate.Replace(plan), "ftsIndex:top2 (A AND "+tc.tree+")->_FTS_SCORE", sql)
		}
	})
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
