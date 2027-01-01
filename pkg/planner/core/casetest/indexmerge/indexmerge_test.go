// Copyright 2019 PingCAP, Inc.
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

package indexmerge

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/planner/util/coretestsdk"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/hint"
	"github.com/stretchr/testify/require"
)

func getIndexMergePathDigest(ctx expression.EvalContext, paths []*util.AccessPath, startIndex int) string {
	if len(paths) == startIndex {
		return "[]"
	}
	resultStrs := make([]string, 0, len(paths)-startIndex)
	for _, path := range paths[startIndex:] {
		partialPathsStrs := make([]string, 0, len(path.PartialIndexPaths))
		for _, partial := range path.PartialAlternativeIndexPaths {
			// for every ONE index partial alternatives, output a set.
			oneAlternativeStrs := make([]string, 0, len(partial))
			for _, oneAlternative := range partial {
				if len(oneAlternative) == 1 {
					oneAlternativeStrs = append(oneAlternativeStrs, oneAlternative[0].Index.Name.L)
					continue
				}
				pathStrs := make([]string, 0, len(oneAlternative))
				for _, singlePath := range oneAlternative {
					pathStrs = append(pathStrs, singlePath.Index.Name.L)
				}
				oneAlternativeStrs = append(oneAlternativeStrs, "{"+strings.Join(pathStrs, ",")+"}")
			}
			partialPathsStrs = append(partialPathsStrs, "{"+strings.Join(oneAlternativeStrs, ",")+"}")
		}

		filterStrs := make([]string, 0, len(path.TableFilters))
		for _, filter := range path.TableFilters {
			filterStrs = append(filterStrs, filter.StringWithCtx(ctx, errors.RedactLogDisable))
		}
		resultStrs = append(resultStrs, "{Idxs:["+
			strings.Join(partialPathsStrs, ",")+
			"],TbFilters:["+
			strings.Join(filterStrs, ",")+
			"]}")
	}
	return "[" + strings.Join(resultStrs, ",") + "]"
}

func TestIndexMergePathGeneration(t *testing.T) {
	var input, output []string
	GetIndexMergeSuiteData().LoadTestCases(t, &input, &output)
	ctx := context.TODO()
	sctx := coretestsdk.MockContext()
	defer func() {
		domain.GetDomain(sctx).StatsHandle().Close()
	}()
	is := infoschema.MockInfoSchema([]*model.TableInfo{coretestsdk.MockSignedTable(), coretestsdk.MockView()})

	parser := parser.New()

	for i, tc := range input {
		stmt, err := parser.ParseOneStmt(tc, "", "")
		require.NoErrorf(t, err, "case:%v sql:%s", i, tc)
		nodeW := resolve.NewNodeW(stmt)
		err = plannercore.Preprocess(context.Background(), sctx, nodeW, plannercore.WithPreprocessorReturn(&plannercore.PreprocessorReturn{InfoSchema: is}))
		require.NoError(t, err)
		sctx := coretestsdk.MockContext()
		builder, _ := plannercore.NewPlanBuilder().Init(sctx, is, hint.NewQBHintHandler(nil))
		p, err := builder.Build(ctx, nodeW)
		if err != nil {
			testdata.OnRecord(func() {
				output[i] = err.Error()
			})
			require.Equal(t, output[i], err.Error(), "case:%v sql:%s", i, tc)
			continue
		}
		require.NoError(t, err)
		p, err = plannercore.LogicalOptimizeTest(ctx, builder.GetOptFlag(), p.(base.LogicalPlan))
		require.NoError(t, err)
		lp := p.(base.LogicalPlan)
		var ds *logicalop.DataSource
		for ds == nil {
			switch v := lp.(type) {
			case *logicalop.DataSource:
				ds = v
			default:
				lp = lp.Children()[0]
			}
		}
		ds.SCtx().GetSessionVars().SetEnableIndexMerge(true)
		idxMergeStartIndex := len(ds.PossibleAccessPaths)
		_, _, err = lp.RecursiveDeriveStats(nil)
		require.NoError(t, err)
		result := getIndexMergePathDigest(sctx.GetExprCtx().GetEvalCtx(), ds.PossibleAccessPaths, idxMergeStartIndex)
		testdata.OnRecord(func() {
			output[i] = result
		})
		require.Equalf(t, output[i], result, "case:%v sql:%s", i, tc)
		domain.GetDomain(sctx).StatsHandle().Close()
	}
}

func TestOrderedIndexMergeLimitCost(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("create table t (id int primary key, a int, b int, k int, r int, key ia(a, k), key ib(b, k), key ik(k))")
		values := make([]string, 0, 256)
		for i := range 256 {
			values = append(values, fmt.Sprintf("(%d,%d,%d,%d,%d)", i, i%10, i%11, i, i%2))
		}
		tk.MustExec("insert into t values " + strings.Join(values, ","))
		tk.MustExec("analyze table t")
		// The old estimate favors an ordered union even though its k < 255 branch
		// must be exhausted before the first lookup. Let both paths compete.
		tk.MustExec("set tidb_opt_fix_control='52869:ON'")
		tk.MustHavePlan("select * from t where (k<255 or (b=2 and k>=255)) and r=1 order by k desc, id desc limit 1", "IndexLookUp")

		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/planner/core/forceIndexMergeKeepOrder", "return(true)")

		parseFloat := func(value any) float64 {
			n, err := strconv.ParseFloat(value.(string), 64)
			require.NoError(t, err)
			return n
		}
		for _, version := range []int{1, 2} {
			tk.MustExec(fmt.Sprintf("set tidb_cost_model_version=%d", version))
			for _, direction := range []string{"asc", "desc"} {
				t.Run(fmt.Sprintf("v%d/%s", version, direction), func(t *testing.T) {
					query := "select /*+ use_index_merge(t, ia, ib) */ * from t where (a=1 or b=1) and r=1 order by k " + direction
					full := tk.MustQuery("explain format=verbose " + query).Rows()
					limited := tk.MustQuery("explain format=verbose " + query + " limit 1").Rows()
					t.Logf("without LIMIT: %v\nwith LIMIT: %v", full, limited)
					require.Contains(t, limited[0][0], "Limit")
					require.Contains(t, limited[1][0], "IndexMerge")
					require.Contains(t, limited[1][5], "type: union")
					require.NotContains(t, limited[1][5], "limit embedded")
					for i := 1; i <= 2; i++ {
						require.Contains(t, full[i][0], "IndexRangeScan")
						require.Contains(t, limited[i+1][0], "IndexRangeScan")
						require.Contains(t, limited[i+1][5], "keep order:true")
						// Residual r=1 prevents an embedded limit. The blocking ordered union
						// must read every index candidate even though only one row is returned.
						require.Equal(t, full[i][1], limited[i+1][1], "LIMIT must not discount blocking index candidates")
						require.Equal(t, full[i][2], limited[i+1][2], "LIMIT must not discount blocking index scan cost")
					}
					require.Less(t, parseFloat(limited[len(limited)-1][1]), parseFloat(full[len(full)-1][1]),
						"table lookups can still stop after residual filters pass")

					// An ordered single-index lookup streams its candidates and can stop early.
					lookupQuery := "select * from t use index(ik) where (a=1 or b=1) and r=1 order by k " + direction
					lookupFull := tk.MustQuery("explain format=verbose " + lookupQuery).Rows()
					lookupLimited := tk.MustQuery("explain format=verbose " + lookupQuery + " limit 1").Rows()
					require.Contains(t, lookupLimited[1][0], "IndexLookUp")
					require.Contains(t, lookupLimited[2][0], "IndexFullScan")
					require.Contains(t, lookupLimited[2][5], "keep order:true")
					require.Less(t, parseFloat(lookupLimited[2][1]), parseFloat(lookupFull[1][1]))
					require.Less(t, parseFloat(lookupLimited[0][2]), parseFloat(lookupFull[0][2]))
					tk.MustQuery(query + " limit 1").Check(tk.MustQuery(lookupQuery + " limit 1").Rows())

					// Without the residual filter, an embedded limit can bound index candidates.
					embeddedQuery := strings.Replace(query, " and r=1", "", 1)
					embedded := tk.MustQuery("explain format=verbose " + embeddedQuery + " limit 1").Rows()
					require.Contains(t, embedded[0][0], "IndexMerge")
					require.Contains(t, embedded[0][5], "limit embedded(offset:0, count:1)")
					require.Less(t, parseFloat(embedded[0][2]), parseFloat(limited[0][2]))
				})
			}
		}

		// Unordered union can stream candidates even with residual table filters.
		testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/planner/core/forceIndexMergeKeepOrder")
		scanRows := func(query string) float64 {
			var rows float64
			var scans int
			for _, row := range tk.MustQuery("explain format=verbose " + query).Rows() {
				if strings.Contains(row[0].(string), "IndexRangeScan") {
					require.Contains(t, row[5], "keep order:false")
					rows += parseFloat(row[1])
					scans++
				}
			}
			require.Equal(t, 2, scans)
			return rows
		}
		unordered := "select /*+ use_index_merge(t, ia, ib) */ * from t where (a=1 or b=1) and r=1"
		require.Less(t, scanRows(unordered+" limit 1"), scanRows(unordered))
	})
}

// TestIndexMergeRowCountBoundedByPartialPaths checks that the row estimate of a union IndexMerge is
// never larger than the sum of its partial paths.
//
// For `a = 0 AND (b = 1 OR c = 2)` with indexes (a, b) and (a, c), both partial paths are point
// lookups, but their access conditions form the DNF `(a = 0 AND b = 1) OR (a = 0 AND c = 2)`.
// Selectivity() estimates such a DNF from the point of view of a single index: on index (a, b), the
// second item can only use the prefix `a = 0`, so the union of the DNF ranges is almost the whole
// prefix, and the rest of the item is discounted by a default factor. The estimate is then far more
// than the two rows the IndexMerge really reads, and IndexMerge loses to a table full scan.
func TestIndexMergeRowCountBoundedByPartialPaths(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("create table t (id int primary key, a int, b int, c int, pad varchar(255), key ab(a, b), key ac(a, c))")
		values := make([]string, 0, 2000)
		for i := range 2000 {
			a := 0
			if i%10 == 0 {
				a = 1
			}
			values = append(values, fmt.Sprintf("(%d,%d,%d,%d,'%s')", i, a, i, i, strings.Repeat("x", 200)))
		}
		tk.MustExec("insert into t values " + strings.Join(values, ","))
		tk.MustExec("analyze table t")

		// Each branch matches a single row out of the 1800 rows with a = 0, so the rows to look up
		// can't be more than what the two partial paths read in total. The hint keeps IndexMerge in
		// the plan even when its row count is overestimated.
		where := " from t where a = 0 and (b = 1 or c = 2)"
		hinted := "explain format = 'brief' select /*+ use_index_merge(t, ab, ac) */ *" + where
		var partialRows, tableRows float64
		for _, row := range tk.MustQuery(hinted).Rows() {
			n, err := strconv.ParseFloat(row[1].(string), 64)
			require.NoError(t, err)
			switch {
			case strings.Contains(row[0].(string), "IndexRangeScan"):
				partialRows += n
			case strings.Contains(row[0].(string), "TableRowIDScan"):
				tableRows = n
			}
		}
		require.Positive(t, tableRows)
		require.LessOrEqual(t, tableRows, partialRows+0.01)

		// With the right row count, IndexMerge is chosen without the hint.
		tk.MustHavePlan("select *"+where, "IndexMerge")
	})
}

// TestIndexMergeORBranchWithoutOwnCondition checks that no union IndexMerge is built when one of its
// partial paths could only use the conditions outside the OR list.
//
// For `tenant = 0 AND tp IN (1, 2) AND (a = 1 OR c LIKE '%x%' AND tp IN (1, 2))`, the second branch has
// no condition of its own that an index can use for a range: its partial path on (tenant, lbl, tp) would
// read every row of the tenant, exactly what a single scan of that index with `tenant = 0` reads. The
// union cannot be better than that scan, but its row estimate may still make it look cheaper.
func TestIndexMergeORBranchWithoutOwnCondition(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("create table t (id int primary key, tenant int, a int, lbl int, tp int, c varchar(20), pad varchar(255)," +
			" key ta(tenant, a), key tlt(tenant, lbl, tp))")
		values := make([]string, 0, 2000)
		for i := range 2000 {
			values = append(values, fmt.Sprintf("(%d,%d,%d,%d,%d,'c%d','%s')", i, i%4, i, i, i%5, i, strings.Repeat("x", 200)))
		}
		tk.MustExec("insert into t values " + strings.Join(values, ","))
		tk.MustExec("analyze table t")

		// The access paths left after pruning are reported as warnings of EXPLAIN FORMAT = 'verbose'.
		hasIndexMergePath := func(hint, where string) bool {
			tk.MustQuery("explain format = 'verbose' select " + hint + " * from t where " + where)
			for _, row := range tk.MustQuery("show warnings").Rows() {
				if strings.Contains(row[2].(string), "IndexMerge{") {
					return true
				}
			}
			return false
		}
		const noHint = ""
		useless := "tenant = 0 and tp in (1, 2) and (a = 1 or c like '%x%' and tp in (1, 2))"
		require.False(t, hasIndexMergePath(noHint, useless))
		// The same list written in another order is the same condition.
		require.False(t, hasIndexMergePath(noHint, "tenant = 0 and tp in (1, 2) and (a = 1 or c like '%x%' and tp in (2, 1))"))
		// An IndexMerge hint still gets the path.
		tk.MustHavePlan("select /*+ use_index_merge(t, ta, tlt) */ * from t where "+useless, "IndexMerge")
		tk.MustQuery("show warnings").Check(testkit.Rows())

		// The branch narrows the index filter, so its partial path fetches fewer rows than the single scan.
		require.True(t, hasIndexMergePath(noHint, "tenant = 0 and tp in (1, 2) and (a = 1 or c like '%x%' and tp = 1)"))
		// The branch has its own range.
		require.True(t, hasIndexMergePath(noHint, "tenant = 0 and tp in (1, 2) and (a = 1 or lbl = 7)"))
		// The results are the same with and without the IndexMerge.
		for _, where := range []string{useless, "tenant = 0 and tp in (1, 2) and (a = 1 or c like '%1%' and tp in (1, 2))"} {
			tk.MustQuery("select /*+ use_index_merge(t, ta, tlt) */ id from t where " + where + " order by id").
				Check(tk.MustQuery("select /*+ no_index_merge() */ id from t where " + where + " order by id").Rows())
		}
	})
}

// TestIndexMergeRowCountWithLargeTableStats is the case of #75052 at its original scale: 200000
// rows, 90% of them with is_deleted = 0, and each partial path of the query is a point lookup.
//
// The table is empty. Its statistics, kept in testdata/stats.zip (issue75052.json), are the ones
// ANALYZE collected on a table filled with the data of the issue, so the optimizer estimates as it
// did for the issue: before the fix, the union IndexMerge was estimated to read 144000 rows, 0.8 of
// the 180000 rows with is_deleted = 0, and lost to a table full scan of the 200000 rows.
func TestIndexMergeRowCountWithLargeTableStats(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("create table orders (" +
			"id bigint primary key, is_deleted tinyint not null, buyer_id bigint not null, seller_id bigint not null," +
			"pad varchar(256) not null, index idx_del_buyer(is_deleted, buyer_id)," +
			"index idx_del_seller(is_deleted, seller_id))")
		require.NoError(t, testkit.LoadTableStats("issue75052.json", dom))

		// Chosen without the hint: a table full scan of the 200000 rows before the fix.
		query := "explain format = 'brief' select * from orders" +
			" where is_deleted = 0 and (buyer_id = 1001 or seller_id = 1001002)"
		rows := tk.MustQuery(query).Rows()
		require.Contains(t, rows[0][0], "IndexMerge")
		require.Contains(t, rows[0][4], "type: union")

		var partialRows, tableRows float64
		for _, row := range rows {
			n, err := strconv.ParseFloat(row[1].(string), 64)
			require.NoError(t, err)
			switch {
			case strings.Contains(row[0].(string), "IndexRangeScan"):
				partialRows += n
			case strings.Contains(row[0].(string), "TableRowIDScan"):
				tableRows = n
			}
		}
		// Each partial path reads a single row.
		require.InDelta(t, 2.02, partialRows, 0.01)
		// 144000 before the fix.
		require.InDelta(t, partialRows, tableRows, 0.01)
	})
}
