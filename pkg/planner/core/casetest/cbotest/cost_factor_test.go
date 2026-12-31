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

package cbotest

import (
	"strconv"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

// TestLimitCostFactorAtRootLimit checks that tidb_opt_limit_cost_factor applies to a Limit
// that is not sunk into an IndexLookUp/IndexMerge reader, and that it applies exactly once:
// at the root Limit, not again at the copy pushed down into the cop task.
func TestLimitCostFactorAtRootLimit(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b int, c int, primary key (a), key(b))")
	tk.MustExec("insert into t values (1,1,1),(2,2,2),(3,3,3),(4,4,4),(5,5,5)")
	tk.MustExec("analyze table t")

	// A covering index read keeps a root Limit above an IndexReader that holds the pushed-down
	// cop Limit, so the Limit is not sunk into a reader.
	const query = "explain format=verbose select b from t use index(b) where b > 3 limit 1"
	rootCost := func(factor string) float64 {
		tk.MustExec("set @@session.tidb_opt_limit_cost_factor=" + factor)
		rows := tk.MustQuery(query).Rows()
		require.True(t, strings.HasPrefix(rows[0][0].(string), "Limit"), "plan: %v", rows)
		require.Equal(t, "root", rows[0][3])
		copLimits := 0
		for _, row := range rows[1:] {
			if strings.Contains(row[0].(string), "Limit") && strings.HasPrefix(row[3].(string), "cop") {
				copLimits++
			}
		}
		require.Equal(t, 1, copLimits, "expected one pushed-down cop Limit: %v", rows)
		cost, err := strconv.ParseFloat(rows[0][2].(string), 64)
		require.NoError(t, err)
		return cost
	}

	// estCost is printed with two decimals, so compare with a tolerance that still tells a
	// single application (10x) from a double one (100x).
	base := rootCost("1")
	require.InEpsilon(t, base*10, rootCost("10"), 0.01)
	require.InEpsilon(t, base*0.1, rootCost("0.1"), 0.01)

	// A Limit sunk into a union IndexMerge reader is adjusted exactly once as well. The reader
	// applies the factor to its pushed Limit, so the Limits it leaves on the partial and table
	// plans must not apply it again.
	tk.MustExec("create table tm(a int, b int, c int, d int, primary key (a), key(b), key(c))")
	tk.MustExec("insert into tm values (1,1,1,1),(2,2,2,2),(3,3,3,3),(4,4,4,4),(5,5,5,5)")
	tk.MustExec("analyze table tm")
	const mergeQuery = "explain format=verbose select /*+ use_index_merge(tm, b, c) */ * from tm where b = 1 or c = 2 limit 1"
	readerCost := func(factor string) float64 {
		tk.MustExec("set @@session.tidb_opt_limit_cost_factor=" + factor)
		rows := tk.MustQuery(mergeQuery).Rows()
		require.True(t, strings.HasPrefix(rows[0][0].(string), "IndexMerge"), "plan: %v", rows)
		require.Contains(t, rows[0][5].(string), "limit embedded", "plan: %v", rows)
		limits := 0
		for _, row := range rows[1:] {
			if strings.Contains(row[0].(string), "Limit") {
				limits++
			}
		}
		require.Positive(t, limits, "expected Limits below the reader: %v", rows)
		cost, err := strconv.ParseFloat(rows[0][2].(string), 64)
		require.NoError(t, err)
		return cost
	}

	base = readerCost("1")
	require.InEpsilon(t, base*10, readerCost("10"), 0.01)
	require.InEpsilon(t, base*0.1, readerCost("0.1"), 0.01)
}

// TestTopNCostFactorAppliedOnce checks that tidb_opt_topn_cost_factor applies exactly once per
// query TopN: at the root TopN, not again at the copy pushed down into the cop task. A TopN
// derived from a window function has no root TopN, so its pushed-down copy keeps the factor.
func TestTopNCostFactorAppliedOnce(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b int, c int, primary key (a), key(b))")
	tk.MustExec("insert into t values (1,1,1),(2,2,2),(3,3,3),(4,4,4),(5,5,5)")
	tk.MustExec("analyze table t")
	tk.MustExec("set @@session.tidb_opt_derive_topn=1")

	// costs returns the estCost of the root TopN (or -1 if none) and of the cop TopN.
	costs := func(query, factor string) (root, cop float64) {
		tk.MustExec("set @@session.tidb_opt_topn_cost_factor=" + factor)
		rows := tk.MustQuery("explain format=verbose " + query).Rows()
		root, cop = -1, -1
		for _, row := range rows {
			if !strings.Contains(row[0].(string), "TopN") {
				continue
			}
			cost, err := strconv.ParseFloat(row[2].(string), 64)
			require.NoError(t, err)
			if row[3] == "root" {
				root = cost
			} else if strings.HasPrefix(row[3].(string), "cop") {
				cop = cost
			}
		}
		require.Positive(t, cop, "expected a pushed-down cop TopN: %v", rows)
		return root, cop
	}

	// estCost is printed with two decimals, so compare with a tolerance that still tells a
	// single application (10x) from a compounded one.
	for _, query := range []string{
		"select * from t ignore index(b) order by c limit 1",
		"select b from t use index(b) where b > 3 order by c limit 1",
	} {
		baseRoot, baseCop := costs(query, "1")
		require.Positive(t, baseRoot, "expected a root TopN for %s", query)
		root, cop := costs(query, "10")
		require.InEpsilon(t, baseRoot*10, root, 0.01, query)
		require.InEpsilon(t, baseCop, cop, 0.01, query)
		root, _ = costs(query, "0.1")
		require.InEpsilon(t, baseRoot*0.1, root, 0.01, query)
	}

	// The copy below an IndexMerge reader is costed with the task type of the reader. It is still
	// a copy of the root TopN above the reader.
	tk.MustExec("create table tm(a int, b int, c int, d int, primary key (a), key(b), key(c))")
	tk.MustExec("insert into tm values (1,1,1,1),(2,2,2,2),(3,3,3,3),(4,4,4,4),(5,5,5,5)")
	tk.MustExec("analyze table tm")
	const mergeQuery = "select /*+ use_index_merge(tm, b, c) */ * from tm where b = 1 or c = 2 order by d limit 1"
	tk.MustHavePlan(mergeQuery, "IndexMerge")
	mergeRoot, mergeCop := costs(mergeQuery, "1")
	require.Positive(t, mergeRoot, "expected a root TopN above the IndexMerge reader")
	root, cop := costs(mergeQuery, "10")
	require.InEpsilon(t, mergeRoot*10, root, 0.01)
	require.InEpsilon(t, mergeCop, cop, 0.01)

	const windowQuery = "select * from (select a, row_number() over (partition by a order by c) rn from t) x where rn <= 1"
	baseRoot, baseCop := costs(windowQuery, "1")
	require.Equal(t, float64(-1), baseRoot, "a derived TopN must not have a root TopN")
	_, cop = costs(windowQuery, "10")
	require.InEpsilon(t, baseCop*10, cop, 0.01)
}
