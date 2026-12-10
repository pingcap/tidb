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

package schema

import (
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

// TestUsingRedundantColumnCorrelatedSubquery covers subqueries whose only outer
// reference is the redundant (right-hand) column of a USING/NATURAL join. That
// column is not in the join's output schema, but it must still count as a
// correlated column; otherwise an IN subquery is rewritten to an uncorrelated
// inner join and aggregation that leaves the reference unbound and drops rows.
func TestUsingRedundantColumnCorrelatedSubquery(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists a, b, c, d")
		tk.MustExec("create table a (k int)")
		tk.MustExec("create table b (k int)")
		tk.MustExec("create table c (k int)")
		tk.MustExec("create table d (k int)")
		tk.MustExec("insert into a values (1), (2), (3)")
		tk.MustExec("insert into b values (1), (2)")
		tk.MustExec("insert into c values (1), (2)")

		rows12 := testkit.Rows("1", "2")
		for _, q := range []string{
			// The query from the review: NOT IN builds an apply/semi join first, then
			// the correlated IN only references the redundant USING column b.k.
			"select a.k from a join b using (k) where a.k not in (select k from d) and a.k in (select c.k from c where c.k = b.k) order by 1",
			"select a.k from a join b using (k) where a.k in (select c.k from c where c.k = b.k) order by 1",
			"select a.k from a join b using (k) where a.k in (select c.k from c where c.k = b.k) and a.k not in (select k from d) order by 1",
			"select a.k from a join b using (k) where a.k in (select c.k from c where c.k = b.k) and a.k in (select c.k from c where c.k = b.k + 0) order by 1",
			"select a.k from a natural join b where a.k not in (select k from d) and a.k in (select c.k from c where c.k = b.k) order by 1",
			"select a.k from a natural join (select k from b) b where a.k in (select c.k from c where c.k = b.k) order by 1",
			"select /*+ NO_DECORRELATE() */ a.k from a join b using (k) where a.k in (select c.k from c where c.k = b.k) order by 1",
			"select a.k from a join b using (k) where a.k in (select /*+ NO_DECORRELATE() */ c.k from c where c.k = b.k) order by 1",
			"select a.k from a join b using (k) where a.k in (select c.k from c where c.k = b.k limit 1) order by 1",
			"select a.k from a join b using (k) where exists (select 1 from c where c.k = b.k) order by 1",
			"select a.k from a join b using (k) where a.k = any (select c.k from c where c.k = b.k) order by 1",
			"select b.k from a right join b using (k) where b.k in (select c.k from c where c.k = a.k) order by 1",
		} {
			tk.MustQuery(q).Check(rows12)
		}
		tk.MustQuery("select a.k, b.k from a left join b using (k) where a.k not in (select k from d) and a.k in (select c.k from c where c.k = b.k) order by 1").
			Check(testkit.Rows("1 1", "2 2"))
		// A correlated predicate that never matches must not be ignored.
		tk.MustQuery("select a.k from a join b using (k) where a.k not in (select k from d) and a.k in (select c.k from c where c.k = b.k + 1)").Check(testkit.Rows())
		tk.MustQuery("select a.k from a natural join b where a.k in (select c.k from c where c.k = b.k + 1)").Check(testkit.Rows())
		// A correlated NOT IN on the redundant column.
		tk.MustQuery("select a.k from a join b using (k) where a.k not in (select c.k from c where c.k <> b.k) order by 1").Check(rows12)
		// The same reference through an ON join is unaffected.
		tk.MustQuery("select a.k from a join b on a.k = b.k where a.k not in (select k from d) and a.k in (select c.k from c where c.k = b.k) order by 1").Check(rows12)

		// The correlated IN must be decorrelated into a semi join whose condition
		// binds b.k, not into an uncorrelated join and aggregation that leaves
		// eq(c.k, b.k) as an unbound filter on c.
		for _, q := range []string{
			"select a.k from a join b using (k) where a.k in (select c.k from c where c.k = b.k)",
			"select a.k from a join b using (k) where a.k not in (select k from d) and a.k in (select c.k from c where c.k = b.k)",
		} {
			var planText strings.Builder
			for _, row := range tk.MustQuery("explain format = 'brief' " + q).Rows() {
				for _, col := range row {
					planText.WriteString(col.(string))
					planText.WriteString(" ")
				}
				planText.WriteString("\n")
			}
			require.Contains(t, planText.String(), "semi join", planText.String())
			require.Contains(t, planText.String(), "eq(test.b.k, test.c.k)", planText.String())
			require.NotContains(t, planText.String(), "eq(test.c.k, test.b.k)", planText.String())
		}

		// NO_DECORRELATE on a subquery whose only outer reference is the redundant
		// column must not warn that the subquery is uncorrelated.
		tk.MustQuery("select a.k from a join b using (k) where exists (select /*+ NO_DECORRELATE() */ 1 from c where c.k = b.k) order by 1").Check(rows12)
		tk.MustQuery("show warnings").Check(testkit.Rows())
		tk.MustQuery("select a.k from a join b using (k) where a.k in (select /*+ NO_DECORRELATE() */ c.k from c where c.k = b.k) order by 1").Check(rows12)
		tk.MustQuery("show warnings").Check(testkit.Rows())
	})
}
