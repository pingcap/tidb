// Copyright 2025 PingCAP, Inc.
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

package rule

import (
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestRollupTrimProjectionPreservesOutputColumnIdentity(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1(product varchar(32), country_id integer not null, year integer, profit integer)")
	tk.MustExec("insert into t1 values ('A',1,2000,10),('A',1,2001,20),('B',2,2000,NULL)")
	tk.MustExec("create table tr(a date)")
	tk.MustExec("insert into tr values ('2024-09-15')")

	cases := []struct {
		name       string
		sql        string
		projection string
		rows       []string
	}{
		{
			name:       "sum",
			sql:        "SELECT product, country_id, year, SUM(profit) FROM t1 GROUP BY product, country_id, year WITH ROLLUP",
			projection: "Column#6->Column#11, Column#7->Column#12, Column#8->Column#13, Column#10->Column#14",
			rows:       []string{"<nil> <nil> <nil> 30", "A 1 2000 10", "A 1 2001 20", "A 1 <nil> 30", "A <nil> <nil> 30", "B 2 2000 <nil>", "B 2 <nil> <nil>", "B <nil> <nil> <nil>"},
		},
		{
			name:       "correlated_date_without_table",
			sql:        "SELECT (SELECT 100.00 FROM (SELECT '2024-09-15' AS DATE) newTb WHERE T0.DATE = DATE_ADD(newTb.DATE, INTERVAL 1 MONTH)) AS 'PROFIT' FROM (SELECT '2024-09-15' AS DATE) T0 GROUP BY T0.DATE WITH ROLLUP",
			projection: "Column#6->Column#7",
			rows:       []string{"<nil>", "<nil>"},
		},
		{
			name:       "correlated_date_with_table",
			sql:        "SELECT (SELECT 100.00 FROM (SELECT '2024-09-15' AS DATE) newTb WHERE T0.DATE = DATE_ADD(newTb.DATE, INTERVAL 0 MONTH)) AS 'PROFIT' FROM (select tr.a as DATE from tr) T0 GROUP BY T0.DATE WITH ROLLUP",
			projection: "Column#7->Column#8",
			rows:       []string{"100.00", "100.00"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// The trim projection owns fresh output IDs. Projection elimination
			// must not replace them using the cloned source column's cached hash.
			plan := tk.MustQuery("EXPLAIN FORMAT='brief' " + tc.sql).Rows()
			require.Equal(t, "Projection", plan[0][0])
			require.Equal(t, tc.projection, plan[0][4])
			tk.MustQuery(tc.sql).Sort().Check(testkit.Rows(tc.rows...))
		})
	}
}
