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

package sortexec_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

// TestTopNOverSortedPrefix checks a TopN whose child returns the rows in the order of the leading
// sort items only: the TopN stops after the rows that tie with the last needed row.
func TestTopNOverSortedPrefix(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, a int, b int, c varchar(10) collate utf8mb4_general_ci, key ia(a), key ic(c))")
	tk.MustExec("create table u (id int primary key, t_id int, key(t_id))")
	var rows, urows []string
	for id := 1; id <= 3000; id++ {
		a := fmt.Sprintf("%d", id%37)
		if id%11 == 0 {
			a = "null"
		}
		c := string(rune('a' + id%7))
		if id%2 == 0 {
			c = strings.ToUpper(c)
		}
		rows = append(rows, fmt.Sprintf("(%d, %s, %d, '%s')", id, a, id*7919%1000, c))
		if id%3 != 0 {
			urows = append(urows, fmt.Sprintf("(%d, %d)", id, id))
		}
	}
	tk.MustExec("insert into t values " + strings.Join(rows, ","))
	tk.MustExec("insert into u values " + strings.Join(urows, ","))
	tk.MustExec("analyze table t all columns")
	tk.MustExec("analyze table u all columns")

	// %s is replaced with the hint that chooses the index, or with the hint that forbids it.
	queries := []string{
		"select %s id, a, b from t order by a, b, id limit 10",
		"select %s id, a, b from t order by a, b, id limit 1",
		"select %s id, a, b from t order by a, b, id limit 100 offset 150",
		"select %s id, a, b from t order by a, b, id limit 5000",
		"select %s id, a, b from t order by a desc, b desc, id desc limit 20",
		"select %s id, a, b from t order by a, b desc, id limit 120",
		"select %s id, a, b from t order by isnull(a), a, b, id limit 300",
		"select %s id, a, b from t order by isnull(a), a, b, id limit 100 offset 2700",
		"select %s id, a, b from t order by case when a is null then 1 else 0 end, a, b, id limit 90",
		"select %s id, a, b from t where b > 500 order by a, b, id limit 40",
		"select %s id, c, b from t order by c, b, id limit 500",
		"select %s t.id, t.a, t.b from t join u on u.t_id = t.id order by t.a, t.b, t.id limit 30",
		"select %s t.id, t.a, t.b from t join u on u.t_id = t.id order by isnull(t.a), t.a, t.b, t.id limit 30 offset 1800",
		"select %s id, a, b from t where id in (select t_id from u) order by a, b, id limit 75",
	}
	for _, query := range queries {
		hint := "/*+ use_index(t, ia), inl_join(u) */"
		if strings.Contains(query, "order by c,") {
			hint = "/*+ use_index(t, ic) */"
		}
		sorted := fmt.Sprintf(query, hint)
		expected := tk.MustQuery(fmt.Sprintf(query, "/*+ ignore_index(t, ia, ic), hash_join(t, u) */")).Rows()
		if !strings.Contains(query, "limit 5000") {
			plan := tk.MustQuery("explain format = 'brief' " + sorted).Rows()
			found := false
			for _, row := range plan {
				found = found || strings.Contains(row[4].(string), "sorted_prefix")
			}
			require.True(t, found, "%s\n%v", sorted, plan)
		}
		for range 3 {
			tk.MustQuery(sorted).Check(expected)
		}
	}

	// A hint for a hash join is followed when the order has the NULLs last, which a hash join does not keep.
	for _, hint := range []string{"hash_join(t, u)", "hash_join_build(u)", "hash_join_probe(u)", "hash_join_build(t)", "hash_join_probe(t)"} {
		for _, orderBy := range []string{"isnull(t.a), t.a, t.b, t.id", "t.a, t.b, t.id"} {
			hinted := fmt.Sprintf("select /*+ %s */ t.id, t.a, t.b from t join u on u.t_id = t.id order by %s limit 30", hint, orderBy)
			tk.MustHavePlan(hinted, "HashJoin")
			tk.MustQuery("show warnings").Check(testkit.Rows())
		}
	}

	// One value of the sorted prefix has most of the rows: all of them tie with the last needed row and
	// are read, but only the rows of the result are kept.
	tk.MustExec("create table skew (id int primary key, a int, b int, pad varchar(100), key ia(a))")
	rows = rows[:0]
	for id := 1; id <= 20000; id++ {
		a := 0
		if id%100 == 0 {
			a = id
		}
		rows = append(rows, fmt.Sprintf("(%d, %d, %d, '%s')", id, a, id*7919%20011, strings.Repeat("x", 100)))
	}
	tk.MustExec("insert into skew values " + strings.Join(rows, ","))
	tk.MustExec("analyze table skew all columns")
	for _, query := range []string{
		"select %s id, a, b, pad from skew order by a, b, id limit 10",
		"select %s id, a, b, pad from skew order by a, b desc, id limit 10 offset 500",
		"select %s id, a, b, pad from skew order by a, b, id desc limit 300 offset 100",
	} {
		sorted := fmt.Sprintf(query, "/*+ use_index(skew, ia) */")
		tk.MustQuery(sorted).Check(tk.MustQuery(fmt.Sprintf(query, "/*+ ignore_index(skew, ia) */")).Rows())
		found := false
		for _, row := range tk.MustQuery("explain analyze " + sorted).Rows() {
			if !strings.Contains(row[0].(string), "TopN") {
				continue
			}
			found = true
			require.Contains(t, row[6], "sorted_prefix", "%v", row)
			// Keeping the 19800 rows of a = 0 takes more than 3 MB.
			require.True(t, strings.HasSuffix(row[7].(string), " KB"), "%v", row)
		}
		require.True(t, found, sorted)
	}
}
