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

package rule

import (
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

// TestUniqueKeyWithoutConstantColumns checks that the columns of a unique key
// that the WHERE clause fixes to a constant are not needed to keep the rest of
// the key unique, so that a GROUP BY or DISTINCT on the rest is removed.
func TestUniqueKeyWithoutConstantColumns(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t (a int not null, b varchar(10) collate utf8mb4_general_ci not null, c int not null, d int,
		u1 int not null, u2 int, primary key (a, b, c) clustered, unique key uk (u1, u2))`)
	tk.MustExec("create table s (id int primary key, v int)")
	tk.MustExec("insert into t values (1,'x',5,0,1,1), (1,'X',6,0,1,2), (1,'y',5,0,1,3), (2,'x',5,0,1,null), (1,'z',7,0,2,null), (1,'x',8,0,3,null)")
	tk.MustExec("insert into s values (5,50), (6,60), (7,70), (9,90)")

	hasAgg := func(sql string) bool {
		rows := tk.MustQuery("explain format = 'brief' " + sql).Rows()
		for _, row := range rows {
			if strings.Contains(fmt.Sprint(row[0]), "Agg") {
				return true
			}
		}
		return false
	}
	cases := []struct {
		sql    string
		agg    bool
		result []string
	}{
		// The first two primary key columns are fixed, so c is unique.
		{"select c from t where a = 1 and b = 'x' group by c", false, []string{"5", "6", "8"}},
		{"select distinct c from t where a = 1 and b = 'x'", false, []string{"5", "6", "8"}},
		{"select c, count(*), max(d) from t where a = 1 and b = 'x' group by c", false, []string{"5 1 0", "6 1 0", "8 1 0"}},
		{"select c from t where 'x' = b and 1 = a group by c", false, []string{"5", "6", "8"}},
		// One fixed column leaves (b, c) unique.
		{"select b, c from t where a = 2 group by b, c", false, []string{"x 5"}},
		// b is not fixed.
		{"select c from t where a = 1 group by c", true, []string{"5", "6", "7", "8"}},
		{"select c from t where a = 1 and b > 'x' group by c", true, []string{"5", "7"}},
		{"select c from t where a = 1 and b in ('x', 'y') group by c", true, []string{"5", "6", "8"}},
		// The comparison does not use the type or the collation of b, so it
		// can match several values of b.
		{"select c from t where a = 1 and b = 0 group by c", true, []string{"5", "6", "7", "8"}},
		{"select c from t where a = 1 and b = 'x' collate utf8mb4_bin group by c", true, []string{"5", "8"}},
		{"select c from t where a = 1 and b = 'x' collate utf8mb4_unicode_ci group by c", true, []string{"5", "6", "8"}},
		// A nullable unique key does not make GROUP BY removable, but it makes
		// DISTINCT inside an aggregate function removable.
		{"select u2 from t where u1 = 1 group by u2", true, []string{"1", "2", "3", "<nil>"}},
		// The subquery of IN needs no duplicate removal.
		{"select s.id from s where s.id in (select c from t where a = 1 and b = 'x')", false, []string{"5", "6"}},
		{"select s.id from s where s.id in (select c from t where a = 1)", true, []string{"5", "6", "7"}},
	}
	for _, c := range cases {
		require.Equal(t, c.agg, hasAgg(c.sql), c.sql)
		tk.MustQuery(c.sql).Sort().Check(testkit.Rows(c.result...))
	}
	// TABLESAMPLE keeps the conditions in a Selection above the sample, so the
	// sampled table itself has no reduced key.
	require.True(t, hasAgg("select distinct c from t tablesample regions() where a = 1 and b = 'x'"))
	// A unique index with a prefix column allows values that are equal under
	// the collation but differ in the indexed prefix: 'ß' and 'ss' here. Its
	// key is not reduced, whichever column the condition fixes.
	tk.MustExec("create table p (id int not null, s varchar(10) collate utf8mb4_unicode_ci not null, unique key u (id, s(1)))")
	tk.MustExec("insert into p values (1, 'ß'), (1, 'ss'), (2, 'x')")
	for _, sql := range []string{
		"select distinct s from p ignore index (u) where id = 1",
		"select distinct id from p ignore index (u) where s = 'ss'",
	} {
		require.True(t, hasAgg(sql), sql)
		require.Len(t, tk.MustQuery(sql).Rows(), 1, sql)
	}
	// A TIMESTAMP column is compared in the session time zone, where two stored
	// instants can show the same local time, so it is not treated as fixed.
	tk.MustExec("create table ts (t timestamp not null, d datetime not null, v int not null, primary key (t, v), unique key (d, v))")
	require.True(t, hasAgg("select v from ts ignore index (d) where t = '2025-11-02 01:30:00' group by v"))
	require.False(t, hasAgg("select v from ts where d = '2025-11-02 01:30:00' group by v"))
	// All key columns fixed still means at most one row.
	tk.MustQuery("explain format = 'brief' select * from t where a = 1 and b = 'x' and c = 5").CheckContain("Point_Get")
}
