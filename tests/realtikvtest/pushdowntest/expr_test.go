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

package pushdowntest

import (
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/tests/realtikvtest"
	"github.com/stretchr/testify/require"
)

// TestBitCastInTiKV see issue: https://github.com/pingcap/tidb/issues/56494
func TestBitCastInTiKV(t *testing.T) {
	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1")
	defer tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1(a bit(24))")
	tk.MustExec("insert into t1 values(0xffffff)")
	err := tk.QueryToErr("select a from t1 where false not like convert(a, char)")
	require.EqualError(t, err, "[tikv:3854]Cannot convert string '\\xFF\\xFF\\xFF' from binary to utf8mb4")
}

// TestGeometryColumnInTiKV reads geometry columns through the coprocessor of a stock TiKV,
// which has no geometry type: TiDB pushes down no expression over a geometry column, and
// TiKV returns its bytes in the default encoding, so the stored values come back as they
// were written, on a table scan, an index lookup and a point get, and with the conditions
// and aggregations TiDB pushes down over the other columns.
func TestGeometryColumnInTiKV(t *testing.T) {
	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists tg")
	defer tk.MustExec("drop table if exists tg")
	tk.MustExec("create table tg (id int primary key, a int, g geometry, p point srid 4326, key ka (a))")
	// POINT(1 2) at SRID 0, LINESTRING(0 0,1 1) at SRID 0 and POINT(1 2) at 4326 in MySQL's
	// binary format, and the stored values they become.
	const (
		point0, storedPoint0 = "000000000101000000000000000000F03F0000000000000040",
			"01010100002000000000000000000000F03F0000000000000040"
		line0, storedLine0 = "0000000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F",
			"010102000020000000000200000000000000000000000000000000000000000000000000F03F000000000000F03F"
		point4326, storedPoint4326 = "E610000001010000000000000000000040000000000000F03F",
			"010101000020E61000000000000000000040000000000000F03F"
	)
	tk.MustExec("insert into tg values (1, 10, 0x" + point0 + ", 0x" + point4326 + "), (2, 20, 0x" + line0 + ", NULL), (3, 30, NULL, 0x" + point4326 + ")")
	rows := func(sql string) []string {
		result := tk.MustQuery(sql).Rows()
		out := make([]string, 0, len(result))
		for _, row := range result {
			cells := make([]string, 0, len(row))
			for _, c := range row {
				s := c.(string)
				if s != "<nil>" {
					s = fmt.Sprintf("%X", s)
				}
				cells = append(cells, s)
			}
			out = append(out, strings.Join(cells, " "))
		}
		return out
	}
	all := []string{
		storedPoint0 + " " + storedPoint4326,
		storedLine0 + " <nil>",
		"<nil> " + storedPoint4326,
	}
	require.Equal(t, all, rows("select g, p from tg use index() order by id"))
	require.Equal(t, all, rows("select g, p from tg use index(ka) where a > 0 order by a"))
	require.Equal(t, all[1:2], rows("select g, p from tg where id = 2"))
	require.Equal(t, all[:2], rows("select g, p from tg where a in (10, 20) and id < 3 order by id"))
	tk.MustQuery("select count(*), count(g), count(p) from tg where a > 5").Check(testkit.Rows("3 2 2"))
	tk.MustQuery("select id from tg where g is not null order by g").Check(testkit.Rows("1", "2"))
	tk.MustQuery("select a.id, b.id from tg a join tg b on a.p = b.p order by a.id, b.id").Check(
		testkit.Rows("1 1", "1 3", "3 1", "3 3"))
	// The scan reads the geometry column in the coprocessor; the condition on it stays in
	// TiDB.
	for _, row := range tk.MustQuery("explain format = 'brief' select g from tg use index() where a > 15 and g is not null").Rows() {
		op, task, info := row[0].(string), row[2].(string), row[4].(string)
		if strings.Contains(op, "TableFullScan") {
			require.Equal(t, "cop[tikv]", task)
		}
		if strings.Contains(info, "not(isnull(test.tg.g))") {
			require.Equal(t, "root", task, "%v", row)
		}
	}
}
