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

package executor_test

import (
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
)

// TestGeometryBytes checks that a geometry used as bytes is its bare value, on every read
// path.
func TestGeometryBytes(t *testing.T) {
	const (
		// POINT(1 2) at SRID 0: MySQL's bytes.
		p = "000000000101000000000000000000F03F0000000000000040"
		// POINT Z(1 2 3) at SRID 4326.
		z = "E61000000101000080000000000000F03F00000000000000400000000000000840"
	)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table g (id int primary key, g geometry, b blob)")
	tk.MustExec("insert into g (id, g) values (1, x'" + p + "'), (2, x'" + z + "')")

	// Coprocessor table scan (range on the handle), then point get and batch point get.
	tk.MustQuery("select id, hex(g), length(g) from g where id >= 1 order by id").Check(testkit.Rows("1 "+p+" 25", "2 "+z+" 33"))
	tk.MustQuery("select hex(g) from g where id = 1").Check(testkit.Rows(p))
	tk.MustQuery("select hex(g) from g where id in (1, 2) order by id").Check(testkit.Rows(p, z))

	// String functions and casts.
	tk.MustQuery("select hex(cast(g as binary)), hex(concat(g, x'')), hex(substring(g, 1, 4)) from g where id = 1").
		Check(testkit.Rows(p + " " + p + " 00000000"))

	// Union scan: rows written in the open transaction.
	tk.MustExec("begin")
	tk.MustExec("insert into g (id, g) values (3, x'" + p + "')")
	tk.MustQuery("select id, hex(g) from g where id >= 1 order by id").Check(testkit.Rows("1 "+p, "2 "+z, "3 "+p))
	tk.MustQuery("select hex(g) from g where id = 3").Check(testkit.Rows(p))
	tk.MustExec("rollback")

	// Comparison with bytes, and the bytes assigned back.
	tk.MustQuery("select id from g where g = x'" + p + "'").Check(testkit.Rows("1"))
	tk.MustExec("update g set g = unhex(hex(g)) where id = 2")
	tk.MustQuery("select hex(g) from g where id = 2").Check(testkit.Rows(z))

	// Into a BLOB column and a user variable.
	tk.MustExec("update g set b = g")
	tk.MustQuery("select hex(b) from g where id = 1").Check(testkit.Rows(p))
	tk.MustExec("insert into g (id, b) select 10 + id, g from g where id <= 2")
	tk.MustQuery("select hex(b) from g where id = 12").Check(testkit.Rows(z))
	tk.MustExec("set @v = (select g from g where id = 1)")
	tk.MustQuery("select hex(@v)").Check(testkit.Rows(p))

	// SRID first, as in MySQL.
	tk.MustQuery("select id from g where id <= 2 order by g").Check(testkit.Rows("1", "2"))
	tk.MustQuery("select count(distinct g) from g where id <= 2").Check(testkit.Rows("2"))
	tk.MustQuery("select hex(g), count(*) from g where id <= 2 group by g order by g").Check(testkit.Rows(p+" 1", z+" 1"))

	tk.MustQuery("select id from g where g is null order by id").Check(testkit.Rows("11", "12"))
	tk.MustQuery("explain format = 'brief' select id from g where g is null").CheckNotContain("geometry_to_bare")
}

func TestGeometryUnionSubtypes(t *testing.T) {
	const (
		p = "000000000101000000000000000000F03F0000000000000040"
		l = "0000000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F"
	)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table u (p point, l linestring)")
	tk.MustExec("insert into u values (x'" + p + "', x'" + l + "')")
	tk.MustQuery("select hex(g) from (select p as g from u union all select l from u) t order by length(g)").Check(testkit.Rows(p, l))
	tk.MustQuery("select hex(g) from (select p as g from u union select l from u) t order by length(g)").Check(testkit.Rows(p, l))
}
