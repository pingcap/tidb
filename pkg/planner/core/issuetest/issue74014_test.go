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

package issuetest

import (
	"fmt"
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
)

// TestIssue74014AggEliminationDecimalRounding guards the result of a comparison
// against a computed DECIMAL value from changing when a unique key lets the
// planner eliminate the aggregation.
func TestIssue74014AggEliminationDecimalRounding(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set session div_precision_increment = 4")

	// The eliminated plan must round the computed DECIMAL like FIRST_ROW does and
	// must not add a truncation warning that the aggregate plan does not raise.
	mustNoWarnings := func() {
		tk.MustQuery("show warnings").Check(testkit.Rows())
	}

	tk.MustExec("create table tagged (sc int not null, n decimal(10,0))")
	tk.MustExec("insert into tagged values (10, 1)")
	query := "select p > 0.3333 from (select distinct sc, n / 3 as p from tagged) d"
	tk.MustQuery(query).Check(testkit.Rows("0"))
	mustNoWarnings()
	tk.MustExec("alter table tagged add unique key (sc)")
	tk.MustQuery(query).Check(testkit.Rows("0"))
	mustNoWarnings()

	tk.MustExec("create table product_input (k int not null, x decimal(20,16), y decimal(20,15))")
	tk.MustExec("insert into product_input values (11, 0.0000000000000001, 0.000000000000001)")
	query = "select min(x * y) > 0, max(x * y) > 0 from product_input group by k"
	tk.MustQuery(query).Check(testkit.Rows("0 0"))
	mustNoWarnings()
	tk.MustExec("alter table product_input add unique key (k)")
	tk.MustQuery(query).Check(testkit.Rows("0 0"))
	mustNoWarnings()

	// Case 3: the string form of a computed DECIMAL must not change either.
	tk.MustExec("create table dec_round (sc int not null, n decimal(10,3))")
	tk.MustExec("insert into dec_round values (0, 1.000), (1, 1.000)")
	tk.MustExec("create table dec_round_uk (sc int not null, n decimal(10,3))")
	tk.MustExec("insert into dec_round_uk values (0, 1.000), (1, 1.000)")
	tk.MustExec("alter table dec_round_uk add unique key (sc)")
	query = "select sc, cast(p as char) s from (select distinct sc, round(n, sc) p from %s) d order by sc"
	tk.MustQuery(fmt.Sprintf(query, "dec_round")).Check(testkit.Rows("0 1.000", "1 1.000"))
	tk.MustQuery(fmt.Sprintf(query, "dec_round_uk")).Check(testkit.Rows("0 1.000", "1 1.000"))
	mustNoWarnings()

	// A stored DECIMAL column is already normalized; the eliminated plan must
	// still return the value unchanged and stay quiet.
	tk.MustExec("create table stored_dec (k int not null, d decimal(10,4))")
	tk.MustExec("insert into stored_dec values (1, 1.2345)")
	tk.MustExec("alter table stored_dec add unique key (k)")
	tk.MustQuery("select max(d), min(d) from stored_dec group by k").Check(testkit.Rows("1.2345 1.2345"))
	mustNoWarnings()
}
