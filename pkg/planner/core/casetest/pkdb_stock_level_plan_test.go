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
// See the License for the specific language governing permissions and
// limitations under the License.

package casetest

import (
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestStockLevelPairedRangePlanChoice(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table d(w_id int not null, d_id int not null, next_o_id int not null, primary key(w_id,d_id))")
	tk.MustExec("create table ol(w_id int not null, d_id int not null, o_id int not null, line_no int not null, i_id int not null, primary key(w_id,d_id,o_id,line_no))")
	tk.MustExec("create table s(w_id int not null, i_id int not null, quantity int not null, primary key(w_id,i_id))")
	tk.MustExec("insert into d values(1,1,3001)")
	var values strings.Builder
	for orderID := 1; orderID <= 3000; orderID++ {
		for lineNo := 1; lineNo <= 10; lineNo++ {
			if values.Len() > 0 {
				values.WriteByte(',')
			}
			fmt.Fprintf(&values, "(1,1,%d,%d,%d)", orderID, lineNo, orderID*10+lineNo)
		}
	}
	tk.MustExec("insert into ol values " + values.String())
	for first := 1; first <= 100000; first += 1000 {
		values.Reset()
		for itemID := first; itemID < first+1000; itemID++ {
			if values.Len() > 0 {
				values.WriteByte(',')
			}
			fmt.Fprintf(&values, "(1,%d,%d)", itemID, itemID%100)
		}
		tk.MustExec("insert into s values " + values.String())
	}
	tk.MustExec("analyze table d, ol, s")
	query := func(window int, forceIndexJoin bool) string {
		outerHint, innerHint := "", ""
		if forceIndexJoin {
			outerHint = "/*+ TIDB_INLJ(s) */"
			innerHint = "/*+ TIDB_INLJ(ol) */"
		}
		return fmt.Sprintf(`select %s count(*) from s where w_id=1 and quantity<15 and i_id in (
			select %s ol.i_id from d join ol on ol.w_id=d.w_id and ol.d_id=d.d_id
			and ol.o_id>=d.next_o_id-%d and ol.o_id<d.next_o_id where d.w_id=1 and d.d_id=1)`,
			outerHint, innerHint, window)
	}

	require.Equal(t, []string{"IndexJoin", "IndexJoin"}, explainJoinOperators(tk, query(20, false)))
	require.Equal(t, []string{"HashJoin", "IndexJoin"}, explainJoinOperators(tk, query(3000, false)))
	require.Equal(t, []string{"IndexJoin", "IndexJoin"}, explainJoinOperators(tk, query(20, true)))
	require.Equal(t, []string{"IndexJoin", "IndexJoin"}, explainJoinOperators(tk, query(3000, true)))

	tk.MustExec(`prepare stock_level from 'select count(*) from s
		where w_id = ? and quantity < ? and i_id in (
			select ol.i_id from d join ol on ol.w_id = d.w_id and ol.d_id = d.d_id
			and ol.o_id >= d.next_o_id - 20 and ol.o_id < d.next_o_id
			where d.w_id = ? and d.d_id = ?)'`)
	tk.MustExec("set @w = 1, @threshold = 15, @d = 1")
	tk.MustQuery("execute stock_level using @w, @threshold, @w, @d").Check(testkit.Rows("30"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustQuery("execute stock_level using @w, @threshold, @w, @d").Check(testkit.Rows("30"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
}

func explainJoinOperators(tk *testkit.TestKit, sql string) []string {
	operators := make([]string, 0, 2)
	for _, row := range tk.MustQuery("explain format='brief' " + sql).Rows() {
		id := fmt.Sprint(row[0])
		if strings.Contains(id, "IndexJoin") {
			operators = append(operators, "IndexJoin")
		} else if strings.Contains(id, "HashJoin") {
			operators = append(operators, "HashJoin")
		}
	}
	return operators
}
