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
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"

	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestPairedCorrelatedRangeCardinality(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set tidb_enable_non_prepared_plan_cache = 0")
	tk.MustExec("set tidb_stats_load_sync_wait = 60000")
	tk.MustExec(`create table district (
		w_id int not null,
		d_id int not null,
		next_o_id int not null,
		other_next_o_id int not null,
		nullable_next_o_id int,
		primary key (w_id, d_id)
	)`)
	tk.MustExec(`create table order_line (
		w_id int not null,
		d_id int not null,
		o_id int not null,
		line_no int not null,
		i_id int not null,
		primary key (w_id, d_id, o_id, line_no)
	)`)
	tk.MustExec("insert into district values (1, 1, 301, 301, 301), (1, 2, 301, 301, 301)")

	var values strings.Builder
	for districtID := 1; districtID <= 2; districtID++ {
		for orderID := 1; orderID <= 300; orderID++ {
			for lineNo := 1; lineNo <= 10; lineNo++ {
				if values.Len() > 0 {
					values.WriteByte(',')
				}
				itemID := (districtID-1)*3000 + orderID*10 + lineNo
				fmt.Fprintf(&values, "(1,%d,%d,%d,%d)", districtID, orderID, lineNo, itemID)
			}
		}
	}
	tk.MustExec("insert into order_line values " + values.String())
	h := dom.StatsHandle()
	originalLease := h.Lease()
	h.SetLease(1)
	defer h.SetLease(originalLease)
	require.NoError(t, h.DumpStatsDeltaToKV(true))
	tk.MustExec("analyze table district, order_line")
	// Simulate a fresh server or cache eviction: only lite statistics remain in
	// memory. The first plan must request the paired range column and use the
	// synchronously loaded payload without relying on ANALYZE residency.
	h.Clear()
	require.NoError(t, h.Update(context.Background(), dom.InfoSchema()))
	orderLine, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("order_line"))
	require.NoError(t, err)
	oID := orderLine.Meta().FindPublicColumnByName("o_id")
	require.NotNil(t, oID)
	require.True(t, h.GetPhysicalTableStats(orderLine.Meta().ID, orderLine.Meta()).GetCol(oID.ID).IsAllEvicted())

	joinSQL := func(lowerBound, upperBound string) string {
		return fmt.Sprintf(`select /*+ TIDB_INLJ(ol) */ ol.i_id
			from district d join order_line ol
			  on ol.w_id = d.w_id
			 and ol.d_id = d.d_id
			 and ol.o_id >= %s
			 and ol.o_id < %s
			where d.w_id = 1 and d.d_id = 1`, lowerBound, upperBound)
	}

	smallWindow := joinSQL("d.next_o_id - 20", "d.next_o_id")
	largeWindow := joinSQL("d.next_o_id - 300", "d.next_o_id")
	differentOuter := joinSQL("d.next_o_id - 20", "d.other_next_o_id")
	nullableOuter := joinSQL("d.nullable_next_o_id - 20", "d.nullable_next_o_id")
	zeroWindow := joinSQL("d.next_o_id - 0", "d.next_o_id")
	negativeWindow := joinSQL("d.next_o_id - -20", "d.next_o_id")
	overflowWindow := joinSQL("d.next_o_id - 9223372036854775808", "d.next_o_id")
	extraCondition := smallWindow + " and ol.i_id > d.next_o_id"
	require.InDelta(t, 200, explainEstimatedRows(t, tk, smallWindow, "IndexJoin"), 0.01)
	require.True(t, h.GetPhysicalTableStats(orderLine.Meta().ID, orderLine.Meta()).GetCol(oID.ID).IsFullLoad())
	require.InDelta(t, 3000, explainEstimatedRows(t, tk, largeWindow, "IndexJoin"), 0.01)
	require.InDelta(t, 3000, explainEstimatedRows(t, tk, differentOuter, "IndexJoin"), 0.01)
	// A nullable DDL is safe when the loaded stats prove that the current
	// snapshot contains no NULL outer bounds.
	require.InDelta(t, 200, explainEstimatedRows(t, tk, nullableOuter, "IndexJoin"), 0.01)
	require.InDelta(t, 3000, explainEstimatedRows(t, tk, zeroWindow, "IndexJoin"), 0.01)
	require.InDelta(t, 3000, explainEstimatedRows(t, tk, negativeWindow, "IndexJoin"), 0.01)
	require.InDelta(t, 3000, explainEstimatedRows(t, tk, overflowWindow, "IndexJoin"), 0.01)
	require.InDelta(t, 3000, explainEstimatedRows(t, tk, extraCondition, "IndexJoin"), 0.01)

	smallDistinct := "select i_id from (" + smallWindow + ") q group by i_id"
	largeDistinct := "select i_id from (" + largeWindow + ") q group by i_id"
	require.InDelta(t, 200, explainEstimatedRows(t, tk, smallDistinct, "HashAgg"), 0.01)
	require.InDelta(t, 3000, explainEstimatedRows(t, tk, largeDistinct, "HashAgg"), 0.01)

	tk.MustExec(`create table order_line_unsigned (
		w_id int not null,
		d_id int not null,
		o_id int unsigned not null,
		line_no int not null,
		i_id int not null,
		primary key (w_id, d_id, o_id, line_no)
	)`)
	tk.MustExec("insert into order_line_unsigned select * from order_line")
	tk.MustExec("analyze table order_line_unsigned")
	unsignedSmall := strings.Replace(smallWindow, "order_line ol", "order_line_unsigned ol", 1)
	require.InDelta(t, 3000, explainEstimatedRows(t, tk, unsignedSmall, "IndexJoin"), 0.01)

	tk.MustExec("insert into order_line values (1, 1, 301, 1, 999999)")
	require.NoError(t, h.DumpStatsDeltaToKV(true))
	require.NoError(t, h.Update(context.Background(), dom.InfoSchema()))
	tk = testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set tidb_enable_non_prepared_plan_cache = 0")
	mildSmallWindow := smallWindow + " /* mild stats modifications */"
	mildLargeWindow := largeWindow + " /* mild stats modifications */"
	_ = explainEstimatedRows(t, tk, mildSmallWindow, "IndexJoin")
	require.NoError(t, h.LoadNeededHistograms(dom.InfoSchema()))
	require.InDelta(t, 200, explainEstimatedRows(t, tk, mildSmallWindow, "IndexJoin"), 1)
	require.InDelta(t, 3000, explainEstimatedRows(t, tk, mildLargeWindow, "IndexJoin"), 1)

	values.Reset()
	// Stay strictly above the 0.7 stale threshold for the 6000 analyzed rows.
	for rowID := 1; rowID <= 4201; rowID++ {
		if values.Len() > 0 {
			values.WriteByte(',')
		}
		fmt.Fprintf(&values, "(1,2,%d,%d,%d)", 300+rowID, 1, 1000000+rowID)
	}
	tk.MustExec("insert into order_line values " + values.String())
	require.NoError(t, h.DumpStatsDeltaToKV(true))
	require.NoError(t, h.Update(context.Background(), dom.InfoSchema()))
	require.Equal(t,
		explainEstimatedRows(t, tk, smallWindow, "IndexJoin"),
		explainEstimatedRows(t, tk, largeWindow, "IndexJoin"),
	)
}

func TestPairedCorrelatedRangeCardinalityFallsBackForPseudoStats(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table d (w_id int, d_id int, next_o_id int, primary key (w_id, d_id))")
	tk.MustExec("create table ol (w_id int, d_id int, o_id int, primary key (w_id, d_id, o_id))")

	query := func(window int) string {
		return fmt.Sprintf(`select /*+ TIDB_INLJ(ol) */ ol.o_id
			from d join ol
			  on ol.w_id = d.w_id
			 and ol.d_id = d.d_id
			 and ol.o_id >= d.next_o_id - %d
			 and ol.o_id < d.next_o_id
			where d.w_id = 1 and d.d_id = 1`, window)
	}

	require.Equal(t,
		explainEstimatedRows(t, tk, query(20), "IndexJoin"),
		explainEstimatedRows(t, tk, query(300), "IndexJoin"),
	)
}

func TestPairedCorrelatedRangeCardinalityUsesResidentSingleRowStats(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set tidb_enable_non_prepared_plan_cache = 0")
	tk.MustExec("create table outer_one (next_id int not null)")
	tk.MustExec("create table inner_numbers (id int not null)")
	tk.MustExec("insert into outer_one values (101)")
	var values strings.Builder
	for id := 1; id <= 100; id++ {
		if values.Len() > 0 {
			values.WriteByte(',')
		}
		fmt.Fprintf(&values, "(%d)", id)
	}
	tk.MustExec("insert into inner_numbers values " + values.String())
	tk.MustExec("analyze table outer_one, inner_numbers")

	// outer_one is not statically max-one-row, so the collector must not load
	// stats for this shape. Already resident stats still prove RowCount <= 1,
	// which remains a valid estimator admission path.
	query := `select /*+ HASH_JOIN(i, o) */ *
		from inner_numbers i join outer_one o
		  on i.id >= o.next_id - 20
		 and i.id < o.next_id`
	require.InDelta(t, 20, explainEstimatedRows(t, tk, query, "HashJoin"), 0.01)
}

func TestInnerJoinCardinalityBoundedByConstantReducedUniqueKey(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set tidb_enable_non_prepared_plan_cache = 0")
	tk.MustExec(`create table lookup_keys (
		w_id int not null,
		i_id int not null,
		primary key (w_id, i_id)
	)`)
	tk.MustExec(`create table unique_inner (
		w_id int not null,
		i_id int not null,
		quantity int not null,
		primary key (w_id, i_id)
	)`)
	tk.MustExec(`create table nonunique_inner (
		id bigint not null auto_increment primary key,
		w_id int not null,
		i_id int not null,
		quantity int not null,
		key (w_id, i_id)
	)`)
	tk.MustExec(`create table partially_bound_unique_inner (
		w_id int not null,
		i_id int not null,
		variant int not null,
		quantity int not null,
		primary key (w_id, i_id, variant),
		key (w_id, i_id)
	)`)

	var values strings.Builder
	for itemID := 1; itemID <= 20; itemID++ {
		if values.Len() > 0 {
			values.WriteByte(',')
		}
		fmt.Fprintf(&values, "(2,%d)", itemID)
	}
	tk.MustExec("insert into lookup_keys values " + values.String())

	for warehouseID := 1; warehouseID <= 10; warehouseID++ {
		values.Reset()
		for itemID := 1; itemID <= 1000; itemID++ {
			if values.Len() > 0 {
				values.WriteByte(',')
			}
			fmt.Fprintf(&values, "(%d,%d,%d)", warehouseID, itemID, itemID%100)
		}
		rows := values.String()
		tk.MustExec("insert into unique_inner values " + rows)
		tk.MustExec("insert into nonunique_inner(w_id,i_id,quantity) values " + rows)

		values.Reset()
		for itemID := 1; itemID <= 1000; itemID++ {
			for variant := 1; variant <= 2; variant++ {
				if values.Len() > 0 {
					values.WriteByte(',')
				}
				fmt.Fprintf(&values, "(%d,%d,%d,%d)", warehouseID, itemID, variant, itemID%100)
			}
		}
		tk.MustExec("insert into partially_bound_unique_inner values " + values.String())
	}
	tk.MustExec("analyze table lookup_keys, unique_inner, nonunique_inner, partially_bound_unique_inner")

	query := func(innerTable string) string {
		return fmt.Sprintf(`select /*+ TIDB_INLJ(%[1]s) */ count(*)
			from lookup_keys k join %[1]s on %[1]s.i_id = k.i_id
			where k.w_id = 2 and %[1]s.w_id = 1 and %[1]s.quantity < 50`, innerTable)
	}

	// The two sides intentionally use different w_id constants. The inner
	// UNIQUE(w_id, i_id) still guarantees at most one match for each outer i_id.
	require.InDelta(t, 20, explainEstimatedRows(t, tk, query("unique_inner"), "IndexJoin"), 0.01)
	// An ordinary index does not provide the same semantic upper bound.
	require.Greater(t, explainEstimatedRows(t, tk, query("nonunique_inner"), "IndexJoin"), 20.0)
	// Leaving one column of a composite unique key unbound must not trigger the clamp.
	require.Greater(t, explainEstimatedRows(t, tk, query("partially_bound_unique_inner"), "IndexJoin"), 20.0)
}

func TestInnerJoinCardinalityDoesNotOverrideDirectUniqueKeyEstimate(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table direct_unique_left (id int primary key)")
	tk.MustExec("create table direct_unique_right (id int primary key)")

	query := "select /*+ merge_join(l, r) */ * from direct_unique_left l join direct_unique_right r using (id)"
	require.InDelta(t, 12500, explainEstimatedRows(t, tk, query, "MergeJoin"), 0.01)
}

func explainEstimatedRows(t *testing.T, tk *testkit.TestKit, sql, operator string) float64 {
	t.Helper()
	for _, row := range tk.MustQuery("explain format = 'brief' " + sql).Rows() {
		if strings.Contains(fmt.Sprint(row[0]), operator) {
			estimate, err := strconv.ParseFloat(fmt.Sprint(row[1]), 64)
			require.NoError(t, err)
			return estimate
		}
	}
	require.FailNowf(t, "operator not found", "%s is absent from EXPLAIN for %s", operator, sql)
	return 0
}
