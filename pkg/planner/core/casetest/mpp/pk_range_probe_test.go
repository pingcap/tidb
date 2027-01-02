// Copyright 2023 PingCAP, Inc.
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

package mpp

import (
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/external"
	"github.com/stretchr/testify/require"
)

// A TiFlash scan is bounded by handles probed from an index in TiKV.
func TestPKRangeProbeTiFlash(t *testing.T) {
	store := testkit.CreateMockStore(t, withMockTiFlashNodes(2))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table cells(tenant int, sheet int, row_id int, col_id int, val varchar(20),
		primary key(tenant, sheet, row_id, col_id) clustered,
		key idx_val(tenant, sheet, col_id, val, row_id))`)
	tk.MustExec("alter table cells set tiflash replica 1")
	tb := external.GetTableByName(t, tk, "test", "cells")
	err := domain.GetDomain(tk.Session()).DDLExecutor().UpdateTableReplicaInfo(tk.Session(), tb.Meta().ID, true)
	require.NoError(t, err)
	tk.MustExec(`insert into cells with recursive s(a) as (select 1 union all select a+1 from s where a < 200)
		select 1, 1, s.a, c.col_id, if(c.col_id = 2 and s.a between 100 and 109, 'hot', 'cold')
		from s, (select 1 col_id union all select 2) c`)
	tk.MustExec("set @@session.tidb_opt_enable_late_materialization=0")
	tk.MustExec("set @@session.tidb_isolation_read_engines='tiflash,tikv'")

	hot := testkit.Rows("100", "101", "102", "103", "104", "105", "106", "107", "108", "109")
	where := " row_id from cells where tenant = 1 and sheet = 1 and col_id = 2 and val = "
	query := "select /*+ pk_filter(cells), read_from_storage(tiflash[cells]) */" + where
	// The mock TiFlash reports no scanned rows, so the result of the probes is
	// read from the execution info of the reader.
	scan := func(sql string) (task, info string) {
		for _, row := range tk.MustQuery("explain analyze " + sql).Rows() {
			if strings.Contains(row[0].(string), "TableRangeScan") || strings.Contains(row[0].(string), "TableFullScan") {
				return row[3].(string), row[6].(string)
			}
		}
		return "", ""
	}
	readerInfo := func(sql string) string {
		for _, row := range tk.MustQuery("explain analyze " + sql).Rows() {
			if strings.Contains(row[0].(string), "TableReader") {
				return row[5].(string)
			}
		}
		return ""
	}
	for _, mpp := range []string{"1", "0"} {
		tk.MustExec("set @@session.tidb_allow_mpp=" + mpp)
		tk.MustExec("set @@session.tidb_allow_tiflash_cop=ON")
		task, info := scan(query + "'hot'")
		require.Contains(t, task, "tiflash", "mpp=%s", mpp)
		require.Contains(t, info, "pk_range_probe(idx_val)", "mpp=%s", mpp)
		require.Contains(t, readerInfo(query+"'hot'"), "pk_range_probe:{result:narrowed", "mpp=%s", mpp)
		require.Contains(t, readerInfo(query+"'none'"), "pk_range_probe:{result:empty", "mpp=%s", mpp)
		tk.MustQuery(query + "'hot'").Sort().Check(hot)
		tk.MustQuery(query + "'none'").Check(testkit.Rows())
		tk.MustQuery("select /*+ pk_filter(cells), read_from_storage(tiflash[cells]) */ count(*) from cells where tenant = 1 and sheet = 1 and col_id = 2 and val = 'hot'").Check(testkit.Rows("10"))
		tk.MustQuery("select /*+ pk_filter(cells), read_from_storage(tiflash[cells]) */ count(*) from cells where tenant = 1 and sheet = 1 and col_id = 2 and val = 'none'").Check(testkit.Rows("0"))
	}

	// The index is in TiKV only: nothing is probed when TiKV may not be read.
	tk.MustExec("set @@session.tidb_allow_mpp=1")
	tk.MustExec("set @@session.tidb_isolation_read_engines='tiflash'")
	_, info := scan(query + "'hot'")
	require.NotContains(t, info, "pk_range_probe")
	tk.MustQuery(query + "'hot'").Sort().Check(hot)
}
