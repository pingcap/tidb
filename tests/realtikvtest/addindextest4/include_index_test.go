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

package addindextest

import (
	"fmt"
	"testing"

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/tests/realtikvtest"
	"github.com/stretchr/testify/require"
)

// requireIndexOnlyResult checks that the index-only result equals the table scan result.
func requireIndexOnlyResult(t *testing.T, tk *testkit.TestKit, idx, cols, where string) {
	covered := fmt.Sprintf("select %s from t use index(%s) where %s", cols, idx, where)
	plan := fmt.Sprint(tk.MustQuery("explain format='brief' " + covered).Rows())
	require.Contains(t, plan, "index:"+idx, covered)
	require.NotContains(t, plan, "TableRowIDScan", covered)
	want := tk.MustQuery(fmt.Sprintf("select %s from t use index() where %s", cols, where)).Sort().Rows()
	require.NotEmpty(t, want)
	tk.MustQuery(covered).Sort().Check(want)
}

// TestIncludeIndex reads the included columns from TiKV, with every way to backfill the index.
func TestIncludeIndex(t *testing.T) {
	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk := testkit.NewTestKit(t, store)
	realtikvtest.SetupNextGenGlobalSort(t, tk)
	tk.MustExec("use test")
	tkw := testkit.NewTestKit(t, store)
	tkw.MustExec("use test")

	const rowCount = 200
	backfills := [][2]string{{"on", "on"}}
	if !kerneltype.IsNextGen() {
		backfills = append(backfills, [2]string{"on", "off"}, [2]string{"off", "off"})
		defer func() {
			tk.MustExec("set global tidb_ddl_enable_fast_reorg = default")
			tk.MustExec("set global tidb_enable_dist_task = default")
		}()
	}
	for _, pk := range []string{
		"primary key (id) clustered",
		"primary key (k, id) clustered",
		"primary key (id) nonclustered",
	} {
		for _, backfill := range backfills {
			t.Run(fmt.Sprint(pk, " ", backfill), func(t *testing.T) {
				if !kerneltype.IsNextGen() {
					tk.MustExec("set global tidb_enable_dist_task = off")
					tk.MustExec("set global tidb_ddl_enable_fast_reorg = " + backfill[0])
					tk.MustExec("set global tidb_enable_dist_task = " + backfill[1])
				}
				tk.MustExec("drop table if exists t")
				tk.MustExec("create table t (id bigint, k varchar(20) collate utf8mb4_general_ci, a int, s varchar(30) collate utf8mb4_unicode_ci, " +
					"dec1 decimal(20, 5), dt datetime(3), ts timestamp, j json, e enum('x', 'y'), bl blob, f double, u bigint unsigned, bt bit(9), " + pk + ")")
				tk.MustExec("begin")
				for i := range rowCount {
					if i%10 == 0 {
						tk.MustExec("insert into t (id, k, a) values (?, ?, ?)", i, fmt.Sprintf("K%d ", i), i%7)
						continue
					}
					tk.MustExec("insert into t values (?, ?, ?, ?, ?, '2026-01-02 03:04:05.678', '2026-01-02 03:04:05', ?, 'y', ?, ?, ?, ?)",
						i, fmt.Sprintf("k%d", i), i%7, fmt.Sprintf("Str%d ", i), fmt.Sprintf("-%d.125", i), fmt.Sprintf(`{"v": [%d]}`, i), fmt.Sprintf("b%d", i), float64(i)/3, i, i)
				}
				tk.MustExec("commit")

				next := rowCount
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
					// The last callback can still run after ALTER TABLE returns.
					if job.IsDone() || job.IsSynced() {
						return
					}
					next++
					tkw.MustExec("insert into t (id, k, a, s) values (?, ?, 1, 'concurrent')", next, fmt.Sprint(next))
					tkw.MustExec("update t set s = concat(s, 'x'), u = u + 1 where a = 1")
					tkw.MustExec("delete from t where id = ?", next-rowCount)
				})
				tk.MustExec("alter table t add index inc(a) include (s, u, j), add index iall(a, s(2)) include (*), add unique index u(id, k) include (*)")
				tk.MustExec("alter table t add column c1 varchar(10) not null default 'old' after id, add column c2 datetime default '2020-01-01 00:00:00'")
				testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")

				tk.MustExec("alter table t alter column c1 set default 'new'")
				tk.MustExec("insert into t (id, k, a) values (10000, 'z', 1)")
				tk.MustExec("admin check table t")
				for _, chunkRPC := range []string{"off", "on"} {
					tk.MustExec("set tidb_enable_chunk_rpc = " + chunkRPC)
					requireIndexOnlyResult(t, tk, "inc", "a, s, u, j", "a in (1, 2)")
					requireIndexOnlyResult(t, tk, "inc", "a, s", "a = 1 and u > 20")
					requireIndexOnlyResult(t, tk, "iall", "*", "a = 1")
					requireIndexOnlyResult(t, tk, "iall", "id, c1, c2", "a = 1 and c1 = 'old'")
					requireIndexOnlyResult(t, tk, "iall", "c1, count(*), max(c2), sum(dec1)", "a < 5 group by c1")
					requireIndexOnlyResult(t, tk, "u", "*", "id > 100")
				}
				tk.MustContainErrMsg("alter table t add unique index dup(a) include (s)", "for key 't.dup'")
				tk.MustExec("alter table t modify column u varchar(30), drop column c2")
				tk.MustExec("admin check table t")
				requireIndexOnlyResult(t, tk, "iall", "*", "a = 1")
				requireIndexOnlyResult(t, tk, "inc", "a, u, s", "a = 1")
			})
		}
	}
}

// TestIncludeAllWithoutOtherColumns adds a column to an index that had no column to include.
func TestIncludeAllWithoutOtherColumns(t *testing.T) {
	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	for _, pk := range []string{"", ", primary key (b, a) clustered"} {
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (a int, b varchar(10) collate utf8mb4_general_ci" + pk + ", index i(a, b) include (*), unique index u(b, a) include (*))")
		tk.MustExec("insert into t values (1, 'x'), (2, 'Y ')")
		requireIndexOnlyResult(t, tk, "i", "*", "a > 0")
		tk.MustExec("alter table t add column c int default 7, add column d int")
		tk.MustExec("insert into t values (3, 'z', 8, 9)")
		tk.MustExec("admin check table t")
		requireIndexOnlyResult(t, tk, "i", "*", "a > 0")
		requireIndexOnlyResult(t, tk, "u", "*", "b > ''")
	}
}
