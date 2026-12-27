// Copyright 2018 PingCAP, Inc.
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
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	"github.com/stretchr/testify/require"
)

func TestInsertOnDuplicateKeyWithBinlog(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	failpoint.Enable("github.com/pingcap/tidb/pkg/table/tblsession/forceWriteBinlog", "return")
	defer failpoint.Disable("github.com/pingcap/tidb/pkg/table/tblsession/forceWriteBinlog")
	testInsertOnDuplicateKey(t, tk)
}

func testInsertOnDuplicateKey(t *testing.T, tk *testkit.TestKit) {
	tk.MustExec("use test")

	tk.MustExec(`drop table if exists t1, t2;`)
	tk.MustExec(`create table t1(a1 bigint primary key, b1 bigint);`)
	tk.MustExec(`create table t2(a2 bigint primary key, b2 bigint);`)
	tk.MustExec(`insert into t1 values(1, 100);`)
	require.Equal(t, uint64(1), tk.Session().AffectedRows())
	tk.CheckLastMessage("")
	tk.MustExec(`insert into t2 values(1, 200);`)
	require.Equal(t, uint64(1), tk.Session().AffectedRows())
	tk.CheckLastMessage("")

	tk.MustExec(`insert into t1 select a2, b2 from t2 on duplicate key update b1 = a2;`)
	require.Equal(t, uint64(2), tk.Session().AffectedRows())
	tk.CheckLastMessage("Records: 1  Duplicates: 1  Warnings: 0")
	tk.MustQuery(`select * from t1;`).Check(testkit.Rows("1 1"))

	tk.MustExec(`insert into t1 select a2, b2 from t2 on duplicate key update b1 = b2;`)
	require.Equal(t, uint64(2), tk.Session().AffectedRows())
	tk.CheckLastMessage("Records: 1  Duplicates: 1  Warnings: 0")
	tk.MustQuery(`select * from t1;`).Check(testkit.Rows("1 200"))

	tk.MustExec(`insert into t1 select a2, b2 from t2 on duplicate key update a1 = a2;`)
	require.Equal(t, uint64(0), tk.Session().AffectedRows())
	tk.CheckLastMessage("Records: 1  Duplicates: 0  Warnings: 0")
	tk.MustQuery(`select * from t1;`).Check(testkit.Rows("1 200"))

	tk.MustExec(`insert into t1 select a2, b2 from t2 on duplicate key update b1 = 300;`)
	require.Equal(t, uint64(2), tk.Session().AffectedRows())
	tk.CheckLastMessage("Records: 1  Duplicates: 1  Warnings: 0")
	tk.MustQuery(`select * from t1;`).Check(testkit.Rows("1 300"))

	tk.MustExec(`insert into t1 values(1, 1) on duplicate key update b1 = 400;`)
	require.Equal(t, uint64(2), tk.Session().AffectedRows())
	tk.CheckLastMessage("")
	tk.MustQuery(`select * from t1;`).Check(testkit.Rows("1 400"))

	tk.MustExec(`insert into t1 select 1, 500 from t2 on duplicate key update b1 = 400;`)
	require.Equal(t, uint64(0), tk.Session().AffectedRows())
	tk.CheckLastMessage("Records: 1  Duplicates: 0  Warnings: 0")
	tk.MustQuery(`select * from t1;`).Check(testkit.Rows("1 400"))

	tk.MustExec(`drop table if exists t1, t2;`)
	tk.MustExec(`create table t1(a bigint primary key, b bigint);`)
	tk.MustExec(`create table t2(a bigint primary key, b bigint);`)
	tk.MustGetErrMsg(`insert into t1 select * from t2 on duplicate key update c = t2.b;`,
		`[planner:1054]Unknown column 'c' in 'field list'`)

	tk.MustExec(`drop table if exists t1, t2;`)
	tk.MustExec(`create table t1(a bigint primary key, b bigint);`)
	tk.MustExec(`create table t2(a bigint primary key, b bigint);`)
	tk.MustGetErrMsg(`insert into t1 select * from t2 on duplicate key update a = b;`,
		`[planner:1052]Column 'b' in field list is ambiguous`)

	tk.MustExec(`drop table if exists t1, t2;`)
	tk.MustExec(`create table t1(a bigint primary key, b bigint);`)
	tk.MustExec(`create table t2(a bigint primary key, b bigint);`)
	tk.MustGetErrMsg(`insert into t1 select * from t2 on duplicate key update c = b;`,
		`[planner:1054]Unknown column 'c' in 'field list'`)

	tk.MustExec(`drop table if exists t1, t2;`)
	tk.MustExec(`create table t1(a1 bigint primary key, b1 bigint);`)
	tk.MustExec(`create table t2(a2 bigint primary key, b2 bigint);`)
	tk.MustGetErrMsg(`insert into t1 select * from t2 on duplicate key update a1 = values(b2);`,
		`[planner:1054]Unknown column 'b2' in 'field list'`)

	tk.MustExec(`drop table if exists t1, t2;`)
	tk.MustExec(`create table t1(a1 bigint primary key, b1 bigint);`)
	tk.MustExec(`create table t2(a2 bigint primary key, b2 bigint);`)
	tk.MustExec(`insert into t1 values(1, 100);`)
	require.Equal(t, uint64(1), tk.Session().AffectedRows())
	tk.CheckLastMessage("")
	tk.MustExec(`insert into t2 values(1, 200);`)
	require.Equal(t, uint64(1), tk.Session().AffectedRows())
	tk.CheckLastMessage("")
	tk.MustExec(`insert into t1 select * from t2 on duplicate key update b1 = values(b1) + b2;`)
	require.Equal(t, uint64(2), tk.Session().AffectedRows())
	tk.CheckLastMessage("Records: 1  Duplicates: 1  Warnings: 0")
	tk.MustQuery(`select * from t1`).Check(testkit.Rows("1 400"))
	tk.MustExec(`insert into t1 select * from t2 on duplicate key update b1 = values(b1) + b2;`)
	require.Equal(t, uint64(0), tk.Session().AffectedRows())
	tk.CheckLastMessage("Records: 1  Duplicates: 0  Warnings: 0")
	tk.MustQuery(`select * from t1`).Check(testkit.Rows("1 400"))

	tk.MustExec(`drop table if exists t;`)
	tk.MustExec(`create table t(k1 bigint, k2 bigint, val bigint, primary key(k1, k2));`)
	tk.MustExec(`insert into t (val, k1, k2) values (3, 1, 2);`)
	require.Equal(t, uint64(1), tk.Session().AffectedRows())
	tk.CheckLastMessage("")
	tk.MustQuery(`select * from t;`).Check(testkit.Rows(`1 2 3`))
	tk.MustExec(`insert into t (val, k1, k2) select c, a, b from (select 1 as a, 2 as b, 4 as c) tmp on duplicate key update val = tmp.c;`)
	require.Equal(t, uint64(2), tk.Session().AffectedRows())
	tk.CheckLastMessage("Records: 1  Duplicates: 1  Warnings: 0")
	tk.MustQuery(`select * from t;`).Check(testkit.Rows(`1 2 4`))

	tk.MustExec(`drop table if exists t;`)
	tk.MustExec(`create table t(k1 double, k2 double, v double, primary key(k1, k2));`)
	tk.MustExec(`insert into t (v, k1, k2) select c, a, b from (select "3" c, "1" a, "2" b) tmp on duplicate key update v=c;`)
	require.Equal(t, uint64(1), tk.Session().AffectedRows())
	tk.CheckLastMessage("Records: 1  Duplicates: 0  Warnings: 0")
	tk.MustQuery(`select * from t;`).Check(testkit.Rows(`1 2 3`))
	tk.MustExec(`insert into t (v, k1, k2) select c, a, b from (select "3" c, "1" a, "2" b) tmp on duplicate key update v=c;`)
	require.Equal(t, uint64(0), tk.Session().AffectedRows())
	tk.CheckLastMessage("Records: 1  Duplicates: 0  Warnings: 0")
	tk.MustQuery(`select * from t;`).Check(testkit.Rows(`1 2 3`))

	tk.MustExec(`drop table if exists t1, t2;`)
	tk.MustExec(`create table t1(id int, a int, b int);`)
	tk.MustExec(`insert into t1 values (1, 1, 1);`)
	require.Equal(t, uint64(1), tk.Session().AffectedRows())
	tk.CheckLastMessage("")
	tk.MustExec(`insert into t1 values (2, 2, 1);`)
	require.Equal(t, uint64(1), tk.Session().AffectedRows())
	tk.CheckLastMessage("")
	tk.MustExec(`insert into t1 values (3, 3, 1);`)
	require.Equal(t, uint64(1), tk.Session().AffectedRows())
	tk.CheckLastMessage("")
	tk.MustExec(`create table t2(a int primary key, b int, unique(b));`)
	tk.MustExec(`insert into t2 select a, b from t1 order by id on duplicate key update a=t1.a, b=t1.b;`)
	require.Equal(t, uint64(5), tk.Session().AffectedRows())
	tk.CheckLastMessage("Records: 3  Duplicates: 2  Warnings: 0")
	tk.MustQuery(`select * from t2 order by a;`).Check(testkit.Rows(`3 1`))

	tk.MustExec(`drop table if exists t1, t2;`)
	tk.MustExec(`create table t1(id int, a int, b int);`)
	tk.MustExec(`insert into t1 values (1, 1, 1);`)
	require.Equal(t, uint64(1), tk.Session().AffectedRows())
	tk.CheckLastMessage("")
	tk.MustExec(`insert into t1 values (2, 1, 2);`)
	require.Equal(t, uint64(1), tk.Session().AffectedRows())
	tk.CheckLastMessage("")
	tk.MustExec(`insert into t1 values (3, 3, 1);`)
	require.Equal(t, uint64(1), tk.Session().AffectedRows())
	tk.CheckLastMessage("")
	tk.MustExec(`create table t2(a int primary key, b int, unique(b));`)
	tk.MustExec(`insert into t2 select a, b from t1 order by id on duplicate key update a=t1.a, b=t1.b;`)
	require.Equal(t, uint64(4), tk.Session().AffectedRows())
	tk.CheckLastMessage("Records: 3  Duplicates: 1  Warnings: 0")
	tk.MustQuery(`select * from t2 order by a;`).Check(testkit.Rows(`1 2`, `3 1`))

	tk.MustExec(`drop table if exists t1, t2;`)
	tk.MustExec(`create table t1(id int, a int, b int, c int);`)
	tk.MustExec(`insert into t1 values (1, 1, 1, 1);`)
	tk.MustExec(`insert into t1 values (2, 2, 1, 2);`)
	tk.MustExec(`insert into t1 values (3, 3, 2, 2);`)
	tk.MustExec(`insert into t1 values (4, 4, 2, 2);`)
	tk.MustExec(`create table t2(a int primary key, b int, c int, unique(b), unique(c));`)
	tk.MustExec(`insert into t2 select a, b, c from t1 order by id on duplicate key update b=t2.b, c=t2.c;`)
	require.Equal(t, uint64(2), tk.Session().AffectedRows())
	tk.CheckLastMessage("Records: 4  Duplicates: 0  Warnings: 0")
	tk.MustQuery(`select * from t2 order by a;`).Check(testkit.Rows(`1 1 1`, `3 2 2`))

	tk.MustExec(`drop table if exists t1`)
	tk.MustExec(`create table t1(a int primary key, b int);`)
	tk.MustExec(`insert into t1 values(1,1),(2,2),(3,3),(4,4),(5,5);`)
	require.Equal(t, uint64(5), tk.Session().AffectedRows())
	tk.CheckLastMessage("Records: 5  Duplicates: 0  Warnings: 0")
	tk.MustExec(`insert into t1 values(4,14),(5,15),(6,16),(7,17),(8,18) on duplicate key update b=b+10`)
	require.Equal(t, uint64(7), tk.Session().AffectedRows())
	tk.CheckLastMessage("Records: 5  Duplicates: 2  Warnings: 0")

	tk.MustExec("drop table if exists a, b")
	tk.MustExec("create table a(x int primary key)")
	tk.MustExec("create table b(x int, y int)")
	tk.MustExec("insert into a values(1)")
	tk.MustExec("insert into b values(1, 2)")
	tk.MustExec("insert into a select x from b ON DUPLICATE KEY UPDATE a.x=b.y")
	require.Equal(t, uint64(2), tk.Session().AffectedRows())
	tk.MustQuery("select * from a").Check(testkit.Rows("2"))

	// Test issue 28078.
	// Use different types of columns so that there's likely to be error if the types mismatches.
	tk.MustExec("drop table if exists a, b")
	tk.MustExec("create table a(id int, a1 timestamp, a2 varchar(10), a3 float, unique(id))")
	tk.MustExec("create table b(id int, b1 time, b2 varchar(10), b3 int)")
	tk.MustExec("insert into a values (1, '2022-01-04 07:02:04', 'a', 1.1), (2, '2022-01-04 07:02:05', 'b', 2.2)")
	tk.MustExec("insert into b values (2, '12:34:56', 'c', 10), (3, '01:23:45', 'd', 20)")
	tk.MustExec("insert into a (id) select id from b on duplicate key update a.a2 = b.b2, a.a3 = 3.3")
	require.Equal(t, uint64(3), tk.Session().AffectedRows())
	tk.MustQuery("select * from a").Check(testkit.RowsWithSep("/",
		"1/2022-01-04 07:02:04/a/1.1",
		"2/2022-01-04 07:02:05/c/3.3",
		"3/<nil>/<nil>/<nil>"))
	tk.MustExec("insert into a (id) select 4 from b where b3 = 20 on duplicate key update a.a3 = b.b3")
	require.Equal(t, uint64(1), tk.Session().AffectedRows())
	tk.MustQuery("select * from a").Check(testkit.RowsWithSep("/",
		"1/2022-01-04 07:02:04/a/1.1",
		"2/2022-01-04 07:02:05/c/3.3",
		"3/<nil>/<nil>/<nil>",
		"4/<nil>/<nil>/<nil>"))
	tk.MustExec("insert into a (a2, a3) select 'x', 1.2 from b on duplicate key update a.a2 = b.b3")
	require.Equal(t, uint64(2), tk.Session().AffectedRows())
	tk.MustQuery("select * from a").Check(testkit.RowsWithSep("/",
		"1/2022-01-04 07:02:04/a/1.1",
		"2/2022-01-04 07:02:05/c/3.3",
		"3/<nil>/<nil>/<nil>",
		"4/<nil>/<nil>/<nil>",
		"<nil>/<nil>/x/1.2",
		"<nil>/<nil>/x/1.2"))

	// Test issue 56829
	tk.MustExec(`
		CREATE TABLE cache (
			cache_key varchar(512) NOT NULL,
			updated_at datetime NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			expired_at datetime GENERATED ALWAYS AS (if(expires > 0, date_add(updated_at, interval expires second), date_add(updated_at, interval 99 year))) VIRTUAL,
			expires int(11),
			PRIMARY KEY (cache_key) /*T![clustered_index] CLUSTERED */,
			KEY idx_c_on_expired_at (expired_at)
		)`)
	tk.MustExec("INSERT INTO cache(cache_key, expires) VALUES ('2001-01-01 11:11:11', 60) ON DUPLICATE KEY UPDATE expires = expires + 1")
	tk.MustExec("select sleep(1)")
	tk.MustExec("INSERT INTO cache(cache_key, expires) VALUES ('2001-01-01 11:11:11', 60) ON DUPLICATE KEY UPDATE expires = expires + 1")
	tk.MustExec("admin check table cache")
	rs1 := tk.MustQuery("select cache_key, expired_at from cache use index() order by cache_key")
	rs2 := tk.MustQuery("select cache_key, expired_at from cache use index(idx_c_on_expired_at) order by cache_key")
	require.True(t, rs1.Equal(rs2.Rows()))

	// reproduce insert on duplicate key update bug under new row format.
	tk.MustExec(`drop table if exists t1`)
	tk.MustExec(`create table t1(c1 decimal(6,4), primary key(c1))`)
	tk.MustExec(`insert into t1 set c1 = 0.1`)
	tk.MustExec(`insert into t1 set c1 = 0.1 on duplicate key update c1 = 1`)
	tk.MustQuery(`select * from t1 use index(primary)`).Check(testkit.Rows(`1.0000`))
}

func TestAllocateContinuousRowID(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`use test`)
	tk.MustExec(`create table t1 (a int,b int, key I_a(a));`)
	var wg util.WaitGroupWrapper
	for i := range 5 {
		idx := i
		wg.Run(func() {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			for j := range 10 {
				k := strconv.Itoa(idx*100 + j)
				sql := "insert into t1(a,b) values (" + k + ", 2)"
				for range 20 {
					sql += ",(" + k + ",2)"
				}
				tk.MustExec(sql)
				q := "select _tidb_rowid from t1 where a=" + k
				rows := tk.MustQuery(q).Rows()
				require.Equal(t, 21, len(rows))
				last := 0
				for _, r := range rows {
					require.Equal(t, 1, len(r))
					v, err := strconv.Atoi(r[0].(string))
					require.Equal(t, nil, err)
					if last > 0 {
						require.Equal(t, v, last+1)
					}
					last = v
				}
			}
		})
	}
	wg.Wait()
}

func TestAutoRandomID(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`use test`)
	tk.MustExec(`drop table if exists ar`)
	tk.MustExec(`create table ar (id bigint key clustered auto_random, name char(10))`)

	tk.MustExec(`insert into ar(id) values (null)`)
	rs := tk.MustQuery(`select id from ar`)
	require.Equal(t, 1, len(rs.Rows()))
	firstValue, err := strconv.Atoi(rs.Rows()[0][0].(string))
	require.NoError(t, err)
	require.Greater(t, firstValue, 0)
	tk.MustQuery(`select last_insert_id()`).Check(testkit.Rows(fmt.Sprintf("%d", firstValue)))
	tk.MustExec(`delete from ar`)

	tk.MustExec(`insert into ar(id) values (0)`)
	rs = tk.MustQuery(`select id from ar`)
	require.Equal(t, 1, len(rs.Rows()))
	firstValue, err = strconv.Atoi(rs.Rows()[0][0].(string))
	require.NoError(t, err)
	require.Greater(t, firstValue, 0)
	tk.MustQuery(`select last_insert_id()`).Check(testkit.Rows(fmt.Sprintf("%d", firstValue)))
	tk.MustExec(`delete from ar`)

	tk.MustExec(`insert into ar(name) values ('a')`)
	rs = tk.MustQuery(`select id from ar`)
	require.Equal(t, 1, len(rs.Rows()))
	firstValue, err = strconv.Atoi(rs.Rows()[0][0].(string))
	require.NoError(t, err)
	require.Greater(t, firstValue, 0)
	tk.MustQuery(`select last_insert_id()`).Check(testkit.Rows(fmt.Sprintf("%d", firstValue)))

	tk.MustExec(`drop table ar`)
	tk.MustExec(`create table ar (id bigint key clustered auto_random(15), name char(10))`)
	overflowVal := 1 << (64 - 5)
	errMsg := fmt.Sprintf(autoid.AutoRandomRebaseOverflow, overflowVal, 1<<(64-16)-1)
	tk.MustContainErrMsg(fmt.Sprintf("alter table ar auto_random_base = %d", overflowVal), errMsg)
}

func TestMultiAutoRandomID(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`use test`)
	tk.MustExec(`drop table if exists ar`)
	tk.MustExec(`create table ar (id bigint key clustered auto_random, name char(10))`)

	tk.MustExec(`insert into ar(id) values (null),(null),(null)`)
	rs := tk.MustQuery(`select id from ar order by id`)
	require.Equal(t, 3, len(rs.Rows()))
	firstValue, err := strconv.Atoi(rs.Rows()[0][0].(string))
	require.NoError(t, err)
	require.Greater(t, firstValue, 0)
	require.Equal(t, fmt.Sprintf("%d", firstValue+1), rs.Rows()[1][0].(string))
	require.Equal(t, fmt.Sprintf("%d", firstValue+2), rs.Rows()[2][0].(string))
	tk.MustQuery(`select last_insert_id()`).Check(testkit.Rows(fmt.Sprintf("%d", firstValue)))
	tk.MustExec(`delete from ar`)

	tk.MustExec(`insert into ar(id) values (0),(0),(0)`)
	rs = tk.MustQuery(`select id from ar order by id`)
	require.Equal(t, 3, len(rs.Rows()))
	firstValue, err = strconv.Atoi(rs.Rows()[0][0].(string))
	require.NoError(t, err)
	require.Greater(t, firstValue, 0)
	require.Equal(t, fmt.Sprintf("%d", firstValue+1), rs.Rows()[1][0].(string))
	require.Equal(t, fmt.Sprintf("%d", firstValue+2), rs.Rows()[2][0].(string))
	tk.MustQuery(`select last_insert_id()`).Check(testkit.Rows(fmt.Sprintf("%d", firstValue)))
	tk.MustExec(`delete from ar`)

	tk.MustExec(`insert into ar(name) values ('a'),('a'),('a')`)
	rs = tk.MustQuery(`select id from ar order by id`)
	require.Equal(t, 3, len(rs.Rows()))
	firstValue, err = strconv.Atoi(rs.Rows()[0][0].(string))
	require.NoError(t, err)
	require.Greater(t, firstValue, 0)
	require.Equal(t, fmt.Sprintf("%d", firstValue+1), rs.Rows()[1][0].(string))
	require.Equal(t, fmt.Sprintf("%d", firstValue+2), rs.Rows()[2][0].(string))
	tk.MustQuery(`select last_insert_id()`).Check(testkit.Rows(fmt.Sprintf("%d", firstValue)))

	tk.MustExec(`drop table ar`)
}

func TestAutoRandomIDAllowZero(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`use test`)
	tk.MustExec(`drop table if exists ar`)
	tk.MustExec(`create table ar (id bigint key clustered auto_random, name char(10))`)

	rs := tk.MustQuery(`select @@session.sql_mode`)
	sqlMode := rs.Rows()[0][0].(string)
	tk.MustExec(fmt.Sprintf(`set session sql_mode="%s,%s"`, sqlMode, "NO_AUTO_VALUE_ON_ZERO"))

	tk.MustExec(`insert into ar(id) values (0)`)
	rs = tk.MustQuery(`select id from ar`)
	require.Equal(t, 1, len(rs.Rows()))
	firstValue, err := strconv.Atoi(rs.Rows()[0][0].(string))
	require.NoError(t, err)
	require.Equal(t, 0, firstValue)
	tk.MustQuery(`select last_insert_id()`).Check(testkit.Rows(fmt.Sprintf("%d", firstValue)))
	tk.MustExec(`delete from ar`)

	tk.MustExec(`insert into ar(id) values (null)`)
	rs = tk.MustQuery(`select id from ar`)
	require.Equal(t, 1, len(rs.Rows()))
	firstValue, err = strconv.Atoi(rs.Rows()[0][0].(string))
	require.NoError(t, err)
	require.Greater(t, firstValue, 0)
	tk.MustQuery(`select last_insert_id()`).Check(testkit.Rows(fmt.Sprintf("%d", firstValue)))

	tk.MustExec(`drop table ar`)
}
func TestInsertRuntimeStat(t *testing.T) {
	stats := &executor.InsertRuntimeStat{
		BasicRuntimeStats:    &execdetails.BasicRuntimeStats{},
		SnapshotRuntimeStats: nil,
		CheckInsertTime:      2 * time.Second,
		Prefetch:             1 * time.Second,
	}
	stats.BasicRuntimeStats.Record(5*time.Second, 1)
	require.Equal(t, "prepare: 3s, check_insert: {total_time: 2s, mem_insert_time: 1s, prefetch: 1s}", stats.String())
	require.Equal(t, stats.Clone().String(), stats.String())
	newStats := stats.Clone()
	newStats.(*executor.InsertRuntimeStat).BasicRuntimeStats.Record(5*time.Second, 1)
	stats.Merge(newStats)
	require.Equal(t, "prepare: 6s, check_insert: {total_time: 4s, mem_insert_time: 2s, prefetch: 2s}", stats.String())
	stats.FKCheckTime = time.Second
	require.Equal(t, "prepare: 6s, check_insert: {total_time: 4s, mem_insert_time: 2s, prefetch: 2s, fk_check: 1s}", stats.String())
}

func TestDuplicateEntryMessage(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	for _, enable := range []vardef.ClusteredIndexDefMode{vardef.ClusteredIndexDefModeOn, vardef.ClusteredIndexDefModeOff, vardef.ClusteredIndexDefModeIntOnly} {
		tk.Session().GetSessionVars().EnableClusteredIndex = enable
		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t(a int, b char(10), unique key(b)) collate utf8mb4_general_ci;")
		tk.MustExec("insert into t value (34, '12Ak');")
		tk.MustGetErrMsg("insert into t value (34, '12Ak');", "[kv:1062]Duplicate entry '12Ak' for key 't.b'")

		tk.MustExec("begin optimistic;")
		tk.MustExec("insert into t value (34, '12ak');")
		tk.MustExec("delete from t where b = '12ak';")
		tk.MustGetErrMsg("commit;", "previous statement: delete from t where b = '12ak';: [kv:1062]Duplicate entry '12ak' for key 't.b'")

		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t (a datetime primary key);")
		tk.MustExec("insert into t values ('2020-01-01');")
		tk.MustGetErrMsg("insert into t values ('2020-01-01');", "[kv:1062]Duplicate entry '2020-01-01 00:00:00' for key 't.PRIMARY'")

		tk.MustExec("begin optimistic;")
		tk.MustExec("insert into t values ('2020-01-01');")
		tk.MustExec("delete from t where a = '2020-01-01';")
		tk.MustGetErrMsg("commit;", "previous statement: delete from t where a = '2020-01-01';: [kv:1062]Duplicate entry '2020-01-01 00:00:00' for key 't.PRIMARY'")

		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t (a int primary key );")
		tk.MustExec("insert into t value (1);")
		tk.MustGetErrMsg("insert into t value (1);", "[kv:1062]Duplicate entry '1' for key 't.PRIMARY'")

		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t (a datetime unique);")
		tk.MustExec("insert into t values ('2020-01-01');")
		tk.MustGetErrMsg("insert into t values ('2020-01-01');", "[kv:1062]Duplicate entry '2020-01-01 00:00:00' for key 't.a'")

		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t (a datetime, b int, c varchar(10), primary key (a, b, c)) collate utf8mb4_general_ci;")
		tk.MustExec("insert into t values ('2020-01-01', 1, 'aSDd');")
		tk.MustGetErrMsg("insert into t values ('2020-01-01', 1, 'ASDD');", "[kv:1062]Duplicate entry '2020-01-01 00:00:00-1-ASDD' for key 't.PRIMARY'")

		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t (a datetime, b int, c varchar(10), unique key (a, b, c)) collate utf8mb4_general_ci;")
		tk.MustExec("insert into t values ('2020-01-01', 1, 'aSDd');")
		tk.MustGetErrMsg("insert into t values ('2020-01-01', 1, 'ASDD');", "[kv:1062]Duplicate entry '2020-01-01 00:00:00-1-ASDD' for key 't.a'")

		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t (a char(10) collate utf8mb4_unicode_ci, b char(20) collate utf8mb4_general_ci, c int(11), primary key (a, b, c), unique key (a));")
		tk.MustExec("insert ignore into t values ('$', 'C', 10);")
		tk.MustExec("insert ignore into t values ('$', 'C', 10);")
		tk.MustQuery("show warnings;").Check(testkit.RowsWithSep("|", "Warning|1062|Duplicate entry '$-C-10' for key 't.PRIMARY'"))

		tk.MustExec("begin pessimistic;")
		tk.MustExec("insert into t values ('a7', 'a', 10);")
		tk.MustGetErrMsg("insert into t values ('a7', 'a', 10);", "[kv:1062]Duplicate entry 'a7-a-10' for key 't.PRIMARY'")
		tk.MustExec("rollback;")

		// Test for large unsigned integer handle.
		// See https://github.com/pingcap/tidb/issues/12420.
		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t(a bigint unsigned primary key);")
		tk.MustExec("insert into t values(18446744073709551615);")
		tk.MustGetErrMsg("insert into t values(18446744073709551615);", "[kv:1062]Duplicate entry '18446744073709551615' for key 't.PRIMARY'")
	}

	tk.MustExec("rollback")
	// Local duplicate checks must escape binary values just like commit and locking errors.
	for _, tc := range []struct {
		columnType string
		value      string
		key        string
	}{
		{"binary(16)", "x'a1b2c3d400f6a7b8c9d0e1f2a3b4c5d6'", `1-\xA1\xB2\xC3\xD4\x00\xF6\xA7\xB8\xC9\xD0\xE1\xF2\xA3\xB4\xC5\x`},
		{"varbinary(16)", "x'a1b2c3d400f6a7b8c9d0e1f2a3b4c5d6'", `1-\xA1\xB2\xC3\xD4\x00\xF6\xA7\xB8\xC9\xD0\xE1\xF2\xA3\xB4\xC5\x`},
		{"bit(16)", "b'1000000100000000'", `1-\x81\x00-p`},
		{"varbinary(4)", "x'41004200'", `1-A\x00B\x00-p`},
		{"varchar(16)", "'中文'", "1-中文-p"},
	} {
		for _, index := range []struct {
			definition string
			name       string
		}{
			{"unique key k (firm, cu, product)", "k"},
			{"primary key (firm, cu, product) clustered", "PRIMARY"},
		} {
			for _, mode := range []string{"optimistic", "pessimistic"} {
				t.Run(tc.columnType+"/"+index.name+"/"+mode, func(t *testing.T) {
					tk := testkit.NewTestKit(t, store)
					defer tk.Session().Close()
					tk.MustExec("use test")
					tk.MustExec("drop table if exists t")
					tk.MustExec(fmt.Sprintf("create table t (firm bigint not null, cu %s not null, product varchar(255) not null, %s)", tc.columnType, index.definition))
					insert := fmt.Sprintf("insert into t values (1, %s, 'p')", tc.value)
					expected := fmt.Sprintf("[kv:1062]Duplicate entry '%s' for key 't.%s'", tc.key, index.name)

					tk.MustExec("begin " + mode)
					tk.MustExec(insert)
					tk.MustGetErrMsg(insert, expected)
					tk.MustExec("commit")

					// Check the same conflict against the committed row.
					tk.MustExec("begin " + mode)
					if mode == "optimistic" {
						tk.MustExec(insert)
						require.ErrorContains(t, tk.ExecToErr("commit"), expected)
					} else {
						tk.MustGetErrMsg(insert, expected)
					}
					tk.MustExec("rollback")

					tk.MustExec(fmt.Sprintf("insert into t values (2, %s, 'p')", tc.value))
					tk.MustExec("begin " + mode)
					tk.MustGetErrMsg("update t set firm=1 where firm=2", expected)
					tk.MustExec("rollback")
					tk.MustQuery("select firm from t order by firm").Check(testkit.Rows("1", "2"))

					tk.MustExec("delete from t")
					tk.MustExec("begin " + mode)
					tk.MustGetErrMsg(fmt.Sprintf("insert into t values (1, %s, 'p'), (1, %s, 'p')", tc.value, tc.value), expected)
					tk.MustExec("rollback")
					tk.MustQuery("select count(*) from t").Check(testkit.Rows("0"))
				})
			}
		}
	}
}

func TestGlobalTempTableParallel(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`use test`)
	tk.MustExec("drop table if exists temp_test")
	tk.MustExec("create global temporary table temp_test(id int primary key auto_increment) on commit delete rows")
	defer tk.MustExec("drop table if exists temp_test")

	threads := 8
	loops := 1
	var wg util.WaitGroupWrapper

	insertFunc := func() {
		newTk := testkit.NewTestKit(t, store)
		newTk.MustExec("use test")
		newTk.MustExec("begin")
		for range loops {
			newTk.MustExec("insert temp_test value(0)")
			newTk.MustExec("insert temp_test value(0), (0)")
		}
		maxID := strconv.Itoa(loops * 3)
		newTk.MustQuery("select max(id) from temp_test").Check(testkit.Rows(maxID))
		newTk.MustExec("commit")
	}

	for range threads {
		wg.Run(insertFunc)
	}
	wg.Wait()
}

func TestInsertLockUnchangedKeys(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk2.MustExec("use test")

	for _, shouldLock := range []bool{false} {
		for _, tt := range []struct {
			name          string
			ddl           string
			dml           string
			isClusteredPK bool
		}{
			{
				"replace-pk",
				"create table t (c int primary key clustered)",
				"replace into t values (1)",
				true,
			},
			{
				"replace-uk",
				"create table t (c int unique key)",
				"replace into t values (1)",
				false,
			},
			{
				"insert-ignore-pk",
				"create table t (c int primary key clustered)",
				"insert ignore into t values (1)",
				true,
			},
			{
				"insert-ignore-uk",
				"create table t (c int unique key)",
				"insert ignore into t values (1)",
				false,
			},
			{
				"insert-update-pk",
				"create table t (c int primary key clustered)",
				"insert into t values (1) on duplicate key update c = values(c)",
				true,
			},
			{
				"insert-update-uk",
				"create table t (c int unique key)",
				"insert into t values (1) on duplicate key update c = values(c)",
				false,
			},
		} {
			t.Run(
				tt.name+"-"+strconv.FormatBool(shouldLock), func(t *testing.T) {
					tk1.MustExec(fmt.Sprintf("set @@tidb_lock_unchanged_keys = %v", shouldLock))
					tk1.MustExec("drop table if exists t")
					tk1.MustExec(tt.ddl)
					tk1.MustExec("insert into t values (1)")
					tk1.MustExec("begin")
					tk1.MustExec(tt.dml)
					errCh := make(chan error)
					go func() {
						_, err := tk2.Exec("insert into t values (1)")
						errCh <- err
					}()
					select {
					case <-errCh:
						if shouldLock {
							require.Failf(t, "txn2 is not blocked by %q", tt.dml)
						}
						close(errCh)
					case <-time.After(200 * time.Millisecond):
						if !shouldLock && !tt.isClusteredPK {
							require.Failf(t, "txn2 is blocked by %q", tt.dml)
						}
					}
					tk1.MustExec("commit")
					<-errCh
					tk1.MustQuery("select * from t").Check(testkit.Rows("1"))
				},
			)
		}
	}
}

func TestMySQLInsertID(t *testing.T) {
	// mysql_insert_id() differs from LAST_INSERT_ID()
	// See https://github.com/pingcap/tidb/issues/55965
	// mysql_insert_id() is got from tk.Session().LastInsertID()
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`use test`)
	tk.MustExec("drop table if exists tb")
	tk.MustExec("create table tb(pk int primary key auto_increment, a int, b int, unique(a))")
	defer tk.MustExec("drop table if exists tb")

	tk.MustExec("insert into tb (a, b) values (1, 1) on duplicate key update b = values(b)")
	require.Equal(t, tk.Session().LastInsertID(), uint64(1))

	tk.MustExec("insert into tb (a, b) values (2, 2) on duplicate key update b = values(b)")
	require.Equal(t, tk.Session().LastInsertID(), uint64(2))

	// If there is an AUTO_INCREMENT column in the table and there were some explicit successfully
	// inserted values or some updated values, return the last of the inserted or updated values.
	// Ref https://dev.mysql.com/doc/c-api/5.7/en/mysql-insert-id.html#:~:text=When%20called%20after%20an%20INSERT%20...%20ON,of%20the%20inserted%20or%20updated%20values
	tk.MustExec("insert into tb (a, b) values (1, 2) on duplicate key update b = values(b)")
	require.Equal(t, tk.Session().LastInsertID(), uint64(1))
	tk.MustQuery("select LAST_INSERT_ID()").Check(testkit.Rows("2"))

	tk.MustQuery("select * from tb").Sort().Check(testkit.Rows("1 1 2", "2 2 2"))

	// When the new row and the old row are exactly the same (no inserted or updated values), mysql_insert_id() is 0
	tk.MustExec("insert into tb (a, b) values (1, 2) on duplicate key update b = 2")
	require.Equal(t, tk.Session().LastInsertID(), uint64(0))
	tk.MustQuery("select LAST_INSERT_ID()").Check(testkit.Rows("2"))

	// When the value of auto increment column is assigned explicitly, LAST_INSERT_ID() is unchanged.
	// mysql_insert_id() is set to the explicit assigned value.
	tk.MustExec("insert into tb values (6, 6, 6)")
	require.Equal(t, tk.Session().LastInsertID(), uint64(6))
	tk.MustQuery("select LAST_INSERT_ID()").Check(testkit.Rows("2"))

	// Update statement touches neigher mysql_insert_id() nor LAST_INSERT_ID()
	tk.MustExec("update tb set b = 7, pk = pk + 1 where b = 6")
	require.Equal(t, tk.Session().LastInsertID(), uint64(0))
	tk.MustQuery("select LAST_INSERT_ID()").Check(testkit.Rows("2"))

	// How to distinguish LAST_INSERT_ID() and mysql_insert_id()?
	// In a word, LAST_INSERT_ID() is always get from auto allocated value, while mysql_insert_id() can be
	// auto allocated or explicited specified.

	// Another scenario mentioned by @lcwangcao
	// What's the behaviour when transaction conflict involved?
	tk.MustExec("truncate table tb")
	tk.MustExec("insert into tb (a, b) values (1, 1), (2, 2)")

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk1.MustExec("begin")
	tk1.MustExec("update tb set b = 2 where a = 1")
	go func() {
		time.Sleep(100 * time.Millisecond)
		tk1.MustExec("commit")
	}()
	// The first time this will update one row.
	// Then transaction conflict and retry, in the second time it modify nothing.
	tk.MustExec("insert into tb(a, b) values(1,2) on duplicate key update b = 2;")
	require.Equal(t, tk.Session().LastInsertID(), uint64(0))
}

func TestInsertNullInNonStrictMode(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id int primary key, col1 varchar(10) not null default '')")
	tk.MustExec("create table t2 (id int primary key, col1 varchar(10))")
	tk.MustExec("insert into t2 values (1, null)")
	tk.MustExec("insert ignore into t1 values(5, null)")

	tk.MustExec("set session sql_mode = ''")

	err := tk.ExecToErr("insert into t1 values(1, null)")
	require.EqualError(t, err, table.ErrColumnCantNull.GenWithStackByArgs("col1").Error())

	err = tk.ExecToErr("insert into t1 set id = 1, col1 = null")
	require.EqualError(t, err, table.ErrColumnCantNull.GenWithStackByArgs("col1").Error())

	err = tk.ExecToErr("insert t1 VALUES (5, 5) ON DUPLICATE KEY UPDATE col1 = null")
	require.EqualError(t, err, table.ErrColumnCantNull.GenWithStackByArgs("col1").Error())

	tk.MustExec("insert into t1 select * from t2")
	tk.MustExec("insert into t1 values(2, null), (3, 3), (4, 4)")
	tk.MustExec("update t1 set col1 = null where id = 3")
	tk.MustExec("insert ignore t1 VALUES (4, 4) ON DUPLICATE KEY UPDATE col1 = null")
	tk.MustQuery("select * from t1").Check(testkit.RowsWithSep("|", "1|", "2|", "3|", "4|", "5|"))
}

func TestInsertLargeRow(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	ver := tk.MustQuery("select tidb_version()").Rows()[0][0].(string)
	if !strings.Contains(ver, "Store: unistore") {
		t.Skipf("Only support 'Store: unistore'\n%s", ver)
	}
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, b longtext)")
	tk.MustExec("set tidb_txn_entry_size_limit = 1<<23")
	// the unistore arena blocksize is 8MB (8388608 bytes), so Unistore cannot handle larger rows than that!
	// since a row cannot span multiple arena blocks.
	tk.MustContainErrMsg("insert into t values (1, REPEAT('t',8388493))", "unistore lock entry too big")
}

func TestInsertDuplicateToGeneratedColumns(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`
		CREATE TABLE tmv (
  			J1 json,
			J2 json GENERATED ALWAYS AS (j1) VIRTUAL,
  			UNIQUE KEY i1 ((cast(j1 as signed array))),
  			KEY i2 ((cast(j2 as signed array))))`)
	tk.MustExec("insert into tmv set j1 = '[1]'")
	tk.MustExec("insert ignore into tmv set j1 = '[1]' on duplicate key update j1 = '[2]'")
	for _, enabled := range []bool{false, true} {
		tk.MustExec(fmt.Sprintf("set @@tidb_enable_fast_table_check = %v", enabled))
		tk.MustExec("admin check table tmv;")
	}

	tk.MustExec(`
		CREATE TABLE ttime (
			id int primary key,
			t1 datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			t2 datetime GENERATED ALWAYS AS (date_add(t1, interval 1 day)) VIRTUAL,
			t3 datetime GENERATED ALWAYS AS (date_add(t2, interval 1 day)) VIRTUAL,
			t4 datetime GENERATED ALWAYS AS (date_sub(t2, interval 10 MINUTE)) VIRTUAL,
			UNIQUE KEY i1 (t1),
			UNIQUE KEY i2 (t2),
			UNIQUE KEY i3 (id, t3),
			KEY i4 (t4))`)
	tk.MustExec(`insert into ttime set id = 1, t1 = "2011-12-20 17:15:50"`)
	tk.MustExec("insert into ttime set id = 1 on duplicate key update id = 2")
	for _, enabled := range []bool{false, true} {
		tk.MustExec(fmt.Sprintf("set @@tidb_enable_fast_table_check = %v", enabled))
		tk.MustExec("admin check table ttime;")
	}
}

func TestInsertNullIntoNotNullGenerated(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec(`create table t3(
		id int primary key,
		c1 varchar(16) default null,
		c2 varchar(16) GENERATED ALWAYS AS (concat(c1, c1)) VIRTUAL NOT NULL,
		KEY idx (c2)
	)`)
	tk.ExecToErr(`insert into t3 set id = 2, c1 = null`)
	tk.MustExec(`insert into t3(id, c1) values(1, "aaaa")`)
	tk.MustExec(`insert ignore into t3 set id = 1, c1 = "bbbb" on duplicate key update id = 2, c1 = null`)

	// The following behavior is strange, but it is compatible with MySQL.
	// update is failed because c2 is null
	tk.ExecToErr(`insert into t3 set id = 2, c1 = "cccc" on duplicate key update c1 = "dddd"`)

	// But this row can't be deleted by c2 is null
	tk.MustExec(`delete from t3 where c2 is null`)
	rs := tk.MustQuery(`select * from t3`).Rows()
	require.Len(t, rs, 1)

	// We need to delete it by c2 = ""
	tk.MustExec(`delete from t3 where c2 = ""`)
	tk.MustQuery(`select * from t3`).Check(testkit.Rows())
}

// geometryRows returns each value as upper-case hex; a geometry column gives its stored value.
func geometryRows(tk *testkit.TestKit, sql string, args ...any) []string {
	rows := tk.MustQuery(sql, args...).Rows()
	out := make([]string, 0, len(rows))
	for _, row := range rows {
		cells := make([]string, 0, len(row))
		for _, c := range row {
			s := c.(string)
			if s != "<nil>" {
				s = strings.ToUpper(hex.EncodeToString([]byte(s)))
			}
			cells = append(cells, s)
		}
		out = append(out, strings.Join(cells, " "))
	}
	return out
}

// TestGeometryBinaryBoundary stores bare values, MySQL 9.7.2's bytes, in geometry columns.
func TestGeometryBinaryBoundary(t *testing.T) {
	const (
		// POINT(1 2) at SRID 0.
		point0, storedPoint0 = "000000000101000000000000000000F03F0000000000000040",
			"01000000000101000000000000000000F03F0000000000000040"
		// POINT(1 2) at 4326: latitude 1, longitude 2.
		point4326, storedPoint4326 = "E610000001010000000000000000000040000000000000F03F",
			"01E610000001010000000000000000000040000000000000F03F"
		// POINT(3 4) and POINT(5 6) at SRID 0.
		point34, storedPoint34 = "00000000010100000000000000000008400000000000001040",
			"0100000000010100000000000000000008400000000000001040"
		point56, storedPoint56 = "00000000010100000000000000000014400000000000001840",
			"0100000000010100000000000000000014400000000000001840"
		// LINESTRING(0 0,1 1) at SRID 0.
		line0, storedLine0 = "0000000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F",
			"010000000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F"
		// MULTIPOINT((1 2)) at SRID 0.
		multiPoint0, storedMultiPoint0 = "000000000104000000010000000101000000000000000000F03F0000000000000040",
			"01000000000104000000010000000101000000000000000000F03F0000000000000040"
		// GEOMETRYCOLLECTION EMPTY at SRID 0.
		emptyCollection0, storedEmptyCollection0 = "00000000010700000000000000", "0100000000010700000000000000"
		// POINT(-200 1) at SRID 12345, outside the catalog.
		point12345, storedPoint12345 = "39300000010100000000000000000069C0000000000000F03F",
			"0139300000010100000000000000000069C0000000000000F03F"
	)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE g (id INT PRIMARY KEY, g GEOMETRY, p POINT SRID 4326, q POINT SRID 0, gc GEOMETRYCOLLECTION)")

	// Bare literals on INSERT, INSERT ... SET and REPLACE.
	tk.MustExec("INSERT INTO g (id, g) VALUES (1, 0x" + point0 + ")")
	tk.MustExec("INSERT INTO g (id, p, gc) VALUES (2, 0x" + point4326 + ", 0x" + multiPoint0 + "), (3, NULL, 0x" + emptyCollection0 + ")")
	tk.MustExec("INSERT INTO g SET id = 4, g = 0x" + line0 + ", q = X'" + point34 + "'")
	tk.MustExec("REPLACE INTO g (id, g) VALUES (5, 0x" + point12345 + ")")
	tk.MustExec("INSERT INTO g (id, p) VALUES (?, ?)", 6, mustDecodeHex(t, point4326))
	tk.MustExec("PREPARE ins FROM 'INSERT INTO g (id, q) VALUES (?, ?)'")
	tk.MustExec("SET @id = 7, @v = 0x" + point56)
	tk.MustExec("EXECUTE ins USING @id, @v")
	all := "SELECT g, p, q, gc FROM g ORDER BY id"
	require.Equal(t, []string{
		storedPoint0 + " <nil> <nil> <nil>",
		"<nil> " + storedPoint4326 + " <nil> " + storedMultiPoint0,
		"<nil> <nil> <nil> " + storedEmptyCollection0,
		storedLine0 + " <nil> " + storedPoint34 + " <nil>",
		// No range check outside the catalog.
		storedPoint12345 + " <nil> <nil> <nil>",
		"<nil> " + storedPoint4326 + " <nil> <nil>",
		"<nil> <nil> " + storedPoint56 + " <nil>",
	}, geometryRows(tk, all))

	// 1416; MySQL 9.7.2 agrees except on NaN, infinite and out-of-range coordinates.
	for _, v := range []string{
		"0x" + point0[:len(point0)-2],                          // a byte short
		"0x" + point0 + "00",                                   // a byte long
		"0x0000000000000000013FF00000000000004000000000000000", // big-endian WKB
		"0x" + storedLine0,                                     // the wrong subtype, stored
		"0x" + line0,                                           // the wrong subtype
		"0x000000000101000000000000000000F87F0000000000000040", // NaN
		"'POINT(1 2)'",
		"''",
		"1",
	} {
		tk.MustGetErrCode("INSERT INTO g (id, q) VALUES (10, "+v+")", errno.ErrCantCreateGeometryObject)
	}
	tk.MustGetErrCode("INSERT INTO g (id, gc) VALUES (10, 0x"+point0+")", errno.ErrCantCreateGeometryObject)
	// Not a constant.
	tk.MustGetErrCode("INSERT INTO g SET id = 10, q = CONCAT(0x0001, id)", errno.ErrCantCreateGeometryObject)
	tk.MustGetErrCode("INSERT INTO g (id, p) VALUES (10, 0x"+point0+")", errno.ErrWrongSRIDForColumn)
	tk.MustGetErrCode("INSERT INTO g (id, q) VALUES (10, 0x"+point4326+")", errno.ErrWrongSRIDForColumn)
	// Latitude 100 and longitude 200 at 4326.
	tk.MustGetErrCode("INSERT INTO g (id, g) VALUES (10, 0xE6100000010100000000000000000000400000000000005940)", errno.ErrCantCreateGeometryObject)
	tk.MustGetErrCode("INSERT INTO g (id, g) VALUES (10, 0xE610000001010000000000000000006940000000000000F03F)", errno.ErrCantCreateGeometryObject)
	// IGNORE and the SQL mode leave them errors, as in MySQL 9.7.2.
	tk.MustGetErrCode("INSERT IGNORE INTO g (id, q) VALUES (10, 0x0001)", errno.ErrCantCreateGeometryObject)
	tk.MustGetErrCode("INSERT IGNORE INTO g (id, p) VALUES (10, 0x"+point0+")", errno.ErrWrongSRIDForColumn)
	tk.MustGetErrCode("UPDATE IGNORE g SET q = 0x0001 WHERE id = 4", errno.ErrCantCreateGeometryObject)
	tk.MustGetErrCode("INSERT INTO g (id, g) VALUES (1, NULL) ON DUPLICATE KEY UPDATE g = 0x0001", errno.ErrCantCreateGeometryObject)
	tk.MustGetErrCode("REPLACE INTO g (id, g) VALUES (1, 0x0001)", errno.ErrCantCreateGeometryObject)
	tk.MustExec("SET sql_mode = ''")
	tk.MustGetErrCode("INSERT INTO g (id, q) VALUES (10, 0x0001)", errno.ErrCantCreateGeometryObject)
	tk.MustExec("SET sql_mode = DEFAULT")
	require.Len(t, geometryRows(tk, all), 7)

	// The point-update fast path, its batch form and a cached plan.
	update := "UPDATE g SET q = 0x" + point56 + " WHERE id = 4"
	require.Contains(t, tk.MustQuery("EXPLAIN " + update).Rows()[1][0], "Point_Get")
	tk.MustExec(update)
	q47 := "SELECT q FROM g WHERE id IN (4, 7) ORDER BY id"
	require.Equal(t, []string{storedPoint56, storedPoint56}, geometryRows(tk, q47))
	tk.MustExec("UPDATE g SET q = 0x" + point34 + " WHERE id IN (4, 7)")
	require.Equal(t, []string{storedPoint34, storedPoint34}, geometryRows(tk, q47))
	tk.MustExec("PREPARE upd FROM 'UPDATE g SET q = ? WHERE id = ?'")
	tk.MustExec("SET @v = 0x" + point56 + ", @id = 4")
	tk.MustExec("EXECUTE upd USING @v, @id")
	tk.MustExec("SET @id = 7")
	tk.MustExec("EXECUTE upd USING @v, @id")
	tk.MustQuery("SELECT @@last_plan_from_cache").Check(testkit.Rows("1"))
	require.Equal(t, []string{storedPoint56, storedPoint56}, geometryRows(tk, q47))
	tk.MustGetErrCode("UPDATE g SET p = 0x"+point0+" WHERE id = 2", errno.ErrWrongSRIDForColumn)
	tk.MustExec("UPDATE g SET q = 0x" + point34 + " WHERE gc IS NOT NULL")
	tk.MustExec("INSERT INTO g (id, q) VALUES (1, NULL) ON DUPLICATE KEY UPDATE q = 0x" + point56)
	tk.MustGetErrCode("INSERT INTO g (id) VALUES (2) ON DUPLICATE KEY UPDATE p = 0x"+point0, errno.ErrWrongSRIDForColumn)
	tk.MustGetErrCode("INSERT IGNORE INTO g (id) VALUES (2) ON DUPLICATE KEY UPDATE p = 0x"+point0, errno.ErrWrongSRIDForColumn)
	// VALUES() and a column are stored values already.
	tk.MustExec("INSERT INTO g (id, g) VALUES (5, 0x" + point0 + ") ON DUPLICATE KEY UPDATE g = VALUES(g), q = q")
	tk.MustExec("UPDATE g SET gc = gc, q = q WHERE id = 2")
	require.Equal(t, []string{
		storedPoint0 + " <nil> " + storedPoint56 + " <nil>",
		"<nil> " + storedPoint4326 + " " + storedPoint34 + " " + storedMultiPoint0,
		"<nil> <nil> " + storedPoint34 + " " + storedEmptyCollection0,
		storedLine0 + " <nil> " + storedPoint56 + " <nil>",
		storedPoint0 + " <nil> <nil> <nil>",
		"<nil> " + storedPoint4326 + " <nil> <nil>",
		"<nil> <nil> " + storedPoint56 + " <nil>",
	}, geometryRows(tk, all))

	// Values typed GEOMETRY are checked against the target column, not converted.
	tk.MustExec("CREATE TABLE g2 LIKE g")
	tk.MustExec("INSERT INTO g2 SELECT * FROM g")
	require.Equal(t, geometryRows(tk, all), geometryRows(tk, "SELECT g, p, q, gc FROM g2 ORDER BY id"))
	tk.MustExec("CREATE TABLE pts (id INT PRIMARY KEY, p POINT)")
	tk.MustExec("INSERT INTO pts SELECT id, g FROM g WHERE id IN (1, 5)")
	tk.MustExec("INSERT INTO pts VALUES (2, (SELECT p FROM g WHERE id = 2))")
	tk.MustGetErrCode("INSERT INTO pts SELECT id, g FROM g WHERE id = 4", errno.ErrCantCreateGeometryObject)
	tk.MustGetErrCode("INSERT INTO g2 (id, p) SELECT 10, q FROM g WHERE id = 1", errno.ErrWrongSRIDForColumn)
	tk.MustExec("UPDATE g2, g SET g2.q = g.q WHERE g2.id = g.id + 1")
	require.Equal(t, []string{
		storedPoint0, storedPoint4326, storedPoint0,
	}, geometryRows(tk, "SELECT p FROM pts ORDER BY id"))
	require.Equal(t, []string{
		storedPoint56, storedPoint56, storedPoint34, storedPoint34, storedPoint56, "<nil>", "<nil>",
	}, geometryRows(tk, "SELECT q FROM g2 ORDER BY id"))
	// A BLOB holds the bare value.
	tk.MustExec("CREATE TABLE b (id INT PRIMARY KEY, b BLOB)")
	tk.MustExec("INSERT INTO b VALUES (1, 0x" + point0 + "), (2, 0x0001)")
	tk.MustExec("INSERT INTO pts SELECT id + 10, b FROM b WHERE id = 1")
	tk.MustExec("UPDATE pts, b SET pts.p = b.b WHERE pts.id = 2 AND b.id = 1")
	tk.MustGetErrCode("INSERT INTO pts SELECT id + 10, b FROM b WHERE id = 2", errno.ErrCantCreateGeometryObject)
	require.Equal(t, []string{storedPoint0, storedPoint0}, geometryRows(tk, "SELECT p FROM pts WHERE id IN (2, 11) ORDER BY id"))

	// Sorting, grouping and joins go by the stored bytes, so SRID first, as in MySQL.
	tk.MustExec("DELETE FROM g2")
	tk.MustExec("INSERT INTO g2 (id, g) VALUES (1, 0x" + line0 + "), (2, 0x" + point4326 + "), (3, 0x" + point0 + "), (4, 0x" + line0 + "), (5, NULL)")
	tk.MustQuery("SELECT id FROM g2 ORDER BY g, id").Check(testkit.Rows("5", "3", "1", "4", "2"))
	tk.MustQuery("SELECT id FROM g2 ORDER BY g DESC, id LIMIT 2").Check(testkit.Rows("2", "1"))
	tk.MustQuery("SELECT id, ROW_NUMBER() OVER (ORDER BY g, id) FROM g2 ORDER BY id").Check(
		testkit.Rows("1 3", "2 5", "3 2", "4 4", "5 1"))
	require.Equal(t, []string{"<nil> 31", storedPoint0 + " 31", storedLine0 + " 32", storedPoint4326 + " 31"},
		geometryRows(tk, "SELECT g, COUNT(*) FROM g2 GROUP BY g ORDER BY g"))
	require.Equal(t, []string{"<nil>", storedPoint0, storedLine0, storedPoint4326},
		geometryRows(tk, "SELECT DISTINCT g FROM g2 ORDER BY g"))
	// MIN and MAX refuse a geometry.
	tk.MustGetErrCode("SELECT MIN(g) FROM g2", errno.ErrWrongArguments)
	tk.MustGetErrCode("SELECT MAX(g) FROM g2", errno.ErrWrongArguments)
	for _, hint := range []string{"HASH_JOIN(a, b)", "MERGE_JOIN(a, b)"} {
		tk.MustQuery("SELECT /*+ " + hint + " */ a.id, b.id FROM g2 a JOIN g2 b ON a.g = b.g AND a.id <= b.id ORDER BY a.id, b.id").Check(
			testkit.Rows("1 1", "1 4", "2 2", "3 3", "4 4"))
	}
	tk.MustQuery("SELECT id FROM g WHERE g IN (SELECT g FROM g2) ORDER BY id").Check(testkit.Rows("1", "4", "5"))
	tk.MustQuery("SELECT id FROM g2 WHERE g = (SELECT g FROM g WHERE id = 1) ORDER BY id").Check(testkit.Rows("3"))
	tk.MustQuery("SELECT id, g = ALL (SELECT g FROM g2 WHERE id IN (1, 4)), g <> ANY (SELECT g FROM g2 WHERE id IN (1, 4)) FROM g2 WHERE id IN (1, 3) ORDER BY id").Check(
		testkit.Rows("1 1 0", "3 0 1"))
	require.Equal(t, []string{"<nil>", storedPoint0, storedLine0, storedPoint4326},
		geometryRows(tk, "SELECT g FROM g UNION SELECT g FROM g2 ORDER BY g"))
	tk.MustExec("INSERT INTO g2 (id, g) SELECT id + 10, g FROM g2 WHERE g IS NOT NULL UNION ALL SELECT id + 20, g FROM g WHERE id = 1")
	tk.MustQuery("SELECT COUNT(*) FROM g2 a JOIN g2 b ON a.g = b.g AND a.id + 10 = b.id").Check(testkit.Rows("4"))

	tk.MustExec("DELETE FROM g2 WHERE id = 21")
	tk.MustExec("DELETE FROM g2 WHERE g IS NULL")
	tk.MustExec("DELETE a FROM g2 a JOIN g b ON a.g = b.g WHERE b.id = 4")
	tk.MustQuery("SELECT id FROM g2 ORDER BY id").Check(testkit.Rows("2", "3", "12", "13"))
	tk.MustExec("ADMIN CHECK TABLE g2")

	// 3673 for NULL, 1364 for no value, whatever IGNORE and the SQL mode (MySQL 9.7.2).
	tk.MustExec("CREATE TABLE nn (id INT PRIMARY KEY, g GEOMETRY NOT NULL)")
	tk.MustExec("INSERT INTO nn VALUES (1, 0x" + point0 + ")")
	for _, sqlMode := range []string{"DEFAULT", "''"} {
		tk.MustExec("SET sql_mode = " + sqlMode)
		for _, sql := range []string{
			"INSERT INTO nn VALUES (2, NULL)",
			"INSERT IGNORE INTO nn VALUES (2, NULL)",
			"INSERT INTO nn SELECT 2, NULL",
			"INSERT IGNORE INTO nn SELECT 2, NULL",
			"REPLACE INTO nn VALUES (1, NULL)",
			"UPDATE nn SET g = NULL",
			"UPDATE IGNORE nn SET g = NULL",
			"UPDATE nn SET g = NULL WHERE id = 1",
			"INSERT INTO nn VALUES (1, 0x" + point0 + ") ON DUPLICATE KEY UPDATE g = NULL",
			"INSERT IGNORE INTO nn VALUES (1, 0x" + point0 + ") ON DUPLICATE KEY UPDATE g = NULL",
			"INSERT IGNORE INTO nn VALUES (1, NULL) ON DUPLICATE KEY UPDATE g = 0x" + point0,
		} {
			tk.MustGetErrCode(sql, errno.ErrBadNullNotIgnored)
		}
		for _, sql := range []string{
			"INSERT INTO nn (id) VALUES (2)",
			"INSERT IGNORE INTO nn (id) VALUES (2)",
			"INSERT IGNORE INTO nn (id) SELECT 2",
			"INSERT IGNORE INTO nn (id) VALUES (1) ON DUPLICATE KEY UPDATE id = 3",
		} {
			tk.MustGetErrCode(sql, errno.ErrNoDefaultForField)
		}
	}
	tk.MustExec("SET sql_mode = DEFAULT")
	require.Equal(t, []string{"31 " + storedPoint0}, geometryRows(tk, "SELECT id, g FROM nn"))
}

// TestGeometryStoredFormatBack stores a geometry's bare value back in a geometry column.
func TestGeometryStoredFormatBack(t *testing.T) {
	const (
		// POINT(1 2) at SRID 0 and at 4326, and LINESTRING(0 0,1 1) at SRID 0.
		point0, storedPoint0 = "000000000101000000000000000000F03F0000000000000040",
			"01000000000101000000000000000000F03F0000000000000040"
		point4326, storedPoint4326 = "E610000001010000000000000000000040000000000000F03F",
			"01E610000001010000000000000000000040000000000000F03F"
		line0, storedLine0 = "0000000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F",
			"010000000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F"
		// POINT Z(1 2 3) at SRID 0.
		pointZ, storedPointZ = "000000000101000080000000000000F03F00000000000000400000000000000840",
			"01000000000101000080000000000000F03F00000000000000400000000000000840"
	)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE g (id INT PRIMARY KEY, g GEOMETRY, p POINT SRID 4326, l LINESTRING)")
	tk.MustExec("INSERT INTO g VALUES (1, 0x" + point0 + ", 0x" + point4326 + ", 0x" + line0 + "), (2, NULL, NULL, NULL)")
	tk.MustQuery("SELECT HEX(g), LENGTH(p), HEX(l) FROM g WHERE id = 1").Check(testkit.Rows(point0 + " 25 " + line0))
	all := "SELECT g, p, l FROM g ORDER BY id"
	row1 := storedPoint0 + " " + storedPoint4326 + " " + storedLine0

	// By the general path and the point-update fast path.
	tk.MustExec("INSERT INTO g (id) VALUES (3), (4)")
	tk.MustExec("UPDATE g a JOIN g b ON b.id = 1 SET a.g = UNHEX(HEX(b.g)), a.p = CONCAT(b.p), a.l = UNHEX(HEX(b.l)) WHERE a.id = 3")
	update := "UPDATE g SET g = 0x" + point0 + ", p = 0x" + point4326 + ", l = 0x" + line0 + " WHERE id = 4"
	require.Contains(t, tk.MustQuery("EXPLAIN " + update).Rows()[1][0], "Point_Get")
	tk.MustExec(update)
	require.Equal(t, []string{row1, row1}, geometryRows(tk, "SELECT g, p, l FROM g WHERE id IN (3, 4) ORDER BY id"))
	tk.MustExec("DELETE FROM g WHERE id IN (3, 4)")

	// Through a parameter, a user variable and a BLOB.
	tk.MustExec("INSERT INTO g (id, l) VALUES (?, ?)", 5, mustDecodeHex(t, line0))
	tk.MustExec("SET @v = (SELECT g FROM g WHERE id = 1), @id = 6")
	tk.MustQuery("SELECT HEX(@v)").Check(testkit.Rows(point0))
	tk.MustExec("PREPARE ins FROM 'INSERT INTO g (id, g) VALUES (?, ?)'")
	tk.MustExec("EXECUTE ins USING @id, @v")
	tk.MustExec("CREATE TABLE b (id INT PRIMARY KEY, b BLOB)")
	tk.MustExec("INSERT INTO b SELECT id, p FROM g WHERE id = 1")
	tk.MustQuery("SELECT HEX(b) FROM b").Check(testkit.Rows(point4326))
	tk.MustExec("INSERT INTO g (id, p) SELECT id + 6, b FROM b")
	tk.MustExec("UPDATE g, b SET g.p = b.b WHERE g.id = 2")
	tk.MustExec("INSERT INTO g (id, g) VALUES (8, 0x" + pointZ + ")")
	require.Equal(t, []string{
		row1,
		"<nil> " + storedPoint4326 + " <nil>",
		"<nil> <nil> " + storedLine0,
		storedPoint0 + " <nil> <nil>",
		"<nil> " + storedPoint4326 + " <nil>",
		storedPointZ + " <nil> <nil>",
	}, geometryRows(tk, all))

	// A stored value is not a bare value.
	tk.MustGetErrCode("UPDATE g SET l = UNHEX(HEX(g)) WHERE id = 1", errno.ErrCantCreateGeometryObject)
	tk.MustGetErrCode("UPDATE g SET p = UNHEX(HEX(g)) WHERE id = 1", errno.ErrWrongSRIDForColumn)
	tk.MustGetErrCode("UPDATE IGNORE g SET p = UNHEX(HEX(g))", errno.ErrWrongSRIDForColumn)
	for _, v := range []string{
		storedPoint0,
		// LINESTRING(0 0), which MySQL 9.7.2 rejects.
		"0000000001020000000100000000000000000000000000000000000000",
		// POLYGON((0 0,1 0,0 0)).
		"00000000010300000001000000030000000000000000000000000000000000000000000000000000F03F00000000000000000000000000000000",
		// Latitude 100 at 4326.
		"E6100000010100000000000000000000400000000000005940",
		// A byte short.
		point0[:len(point0)-2],
	} {
		tk.MustGetErrCode("INSERT INTO g (id, g) VALUES (10, 0x"+v+")", errno.ErrCantCreateGeometryObject)
		tk.MustGetErrCode("INSERT IGNORE INTO g (id, g) VALUES (10, 0x"+v+")", errno.ErrCantCreateGeometryObject)
	}
	// MySQL 9.7.2 takes a ring that is not closed.
	tk.MustExec("INSERT INTO g (id, g) VALUES (10, 0x000000000103000000010000000400000000000000000000000000000000000000000000000000F03F0000000000000000000000000000F03F000000000000F03F0000000000000000000000000000F03F)")
	tk.MustExec("INSERT INTO g (id, g) SELECT 11, UNHEX(HEX(g)) FROM g WHERE id = 10")
	tk.MustQuery("SELECT COUNT(g), COUNT(DISTINCT g) FROM g WHERE id IN (10, 11)").Check(testkit.Rows("2 1"))
	tk.MustExec("ADMIN CHECK TABLE g")
}

// TestGeometryBytes checks that a geometry used as bytes is its bare value on every read path.
func TestGeometryBytes(t *testing.T) {
	const (
		// POINT(1 2) at SRID 0: MySQL's bytes.
		p = "000000000101000000000000000000F03F0000000000000040"
		// POINT Z(1 2 3) at SRID 4326.
		z = "E61000000101000080000000000000F03F00000000000000400000000000000840"
		// LINESTRING(0 0,1 1) at SRID 0.
		l = "0000000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F"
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
	// Mixed with another type, a function that can return its argument reads the bare value.
	tk.MustQuery("select hex(if(id > 0, g, 'x')), hex(coalesce(g, 0x00)) from g where id = 1").Check(testkit.Rows(p + " " + p))
	tk.MustQuery("select hex(group_concat(g)) from g where id = 1").Check(testkit.Rows(p))
	tk.MustQuery("select hex(lag(g, 0, 'x') over ()) from g where id = 1").Check(testkit.Rows(p))
	// A MASK function masks the bare value and returns bytes, which a geometry column checks.
	tk.MustExec("create table ml (id int primary key, l linestring)")
	tk.MustExec("insert into ml values (1, x'" + l + "')")
	tk.MustQuery("select hex(mask_partial(l, 10, 0, 'X')) from ml").Check(testkit.Rows(l[:20] + strings.Repeat("58", 35)))
	tk.MustGetErrCode("insert into ml select 2, mask_partial(l, 10, 0, 'X') from ml", errno.ErrCantCreateGeometryObject)

	// Union scan: rows written in the open transaction.
	tk.MustExec("begin")
	tk.MustExec("insert into g (id, g) values (3, x'" + p + "')")
	tk.MustQuery("select id, hex(g) from g where id >= 1 order by id").Check(testkit.Rows("1 "+p, "2 "+z, "3 "+p))
	tk.MustQuery("select hex(g) from g where id = 3").Check(testkit.Rows(p))
	tk.MustExec("rollback")

	// Comparison with bytes, and the bytes assigned back.
	tk.MustQuery("select id from g where g = x'" + p + "'").Check(testkit.Rows("1"))
	tk.MustExec("create table v (g geometry, v varchar(100) collate utf8mb4_general_ci)")
	tk.MustExec("insert into v values (x'000000000101000000410000000000003F000000000000003F', x'000000000101000000610000000000003F000000000000003F')")
	tk.MustQuery("select coercibility(g), g = v, v = g, g in (v) from v").Check(testkit.Rows("2 0 0 0"))
	tk.MustExec("insert into g (id, g) values (0, x'" + p + "')")
	tk.MustExec("update g a join g b on b.id = 2 set a.g = unhex(hex(b.g)) where a.id = 0")
	tk.MustQuery("select hex(g) from g where id = 0").Check(testkit.Rows(z))

	// Into a BLOB column.
	tk.MustExec("update g set b = g")
	tk.MustQuery("select hex(b) from g where id = 1").Check(testkit.Rows(p))
	tk.MustExec("insert into g (id, b) select 10 + id, g from g where id <= 2")
	tk.MustQuery("select hex(b) from g where id = 12").Check(testkit.Rows(z))

	// Into a user variable, typed as SET types it.
	tk.MustExec("set @s = (select g from g where id = 1)")
	tk.MustQuery("select hex(@a := g) from g where id = 1").Check(testkit.Rows(p))
	for _, v := range []string{"s", "a"} {
		tp, ok := tk.Session().GetSessionVars().GetUserVarType(v)
		require.True(t, ok, v)
		require.Equal(t, "longblob BINARY", tp.String(), v)
	}

	// Into a generated column of another type, only through an explicit cast.
	tk.MustExec("create table m (id int, g geometry, x blob as (null) virtual)")
	for _, ddl := range []string{
		"create table x (g geometry, b blob as (g) virtual)",
		"create table x (g geometry, b varbinary(100) as (g) stored)",
		"create table x (g geometry, j json as (ifnull(g, g)) virtual)",
		"alter table m add column y blob as (g) virtual",
		"alter table m add column y varbinary(100) as (if(id > 0, g, null)) stored",
		"alter table m modify column x blob as (g) virtual",
		"alter table m change column x y blob as (g) virtual",
	} {
		tk.MustGetErrCode(ddl, errno.ErrNotSupportedYet)
	}
	tk.MustExec("create table c (g geometry, b varbinary(100) as (cast(g as binary)) stored, v blob as (concat(g)) virtual)")
	tk.MustExec("alter table c add column w blob as (cast(g as binary)) virtual")
	tk.MustExec("insert into c (g) values (x'" + p + "')")
	tk.MustQuery("select hex(b), hex(v), hex(w) from c").Check(testkit.Rows(p + " " + p + " " + p))

	// SRID first, as in MySQL.
	tk.MustQuery("select id from g where id <= 2 order by g, id").Check(testkit.Rows("1", "0", "2"))
	tk.MustQuery("select count(*), count(distinct g) from g where id <= 2").Check(testkit.Rows("3 2"))
	tk.MustQuery("select hex(g), count(*) from g where id <= 2 group by g order by g").Check(testkit.Rows(p+" 1", z+" 2"))

	tk.MustQuery("select id from g where g is null order by id").Check(testkit.Rows("10", "11", "12"))
	tk.MustQuery("explain format = 'brief' select id from g where g is null").CheckNotContain("geometry_to_bare")

	// A UNION of two subtypes.
	tk.MustExec("create table u (p point, l linestring)")
	tk.MustExec("insert into u values (x'" + p + "', x'" + l + "')")
	tk.MustQuery("select hex(g) from (select p as g from u union all select l from u) t order by length(g)").Check(testkit.Rows(p, l))
	tk.MustQuery("select hex(g) from (select p as g from u union select l from u) t order by length(g)").Check(testkit.Rows(p, l))
}

// TestGeometryDefaultExpression checks a geometry default like a given value, as MySQL 9.7.2.
func TestGeometryDefaultExpression(t *testing.T) {
	const point0, storedPoint0 = "000000000101000000000000000000F03F0000000000000040",
		"01000000000101000000000000000000F03F0000000000000040"
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE t (id INT PRIMARY KEY, n INT, p POINT DEFAULT (rand()))")
	for _, sqlMode := range []string{"DEFAULT", "''"} {
		tk.MustExec("SET sql_mode = " + sqlMode)
		for _, sql := range []string{
			"INSERT INTO t (id) VALUES (1)",
			"INSERT INTO t VALUES (1, 1, DEFAULT)",
			"INSERT INTO t SET id = 1",
			"INSERT INTO t SET id = 1, n = id + 1",
			"REPLACE INTO t (id) VALUES (1)",
			"INSERT INTO t (id) SELECT 1",
			"INSERT IGNORE INTO t (id) VALUES (1)",
			"INSERT IGNORE INTO t SET id = 1, n = id + 1",
		} {
			tk.MustGetErrCode(sql, errno.ErrCantCreateGeometryObject)
		}
	}
	tk.MustExec("SET sql_mode = DEFAULT")
	// A row that sets p does not use the default; before that, p reads as NULL (MySQL 9.7.2).
	tk.MustExec("INSERT INTO t VALUES (1, NULL, NULL)")
	tk.MustExec("INSERT INTO t SET id = 2, n = p IS NULL, p = 0x" + point0)
	tk.MustExec("INSERT INTO t SET id = 3, p = NULL, n = p IS NULL")
	tk.MustExec("INSERT INTO t (id, p) VALUES (4, 0x" + point0 + ")")
	tk.MustGetErrCode("UPDATE t SET p = DEFAULT WHERE id = 1", errno.ErrCantCreateGeometryObject)
	tk.MustGetErrCode("UPDATE IGNORE t SET p = DEFAULT", errno.ErrCantCreateGeometryObject)
	tk.MustGetErrCode("INSERT INTO t VALUES (1, NULL, NULL) ON DUPLICATE KEY UPDATE p = DEFAULT", errno.ErrCantCreateGeometryObject)
	require.Equal(t, []string{"31 <nil> <nil>", "32 31 " + storedPoint0, "33 31 <nil>", "34 <nil> " + storedPoint0},
		geometryRows(tk, "SELECT id, n, p FROM t ORDER BY id"))

	// ADD COLUMN evaluates the default once and fails; MySQL 9.7.2 does so only with rows.
	tk.MustExec("CREATE TABLE e (id INT PRIMARY KEY)")
	for _, tbl := range []string{"t", "e"} {
		for _, col := range []string{
			"g POINT DEFAULT (str_to_date('2020-01-01', '%Y-%m-%d'))",
			"g GEOMETRY NOT NULL DEFAULT (date_format(now(), '%Y-%m-%d'))",
		} {
			tk.MustGetErrCode("ALTER TABLE "+tbl+" ADD COLUMN "+col, errno.ErrCantCreateGeometryObject)
		}
	}
	tk.MustQuery("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = 'test' AND table_name IN ('t', 'e')").Check(testkit.Rows("4"))
}

func mustDecodeHex(t *testing.T, s string) []byte {
	b, err := hex.DecodeString(s)
	require.NoError(t, err)
	return b
}
