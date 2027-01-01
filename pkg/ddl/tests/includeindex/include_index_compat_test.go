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

package includeindex

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/backend/encode"
	lightningkv "github.com/pingcap/tidb/pkg/lightning/backend/kv"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/rowcodec"
	"github.com/stretchr/testify/require"
)

func newKit(t *testing.T) (*testkit.TestKit, kv.Storage) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	return tk, store
}

func getTable(t *testing.T, tk *testkit.TestKit, name string) table.Table {
	tbl, err := domain.GetDomain(tk.Session()).InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr(name))
	require.NoError(t, err)
	return tbl
}

func TestIncludeIndexRecoverAndCleanup(t *testing.T) {
	tk, store := newKit(t)
	for _, pk := range []string{
		"id int primary key, k varchar(10) collate utf8mb4_general_ci",
		"id int, k varchar(10) collate utf8mb4_general_ci primary key clustered",
		"id int, k varchar(10) collate utf8mb4_general_ci, primary key (id, k) clustered",
		"id int, k varchar(10) collate utf8mb4_general_ci",
	} {
		for _, idx := range []string{"index i(a) include (*)", "index i(a, id) include (b)", "unique index i(a, k) include (b, c)", "index i(b(1), k) include (b)"} {
			tk.MustExec("drop table if exists t")
			tk.MustExec("create table t (" + pk + ", a int, b varchar(10) collate utf8mb4_general_ci, c int, " + idx + ")")
			tk.MustExec("insert into t values (1, 'K1', 1, 'Bb', 1), (2, 'k2', 2, 'B', 2), (3, 'K3', 3, null, 3)")
			tbl := getTable(t, tk, "t")
			info := tbl.Meta()
			idxPrefix := tablecodec.EncodeTableIndexPrefix(info.ID, info.FindIndexByName("i").ID)
			deleteOne := func(prefix kv.Key) {
				txn, err := store.Begin()
				require.NoError(t, err)
				it, err := txn.Iter(prefix, prefix.PrefixNext())
				require.NoError(t, err)
				require.True(t, it.Valid())
				require.NoError(t, txn.Delete(it.Key().Clone()))
				require.NoError(t, txn.Commit(context.Background()))
			}
			deleteOne(idxPrefix)
			require.Error(t, tk.ExecToErr("admin check table t"), pk+idx)
			tk.MustQuery("admin recover index t i").Check(testkit.Rows("1 3"))
			tk.MustExec("admin check table t")
			deleteOne(tablecodec.GenTableRecordPrefix(info.ID))
			require.Error(t, tk.ExecToErr("admin check table t"), pk+idx)
			tk.MustQuery("admin cleanup index t i").Check(testkit.Rows("1"))
			tk.MustExec("admin check table t")
		}
	}
}

func TestIncludeIndexExchangePartition(t *testing.T) {
	tk, _ := newKit(t)
	cols := "id int primary key, a int, index i(a) include (*)"
	tk.MustExec("create table pt (" + cols + ") partition by range (id) (partition p0 values less than (100), partition p1 values less than (200))")
	tk.MustExec("create table nt (" + cols + ")")
	tk.MustExec("insert into pt values (1, 1), (101, 1)")
	tk.MustExec("insert into nt values (2, 1)")
	tk.MustExec("alter table pt add column c int default 7")
	tk.MustExec("alter table nt add column c int default 7")
	tk.MustExec("alter table pt exchange partition p0 with table nt")
	for _, tbl := range []string{"pt", "nt"} {
		requireIndexOnly(tk, t, tbl, "i", "*", "a = 1")
		tk.MustExec("admin check table " + tbl)
	}
	tk.MustQuery("select id, c from pt use index(i) where a = 1").Sort().Check(testkit.Rows("101 7", "2 7"))

	tk.MustExec("create table n2 like nt")
	tk.MustExec("alter table n2 drop index i")
	tk.MustExec("alter table n2 add index i(a) include (c)")
	tk.MustGetErrCode("alter table pt exchange partition p0 with table n2", 1736)
	tk.MustExec("create table n3 like nt")
	tk.MustExec("alter table n3 drop index i")
	tk.MustExec("alter table n3 add index i(a)")
	tk.MustGetErrCode("alter table pt exchange partition p0 with table n3", 1736)

	// The rows of pt without c would become NULL.
	tk.MustExec("create table n5 (id int primary key, a int, c int default 7, index i(a) include (*))")
	tk.MustGetErrCode("alter table pt exchange partition p0 with table n5", 1731)

	// Only the entries of one of the tables can miss c.
	tk.MustExec("create table n4 like nt")
	require.False(t, getTable(t, tk, "n4").Meta().Indices[0].IncludeColumns[1].AddedLater)
	tk.MustExec("insert into n4 values (3, 1, 8)")
	tk.MustExec("alter table pt exchange partition p0 with table n4")
	info := getTable(t, tk, "n4").Meta()
	require.True(t, info.Indices[0].IncludeColumns[1].AddedLater)

	tk.MustExec("alter table pt reorganize partition p0, p1 into (partition q values less than (300))")
	requireIndexOnly(tk, t, "pt", "i", "*", "a = 1")
	tk.MustExec("admin check table pt")
	tk.MustExec("alter table pt remove partitioning")
	requireIndexOnly(tk, t, "pt", "i", "*", "a = 1")
	tk.MustExec("alter table pt partition by hash(id) partitions 3")
	requireIndexOnly(tk, t, "pt", "i", "*", "a = 1")
	tk.MustExec("alter table pt add unique index g(a, id) include (c) global")
	requireIndexOnly(tk, t, "pt", "g", "*", "a = 1")
	tk.MustExec("alter table pt truncate partition p1")
	requireIndexOnly(tk, t, "pt", "g", "*", "a = 1")
	tk.MustExec("admin check table pt")
}

func TestIncludeIndexGeneratedAndPartialAndExpression(t *testing.T) {
	tk, _ := newKit(t)
	tk.MustExec("create table t (id int primary key, a int, b int, v int as (a + b) virtual, s int as (a * b) stored, j json, key iv(a) include (v, s), key ip(a) include (b) where b > 1, key ie((a + 1)) include (b))")
	tk.MustExec("insert into t (id, a, b, j) values (1, 1, 1, '[1,2]'), (2, 1, 2, '[2]'), (3, null, 3, null)")
	tk.MustExec("update t set b = 5 where id = 1")
	requireIndexOnly(tk, t, "t", "iv", "id, a, v, s", "a = 1")
	requireIndexOnly(tk, t, "t", "ip", "id, a, b", "a = 1 and b > 1")
	tk.MustQuery("select id, b from t use index(ie) where a + 1 = 2").Sort().Check(testkit.Rows("1 5", "2 2"))
	tk.MustContainErrMsg("alter table t add index im((cast(j as signed array)), a) include (b)", "multi-valued index")
	tk.MustExec("admin check table t")
	require.Error(t, tk.ExecToErr("alter table t modify column v bigint as (a + b + 1) virtual"))
	require.Error(t, tk.ExecToErr("alter table t modify column v bigint as (a + b) virtual"))
	tk.MustExec("delete from t where id = 2")
	tk.MustExec("admin check table t")
}

func TestIncludeIndexMisc(t *testing.T) {
	tk, _ := newKit(t)
	// Multi-schema change that adds a column together with an index that includes it.
	tk.MustExec("create table t (id int primary key, a int, b int)")
	tk.MustExec("insert into t values (1, 1, 1), (2, 1, 2)")
	tk.MustExec("alter table t add column c int default 3, add index i(a) include (c), rename column b to bb, add index j(a) include (*)")
	requireIndexOnly(tk, t, "t", "i", "id, a, c", "a = 1")
	requireIndexOnly(tk, t, "t", "j", "*", "a = 1")
	tk.MustExec("admin check table t")

	// SHOW CREATE TABLE round trip, CREATE TABLE LIKE.
	ddl := tk.MustQuery("show create table t").Rows()[0][1].(string)
	require.Contains(t, ddl, "/*T![include_index] INCLUDE (`c`) */")
	require.Contains(t, ddl, "/*T![include_index] INCLUDE (*) */")
	tk.MustExec("create table t2 like t")
	tk.MustExec("drop table t")
	tk.MustExec(ddl)
	require.Equal(t, ddl, tk.MustQuery("show create table t").Rows()[0][1])
	tk.MustExec("insert into t values (1, 1, 1, 1), (2, 1, 2, 2)")
	tk.MustExec("insert into t2 select * from t")
	requireIndexOnly(tk, t, "t2", "j", "*", "a = 1")

	// Aggregation that reads one included column.
	tk.MustExec("insert into t values (9, 1, null, null)")
	for _, agg := range []string{"count(c)", "count(bb)", "count(*)", "sum(c)", "max(c)"} {
		requireIndexOnly(tk, t, "t", "j", agg, "a = 1")
		requireIndexOnly(tk, t, "t", "j", agg, "true")
	}
	tk.MustExec("delete from t where id = 9")

	// Prepared plan cache.
	tk.MustExec("prepare s from 'select c from t use index(i) where a = ? and c > ?'")
	tk.MustExec("set @a = 1, @c = 1, @d = 0")
	tk.MustQuery("execute s using @a, @c").Check(testkit.Rows("2"))
	tk.MustQuery("execute s using @a, @d").Sort().Check(testkit.Rows("1", "2"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))

	// ON DUPLICATE KEY UPDATE, REPLACE, INSERT IGNORE on a unique index.
	tk.MustExec("create table u (id int primary key, a int, b int, unique index i(a) include (b))")
	tk.MustExec("insert into u values (1, 1, 1), (2, 2, 2), (3, null, 3), (4, null, 4)")
	tk.MustGetErrMsg("insert into u values (5, 1, 9)", "[kv:1062]Duplicate entry '1' for key 'u.i'")
	tk.MustExec("insert ignore into u values (5, 1, 9)")
	tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1062 Duplicate entry '1' for key 'u.i'"))
	tk.MustExec("insert into u values (5, 1, 9) on duplicate key update b = 9")
	tk.MustExec("insert ignore into u values (6, 2, 9)")
	tk.MustExec("replace into u values (7, 2, 7)")
	requireIndexOnly(tk, t, "u", "i", "*", "a >= 1 or a is null")
	tk.MustQuery("select a, b from u where a = 2").Check(testkit.Rows("2 7"))
	tk.MustQuery("select b from u where a in (1, 2)").Sort().Check(testkit.Rows("7", "9"))
	tk.MustExec("admin check table u")

	// Pessimistic transaction with uncommitted data, index join and index merge.
	tk.MustExec("begin pessimistic")
	tk.MustExec("insert into u values (8, 8, 8)")
	tk.MustExec("update u set b = 10 where a = 1")
	tk.MustExec("delete from u where a = 2")
	requireIndexOnly(tk, t, "u", "i", "a, b", "a >= 1")
	tk.MustQuery("select /*+ inl_join(u) */ t.id, u.b from t join u on t.id = u.a").Sort().Check(testkit.Rows("1 10"))
	tk.MustQuery("select /*+ inl_hash_join(u) */ t.id, u.b from t join u on t.id = u.a").Sort().Check(testkit.Rows("1 10"))
	tk.MustExec("commit")
	tk.MustExec("admin check table u")
	tk.MustExec("alter table u add index ib(b)")
	tk.MustQuery("select /*+ use_index_merge(u, i, ib) */ id, b from u where a = 1 or b = 8").Sort().Check(testkit.Rows("1 10", "8 8"))

	// Temporary tables and cached tables.
	for _, tp := range []string{"temporary table tmp", "global temporary table gt"} {
		opt := ""
		if tp[0] == 'g' {
			opt = " on commit delete rows"
		}
		name := tp[len(tp)-3:]
		if tp[0] == 'g' {
			name = "gt"
		}
		tk.MustExec("create " + tp + " (id int primary key, a int, b int, index i(a) include (b))" + opt)
		tk.MustExec("begin")
		tk.MustExec("insert into " + name + " values (1, 1, 1), (2, 1, 2)")
		tk.MustExec("update " + name + " set b = 3 where id = 1")
		requireIndexOnly(tk, t, name, "i", "*", "a = 1")
		tk.MustExec("commit")
	}
	tk.MustExec("alter table u cache")
	for range 3 {
		tk.MustQuery("select a, b from u use index(i) where a = 1").Check(testkit.Rows("1 10"))
	}
	tk.MustExec("alter table u nocache")

	// Statistics.
	tk.MustExec("analyze table u")
	tk.MustQuery("select a, b from u use index(i) where a = 1").Check(testkit.Rows("1 10"))

	// Hypothetical index.
	tk.MustExec("create table h (a int, b int, c int)")
	tk.MustExec("create index hi on h(a) include (b)")
	tk.MustExec("drop index hi on h")
	tk.MustExec("create index hi type hypo on h(a) include (b)")
	require.NotContains(t, tk.MustQuery("explain select b from h use index(hi) where a = 1").String(), "TableRowIDScan")

	// Definitions that are rejected.
	for _, s := range []string{
		"create table e (a int, b int, primary key (a) include (b))",
		"create table e (a int, b int, index i(a) include (x))",
		"create table e (a int, b int, index i(a) include (a))",
		"create table e (a int, b int, index i(a) include (b, b))",
		"create table e (a int, b int, index i(a) include (b(3)))",
	} {
		require.Error(t, tk.ExecToErr(s), s)
	}
}

// indexEntries returns the entries of an index without the prefix of the keys, which has the
// table ID and the index ID.
func indexEntries(t *testing.T, store kv.Storage, tbl table.Table, idxName string) (keys, values [][]byte) {
	prefix := tablecodec.EncodeTableIndexPrefix(tbl.Meta().ID, tbl.Meta().FindIndexByName(idxName).ID)
	txn, err := store.Begin()
	require.NoError(t, err)
	defer func() { require.NoError(t, txn.Rollback()) }()
	it, err := txn.Iter(prefix, prefix.PrefixNext())
	require.NoError(t, err)
	defer it.Close()
	for it.Valid() {
		keys = append(keys, bytes.Clone(it.Key()[len(prefix):]))
		values = append(values, bytes.Clone(it.Value()))
		require.NoError(t, it.Next())
	}
	return keys, values
}

// TestEntriesOfOtherIndexesUnchanged checks that the support of included columns does not change
// the entries of the indexes without them. The digests were recorded before it was added.
func TestEntriesOfOtherIndexesUnchanged(t *testing.T) {
	tk, store := newKit(t)
	for _, c := range []struct{ pk, digest string }{
		{"primary key (id) clustered", "c65f1398c294062f"},
		{"primary key (k) clustered", "e45a8f5e4e675296"},
		{"primary key (id, k(2)) clustered", "2b342cb64e334d9c"},
		{"primary key (id) nonclustered", "c65f1398c294062f"},
	} {
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int, k varchar(10) collate utf8mb4_general_ci, a int, b varchar(10) collate utf8mb4_general_ci, c varchar(10), d decimal(10, 2), " + c.pk +
			", index i0(a), index i1(b), index i2(b(2), a), index i3(c, d), index i4(k), unique index i5(a), unique index i6(b, d), unique index i7(c(1), id), index i8((a + 1)), index i9(b, k, id))")
		tk.MustExec("insert into t values (1, 'K1', 1, 'Bb ', 'C ', 1.5), (2, 'k2', 2, null, 'c', null), (3, 'K3', null, 'b', '', -3)")
		tk.MustExec("update t set a = 5, d = 7 where id = 1")
		h := sha256.New()
		tbl := getTable(t, tk, "t")
		for i := range 10 {
			keys, values := indexEntries(t, store, tbl, fmt.Sprintf("i%d", i))
			require.Len(t, keys, 3)
			for j := range keys {
				fmt.Fprintf(h, "%x %x\n", keys[j], values[j])
			}
		}
		require.Equal(t, c.digest, fmt.Sprintf("%x", h.Sum(nil)[:8]), c.pk)
	}
}

// TestIncludeIndexEntryLayout checks the parts of an entry that TiKV relies on.
func TestIncludeIndexEntryLayout(t *testing.T) {
	tk, store := newKit(t)
	for _, c := range []struct {
		pk         string
		implicitPK bool
	}{
		{"primary key (id) clustered", false},
		{"primary key (k) clustered", true},
		{"primary key (id) nonclustered", false},
	} {
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int, k varchar(10) collate utf8mb4_general_ci, a int, b varchar(10) collate utf8mb4_general_ci, c int, " + c.pk +
			", index n(a), index i(a) include (b, c), unique index u(a) include (b, c))")
		tk.MustExec("insert into t values (1, 'K1', 1, 'Bb', 9)")
		tbl := getTable(t, tk, "t")
		plainKeys, _ := indexEntries(t, store, tbl, "n")
		for _, name := range []string{"i", "u"} {
			keys, values := indexEntries(t, store, tbl, name)
			if name == "i" {
				require.Equal(t, plainKeys, keys)
			}
			seg := tablecodec.SplitIndexValue(values[0])
			require.True(t, rowcodec.IsNewFormat(seg.RestoredValues))
			if c.implicitPK {
				require.NotEmpty(t, seg.CommonHandle)
			} else {
				require.Len(t, seg.IntHandle, 8)
			}
			ids := []int64{3, 4, 5}
			if c.implicitPK {
				ids = append(ids, 2)
			}
			fts := make(map[int64]*types.FieldType)
			for _, col := range tbl.Meta().Columns {
				fts[col.ID] = &col.FieldType
			}
			row, err := tablecodec.DecodeRowToDatumMap(seg.RestoredValues, fts, time.UTC)
			require.NoError(t, err)
			require.Len(t, row, len(ids))
			for _, id := range ids {
				require.Contains(t, row, id)
			}
			datum := row[4]
			require.Equal(t, "Bb", datum.GetString())
		}
	}
}

// TestIncludeIndexKeyDecoding checks the places that show an index key: only the key columns are part of it.
func TestIncludeIndexKeyDecoding(t *testing.T) {
	tk, store := newKit(t)
	for _, pk := range []string{"primary key (id) clustered", "primary key (id, a) clustered", "primary key (id) nonclustered", "primary key (b) clustered"} {
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int, a varchar(10) collate utf8mb4_general_ci, b varchar(10), c int, " + pk +
			", unique index u(a(2)) include (*), index i(a) include (c))")
		tk.MustExec("insert into t values (1, 'Abcd', 'x', 5)")
		tk.MustExec("alter table t add column d int default 7")
		tk.MustContainErrMsg("insert into t values (2, 'abxy', 'y', 6, 8)", "Duplicate entry 'ab' for key 't.u'")
		// The conflict is found when the transaction is committed, and the old entry does not have d.
		tk.MustExec("set tidb_constraint_check_in_place = 0")
		tk.MustExec("begin optimistic")
		tk.MustExec("insert into t values (2, 'abxy', 'y', 6, 8)")
		tk.MustContainErrMsg("commit", "Duplicate entry 'ab' for key 't.u'")

		tbl := getTable(t, tk, "t")
		for _, name := range []string{"u", "i"} {
			keys, values := indexEntries(t, store, tbl, name)
			prefix := tablecodec.EncodeTableIndexPrefix(tbl.Meta().ID, tbl.Meta().FindIndexByName(name).ID)
			for j := range keys {
				key := append(prefix.Clone(), keys[j]...)
				got := tk.MustQuery("select tidb_decode_key('" + key.String() + "')").Rows()[0][0].(string)
				require.Contains(t, got, `"index_vals":{"a":`, got)
				require.NotContains(t, got, `"c":`)
				decoder, err := lightningkv.NewTableKVDecoder(tbl, "t", &encode.SessionOptions{}, log.L())
				require.NoError(t, err)
				h, err := decoder.DecodeHandleFromIndex(tbl.Meta().FindIndexByName(name), key, values[j])
				require.NoError(t, err)
				require.NotNil(t, h)
			}
		}

		tk.MustExec("alter table t drop index u")
		tk.MustExec("insert into t values (2, 'zz', 'y', 6, 8), (3, 'Zzz', 'z', 6, 8)")
		for _, include := range []string{"", " include (*)", " include (a, c)"} {
			tk.MustContainErrMsg("alter table t add unique index u2(a(2))"+include, "Duplicate entry 'zz' for key 't.u2'")
		}
	}
}

// TestIncludeAllWithoutOtherColumns checks the indexes that have no column to include at first, or
// after DROP COLUMN. Their entries must stay readable when a column is added.
func TestIncludeAllWithoutOtherColumns(t *testing.T) {
	tk, _ := newKit(t)
	for _, def := range []string{
		"a int, b varchar(10)",
		"a int, b varchar(10), primary key (a) nonclustered",
		"a int, b varchar(10), primary key (b, a) clustered",
		"a int, b varchar(10) collate utf8mb4_bin, primary key (b) clustered",
	} {
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (" + def + ", index i(a, b) include (*), unique index u(b, a) include (*))")
		require.Empty(t, getTable(t, tk, "t").Meta().FindIndexByName("i").IncludeColumns)
		tk.MustExec("insert into t values (1, 'x'), (2, 'Y ')")
		check := func() {
			tk.MustExec("admin check table t")
			requireIndexOnly(tk, t, "t", "i", "*", "a > 0")
			requireIndexOnly(tk, t, "t", "u", "*", "b > ''")
		}
		check()
		tk.MustExec("alter table t add column c int default 7, add column d int")
		check()
		tk.MustQuery("select * from t use index(i) where a > 0").Sort().Check(testkit.Rows("1 x 7 <nil>", "2 Y  7 <nil>"))
		tk.MustExec("insert into t values (3, 'z', 8, 9)")
		tk.MustExec("alter table t drop column c, drop column d")
		tk.MustExec("insert into t values (4, 'w')")
		tk.MustExec("update t set b = 'xx' where a = 1")
		check()
		tk.MustExec("alter table t add column c varchar(10) default 'new'")
		check()
		tk.MustQuery("select distinct c from t use index(i) where a > 0").Check(testkit.Rows("new"))
	}
}

func TestExchangePartitionWithAddedColumn(t *testing.T) {
	tk, _ := newKit(t)
	cols := "id int primary key, a int, v vector(1), index i(a) include (*)"
	prepare := func(ptDefault, ntDefault int) {
		tk.MustExec("drop table if exists pt, nt")
		tk.MustExec("create table pt (" + cols + ") partition by range (id) (partition p0 values less than (100))")
		tk.MustExec("create table nt (" + cols + ")")
		tk.MustExec("insert into nt values (1, 1, '[1]'), (2, 1, '[1]')")
		tk.MustExec(fmt.Sprintf("alter table pt add column c int default %d", ptDefault))
		tk.MustExec(fmt.Sprintf("alter table nt add column c int default %d", ntDefault))
		// INCLUDE (*) does not store v. The update writes c into the row, but not into the entry.
		tk.MustExec("update nt set v = '[2]' where id = 1")
	}
	prepare(9, 7)
	tk.MustGetErrCode("alter table pt exchange partition p0 with table nt", 1731)
	requireIndexOnly(tk, t, "nt", "i", "id, a, c", "a = 1")
	prepare(7, 7)
	tk.MustExec("alter table pt exchange partition p0 with table nt")
	requireIndexOnly(tk, t, "pt", "i", "id, a, c", "a = 1")
	tk.MustQuery("select id, c from pt use index(i) where a = 1 order by id").Check(testkit.Rows("1 7", "2 7"))
	tk.MustExec("admin check table pt")
}

func TestAddUniqueIndexWithLargeIncludedValue(t *testing.T) {
	tk, store := newKit(t)
	tkw := testkit.NewTestKit(t, store)
	tkw.MustExec("use test")
	tk.MustExec("create table t (id int primary key, a int, b mediumblob)")
	tk.MustExec("insert into t values (1, 1, 'x')")
	next, writes := 10, 0
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		// The last callback of a job can still run after ALTER TABLE returns, so it writes nothing.
		if job.Type != model.ActionAddIndex || job.IsDone() || job.IsSynced() {
			return
		}
		for _, size := range []int{1, 65535, 65536, 70000} {
			next++
			writes++
			tkw.MustExec(fmt.Sprintf("insert into t values (%d, %d, repeat('b', %d))", next, next, size))
		}
		tkw.MustExec("update t set b = repeat('c', 70000) where id = 1")
		tkw.MustExec("update t set b = repeat('d', 70001) where id = 1")
	})
	tk.MustExec("alter table t add unique index u(a) include (b)")
	require.NotZero(t, writes)
	tk.MustExec("admin check table t")
	requireIndexOnly(tk, t, "t", "u", "a, length(b), md5(b)", "a > 0")
}

func TestCreateTableLikeWhileChangingColumns(t *testing.T) {
	tk, _ := newKit(t)
	tk.MustExec("create table t (id int primary key, a int, b int, index i(a) include (*))")
	// CREATE TABLE waits for the running job, so build the table in the callback and check it later.
	var infos []*model.TableInfo
	nonPublic := 0
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if (job.Type != model.ActionAddColumn && job.Type != model.ActionDropColumn) || job.IsDone() || job.IsSynced() {
			return
		}
		source := getTable(t, tk, "t").Meta()
		for _, col := range source.Indices[0].IncludeColumns {
			if source.Columns[col.Offset].State != model.StatePublic {
				nonPublic++
			}
		}
		before := source.Indices[0].Clone()
		info, err := ddl.BuildTableInfoWithLike(ast.Ident{Schema: ast.NewCIStr("test"), Name: ast.NewCIStr("l")}, source, &ast.CreateTableStmt{})
		require.NoError(t, err)
		require.Equal(t, before, source.Indices[0])
		infos = append(infos, info)
	})
	tk.MustExec("alter table t add column c int default 7 first")
	tk.MustExec("alter table t drop column b")
	require.Greater(t, nonPublic, 1)
	for _, info := range infos {
		require.Len(t, info.Indices[0].IncludeColumns, len(info.Columns)-1)
		for _, col := range info.Indices[0].IncludeColumns {
			require.Equal(t, info.Columns[col.Offset].Name, col.Name)
			require.False(t, col.AddedLater)
		}
	}
}

func TestRecoverIndexWithStoredGeneratedColumn(t *testing.T) {
	tk, store := newKit(t)
	for _, idx := range []string{"index i(a) include (s)", "index i(a) include (*)", "index i(a) include (v, s)", "index i(v) include (s)", "index i(a) include (w)", "index i(w) include (x)", "index i(w)", "index i(x)"} {
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int primary key, a int, s int as (a + 1) stored, v int as (a + 2) virtual, w decimal(10, 2) as (v / 3) virtual, x varchar(10) as (concat(w, 'x')) virtual, " + idx + ")")
		tk.MustExec("insert into t (id, a) values (1, 10), (2, null)")
		info := getTable(t, tk, "t").Meta()
		prefix := tablecodec.EncodeTableIndexPrefix(info.ID, info.Indices[0].ID)
		txn, err := store.Begin()
		require.NoError(t, err)
		it, err := txn.Iter(prefix, prefix.PrefixNext())
		require.NoError(t, err)
		require.True(t, it.Valid())
		require.NoError(t, txn.Delete(it.Key().Clone()))
		require.NoError(t, txn.Commit(context.Background()))
		tk.MustQuery("admin recover index t i").Check(testkit.Rows("1 2"))
		tk.MustExec("admin check table t")
	}
}

func TestCheckTableFindsStaleIncludedValues(t *testing.T) {
	for _, c := range []struct{ colType, stale, current string }{
		{"varchar(10)", "null, 'x'", "'x', null"},
		// The joined values are equal, because they contain the separator of the checksum.
		{"varbinary(10)", "0x780279, 0x7a", "0x78, 0x79027a"},
		{"varchar(10)", "'x\x02y', 'z'", "'x', 'y\x02z'"},
		{"varchar(10)", "'', null", "null, ''"},
		// Equal in the collation, but the original strings are stored.
		{"varchar(10) collate utf8mb4_general_ci", "'A', 'x'", "'a', 'x'"},
		{"varchar(10) collate utf8mb4_bin", "'a ', 'x'", "'a', 'x'"},
	} {
		tk, store := newKit(t)
		tk.MustExec(fmt.Sprintf("create table t (id int primary key, a int, b %[1]s, c %[1]s, index i(a) include (b, c))", c.colType))
		tk.MustExec("insert into t values (1, 1, " + c.stale + ")")
		info := getTable(t, tk, "t").Meta()
		prefix := tablecodec.EncodeTableIndexPrefix(info.ID, info.Indices[0].ID)
		txn, err := store.Begin()
		require.NoError(t, err)
		it, err := txn.Iter(prefix, prefix.PrefixNext())
		require.NoError(t, err)
		require.True(t, it.Valid())
		key, old := it.Key().Clone(), bytes.Clone(it.Value())
		require.NoError(t, txn.Rollback())
		tk.MustExec("replace into t values (1, 1, " + c.current + ")")
		tk.MustExec("admin check table t")
		txn, err = store.Begin()
		require.NoError(t, err)
		require.NoError(t, txn.Set(key, old))
		require.NoError(t, txn.Commit(context.Background()))
		for _, fast := range []string{"on", "off"} {
			tk.MustExec("set tidb_enable_fast_table_check = " + fast)
			require.Error(t, tk.ExecToErr("admin check table t"), "%s %s", c.stale, fast)
		}
	}
}

func TestCheckTableWithIncludedTypes(t *testing.T) {
	tk, _ := newKit(t)
	tk.MustExec(`create table t (id int primary key, a varchar(10) collate utf8mb4_general_ci, b varchar(10) charset gbk, c enum('x', 'y'),
		d set('x', 'y'), e json, f bit(10), g datetime, h decimal(10, 2), j blob, k char(5) charset latin1, l binary(5), index i(a) include (*))`)
	tk.MustExec(`insert into t values (1, 'A ', '中文', 'x', 'x,y', '{"k": "v"}', 5, '2026-01-01', 1.20, 'b', 'k', 'l'),
		(2, null, null, null, null, null, null, null, null, null, null, null), (3, '', '', 'y', '', '[]', 0, '2026-01-02', 0, '', '', '')`)
	for _, fast := range []string{"on", "off"} {
		tk.MustExec("set tidb_enable_fast_table_check = " + fast)
		tk.MustExec("admin check table t")
	}
}

func TestPruneIndexesKeepsNarrowInclude(t *testing.T) {
	tk, _ := newKit(t)
	tk.MustExec("set tidb_opt_index_prune_threshold = 1")
	tk.MustExec("create table t (id int primary key, a int, b int, c varchar(100), d int, index wide(a) include (b, c), index narrow(a) include (b))")
	tk.MustExec("insert into t values (1, 1, 1, 'x', 1)")
	tk.MustExec("analyze table t all columns")
	plan := fmt.Sprint(tk.MustQuery("explain select b from t where a = 1").Rows())
	require.Contains(t, plan, "index:narrow")
	// Only wide can filter by c before it reads the table, so narrow must not remove it.
	tk.MustExec("alter table t add index other(a, d), add index other2(d, a)")
	tk.MustExec("insert into t with recursive s as (select 2 n union all select n + 1 from s where n < 500) select n, 1, n, n, n from s")
	tk.MustExec("analyze table t all columns")
	tk.MustExec("set tidb_opt_index_prune_threshold = 3")
	plan = fmt.Sprint(tk.MustQuery("explain select * from t where a = 1 and c = '77'").Rows())
	require.Contains(t, plan, "index:wide")

	// An included column can be the only useful column of the index.
	tk.MustExec("create table t2 (id int primary key, a int, b int, c int, d varchar(1000), index ix(a) include (b), index iy(c))")
	var kept []string
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/planner/core/rule/InjectCheckForIndexPrune", func(paths []*util.AccessPath) {
		kept = kept[:0]
		for _, path := range paths {
			if path.Index != nil {
				kept = append(kept, path.Index.Name.L)
			}
		}
	})
	tk.MustExec("explain select d from t2 where b = 1 and c = 1")
	require.ElementsMatch(t, []string{"ix", "iy"}, kept)
	tk.MustExec("explain select d from t2 where c = 1")
	require.Equal(t, []string{"iy"}, kept)
}

// A statement that modifies a column cannot create an index that includes it, whether the index names
// the column or not.
func TestAddIncludeAllIndexWhileModifyingColumn(t *testing.T) {
	tk, _ := newKit(t)
	create := func() {
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int primary key, a int, b int, c int, v vector(1))")
		tk.MustExec("insert into t values (1, 1, 1, 1, '[1]'), (2, 1, 2, 2, '[2]')")
	}
	for _, include := range []string{"b", "*"} {
		for _, modify := range []string{"modify b varchar(20)", "modify b bigint", "change b bb varchar(20)"} {
			create()
			index := "add index i(a) include (" + include + ")"
			tk.MustGetErrCode("alter table t "+modify+", "+index, errno.ErrUnsupportedDDLOperation)
			tk.MustGetErrCode("alter table t "+index+", "+modify, errno.ErrUnsupportedDDLOperation)
		}
		// The index cannot include v.
		tk.MustExec("alter table t modify v vector(1) comment 'v', add index i(a) include (" + include + ")")
	}
	for _, other := range []string{"rename column b to bb", "drop column b", "add column d int default 5"} {
		for _, format := range []string{"alter table t %s, add index i(a) include (*)", "alter table t add index i(a) include (*), %s"} {
			create()
			tk.MustExec(fmt.Sprintf(format, other))
			tk.MustExec("admin check table t")
			rows := tk.MustQuery("select * from t use index() where a = 1 order by id").Rows()
			tk.MustQuery("select * from t use index(i) where a = 1 order by id").Check(rows)
		}
	}
}

func TestMutationCheckerFindsWrongHandleInValue(t *testing.T) {
	tk, _ := newKit(t)
	tk.MustExec("set tidb_enable_mutation_checker = on")
	for _, pk := range []string{"id int primary key", "id varchar(10) primary key clustered", "id int, primary key(id) nonclustered"} {
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (" + pk + ", a int, b int, index i(a) include (b))")
		tk.MustExec("insert into t values (1, 1, 1)")
	}
	tk.MustExec("drop table t")
	tk.MustExec("create table t (id int primary key, a int, b int, index i(a) include (b))")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/table/tables/corruptMutations", `return("corruptIndexValue")`)
	tk.MustGetErrCode("insert into t values (1, 1, 1)", errno.ErrInconsistentHandle)
}

// Tables that were created by old versions have the collation key of a string in the handle, but no
// original value next to it.
func TestIncludeIndexOnCommonHandleVersion0(t *testing.T) {
	tk, _ := newKit(t)
	tk.MustExec("create table t (id varchar(10) collate utf8mb4_general_ci primary key clustered, a int, b int, c int, index i(a) include (b), unique index u(a) include (b))")
	getTable(t, tk, "t").Meta().CommonHandleVersion = 0
	tk.MustExec("insert into t values ('Ab', 1, 2, 3), ('cD', 2, 3, 4)")
	for _, idx := range []string{"i", "u"} {
		tk.MustQuery("select * from t use index(" + idx + ") where a > 0 order by a").Check(testkit.Rows("Ab 1 2 3", "cD 2 3 4"))
		tk.MustQuery("select id, b from t use index(" + idx + ") where a > 0 order by a").Check(testkit.Rows("Ab 2", "cD 3"))
		tk.MustQuery("select * from t use index(" + idx + ") where a > 0 and b = 3").Check(testkit.Rows("cD 2 3 4"))
	}
	tk.MustExec("update t set b = 5 where a = 1")
	for _, fast := range []string{"on", "off"} {
		tk.MustExec("set tidb_enable_fast_table_check = " + fast)
		tk.MustExec("admin check table t")
	}
}

func TestIncludeColumnWithEqualExpression(t *testing.T) {
	tk, _ := newKit(t)
	tk.MustExec("create table t (id int primary key, a int, c int, g1 int as (a + 1) virtual, g2 int as (a + 1) virtual, index i(c) include (g1))")
	tk.MustExec("insert into t (id, a, c) values (1, 1, 1), (2, 2, 1)")
	tk.MustQuery("select * from t use index(i) where c = 1 and g2 = 3").Check(testkit.Rows("2 2 1 3 3"))
	tk.MustQuery("select id, g2 from t use index(i) where c = 1 and g2 = 3").Check(testkit.Rows("2 3"))
	tk.MustQuery("select * from t use index(i) where c = 1 and g1 = 3 and g2 = 3").Check(testkit.Rows("2 2 1 3 3"))
}

func TestIncludeColumnWithExpressionOfPrefixKey(t *testing.T) {
	tk, _ := newKit(t)
	tk.MustExec("create table t (id int primary key, a varchar(10), c int, g1 varchar(10) as (upper(a)) virtual, g2 varchar(10) as (upper(a)) virtual, g3 varchar(10) as (upper(a)) virtual, index i(c, g1(1)) include (g2))")
	tk.MustExec("insert into t (id, a, c) values (1, 'abcd', 1), (2, 'a', 1)")
	for _, cols := range []string{"id", "id, a"} {
		for _, cond := range []string{"concat(g3, '') = 'ABCD'", "g3 = 'ABCD'", "g2 = 'ABCD'"} {
			rows := tk.MustQuery("select " + cols + " from t use index(i) where c = 1 and " + cond).Rows()
			require.Len(t, rows, 1, cond)
			require.Equal(t, "1", rows[0][0], cond)
		}
	}
	tk.MustQuery("select g3 from t use index(i) where c = 1 order by id").Check(testkit.Rows("ABCD", "A"))

	// The column of the prefix itself, also with an ordinary index.
	tk.MustExec("alter table t add index o(c, g1(1), g2)")
	for _, idx := range []string{"i", "o"} {
		tk.MustQuery("select g1 from t use index(" + idx + ") where c = 1 order by id").Check(testkit.Rows("ABCD", "A"))
		for _, cond := range []string{"g1 = 'ABCD'", "concat(g1, '') = 'ABCD'"} {
			tk.MustQuery("select id from t use index(" + idx + ") where c = 1 and " + cond).Check(testkit.Rows("1"))
		}
	}
}

func TestExchangePartitionOriginDefaultOfIncludeColumn(t *testing.T) {
	tk, _ := newKit(t)
	prepare := func(ptCol, ntCol, include string, virtualCols ...string) {
		tk.MustExec("drop table if exists pt, nt")
		tk.MustExec("create table pt (id int primary key, a int) partition by range (id) (partition p0 values less than (100))")
		tk.MustExec("create table nt (id int primary key, a int)")
		tk.MustExec("insert into nt values (1, 1)")
		tk.MustExec("alter table pt add column c " + ptCol)
		tk.MustExec("alter table nt add column c " + ntCol)
		for _, col := range virtualCols {
			tk.MustExec("alter table pt add column " + col)
			tk.MustExec("alter table nt add column " + col)
		}
		tk.MustExec("alter table pt add index i(a) include (" + include + ")")
		tk.MustExec("alter table nt add index i(a) include (" + include + ")")
	}
	const exchange = "alter table pt exchange partition p0 with table nt"
	for _, include := range []string{"c", "*"} {
		// The row of nt has no value of c, but its index entry has the default value of nt.
		for _, cols := range [][2]string{{"int default 9", "int default 7"}, {"int", "int default 7"}, {"int default 9", "int"}} {
			prepare(cols[0], cols[1], include)
			tk.MustGetErrCode(exchange, 1731)
		}
		prepare("int default 7", "int default 7", include)
		// Only the default value of new rows is different.
		tk.MustExec("alter table nt alter column c set default 8")
		tk.MustExec(exchange)
		tk.MustExec("admin check table pt")
		tk.MustQuery("select a, c from pt use index(i) where a = 1").Check(testkit.Rows("1 7"))
		tk.MustQuery("select a, c from pt use index() where a = 1").Check(testkit.Rows("1 7"))
	}
	// The value of a virtual column can come from the default value of another column.
	virtualCols := []string{"h int as (c + 1) virtual", "g int as (h + 1) virtual"}
	for _, include := range []string{"h", "g"} {
		prepare("int default 9", "int default 7", include, virtualCols...)
		tk.MustGetErrCode(exchange, 1731)
		prepare("int default 7", "int default 7", include, virtualCols...)
		tk.MustExec(exchange)
		tk.MustExec("admin check table pt")
		tk.MustQuery("select a, h, g from pt use index(i) where a = 1").Check(testkit.Rows("1 8 9"))
	}
	// A virtual column has no default value of its own.
	prepare("int as (a + 1) virtual not null", "int as (a + 1) virtual not null", "c")
	tk.MustExec(exchange)
	tk.MustExec("admin check table pt")
}

func TestAddUniqueIncludeIndexWithNullKey(t *testing.T) {
	tk, store := newKit(t)
	tkw := testkit.NewTestKit(t, store)
	tkw.MustExec("use test")
	tk.MustExec("create table t (id int primary key, a int, b int)")
	tk.MustExec("insert into t values (1, null, 7), (2, 2, 7), (3, null, 7), (4, null, 7)")
	writes := 0
	// The index already has the old values, and these changes only go to the temporary index.
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterBackfillStateRunningDone", func(*model.Job) {
		idx := getTable(t, tkw, "t").Meta().FindIndexByName("u")
		require.Equal(t, model.BackfillStateRunning, idx.BackfillState)
		writes++
		tkw.MustExec("update t set b = 9 where id < 3")
		tkw.MustExec("delete from t where id = 4")
	})
	tk.MustExec("alter table t add unique index u(a) include (b)")
	require.NotZero(t, writes)
	requireIndexOnly(tk, t, "t", "u", "id, a, b", "a is null or a > 0")
	tk.MustQuery("select id, b from t use index(u) where a is null or a > 0 order by id").Check(testkit.Rows("1 9", "2 9", "3 7"))
	tk.MustExec("admin check table t")
}

func TestAddIncludeIndexWithNewColumn(t *testing.T) {
	tk, store := newKit(t)
	tkw := testkit.NewTestKit(t, store)
	tkw.MustExec("use test")
	create := func() {
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int primary key, a int, b int)")
		tk.MustExec("insert into t values (1, 1, 1)")
	}
	next, writes := 1, 0
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if job.Type != model.ActionMultiSchemaChange || job.IsDone() || job.IsSynced() {
			return
		}
		next++
		writes++
		tkw.MustExec(fmt.Sprintf("insert into t (id, a) values (%d, %d)", next, next))
		tkw.MustExec("update t set a = a + 1 where id = 1")
	})

	// The value of a virtual column is not available to concurrent writes until it is public.
	create()
	tk.MustExec("alter table t add column g int as (a + 1) virtual, add index i(id) include (*)")
	require.NotZero(t, writes)
	tk.MustExec("admin check table t")
	tk.MustQuery("select count(*) from t use index(i) where id > 0 and g = a + 1").Check(testkit.Rows(fmt.Sprint(next)))
	create()
	next = 1
	require.ErrorContains(t, tk.ExecToErr("alter table t add column g int as (a + 1) virtual, add index i(id) include (g)"), "dependent generated column")

	// Other new columns can be included.
	for _, include := range []string{"c", "*"} {
		create()
		next = 1
		tk.MustExec("alter table t add column c int default 7, add index i(a) include (" + include + ")")
		tk.MustExec("admin check table t")
		requireIndexOnly(tk, t, "t", "i", "a, c", "a > 0")
	}
	// The names are bound like those of the key columns.
	create()
	next = 1
	tk.MustExec("alter table t rename column b to c, add index i(a) include (c)")
	tk.MustExec("admin check table t")
	requireIndexOnly(tk, t, "t", "i", "a, c", "a > 0")
}

func TestMutationCheckerWhileChangingType(t *testing.T) {
	tk, store := newKit(t)
	tkw := testkit.NewTestKit(t, store)
	tkw.MustExec("use test")
	tkw.MustExec("set tidb_enable_mutation_checker = on")
	next, useChangingType := 1, 0
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if job.Type != model.ActionModifyColumn || job.IsDone() || job.IsSynced() {
			return
		}
		for _, idx := range getTable(t, tkw, "t").Meta().Indices {
			if idx.Columns[0].UseChangingType {
				useChangingType++
			}
		}
		next++
		tkw.MustExec(fmt.Sprintf("insert into t values (%d, 'Ab', 1)", next))
		tkw.MustExec("update t set b = b + 1 where id = 1")
	})
	// The first change rewrites the column, the second one only the indexes.
	for _, c := range []struct{ from, to string }{
		{"varchar(10) collate utf8mb4_general_ci", "varchar(10) collate utf8mb4_bin"},
		{"varchar(10) collate utf8mb4_bin", "char(10) collate utf8mb4_bin"},
	} {
		next = 1
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int primary key, a " + c.from + ", b int, index i(a) include (b), index p(a(1)) include (b))")
		tk.MustExec("insert into t values (1, 'xY', 1)")
		tk.MustExec("alter table t modify a " + c.to)
		require.Greater(t, next, 1)
		tk.MustExec("admin check table t")
	}
	require.NotZero(t, useChangingType)
}

// The skyline pruning must not remove an index of which only an included column filters entries.
func TestSkylinePruningComparesIncludedFilters(t *testing.T) {
	tk, _ := newKit(t)
	tk.MustExec("set tidb_opt_index_prune_threshold = -1")
	tk.MustExec("create table t (id int primary key, a int, b int, c int, d varchar(200), index ix(a) include (b), index iy(a, c))")
	tk.MustExec("insert into t with recursive s as (select 1 n union all select n + 1 from s where n < 900) select n, n % 2, n, 1, repeat('d', 200) from s")
	tk.MustExec("analyze table t all columns")
	plan := fmt.Sprint(tk.MustQuery("explain select d from t where a = 1 and b = 77 and abs(c) = 1").Rows())
	require.Contains(t, plan, "index:ix(")
}

func TestPrefixAndFullValueWithEqualExpression(t *testing.T) {
	tk, _ := newKit(t)
	cols := "id int, c int, a varchar(20), d int, g1 int as (c + 1), g2 int as (c + 1), "
	for i, keys := range []string{
		"primary key (id), index i(c, a(1)) include (a, g1)",
		"primary key (a) clustered, index i(c, a(1)) include (g1)",
		// The full value is in the handle. This needs no INCLUDE.
		"primary key (a) clustered, index i(c, a(1), g1)",
	} {
		tbl := fmt.Sprintf("t%d", i)
		tk.MustExec("create table " + tbl + " (" + cols + keys + ")")
		tk.MustExec("insert into " + tbl + " (id, c, a, d) values (1, 1, 'abcd', 5), (2, 1, 'axyz', 6)")
		// g2 is read from g1, so the whole filter is resolved by expression. It must not use the prefix of a.
		for _, cond := range []string{"(a = 'abcd' or g2 = 99)", "(concat(a, '') = 'abcd' or g2 = 99)"} {
			tk.MustQuery("select id, d from " + tbl + " use index(i) where c = 1 and " + cond).Check(testkit.Rows("1 5"))
			tk.MustQuery("select a from " + tbl + " use index(i) where c = 1 and " + cond).Check(testkit.Rows("abcd"))
		}
	}
}

func TestEqualExpressionWithDifferentNullability(t *testing.T) {
	tk, _ := newKit(t)
	tk.MustExec("set sql_mode = ''")
	tk.MustExec("create table s (id int primary key)")
	tk.MustExec("insert into s values (1), (2), (3)")
	tk.MustExec(`create table t (id int primary key, c int, a int,
		n1 int as (a + 1) virtual not null, n2 int as (a + 1) virtual not null,
		g1 int as (a + 1) virtual, g2 int as (a + 1) virtual,
		index i_n(c) include (n1), index i_g(c) include (g1), index i_both(c) include (n1, g1),
		index o_n(c, n1), index o_g(c, g1), index r_n(n1), index r_g(g1))`)
	tk.MustExec("insert into t (id, c, a) values (1, 1, 5)")
	// The NOT NULL columns get 0, the other ones get NULL.
	tk.MustExec("insert ignore into t (id, c, a) values (2, 1, null), (3, 2, null)")
	tk.MustQuery("select id, n1, n2, g1, g2 from t use index()").Sort().Check(testkit.Rows("1 6 6 6 6", "2 0 0 <nil> <nil>", "3 0 0 <nil> <nil>"))
	for _, col := range []string{"n1", "n2", "g1", "g2"} {
		for _, query := range []string{
			"select id, %[1]s from t %[2]s where c = 1",
			"select id, %[1]s from t %[2]s where c = 1 and %[1]s is null",
			"select id, a from t %[2]s where c = 1 and %[1]s = 0",
			"select id from t %[2]s where %[1]s is null",
			"select id from t %[2]s where %[1]s = 0",
			"select id from t %[2]s where %[1]s in (0, 6) and c = 1",
			"select %[1]s, count(*) from t %[2]s where c = 1 group by %[1]s",
			// The outer join removes the NOT NULL flag from the columns in the filter.
			"select s.id, t.%[1]s from s left join t %[2]s on s.id = t.id and t.c = 1 where t.%[1]s = 0",
			"select s.id, t.%[1]s from s left join t %[2]s on s.id = t.id where t.%[1]s + t.c = 1",
			"select s.id, t.%[1]s from s left join t %[2]s on s.id = t.id and t.%[1]s = 0",
		} {
			expected := tk.MustQuery(fmt.Sprintf(query, col, "use index()")).Sort().Rows()
			for _, idx := range []string{"i_n", "i_g", "i_both", "o_n", "o_g", "r_n", "r_g"} {
				sql := fmt.Sprintf(query, col, "use index("+idx+")")
				require.Equal(t, expected, tk.MustQuery(sql).Sort().Rows(), sql)
			}
		}
	}
	// The same nullability can still be read from the index, also after an outer join.
	for _, sql := range []string{
		"select id from t use index(i_n) where c = 1 and n2 = 0",
		"select id from t use index(i_g) where c = 1 and g2 = 0",
		"select s.id from s left join t use index(i_n) on s.id = t.id where t.n2 = 0 and t.c = 1",
	} {
		plan := fmt.Sprint(tk.MustQuery("explain format = 'brief' " + sql).Rows())
		require.Contains(t, plan, "IndexReader", sql)
		require.NotContains(t, plan, "IndexLookUp", sql)
	}
}

func TestNullFilterOnPrefixWithNotNullColumn(t *testing.T) {
	tk, _ := newKit(t)
	tk.MustExec("set sql_mode = ''")
	for i, idx := range []string{"index i(c, b, g1(1), n1)", "index i(c, b, g1(1)) include (n1)", "index i(c, b, n1) include (g1)"} {
		tbl := fmt.Sprintf("t%d", i)
		tk.MustExec("create table " + tbl + ` (id int primary key, c int, b int, a varchar(20),
			g1 varchar(20) as (lower(a)) virtual, g2 varchar(20) as (lower(a)) virtual, n1 varchar(20) as (lower(a)) virtual not null, ` + idx + ")")
		tk.MustExec("insert ignore into " + tbl + " (id, c, b, a) values (1, 1, 0, null), (2, 1, 0, 'Xy'), (3, 1, 0, '')")
		for _, cond := range []string{"g2 is null", "g2 is not null", "g2 = 'xy'", "g2 = ''", "n1 = ''", "n1 = 'xy'"} {
			for _, cols := range []string{"id", "id, a", "id, g2"} {
				sql := "select " + cols + " from " + tbl + " use index(%s) where c = 1 and " + cond
				expected := tk.MustQuery(fmt.Sprintf(sql, "")).Sort().Rows()
				require.Equal(t, expected, tk.MustQuery(fmt.Sprintf(sql, "i")).Sort().Rows(), sql, tbl)
			}
		}
	}
}

func TestRecoverIndexOnNotNullVirtualColumn(t *testing.T) {
	for _, idx := range []string{"index i(a) include (v)", "index i(v)", "index i(a) include (w)", "index i(w)", "index i(a) include (*)"} {
		tk, store := newKit(t)
		tk.MustExec("set sql_mode = ''")
		tk.MustExec("create table t (id int primary key, a int, v int as (a + 1) virtual not null, w int as (v + 1) virtual, " + idx + ")")
		tk.MustExec("insert ignore into t (id, a) values (1, null)")
		tk.MustExec("admin check table t")
		// Nothing to add to a healthy index.
		tk.MustQuery("admin recover index t i").Check(testkit.Rows("0 1"))
		tk.MustExec("admin check table t")

		info := getTable(t, tk, "t").Meta()
		prefix := tablecodec.EncodeTableIndexPrefix(info.ID, info.Indices[0].ID)
		first := func() (kv.Transaction, kv.Key, []byte) {
			txn, err := store.Begin()
			require.NoError(t, err)
			it, err := txn.Iter(prefix, prefix.PrefixNext())
			require.NoError(t, err)
			require.True(t, it.Valid(), idx)
			return txn, it.Key().Clone(), bytes.Clone(it.Value())
		}
		txn, key, value := first()
		require.NoError(t, txn.Delete(key))
		require.NoError(t, txn.Commit(context.Background()))
		tk.MustQuery("admin recover index t i").Check(testkit.Rows("1 1"))
		tk.MustExec("admin check table t")
		txn, newKey, newValue := first()
		require.NoError(t, txn.Rollback())
		require.Equal(t, key, newKey, idx)
		require.Equal(t, value, newValue, idx)
	}
}

func TestUnsignedVirtualColumnOfNegativeJSON(t *testing.T) {
	tk, _ := newKit(t)
	tk.MustExec("set sql_mode = ''")
	tk.MustExec("create table t (id int primary key, a json, v bigint unsigned as (a) virtual, index i(id) include (v))")
	tk.MustExec("insert ignore into t (id, a) values (1, '-1'), (2, '-1.5'), (3, '7')")
	for _, idx := range []string{"", "i"} {
		tk.MustQuery("select id, v from t use index(" + idx + ") where id > 0 order by id").Check(testkit.Rows("1 0", "2 0", "3 7"))
	}
	tk.MustExec("admin check table t")
	tk.MustQuery("admin recover index t i").Check(testkit.Rows("0 3"))
	tk.MustExec("admin check table t")
}

func TestLookUpPushDownWithIncludeColumns(t *testing.T) {
	tk, _ := newKit(t)
	for i, keys := range []string{
		"primary key (k) clustered, unique index i(a) include (b)",
		"primary key (k) clustered, unique index i(a) include (b, c)",
		"primary key (k) clustered, index i(a) include (b, c)",
		"primary key (k, a) clustered, index i(a) include (b)",
		"primary key (k) clustered, unique index i(a)",
	} {
		tbl := fmt.Sprintf("t%d", i)
		tk.MustExec("create table " + tbl + " (k varchar(20), a int, b int, c int, d int, " + keys + ")")
		tk.MustExec("insert into " + tbl + " values ('A', 1, 1, 1, 10), ('b', 2, 2, 2, 20), ('c ', 3, 1, 3, 30)")
		sql := "select /*+ index_lookup_pushdown(" + tbl + ", i) */ k, d from " + tbl + " where a > 0 and b = 1"
		require.Contains(t, fmt.Sprint(tk.MustQuery("explain format = 'brief' "+sql).Rows()), "LocalIndexLookUp", keys)
		tk.MustQuery(sql).Sort().Check(testkit.Rows("A 10", "c  30"))
	}
}
