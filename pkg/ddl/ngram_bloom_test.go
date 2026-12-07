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

package ddl_test

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/auth"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const bloomConfig = "select table_name,column_name,gram_size from information_schema.tiflash_ngram_bloom where table_schema='test' order by 1,2"

func TestTiFlashNgramBloomDDL(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(1))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int primary key, a varchar(1024), b text, g text as (upper(b)) stored) charset utf8 collate utf8_bin")
	const set = "alter table t set tiflash ngram_bloom on column a gram_size "
	const unset = "alter table t unset tiflash ngram_bloom on column a"
	tk.MustContainErrMsg(set+"3", "TiFlash replica")
	tk.MustExec("alter table t set tiflash replica 1")
	for _, sql := range []string{
		set + "0", set + "1", set + "258", set + "259",
		set + "3, add column c int", set + "3, lock=none",
		set + "3, set tiflash ngram_bloom on column b gram_size 2",
		"alter table t add column c int, unset tiflash ngram_bloom on column b",
		"alter table t set tiflash ngram_bloom on column id gram_size 3",
		"alter table t set tiflash ngram_bloom on column g gram_size 2",
		"alter table t unset tiflash ngram_bloom on column missing",
		"alter table missing unset tiflash ngram_bloom on column a",
		"create index ix on t(a) using ngram_bloom global",
		"alter table t add index ix(a) using ngram_bloom",
		"create table bad(id int, s varchar(32),key ix(s) using ngram_bloom) partition by hash(id) partitions 2 update indexes(ix global)",
	} {
		tk.MustExecToErr(sql)
	}
	tk.MustQuery(bloomConfig).Check(testkit.Rows())
	tk.MustQuery("show columns from t like 'c'").Check(testkit.Rows())
	tk.MustExec("alter table t set tiflash ngram_bloom on column b gram_size 2")
	tk.MustExec(set + "3")
	v := dom.InfoSchema().SchemaMetaVersion()
	tk.MustExec(set + "3")
	require.Equal(t, v, dom.InfoSchema().SchemaMetaVersion())
	tk.MustExec(set + "2")
	require.Equal(t, v+1, dom.InfoSchema().SchemaMetaVersion())
	tk.MustQuery(bloomConfig).Check(testkit.Rows("t a 2", "t b 2"))
	tk.MustQuery("show create table t").CheckNotContain("NGRAM_BLOOM")
	tk.MustQuery("show index from t").CheckNotContain("NGRAM_BLOOM")
	tk.MustQuery("select index_name from information_schema.statistics where table_schema='test' and table_name='t'").Check(testkit.Rows("PRIMARY"))
	tk.MustExecToErr("select * from t use index(a)")
	tk.MustExec("alter table t convert to character set utf8mb4 collate utf8mb4_bin")
	tk.MustExec("alter table t rename column a to s")
	tk.MustQuery(bloomConfig).Check(testkit.Rows("t b 2", "t s 2"))
	tk.MustExec("alter table t change s a varchar(1050) first")
	tk.MustExec("alter table t modify a varchar(1100) after b")
	tk.MustContainErrMsg("alter table t modify a int", "UNSET TIFLASH NGRAM_BLOOM")
	tk.MustQuery(bloomConfig).Check(testkit.Rows("t a 2", "t b 2"))
	tk.MustExec("alter table t drop column a,add column d text")
	tk.MustExec("alter table t add column a text")
	tk.MustExec("create table u like t")
	tk.MustExec("truncate table t")
	tk.MustExec("alter table t set tiflash replica 0")
	tk.MustContainErrMsg(set+"3", "TiFlash replica")
	tk.MustQuery(bloomConfig).Check(testkit.Rows("t b 2", "u b 2"))
	tk.MustExec("alter table t unset tiflash ngram_bloom on column b")
	v = dom.InfoSchema().SchemaMetaVersion()
	tk.MustExec(unset)
	require.Equal(t, v, dom.InfoSchema().SchemaMetaVersion())
	tk.MustExec("alter table t set tiflash replica 1")
	tk.MustQuery(bloomConfig).Check(testkit.Rows("u b 2"))
	tk.MustExec("create table expr(s varchar(32), index ix((lower(s))))")
	tk.MustExec("alter table expr set tiflash replica 1")
	tk.MustExecToErr("alter table expr set tiflash ngram_bloom on column `_V$_ix_0` gram_size 3")
	tk.MustExec("create temporary table tmp(s text)")
	tk.MustExec("create table cached(s text)")
	tk.MustExec("alter table cached cache")
	tk.MustExec("create view vw as select b as s from t")
	for _, name := range []string{"tmp", "cached", "vw"} {
		tk.MustExecToErr("alter table " + name + " unset tiflash ngram_bloom on column s")
	}
	tk.MustExec("create user reader@'%'")
	tk.MustExec("grant select on test.t to reader@'%'")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "reader", Hostname: "%"}, nil, nil, nil))
	reader.MustExec("use test")
	reader.MustExecToErr(set + "2")
	reader.MustQuery(bloomConfig).Check(testkit.Rows())
	tk.MustExec("grant alter on test.t to reader@'%'")
	reader.MustExec(set + "2")
	reader.MustQuery(bloomConfig).Check(testkit.Rows("t a 2"))
}

func TestTiFlashNgramBloomPartitionKeys(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(1))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	for _, name := range []string{"plain", "indexed"} {
		index := ""
		if name == "indexed" {
			index = ", key ix(s)"
		}
		tk.MustExec("create table " + name + "(id bigint primary key clustered, s varchar(256)" + index + ") partition by range(id) (partition p0 values less than (100),partition p1 values less than maxvalue)")
		tk.MustExec("alter table " + name + " set tiflash replica 1")
		tk.MustExec("alter table " + name + " set tiflash ngram_bloom on column s gram_size 3")
		// A mock store cannot make new partition replicas available.
		tk.MustExec("alter table " + name + " set tiflash replica 0")
		check := func(rows int) {
			tb, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr(name))
			require.NoError(t, err)
			meta := tb.Meta()
			require.Equal(t, []model.TiFlashNgramBloomColumn{{ColumnID: meta.Columns[1].ID, GramSize: 3}}, meta.TiFlashNgramBloom)
			ids := []int64{meta.ID}
			if pi := meta.GetPartitionInfo(); pi != nil {
				for _, p := range pi.Definitions {
					ids = append(ids, p.ID)
				}
			}
			require.NoError(t, sessiontxn.NewTxn(context.Background(), tk.Session()))
			txn, err := tk.Session().Txn(true)
			require.NoError(t, err)
			counts := map[int64]int{}
			for _, id := range ids {
				prefix := tablecodec.GenTableIndexPrefix(id)
				it, err := txn.Iter(prefix, prefix.PrefixNext())
				require.NoError(t, err)
				for it.Valid() {
					physical, indexID, record, err := tablecodec.DecodeKeyHead(it.Key())
					require.NoError(t, err)
					require.False(t, record)
					require.Equal(t, id, physical)
					if len(ids) > 1 {
						require.NotEqual(t, meta.ID, physical)
					}
					counts[indexID]++
					require.NoError(t, it.Next())
				}
				it.Close()
			}
			require.NoError(t, txn.Rollback())
			want := map[int64]int{}
			if name == "indexed" && rows > 0 {
				want[meta.FindIndexByName("ix").ID] = rows
			}
			t.Logf("%s table and partition IDs %v, key counts by index ID %v", name, ids, counts)
			require.Equal(t, want, counts)
		}
		tk.MustExec("insert into " + name + " values (1,'alpha'),(99,'beta'),(103,'gamma')")
		check(3)
		for _, op := range []string{
			"reorganize partition p0 into (partition pa values less than (50),partition pb values less than (100))",
			"remove partitioning",
			"partition by hash(id) partitions 2",
		} {
			tk.MustExec("alter table " + name + " " + op)
			check(3)
		}
		tk.MustExec("delete from " + name)
		check(0)
	}
}

func TestTiFlashNgramBloomConcurrentDML(t *testing.T) {
	store, _ := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(1))
	writer, ddl := testkit.NewTestKit(t, store), testkit.NewTestKit(t, store)
	mdl := ddl.MustQuery("select @@global.tidb_enable_metadata_lock").Rows()[0][0].(string)
	ddl.MustExec("set global tidb_enable_metadata_lock=0")
	defer ddl.MustExec("set global tidb_enable_metadata_lock=" + mdl)

	ddl.MustExec("create table test.t(id int primary key, s text)")
	ddl.MustExec("alter table test.t set tiflash replica 1")
	for id, tc := range []struct {
		change string
		want   [][]any
	}{
		{"set tiflash ngram_bloom on column s gram_size 3", testkit.Rows("t s 3")},
		{"set tiflash ngram_bloom on column s gram_size 2", testkit.Rows("t s 2")},
		{"unset tiflash ngram_bloom on column s", testkit.Rows()},
	} {
		writer.MustExec("begin")
		writer.MustExec("insert into test.t values (?, 'hello')", id)
		ddl.MustExec("alter table test.t " + tc.change)
		assert.NoError(t, writer.ExecToErr("commit"), tc.change)
		writer.MustQuery(bloomConfig).Check(tc.want)
	}

	// A change to the row layout must still invalidate the transaction.
	writer.MustExec("begin")
	writer.MustExec("insert into test.t values (3, 'discard')")
	ddl.MustExec("alter table test.t drop column s")
	writer.MustGetErrCode("commit", errno.ErrInfoSchemaChanged)
	ddl.MustQuery("select id from test.t order by id").Check(testkit.Rows("0", "1", "2"))
}
