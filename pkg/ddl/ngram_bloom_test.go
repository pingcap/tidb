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
	"fmt"
	"testing"

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/gcutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const bloomConfig = "select table_name,column_name,gram_size from information_schema.tiflash_ngram_bloom where table_schema='test' order by 1,2"

func TestTiFlashNgramBloomCollationWarning(t *testing.T) {
	store, _ := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(1))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	defer collate.SetNewCollationEnabledForTest(collate.NewCollationEnabled())
	collate.SetNewCollationEnabledForTest(true)
	tk.MustExec(`create table t(
		a text collate utf8mb4_general_ci, b text collate utf8mb4_unicode_ci,
		c text, d varchar(30) charset utf8 collate utf8_bin, e char(3),
		f binary(5), g varbinary(4), h blob, i varchar(30) charset latin1 collate latin1_bin,
		j varchar(2), k binary(1), l enum('abc'), m set('xyz'), n json, v text as (lower(c))
	) charset utf8mb4 collate utf8mb4_bin`)
	tk.MustExec("alter table t set tiflash replica 1")
	const set = "alter table t set tiflash ngram_bloom on column "
	for col, collation := range map[string]string{"a": "utf8mb4_general_ci", "b": "utf8mb4_unicode_ci", "i": "latin1_bin"} {
		tk.MustExec(set + col + " gram_size 3")
		tk.MustQuery("show warnings").MultiCheckContain([]string{"Warning", collation, "binary, utf8_bin or utf8mb4_bin", "Ordinary LIKE", "write CPU and storage"})
		tk.MustExec("alter table t unset tiflash ngram_bloom on column " + col)
		tk.MustQuery("show warnings").Check(testkit.Rows())
	}
	for _, col := range []string{"c", "d", "e", "f", "g", "h"} {
		tk.MustExec(set + col + " gram_size 3")
		tk.MustQuery("show warnings").Check(testkit.Rows())
	}
	for _, col := range []string{"j", "k"} {
		tk.MustContainErrMsg(set+col+" gram_size 3", "length must be at least GRAM_SIZE")
	}
	tk.MustExec(set + "j gram_size 2")
	for _, col := range []string{"l", "m", "n", "v"} {
		tk.MustContainErrMsg(set+col+" gram_size 3", "public, non-generated string column")
	}
	collate.SetNewCollationEnabledForTest(false)
	tk.MustExec(set + "c gram_size 3")
	tk.MustQuery("show warnings").CheckContain("new collation protocol")
}

func TestTiFlashNgramBloomModifyColumn(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(1))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a char(10)) charset utf8mb4 collate utf8mb4_bin")
	tk.MustExec("alter table t set tiflash replica 1")
	tk.MustExec("alter table t set tiflash ngram_bloom on column a gram_size 3")
	before := getClonedTableInfoFromDomain(t, "test", "t", dom)
	tk.MustExec("alter table t modify a varchar(20) collate utf8mb4_general_ci")
	tk.MustQuery("show warnings").CheckContain("default collation utf8mb4_general_ci")
	tk.MustExec("alter table t convert to character set utf8mb4 collate utf8mb4_unicode_ci")
	tk.MustQuery("show warnings").CheckContain("default collation utf8mb4_unicode_ci")
	tk.MustContainErrMsg("alter table t modify a varchar(2)", "UNSET TIFLASH NGRAM_BLOOM")
	tk.MustContainErrMsg("alter table t modify a char(20)", "UNSET TIFLASH NGRAM_BLOOM")
	after := getClonedTableInfoFromDomain(t, "test", "t", dom)
	require.Equal(t, before.Columns[0].ID, after.Columns[0].ID)
	require.Equal(t, before.TiFlashNgramBloom, after.TiFlashNgramBloom)
	require.Equal(t, "utf8mb4_unicode_ci", after.Columns[0].GetCollate())
	tk.MustExec("alter table t unset tiflash ngram_bloom on column a")
	tk.MustExec("alter table t modify a char(20)")
	rebuilt := getClonedTableInfoFromDomain(t, "test", "t", dom)
	require.NotEqual(t, before.Columns[0].ID, rebuilt.Columns[0].ID)
	require.Empty(t, rebuilt.TiFlashNgramBloom)

	for _, replicas := range []int{0, 1} {
		t.Run(fmt.Sprintf("replica%d", replicas), func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("set session sql_mode='STRICT_TRANS_TABLES'")
			tk.MustExec("create table cfg(s varchar(20), other varchar(20)) charset utf8mb4 collate utf8mb4_bin")
			defer tk.MustExec("drop table cfg")
			tk.MustExec("alter table cfg set tiflash replica 1")
			tk.MustExec("alter table cfg set tiflash ngram_bloom on column s gram_size 3")
			if replicas == 0 {
				tk.MustExec("alter table cfg set tiflash replica 0")
			}

			// BR can replay the same MODIFY with a different replica count.
			before := getClonedTableInfoFromDomain(t, "test", "cfg", dom)
			version := dom.InfoSchema().SchemaMetaVersion()
			tk.MustContainErrMsg("alter table cfg modify s varchar(10)", "UNSET TIFLASH NGRAM_BLOOM")
			require.Equal(t, version, dom.InfoSchema().SchemaMetaVersion())
			diff, err := meta.NewReader(store.GetSnapshot(kv.MaxVersion)).GetSchemaDiff(version + 1)
			require.NoError(t, err)
			require.Nil(t, diff)
			require.Equal(t, before, getClonedTableInfoFromDomain(t, "test", "cfg", dom))
			tk.MustQuery(bloomConfig).Check(testkit.Rows("cfg s 3"))

			tk.MustExec("alter table cfg modify other varchar(10)")
			tk.MustExec("alter table cfg modify s varchar(30)")
			tk.MustExec("alter table cfg modify s varchar(30) not null")
			tk.MustExec("alter table cfg modify s varchar(30) null")
			if collate.NewCollationEnabled() {
				tk.MustExec("alter table cfg add index idx(s)")
				tk.MustContainErrMsg("alter table cfg modify s varchar(30) collate utf8mb4_general_ci", "UNSET TIFLASH NGRAM_BLOOM")
			}
			tk.MustExec("alter table cfg rename column s to renamed")
			after := getClonedTableInfoFromDomain(t, "test", "cfg", dom)
			require.Equal(t, before.Columns[0].ID, after.Columns[0].ID)
			require.Equal(t, before.TiFlashNgramBloom, after.TiFlashNgramBloom)
			tk.MustQuery(bloomConfig).Check(testkit.Rows("cfg renamed 3"))

			tk.MustExec("alter table cfg unset tiflash ngram_bloom on column renamed")
			tk.MustExec("alter table cfg modify renamed varchar(10)")
			tk.MustQuery(bloomConfig).Check(testkit.Rows())
		})
	}

	t.Run("resume range check", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set session sql_mode='STRICT_TRANS_TABLES'")
		tk.MustExec("create table legacy(s varchar(20)) charset utf8mb4 collate utf8mb4_bin")
		tk.MustExec("alter table legacy set tiflash replica 1")
		tk.MustExec("alter table legacy set tiflash ngram_bloom on column s gram_size 3")
		tk.MustExec("alter table legacy set tiflash replica 0")
		// An earlier owner may already have installed a write guard in StateNone.
		info := getClonedTableInfoFromDomain(t, "test", "legacy", dom)
		col := info.Columns[0]
		col.ChangingFieldType = col.FieldType.Clone()
		col.ChangingFieldType.SetFlen(10)
		ctx := kv.WithInternalSourceType(t.Context(), kv.InternalTxnDDL)
		require.NoError(t, kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
			return meta.NewMutator(txn).UpdateTable(info.DBID, info)
		}))
		tk.MustContainErrMsg("alter table legacy modify s varchar(10)", "UNSET TIFLASH NGRAM_BLOOM")
		after, err := meta.NewReader(store.GetSnapshot(kv.MaxVersion)).GetTable(info.DBID, info.ID)
		require.NoError(t, err)
		require.Nil(t, after.Columns[0].ChangingFieldType)
		require.Equal(t, 20, after.Columns[0].GetFlen())
		require.Equal(t, info.TiFlashNgramBloom, after.TiFlashNgramBloom)
		tk.MustExec("insert into legacy values ('longer than ten')")
	})
}

func TestTiFlashNgramBloomDDL(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(1))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int primary key, a varchar(1024), b text, g text as (upper(b)) stored) charset utf8 collate utf8_bin")
	const set = "alter table t set tiflash ngram_bloom on column a gram_size "
	const unset = "alter table t unset tiflash ngram_bloom on column b"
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
	repeatedSet := dom.InfoSchema().SchemaMetaVersion()
	require.Equal(t, v+1, repeatedSet)
	tk.MustQuery(bloomConfig).Check(testkit.Rows("t a 3", "t b 2"))
	tk.MustExec(set + "2")
	require.Equal(t, repeatedSet+1, dom.InfoSchema().SchemaMetaVersion())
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
	tk.MustExec("create global temporary table tmp_like like t on commit delete rows")
	require.Empty(t, getClonedTableInfoFromDomain(t, "test", "tmp_like", dom).TiFlashNgramBloom)
	tk.MustExec("truncate table t")
	tk.MustExec("alter table t set tiflash replica 0")
	tk.MustContainErrMsg(set+"3", "TiFlash replica")
	tk.MustQuery(bloomConfig).Check(testkit.Rows("t b 2", "u b 2"))
	tk.MustExec(unset)
	v = dom.InfoSchema().SchemaMetaVersion()
	tk.MustExec(unset)
	repeatedUnset := dom.InfoSchema().SchemaMetaVersion()
	require.Equal(t, v+1, repeatedUnset)
	tk.MustQuery(bloomConfig).Check(testkit.Rows("u b 2"))
	metaReader := meta.NewReader(store.GetSnapshot(kv.MaxVersion))
	for _, ver := range []int64{repeatedSet, repeatedUnset} {
		diff, err := metaReader.GetSchemaDiff(ver)
		require.NoError(t, err)
		require.NotNil(t, diff)
		require.Equal(t, ver, diff.Version)
		require.Equal(t, model.ActionModifyTiFlashNgramBloom, diff.Type)
	}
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

	t.Run("materialized view", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set tidb_mview_enable=on")
		tk.MustExec("create table base_t(s varchar(20) not null) charset utf8mb4 collate utf8mb4_bin")
		tk.MustExec("alter table base_t set tiflash replica 1")
		const set = "alter table base_t set tiflash ngram_bloom on column s gram_size 3"
		const unset = "alter table base_t unset tiflash ngram_bloom on column s"
		const config = "select column_name,gram_size from information_schema.tiflash_ngram_bloom where table_schema='test' and table_name='base_t'"
		tk.MustExec(set)
		tk.MustExec("create materialized view log on base_t(s)")
		tk.MustExec("create materialized view mv(s,cnt) as select s,count(1) from base_t group by s")
		tk.MustExec("alter table base_t set tiflash replica 0")
		tk.MustQuery(config).Check(testkit.Rows("s 3"))
		tk.MustExec(unset)
		tk.MustQuery(config).Check(testkit.Rows())
		tk.MustContainErrMsg(set, "TiFlash replica")
		tk.MustExec("alter table base_t set tiflash replica 1")
		tk.MustExec(set)
		tk.MustQuery(config).Check(testkit.Rows("s 3"))
		tk.MustExec(unset)
		tk.MustQuery(config).Check(testkit.Rows())

		for _, op := range []string{"set tiflash ngram_bloom on column s gram_size 3", "unset tiflash ngram_bloom on column s"} {
			tk.MustContainErrMsg("alter table mv "+op, "ALTER TABLE on materialized view table")
			tk.MustContainErrMsg("alter table `$mlog$base_t` "+op, "ALTER TABLE on materialized view log table")
		}
	})
}

func TestTiFlashNgramBloomLogicalRestore(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(1))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(obsolete int, `a``b` text, c text) collate utf8mb4_bin")
	tk.MustExec("alter table t drop column obsolete")
	tk.MustExec("alter table t set tiflash replica 1")
	tk.MustExec("alter table t set tiflash ngram_bloom on column `a``b` gram_size 3")
	tk.MustExec("alter table t set tiflash ngram_bloom on column c gram_size 2")
	before := getClonedTableInfoFromDomain(t, "test", "t", dom)
	create := tk.MustQuery("show create table t").Rows()[0][1].(string)
	// Export names so the replay resolves the new column IDs.
	replay := tk.MustQuery("select concat('ALTER TABLE `', replace(table_schema,'`','``'), '`.`', replace(table_name,'`','``'), " +
		"'` SET TIFLASH NGRAM_BLOOM ON COLUMN `', replace(column_name,'`','``'), '` GRAM_SIZE ', gram_size) " +
		"from information_schema.tiflash_ngram_bloom where table_schema='test' and table_name='t'").Rows()
	tk.MustExec("drop table t")
	tk.MustExec(create)
	tk.MustQuery(bloomConfig).Check(testkit.Rows())
	tk.MustExec("alter table t set tiflash replica 1")
	for _, row := range replay {
		tk.MustExec(row[0].(string))
	}
	tk.MustQuery(bloomConfig).Check(testkit.Rows("t a`b 3", "t c 2"))
	after := getClonedTableInfoFromDomain(t, "test", "t", dom)
	require.NotEqual(t, before.TiFlashNgramBloom[0].ColumnID, after.TiFlashNgramBloom[0].ColumnID)
	require.Equal(t, after.Columns[0].ID, after.TiFlashNgramBloom[0].ColumnID)
}

func TestTiFlashNgramBloomPartitionOwnership(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(1))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table p(id int, s text) partition by range(id) (partition p0 values less than (10), partition p1 values less than (20))")
	tk.MustExec("create table n(id int, s text)")
	for _, name := range []string{"p", "n"} {
		tk.MustExec("alter table " + name + " set tiflash replica 1")
		tk.MustExec("alter table " + name + " set tiflash ngram_bloom on column s gram_size 3")
	}
	tk.MustExec("alter table n set tiflash ngram_bloom on column s gram_size 2")
	tk.MustExec("alter table p add partition (partition p2 values less than (30))")
	tk.MustExec("alter table p truncate partition p0")
	tk.MustExec("alter table p drop partition p1")
	pt := getClonedTableInfoFromDomain(t, "test", "p", dom)
	nt := getClonedTableInfoFromDomain(t, "test", "n", dom)
	const exchange = "alter table p exchange partition p0 with table n"
	tk.MustExec(exchange)
	require.Equal(t, nt.ID, getClonedTableInfoFromDomain(t, "test", "p", dom).Partition.Definitions[0].ID)
	require.Equal(t, pt.Partition.Definitions[0].ID, getClonedTableInfoFromDomain(t, "test", "n", dom).ID)
	tk.MustQuery(bloomConfig).Check(testkit.Rows("n s 2", "p s 3"))
	tk.MustExec("alter table n unset tiflash ngram_bloom on column s")
	tk.MustExec("alter table p unset tiflash ngram_bloom on column s")
	tk.MustExec(exchange)
	tk.MustQuery(bloomConfig).Check(testkit.Rows())
}

func TestTiFlashNgramBloomRenameAndFlashback(t *testing.T) {
	store, _ := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(1))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create database dst")
	tk.MustExec("create table t(s text)")
	tk.MustExec("alter table t set tiflash replica 1")
	tk.MustExec("alter table t set tiflash ngram_bloom on column s gram_size 3")
	tk.MustExec("alter table t set tiflash replica 0")
	tk.MustExec("alter table t set tiflash replica 1")
	tk.MustQuery(bloomConfig).Check(testkit.Rows("t s 3"))
	tk.MustExec("create table u like t")
	tk.MustExec("alter table u set tiflash ngram_bloom on column s gram_size 2")
	tk.MustExec("rename table t to dst.x, u to dst.y")
	tk.MustQuery(bloomConfig).Check(testkit.Rows())
	const dstConfig = "select table_name,column_name,gram_size from information_schema.tiflash_ngram_bloom where table_schema='dst' order by 1,2"
	tk.MustQuery(dstConfig).Check(testkit.Rows("x s 3", "y s 2"))
	before, _, safePointSQL, resetGC := MockGC(tk)
	defer resetGC()
	tk.MustExec(fmt.Sprintf(safePointSQL, before))
	require.NoError(t, gcutil.EnableGC(tk.Session()))
	tk.MustExec("use dst")
	tk.MustExec("drop table x")
	tk.MustExec("flashback table x to z")
	tk.MustQuery(dstConfig).Check(testkit.Rows("y s 2", "z s 3"))
	tk.MustExec("use test")
	tk.MustExec("drop database dst")
	tk.MustExec("flashback database dst")
	tk.MustQuery(dstConfig).Check(testkit.Rows("y s 2", "z s 3"))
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
			tb, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr(name))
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
	if kerneltype.IsNextGen() {
		t.Skip("MDL is always enabled in nextgen")
	}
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
