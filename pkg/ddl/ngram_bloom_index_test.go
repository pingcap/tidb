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
	"encoding/json"
	"fmt"
	"testing"

	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
)

func TestNgramBloomIndexSQL(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(1))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table assets(id bigint primary key, label text collate utf8mb4_bin)")
	tk.MustExec("insert into assets values (1,'haystack'),(2,'small needle')")
	addIndex := "create index idx_label on assets(label) using ngram_bloom"
	tk.MustContainErrMsg(addIndex, "TiFlash replica")
	tk.MustQuery("show create table assets").CheckNotContain("NGRAM_BLOOM")
	tk.MustExec("alter table assets set tiflash replica 1")
	tk.MustExec(addIndex)
	tk.MustQuery("show create table assets").CheckContain("KEY `idx_label` (`label`) USING NGRAM_BLOOM")
	tk.MustQuery("show index from assets").CheckContain("NGRAM_BLOOM")
	tk.MustQuery("select index_type from information_schema.statistics where table_schema='test' and table_name='assets' and index_name='idx_label'").Check(testkit.Rows("NGRAM_BLOOM"))
	tk.MustExec("create table assets_copy like assets")
	tk.MustQuery("show create table assets_copy").CheckContain("USING NGRAM_BLOOM")
	tk.MustExec("insert into assets values (3,'new needle')")
	tk.MustExec("update assets set label='old needle' where id=1")
	tk.MustExec("delete from assets where id=2")
	tk.MustQuery("select id from assets where label like '%needle%' order by id").Check(testkit.Rows("1", "3"))
	tk.MustQuery("explain format='brief' select * from assets where label = 'new needle'").CheckNotContain("idx_label")

	tbl, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("assets"))
	require.NoError(t, err)
	idx := tbl.Meta().FindIndexByName("idx_label")
	require.NotNil(t, idx)
	require.True(t, idx.IsNgramBloomIndex())
	require.Equal(t, model.StatePublic, idx.State)
	require.NoError(t, sessiontxn.NewTxn(context.Background(), tk.Session()))
	txn, err := tk.Session().Txn(true)
	require.NoError(t, err)
	prefix := tablecodec.EncodeTableIndexPrefix(tbl.Meta().ID, idx.ID)
	iter, err := txn.Iter(prefix, prefix.PrefixNext())
	require.NoError(t, err)
	require.False(t, iter.Valid(), "NGRAM_BLOOM has no TiKV index entries")
	iter.Close()
	require.NoError(t, txn.Rollback())

	require.NoError(t, dom.DDLExecutor().UpdateTableReplicaInfo(tk.Session(), tbl.Meta().ID, true))
	tk.MustExec("set tidb_allow_mpp=1, tidb_enforce_mpp=1")
	tk.MustQuery("explain format='brief' select /*+ read_from_storage(tiflash[assets]) */ id from assets where lower(label) like '%needle%'").
		MultiCheckContain([]string{"mpp[tiflash]", "like(lower("})
	tk.MustExec("admin check table assets")
	tk.MustExec("drop index idx_label on assets")
	tk.MustQuery("show create table assets").CheckNotContain("NGRAM_BLOOM")
	tk.MustExec("alter table assets add index idx_again(label) using ngram_bloom")
	tk.MustQuery("show create table assets").CheckContain("KEY `idx_again` (`label`) USING NGRAM_BLOOM")
	tk.MustExec("create table inline_index(label varchar(42), index idx(label) using ngram_bloom)")
}

func TestNgramBloomIndexRestrictions(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t, mockstore.WithMockTiFlash(1)))
	tk.MustExec("use test")
	tk.MustExec("create table t(s varchar(100), other text, i int, generated_col varchar(100) as (upper(s)) stored)")
	tk.MustExec("create table no_replica(s text, index idx (s) using ngram_bloom)")
	tk.MustContainErrMsg("alter table t add index idx (s) using ngram_bloom", "TiFlash replica")
	tk.MustExec("alter table t set tiflash replica 1")
	for _, sql := range []string{
		"create index bad on t(s, other) using ngram_bloom",
		"create index bad on t(s(4)) using ngram_bloom",
		"create index bad on t((lower(s))) using ngram_bloom",
		"create index bad on t(s desc) using ngram_bloom",
		"create index bad on t(i) using ngram_bloom",
		"create index bad on t(generated_col) using ngram_bloom",
		"create unique index bad on t(s) using ngram_bloom",
		"alter table t add primary key (s) using ngram_bloom",
		"alter table t add index bad(s) using ngram_bloom invisible",
		"create table invalid_pk(s char(8), primary key (s) using ngram_bloom)",
		"create table invalid_unique(s char(8), unique key bad(s) using ngram_bloom)",
		"create temporary table invalid_temp(s char(8), key bad(s) using ngram_bloom)",
	} {
		tk.MustExecToErr(sql)
	}
	tk.MustExec("create index ngram_idx on t(other) using ngram_bloom")
	tk.MustExec("create table with_replica like t")
	tk.MustQuery("show create table with_replica").CheckContain("NGRAM_BLOOM")
	tk.MustExec("alter table t set tiflash replica 0")
	tk.MustQuery("show create table t").CheckContain("NGRAM_BLOOM")
	tk.MustExec("create table no_replica_copy like t")
	tk.MustQuery("show create table no_replica_copy").CheckContain("USING NGRAM_BLOOM")
	tk.MustContainErrMsg("create index another on t(s) using ngram_bloom", "TiFlash replica")
	tk.MustExecToErr("alter table t alter index ngram_idx invisible")
	tk.MustContainErrMsg("alter table t modify other varchar(256)", "covered by a NGRAM_BLOOM index")
	tk.MustContainErrMsg("alter table t drop column other", "with NGRAM_BLOOM index covered")
	tk.MustExec("alter table t drop index ngram_idx")
	tk.MustExec("alter table t drop column other")
}

func TestNgramBloomIndexMultiSchemaChange(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t, mockstore.WithMockTiFlash(1)))
	tk.MustExec("use test")
	tk.MustExec("create table t(s text, n int)")
	tk.MustExec("alter table t set tiflash replica 1")
	tk.MustExec("insert into t values ('first', 10), ('second', 10)")
	// If a sibling subjob fails its backfill, neither index may survive.
	tk.MustExecToErr("alter table t add index search_idx(s) using ngram_bloom, add unique index failed_idx(n)")
	tk.MustQuery("select count(*) from information_schema.statistics where table_schema='test' and table_name='t'").Check(testkit.Rows("0"))
	tk.MustExec("alter table t add index search_idx(s) using ngram_bloom, add index regular_idx(n)")
	tk.MustQuery("select index_name from information_schema.statistics where table_schema='test' and table_name='t' order by index_name").Check(testkit.Rows("regular_idx", "search_idx"))
	tk.MustExec("alter table t drop index search_idx, drop index regular_idx")
	tk.MustQuery("select count(*) from information_schema.statistics where table_schema='test' and table_name='t'").Check(testkit.Rows("0"))
}

func TestNgramBloomGramSize(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(1))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table grams(a text, b text)")
	tk.MustExec("alter table grams set tiflash replica 1")
	tk.MustExecToErr("alter table grams add fulltext index ft(a) using ngram_bloom gram_size 2")
	tk.MustContainErrMsg("create table invalid(a text, index n1(a) using ngram_bloom, index n2(a) using ngram_bloom gram_size 2)", "same GRAM_SIZE")
	tk.MustExec("create index n2 on grams(a) using ngram_bloom gram_size=2 comment 'bigrams'")
	tk.MustExec("alter table grams add index n2_again(a) using ngram_bloom gram_size 2")
	tk.MustContainErrMsg("create index n3 on grams(a) using ngram_bloom gram_size 3", "same GRAM_SIZE")
	tk.MustContainErrMsg("alter table grams add index n_default(a) using ngram_bloom", "same GRAM_SIZE")
	tk.MustExec("alter table grams add index n_default(b) using ngram_bloom, add index n3(b) using ngram_bloom gram_size 3")

	tk.MustQuery("show create table grams").MultiCheckContain([]string{
		"KEY `n2` (`a`) USING NGRAM_BLOOM GRAM_SIZE 2 COMMENT 'bigrams'",
		"KEY `n_default` (`b`) USING NGRAM_BLOOM GRAM_SIZE 3,",
		"KEY `n3` (`b`) USING NGRAM_BLOOM GRAM_SIZE 3",
	})
	tk.MustQuery("show index from grams where Key_name = 'n2'").CheckContain("NGRAM_BLOOM")
	tk.MustExec("create table grams_copy like grams")
	tk.MustQuery("show create table grams_copy").CheckContain("USING NGRAM_BLOOM GRAM_SIZE 2")

	tbl, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("grams"))
	require.NoError(t, err)
	for name, size := range map[string]uint64{"n_default": 3, "n2": 2, "n3": 3} {
		idx := tbl.Meta().FindIndexByName(name)
		require.NotNil(t, idx)
		encoded, err := json.Marshal(idx)
		require.NoError(t, err)
		var fields map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(encoded, &fields))
		var wireSize uint64
		require.NoError(t, json.Unmarshal(fields["ngram_gram_size"], &wireSize))
		require.Equal(t, size, wireSize)
		require.Equal(t, size, idx.NgramGramSize)
	}
	// Metadata-based table creation also validates gram sizes, including later indexes.
	invalid := tbl.Meta().Clone()
	invalid.Name = pmodel.NewCIStr("invalid_grams")
	invalid.FindIndexByName("n3").NgramGramSize = 0
	err = dom.DDLExecutor().CreateTableWithInfo(tk.Session(), pmodel.NewCIStr("test"), invalid, nil)
	require.ErrorContains(t, err, "GRAM_SIZE must be 2 or 3")
	invalid.FindIndexByName("n3").NgramGramSize = 2 // The other index on column b uses 3.
	err = dom.DDLExecutor().CreateTableWithInfo(tk.Session(), pmodel.NewCIStr("test"), invalid, nil)
	require.ErrorContains(t, err, "same GRAM_SIZE")

	tk.MustExec("alter table grams drop index n2, drop index n2_again")
	tk.MustContainErrMsg("alter table grams add index one(a) using ngram_bloom gram_size 2, add index two(a) using ngram_bloom", "same GRAM_SIZE")
	tk.MustQuery("show create table grams").CheckNotContain("KEY `one`")
	tk.MustExec("create index n3_a on grams(a) using ngram_bloom gram_size 3")
}

func TestNgramBloomRestore(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(1))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table src(id int primary key, label varchar(60))")
	tk.MustExec("alter table src set tiflash replica 1")
	tk.MustExec("create index search_idx on src(label) using ngram_bloom gram_size 2")
	ddl := tk.MustQuery("show create table src").Rows()[0][1].(string)
	tk.MustExec("create database restored")
	tk.MustExec("use restored")
	tk.MustExec(ddl)
	require.Equal(t, ddl, tk.MustQuery("show create table src").Rows()[0][1])
	table, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("src"))
	require.NoError(t, err)
	restored := table.Meta().Clone()
	restored.Name = pmodel.NewCIStr("from_br")
	restored.TiFlashReplica = nil
	tk.Session().SetValue(sessionctx.QueryString, ddl)
	require.NoError(t, dom.DDLExecutor().CreateTableWithInfo(tk.Session(), pmodel.NewCIStr("restored"), restored, nil))
	tk.MustQuery("show create table from_br").CheckContain("USING NGRAM_BLOOM GRAM_SIZE 2")
	tk.MustExec("insert into from_br values (1,'needle'), (2,'other')")
	tk.MustQuery("select id from from_br where label='needle'").Check(testkit.Rows("1"))
	tk.MustExec("alter table from_br set tiflash replica 1")
	restoredTable, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("restored"), pmodel.NewCIStr("from_br"))
	require.NoError(t, err)
	require.EqualValues(t, 1, restoredTable.Meta().TiFlashReplica.Count)
	require.EqualValues(t, 2, restoredTable.Meta().FindIndexByName("search_idx").NgramGramSize)
}

func TestNgramBloomMixedCluster(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(1))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int primary key, s varchar(24))")
	tk.MustExec("alter table t set tiflash replica 1")
	tk.MustExec("create index existing on t(s) using ngram_bloom")
	tbl, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	clone := tbl.Meta().Clone()
	clone.Name = pmodel.NewCIStr("restore_in_mixed_cluster")
	clone.TiFlashReplica = nil
	timeBeforeDrop, _, safePointSQL, resetGC := MockGC(tk)
	defer resetGC()
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
	tk.MustExec("create table dropped like t")
	tk.MustExec("drop table dropped")
	tk.MustExec("create database dropped_db")
	tk.MustExec("create table dropped_db.with_index like t")
	tk.MustExec("drop database dropped_db")
	const fp = "github.com/pingcap/tidb/pkg/domain/infosync/mockGetAllServerInfo"
	// The feature branch and the legacy binary may report exactly the same version.
	registrations := `{"legacy":{"version":"8.5.0"},"current":{"version":"8.5.0","supports_ngram_bloom":true}}`
	testfailpoint.Enable(t, fp, fmt.Sprintf("return(`%s`)", registrations))
	const msg = "requires support on every TiDB server"
	for _, sql := range []string{
		"create index another on t(s) using ngram_bloom",
		"alter table t add index another(s) using ngram_bloom, add index other(s)",
		"create table inline_idx(s varchar(24), index bad(s) using ngram_bloom)",
		"create table cloned like t",
		"recover table dropped",
		"flashback database dropped_db",
	} {
		tk.MustContainErrMsg(sql, msg)
	}
	err = dom.DDLExecutor().CreateTableWithInfo(tk.Session(), pmodel.NewCIStr("test"), clone, nil)
	require.ErrorContains(t, err, msg)
	err = dom.DDLExecutor().BatchCreateTableWithInfo(tk.Session(), pmodel.NewCIStr("test"), []*model.TableInfo{clone})
	require.ErrorContains(t, err, msg)
	tk.MustExec("create index ordinary on t(s)")
	tk.MustExec("drop index existing on t")
	testfailpoint.Disable(t, fp)
	tk.MustExec("create index another on t(s) using ngram_bloom")

	// A legacy server can register after the submitter has queued a valid DDL.
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeTransitOneJobStep", func(job *model.JobW) {
		switch job.Type {
		case model.ActionAddNgramBloomIndex, model.ActionCreateTable, model.ActionMultiSchemaChange:
			testfailpoint.Enable(t, fp, fmt.Sprintf("return(`%s`)", registrations))
		}
	})
	for _, sql := range []string{
		"create index owner_checked on t(s) using ngram_bloom",
		"create table owner_checked(s text, index bad(s) using ngram_bloom)",
		"alter table t add index partial(id), add index owner_checked(s) using ngram_bloom",
	} {
		tk.MustContainErrMsg(sql, msg)
		testfailpoint.Disable(t, fp)
	}
	tk.MustQuery("show index from t").CheckNotContain("owner_checked")
	tk.MustQuery("show index from t").CheckNotContain("partial")
}
