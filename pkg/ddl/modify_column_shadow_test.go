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
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/notifier"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
)

func TestModifyColumnShadowReorgBasicAndIndexes(t *testing.T) {
	ddl.ForceShadowModifyColumnForTest.Store(true)
	t.Cleanup(func() { ddl.ForceShadowModifyColumnForTest.Store(false) })

	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t_shadow (
		id bigint primary key auto_increment,
		c_reorg bigint not null,
		c_u2s tinyint unsigned not null,
		c_keep varchar(32) not null,
		key idx_reorg (c_reorg),
		key idx_keep (c_keep)
	)`)
	tk.MustExec(`insert into t_shadow (c_reorg, c_u2s, c_keep) values
		(10, 200, 'a'),
		(20, 100, 'b'),
		(30, 200, 'c'),
		(40, 255, 'd')`)

	origTbl, err := dom.InfoSchema().TableByName(t.Context(), ast.NewCIStr("test"), ast.NewCIStr("t_shadow"))
	require.NoError(t, err)
	origID := origTbl.Meta().ID

	// 1. Modify indexed BIGINT -> VARCHAR(32) via shadow table reorg.
	tk.MustExec("alter table t_shadow modify column c_reorg varchar(32) not null")
	newTbl, err := dom.InfoSchema().TableByName(t.Context(), ast.NewCIStr("test"), ast.NewCIStr("t_shadow"))
	require.NoError(t, err)
	require.NotEqual(t, origID, newTbl.Meta().ID, "shadow reorg must swap physical TableID")
	require.Nil(t, newTbl.Meta().ShadowReorg)

	tk.MustExec("admin check table t_shadow")
	tk.MustQuery("select id, c_reorg, c_u2s, c_keep from t_shadow order by id").Check(testkit.Rows(
		"1 10 200 a",
		"2 20 100 b",
		"3 30 200 c",
		"4 40 255 d",
	))
	tk.MustQuery("select id from t_shadow use index(idx_reorg) where c_reorg = '30'").Check(testkit.Rows("3"))
	tk.MustQuery("select id from t_shadow use index(idx_keep) where c_keep = 'b'").Check(testkit.Rows("2"))

	// Verify AUTO_INCREMENT counter was preserved (> max existing id 4) across TableID swap.
	tk.MustExec("insert into t_shadow (c_reorg, c_u2s, c_keep) values ('50', 200, 'e')")
	res := tk.MustQuery("select id from t_shadow where c_reorg = '50'").Rows()
	require.Len(t, res, 1)
	require.Greater(t, res[0][0].(string), "4")

	// 2. Modify TINYINT UNSIGNED -> INT (must preserve 200 and 255 without sign-extension!).
	tk.MustExec("alter table t_shadow modify column c_u2s int not null")
	tk.MustExec("admin check table t_shadow")
	tk.MustQuery("select count(*) from t_shadow where c_u2s = 200").Check(testkit.Rows("3"))
	tk.MustQuery("select count(*) from t_shadow where c_u2s = 255").Check(testkit.Rows("1"))
}

func TestModifyColumnShadowReorgConcurrentDML(t *testing.T) {
	ddl.ForceShadowModifyColumnForTest.Store(true)
	t.Cleanup(func() { ddl.ForceShadowModifyColumnForTest.Store(false) })

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tkDML := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tkDML.MustExec("use test")
	tk.MustExec(`create table t_conc (
		id int primary key,
		c_val int not null,
		c_tag varchar(16) not null,
		key idx_val (c_val),
		key idx_tag (c_tag)
	)`)
	tk.MustExec(`insert into t_conc values
		(1, 10, 't1'),
		(2, 20, 't2'),
		(3, 30, 't3'),
		(4, 40, 't4'),
		(5, 50, 't5')`)

	var didWriteReorgDML, didDeleteReorgDML bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if job.Type != model.ActionModifyColumn {
			return
		}
		switch job.SchemaState {
		case model.StateWriteReorganization:
			if !didWriteReorgDML {
				didWriteReorgDML = true
				// Concurrent INSERT, UPDATE, and DELETE while bulk copy runs (delta markers).
				tkDML.MustExec("insert into t_conc values (6, 60, 't6')")
				tkDML.MustExec("update t_conc set c_val = 21, c_tag = 't2_w' where id = 2")
				tkDML.MustExec("update t_conc set c_val = 31, c_tag = 't3_w' where id = 3")
				tkDML.MustExec("delete from t_conc where id = 4")
			}
		case model.StateDeleteReorganization:
			if !didDeleteReorgDML {
				didDeleteReorgDML = true
				// Concurrent DML during double-write catch-up window, including:
				// - updating id=2 which was ALSO updated in WriteReorganization (A -> B -> C!)
				// - deleting id=3 which was updated in WriteReorganization
				// - updating untouched id=5
				// - inserting brand new id=7
				tkDML.MustExec("update t_conc set c_val = 22, c_tag = 't2_d' where id = 2")
				tkDML.MustExec("delete from t_conc where id = 3")
				tkDML.MustExec("update t_conc set c_val = 55, c_tag = 't5_d' where id = 5")
				tkDML.MustExec("insert into t_conc values (7, 70, 't7')")
			}
		}
	})

	tk.MustExec("alter table t_conc modify column c_val varchar(32) not null")
	require.True(t, didWriteReorgDML)
	require.True(t, didDeleteReorgDML)

	tk.MustExec("admin check table t_conc")
	tk.MustQuery("select id, c_val, c_tag from t_conc order by id").Check(testkit.Rows(
		"1 10 t1",
		"2 22 t2_d",
		"5 55 t5_d",
		"6 60 t6",
		"7 70 t7",
	))
	// Verify zero orphaned secondary index entries!
	tk.MustQuery("select id from t_conc use index(idx_val) where c_val = '20'").Check(testkit.Rows())
	tk.MustQuery("select id from t_conc use index(idx_val) where c_val = '21'").Check(testkit.Rows())
	tk.MustQuery("select id from t_conc use index(idx_val) where c_val = '22'").Check(testkit.Rows("2"))
	tk.MustQuery("select id from t_conc use index(idx_tag) where c_tag = 't3_w'").Check(testkit.Rows())
}

func TestModifyColumnShadowReorgRollbackOnCastError(t *testing.T) {
	ddl.ForceShadowModifyColumnForTest.Store(true)
	t.Cleanup(func() { ddl.ForceShadowModifyColumnForTest.Store(false) })

	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set sql_mode='STRICT_TRANS_TABLES,STRICT_ALL_TABLES'")
	tk.MustExec("create table t_rb (id int primary key, c varchar(16) not null, key idx_c (c))")
	tk.MustExec("insert into t_rb values (1, '123'), (2, 'not_a_number')")

	origTbl, err := dom.InfoSchema().TableByName(t.Context(), ast.NewCIStr("test"), ast.NewCIStr("t_rb"))
	require.NoError(t, err)
	origID := origTbl.Meta().ID

	tk.MustGetErrMsg("alter table t_rb modify column c int not null", "[types:1292]Truncated incorrect DOUBLE value: 'not_a_number'")

	afterTbl, err := dom.InfoSchema().TableByName(t.Context(), ast.NewCIStr("test"), ast.NewCIStr("t_rb"))
	require.NoError(t, err)
	require.Equal(t, origID, afterTbl.Meta().ID, "rollback must keep original TableID")
	require.Nil(t, afterTbl.Meta().ShadowReorg)

	tk.MustExec("admin check table t_rb")
	tk.MustQuery("select id, c from t_rb order by id").Check(testkit.Rows("1 123", "2 not_a_number"))
	// Table remains fully writable after rollback.
	tk.MustExec("insert into t_rb values (3, 'ok')")
	tk.MustExec("admin check table t_rb")
}

func TestModifyColumnShadowReorgStatsMigration(t *testing.T) {
	ddl.ForceShadowModifyColumnForTest.Store(true)
	t.Cleanup(func() { ddl.ForceShadowModifyColumnForTest.Store(false) })

	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t_stats_shd (
		id int primary key,
		c_mod bigint not null,
		c_keep int not null,
		key idx_mod (c_mod),
		key idx_keep (c_keep)
	)`)
	for i := 1; i <= 50; i++ {
		tk.MustExec("insert into t_stats_shd values (?, ?, ?)", i, i*10, i%5)
	}
	tk.MustExec("analyze table t_stats_shd")

	origTbl, err := dom.InfoSchema().TableByName(t.Context(), ast.NewCIStr("test"), ast.NewCIStr("t_stats_shd"))
	require.NoError(t, err)
	origID := origTbl.Meta().ID

	// Shadow MODIFY COLUMN swaps TableID.
	tk.MustExec("alter table t_stats_shd modify column c_mod varchar(32) not null")

	newTbl, err := dom.InfoSchema().TableByName(t.Context(), ast.NewCIStr("test"), ast.NewCIStr("t_stats_shd"))
	require.NoError(t, err)
	newID := newTbl.Meta().ID
	require.NotEqual(t, origID, newID)

	// Dequeue the ActionModifyColumn SchemaChangeEvent emitted by shadow cutover
	// and apply it through the real stats DDL subscriber (stats lease is disabled in mockstore).
	var modColEvent *notifier.SchemaChangeEvent
	deadline := time.After(5 * time.Second)
	for modColEvent == nil {
		select {
		case ev := <-dom.StatsHandle().DDL().DDLEventCh():
			if ev.GetType() == model.ActionModifyColumn {
				modColEvent = ev
			}
		case <-deadline:
			require.FailNow(t, "timed out waiting for ActionModifyColumn DDL event")
		}
	}
	require.Equal(t, origID, modColEvent.GetModifyColumnOldTableID())
	tk.MustExec("begin")
	err = dom.StatsHandle().DDL().HandleDDLEvent(kv.WithInternalSourceType(t.Context(), kv.InternalDDLNotifier), tk.Session(), modColEvent)
	require.NoError(t, err)
	tk.MustExec("commit")
	require.NoError(t, dom.StatsHandle().Cache().Update(t.Context(), dom.InfoSchema()))

	// Untouched column c_keep and untouched index idx_keep MUST have migrated stats under newID!
	metaRows := tk.MustQuery("select count(*) from mysql.stats_meta where table_id = ?", newID).Rows()
	require.Equal(t, "1", metaRows[0][0])
	keepCol := model.FindColumnInfo(newTbl.Meta().Columns, "c_keep")
	modCol := model.FindColumnInfo(newTbl.Meta().Columns, "c_mod")
	require.NotNil(t, keepCol)
	require.NotNil(t, modCol)
	keepHist := tk.MustQuery("select count(*) from mysql.stats_histograms where table_id = ? and is_index = 0 and hist_id = ? and stats_ver > 0", newID, keepCol.ID).Rows()
	require.Equal(t, "1", keepHist[0][0], "untouched column histogram must migrate to ShadowTableID")
	modHist := tk.MustQuery("select count(*) from mysql.stats_histograms where table_id = ? and is_index = 0 and hist_id = ?", newID, modCol.ID).Rows()
	require.Equal(t, "0", modHist[0][0], "modified column stale histogram must be cleared without bogus default placeholder")
	modHistBuckets := tk.MustQuery("select count(*) from mysql.stats_buckets where table_id = ? and is_index = 0 and hist_id = ?", newID, modCol.ID).Rows()
	require.Equal(t, "0", modHistBuckets[0][0], "modified column stale buckets must be cleared")

	keepIdx := newTbl.Meta().FindIndexByName("idx_keep")
	modIdx := newTbl.Meta().FindIndexByName("idx_mod")
	require.NotNil(t, keepIdx)
	require.NotNil(t, modIdx)
	keepIdxHist := tk.MustQuery("select count(*) from mysql.stats_histograms where table_id = ? and is_index = 1 and hist_id = ? and stats_ver > 0", newID, keepIdx.ID).Rows()
	require.Equal(t, "1", keepIdxHist[0][0], "untouched index histogram must migrate to ShadowTableID")
	modIdxHist := tk.MustQuery("select count(*) from mysql.stats_histograms where table_id = ? and is_index = 1 and hist_id = ?", newID, modIdx.ID).Rows()
	require.Equal(t, "0", modIdxHist[0][0], "modified column dependent index stale stats must be cleared")

	// EXPLAIN on untouched column must NOT fall back to stats:pseudo!
	plan := tk.MustQuery("explain select * from t_stats_shd where c_keep = 1").Rows()
	for _, r := range plan {
		for _, cell := range r {
			require.NotContains(t, cell.(string), "stats:pseudo", "untouched column must not degrade to stats:pseudo after shadow cutover")
		}
	}
}

func TestModifyColumnShadowReorgFallbackGuards(t *testing.T) {
	ddl.ForceShadowModifyColumnForTest.Store(true)
	t.Cleanup(func() { ddl.ForceShadowModifyColumnForTest.Store(false) })

	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// 1. Table with AUTO_ID_CACHE = 1 (SepAutoInc) must fall back to Track A and preserve TableID.
	tk.MustExec("create table t_sep_auto (id bigint primary key auto_increment, c bigint not null) auto_id_cache = 1")
	tk.MustExec("insert into t_sep_auto (c) values (10), (20)")
	tbl1Before, err := dom.InfoSchema().TableByName(t.Context(), ast.NewCIStr("test"), ast.NewCIStr("t_sep_auto"))
	require.NoError(t, err)
	tk.MustExec("alter table t_sep_auto modify column c varchar(32) not null")
	tbl1After, err := dom.InfoSchema().TableByName(t.Context(), ast.NewCIStr("test"), ast.NewCIStr("t_sep_auto"))
	require.NoError(t, err)
	require.Equal(t, tbl1Before.Meta().ID, tbl1After.Meta().ID, "AUTO_ID_CACHE=1 table must fall back to Track A")
	tk.MustExec("admin check table t_sep_auto")

	// 2. Parent table referenced by a child foreign key must fall back to Track A and preserve TableID.
	tk.MustExec("create table t_fk_parent (id int primary key, c bigint not null)")
	tk.MustExec("create table t_fk_child (id int primary key, pid int, foreign key (pid) references t_fk_parent(id))")
	tk.MustExec("insert into t_fk_parent values (1, 100)")
	tk.MustExec("insert into t_fk_child values (1, 1)")
	tbl2Before, err := dom.InfoSchema().TableByName(t.Context(), ast.NewCIStr("test"), ast.NewCIStr("t_fk_parent"))
	require.NoError(t, err)
	tk.MustExec("alter table t_fk_parent modify column c varchar(32) not null")
	tbl2After, err := dom.InfoSchema().TableByName(t.Context(), ast.NewCIStr("test"), ast.NewCIStr("t_fk_parent"))
	require.NoError(t, err)
	require.Equal(t, tbl2Before.Meta().ID, tbl2After.Meta().ID, "parent FK table must fall back to Track A")
	tk.MustExec("admin check table t_fk_parent")
}
