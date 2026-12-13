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

	"github.com/pingcap/tidb/pkg/ddl"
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
