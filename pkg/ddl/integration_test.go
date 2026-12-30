// Copyright 2021 PingCAP, Inc.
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
	"crypto/tls"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/copr"
	"github.com/pingcap/tidb/pkg/ddl/ingest"
	"github.com/pingcap/tidb/pkg/ddl/testargsv1"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/domain/serverinfo"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/tests/v3/integration"
)

type mockEtcdBackend struct {
	kv.Storage
	pdAddrs []string
}

func (mebd *mockEtcdBackend) EtcdAddrs() ([]string, error) {
	return mebd.pdAddrs, nil
}

func (mebd *mockEtcdBackend) GetPDAddrs() ([]string, error) {
	return mebd.pdAddrs, nil
}

func (mebd *mockEtcdBackend) TLSConfig() *tls.Config { return nil }

func (mebd *mockEtcdBackend) StartGCWorker() error { return nil }

func TestDDLStatementsBackFill(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	needReorg := false
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if job.SchemaState == model.StateWriteReorganization {
			needReorg = true
		}
	})
	tk.MustExec("create table t (a int, b char(65));")
	tk.MustExec("insert into t values (1, '123');")
	testCases := []struct {
		ddlSQL            string
		expectedNeedReorg bool
	}{
		{"alter table t modify column a bigint;", false},
		{"alter table t modify column b char(255);", false},
		{"alter table t modify column a varchar(100);", true},
		{"create table t1 (a int, b int);", false},
		{"alter table t1 add index idx_a(a);", true},
		{"alter table t1 add primary key(b) nonclustered;", true},
		{"alter table t1 drop primary key;", false},
	}
	for _, tc := range testCases {
		needReorg = false
		tk.MustExec(tc.ddlSQL)
		require.Equal(t, tc.expectedNeedReorg, needReorg, tc)
	}
}

func TestPartialIndex(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")

	// test validate column exists in create table
	tk.MustExec("create table t (a int, b int, key(b) where a = 1);")
	tk.MustGetDBError("create table t1 (a int, b int, key(b) where c = 1);",
		dbterror.ErrUnsupportedAddPartialIndex)
	tk.MustExec("drop table t;")

	// test primary key is not allowed in partial index
	tk.MustExec("create table t (a int, b int, key(b) where a = 1);")
	tk.MustGetDBError("create table t2 (a int, b int, primary key(b) where a = 1);",
		dbterror.ErrUnsupportedAddPartialIndex)
	tk.MustExec("drop table t;")

	// Test ALTER TABLE cannot silently discard a partial primary key condition.
	tk.MustExec("create table t3 (a int not null);")
	tk.MustGetDBError("alter table t3 add primary key(a) where a > 0;",
		dbterror.ErrUnsupportedAddPartialIndex)

	// A partial unique index is not an implicit primary key, even when every index column is NOT NULL.
	tk.MustExec("create table t4 (a int not null, unique index uk(a) where a > 0);")
	tk.MustExec("alter table t4 alter index uk invisible;")

	t.Run("standalone transactional merge", func(t *testing.T) {
		if *testkit.WithTiKV != "" {
			t.Skip("requires standalone unistore without ingest")
		}
		if model.GetJobVerInUse() == model.JobVersion1 {
			t.Skip("standalone TiDB uses DDL job v2")
		}
		standalone := kv.StandAloneTiDB
		fastReorg := vardef.EnableFastReorg.Swap(true)
		kv.StandAloneTiDB = true
		t.Cleanup(func() {
			kv.StandAloneTiDB = standalone
			vardef.EnableFastReorg.Store(fastReorg)
		})
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set tidb_enable_fast_table_check = on")
		t.Run("invisible unique", func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			for _, tc := range []struct {
				name       string
				columns    string
				inline     string
				addIndexes string
			}{
				{"create index", "a int not null", "", "create unique index uk on invisible_partial(a) invisible where a > 0"},
				{"alter table", "a int not null", "", "alter table invisible_partial add unique index uk(a) invisible where a > 0"},
				{"multiple indexes", "a int not null", "", "alter table invisible_partial add unique index uk(a) invisible where a > 0, add index idx(a)"},
				{"inline", "a int not null", ", unique index uk(a) invisible where a > 0", ""},
				{"nullable", "a int", "", "create unique index uk on invisible_partial(a) invisible where a > 0"},
				{"explicit primary key", "id int primary key auto_increment, a int not null", "", "create unique index uk on invisible_partial(a) invisible where a > 0"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					tk := testkit.NewTestKit(t, store)
					tk.MustExec("use test")
					tk.MustExec("create table invisible_partial (" + tc.columns + tc.inline + ")")
					t.Cleanup(func() { tk.MustExec("drop table invisible_partial") })
					tk.MustExec("insert into invisible_partial(a) values (-2), (-2), (0), (0), (1), (2)")
					if tc.addIndexes != "" {
						tk.MustExec(tc.addIndexes)
					}
					tbl, err := domain.GetDomain(tk.Session()).InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("invisible_partial"))
					require.NoError(t, err)
					idx := tbl.Meta().FindIndexByName("uk")
					require.NotNil(t, idx)
					require.True(t, idx.Invisible)
					require.Equal(t, "`a` > 0", idx.ConditionExprString)
					require.Len(t, idx.AffectColumn, 1)
					require.Equal(t, "a", idx.AffectColumn[0].Name.L)
					tk.MustExec("insert into invisible_partial(a) values (-2), (0)")
					tk.MustGetDBError("insert into invisible_partial(a) values (1)", kv.ErrKeyExists)
					tk.MustQuery("select a from invisible_partial order by a").Check(testkit.Rows("-2", "-2", "-2", "0", "0", "0", "1", "2"))
					tk.MustExec("admin check table invisible_partial")
				})
			}

			// Full unique NOT NULL indexes remain implicit primary keys.
			tk.MustExec("create table invisible_full (a int not null)")
			tk.MustGetDBError("create unique index uk on invisible_full(a) invisible", dbterror.ErrPKIndexCantBeInvisible)
			tk.MustGetDBError("alter table invisible_full add unique index uk(a) invisible", dbterror.ErrPKIndexCantBeInvisible)
			tk.MustGetDBError("alter table invisible_full add primary key(a) nonclustered invisible", dbterror.ErrPKIndexCantBeInvisible)
			tk.MustExec("drop table invisible_full")
			tk.MustExec("create table invisible_full (a int)")
			tk.MustExec("create unique index uk on invisible_full(a) invisible")
			tk.MustExec("drop table invisible_full")
		})
		tk.MustExec("create table standalone_idx (id int primary key, b int)")
		tk.MustExec("insert into standalone_idx values (1, 10), (2, 10), (3, 10), (4, 20)")
		tk.MustExec("alter table standalone_idx add column enabled int default 1")
		tk.MustExec("update standalone_idx set enabled = 0 where id = 2")
		tk.MustExec("update standalone_idx set enabled = null where id = 3")

		var reorgType model.ReorgType
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
			if job.Type == model.ActionAddIndex && job.SchemaState == model.StateWriteReorganization {
				reorgType = job.ReorgMeta.ReorgTp
			}
		})
		dml := testkit.NewTestKit(t, store)
		dml.MustExec("use test")
		const beforeMerge = "github.com/pingcap/tidb/pkg/ddl/beforeBackfillMerge"
		var ranMergeDML bool
		var mergeDMLErr error
		testfailpoint.EnableCall(t, beforeMerge, func() {
			ranMergeDML = true
			_, mergeDMLErr = dml.Exec("update standalone_idx set b = b + 20, enabled = 1 - enabled where id in (2, 4)")
		})
		tk.MustExec("create unique index idx_partial on standalone_idx(b) where enabled = 1")
		testfailpoint.Disable(t, beforeMerge)
		require.Equal(t, model.ReorgTypeTxnMerge, reorgType)
		require.True(t, ranMergeDML)
		require.NoError(t, mergeDMLErr)
		reorgType = model.ReorgTypeNone
		tk.MustExec("create index idx_normal on standalone_idx(b)")
		require.Equal(t, model.ReorgTypeTxnMerge, reorgType)
		tk.MustExec("create index idx_sparse on standalone_idx(b) where enabled = 2")
		// Index entries written are zero, but all four table rows were scanned.
		require.Equal(t, "4", tk.MustQuery("admin show ddl jobs 1").Rows()[0][7])
		var multiIndexRows int64 = -1
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterBackfillStateRunningDone", func(job *model.Job) {
			multiIndexRows = job.GetRowCount()
		})
		tk.MustExec("alter table standalone_idx add index idx_empty(b) where enabled = 2, add index idx_mixed(id)")
		testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterBackfillStateRunningDone")
		require.Equal(t, int64(4), multiIndexRows)
		tk.MustExec("admin check table standalone_idx")
		tk.MustGetDBError("insert into standalone_idx values (5, 10, 1)", kv.ErrKeyExists)
		tk.MustGetDBError("insert into standalone_idx values (5, 30, 1)", kv.ErrKeyExists)
		tk.MustExec("insert into standalone_idx values (5, 20, 1), (6, 10, 0)")

		t.Run("timestamp predicate", func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("set time_zone = '+00:00'")
			tk.MustExec("create table standalone_ts (id int primary key, k int, ts timestamp null)")
			tk.MustExec("insert into standalone_ts values (1, 10, '2025-07-28 00:00:00')")
			tk.MustExec("set time_zone = '+08:00'")
			// Backfill and DML in different time zones must not disagree on index membership.
			for _, condition := range []string{
				"ts = '2025-07-28 00:00:00'",
				"ts != '2025-07-28 00:00:00'",
				"ts > '2025-07-28 00:00:00'",
				"ts < '2025-07-28 00:00:00'",
				"ts >= '2025-07-28 00:00:00'",
				"ts <= '2025-07-28 00:00:00'",
				"'2025-07-28 00:00:00' = ts",
			} {
				tk.MustGetDBError("create unique index idx_ts on standalone_ts(k) where "+condition,
					dbterror.ErrUnsupportedAddPartialIndex)
			}
			tk.MustExec("create table standalone_ts_empty like standalone_ts")
			tk.MustGetDBError("alter table standalone_ts_empty add index idx_ts(k) where ts = '2025-07-28 00:00:00'",
				dbterror.ErrUnsupportedAddPartialIndex)

			// NULL predicates do not depend on the session time zone and remain supported.
			tk.MustExec("insert into standalone_ts values (2, 10, null)")
			tk.MustExec("create unique index idx_not_null on standalone_ts(k) where ts is not null")
			tk.MustExec("create unique index idx_null on standalone_ts(k) where ts is null")
			tk.MustExec("create index idx_ts_key on standalone_ts(ts) where k > 0")
			tk.MustExec("set time_zone = '+00:00'")
			tk.MustGetDBError("insert into standalone_ts values (3, 10, '2025-07-28 00:00:00')", kv.ErrKeyExists)
			tk.MustGetDBError("insert into standalone_ts values (3, 10, null)", kv.ErrKeyExists)
			tk.MustExec("set tidb_enable_fast_table_check = on")
			tk.MustExec("admin check table standalone_ts")
		})
	})

	checkColumnTypes := func(columnTypes []string, literals []string, shouldAllowed bool) {
		for _, columnType := range columnTypes {
			for _, literal := range literals {
				tk.MustExec("drop table if exists t;")
				sql := fmt.Sprintf("create table t (a %s, b int, key(b) where a = %s);", columnType, literal)
				if shouldAllowed {
					tk.MustExec(sql)
					tk.MustExec("drop table t;")
				} else {
					tk.MustGetDBError(sql, dbterror.ErrUnsupportedAddPartialIndex)
				}
			}
		}
	}

	// test create table type validation
	differentTypeLiterals := [][]string{
		{"1", "true", "1998"}, // int
		{"'1'"},               // string with default collate
		{"1.0"},               // float
		{"b'101010'", "0x1234567890abcdef", "0b10"}, // binary literal
		{"null"}, // null
	}
	differentColumnTypes := [][]string{
		{"int", "bigint", "tinyint", "smallint", "year"},
		{"char(25)", "varchar(123)", "text", "char(25) collate utf8mb4_general_ci", "char(25) collate utf8mb4_bin"},
		{"float", "double"},
		{"binary(25) collate binary", "varbinary(123)", "blob", "char(25) collate binary"},
		{},
	}
	for i, columnTypes := range differentColumnTypes {
		for j, literals := range differentTypeLiterals {
			checkColumnTypes(columnTypes, literals, i == j)
		}
	}

	// test comparing between time column and string constant is allowed.
	timeColumnTypes := []string{"timestamp", "datetime", "date", "time"}
	allowedLiterals := []string{"'2025-07-28 12:34:56'", "'2025-07-28'", "'12:34:56'"}
	notAllowedLiterals := []string{"1", "1.0", "true", "null"}
	checkColumnTypes(timeColumnTypes, allowedLiterals, true)
	checkColumnTypes(timeColumnTypes, notAllowedLiterals, false)

	// test comparing between enum/set column and int/string constant is allowed.
	enumSetColumnTypes := []string{"enum('a', 'b', 'c')", "set('a', 'b', 'c')"}
	allowedLiterals = []string{"1", "'1'", "'a'"}
	notAllowedLiterals = []string{"1.0", "null"}
	checkColumnTypes(enumSetColumnTypes, allowedLiterals, true)
	checkColumnTypes(enumSetColumnTypes, notAllowedLiterals, false)

	// test alter table type validation
	for i, literals := range differentTypeLiterals {
		for _, literal := range literals {
			for j, columnTypes := range differentColumnTypes {
				tk.MustExec("drop table if exists t;")
				for _, columnType := range columnTypes {
					sql := fmt.Sprintf("create table t (a %s, b int, key idx_b(b) where a = %s);", columnType, literal)
					if i == j {
						tk.MustExec(sql)
						tk.MustExec("drop table t;")
					} else {
						tk.MustGetDBError(sql, dbterror.ErrUnsupportedAddPartialIndex)
					}
				}
			}
		}
	}
}

func TestDropTableAdminCheckTableFastCheckTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")

	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (a int, b int, key(b) where a = 1);")

	dom := domain.GetDomain(tk.Session())
	require.NotNil(t, dom)
	pool := dom.SysSessionPool()

	seOn, err := pool.Get()
	require.NoError(t, err)
	seOff, err := pool.Get()
	require.NoError(t, err)

	seOffCtx := seOff.(sessionctx.Context)
	require.NoError(t, seOffCtx.GetSessionVars().SetSystemVar(vardef.TiDBFastCheckTable, vardef.Off))

	pool.Put(seOn)
	pool.Put(seOff)

	oldCheckTableBeforeDrop := config.CheckTableBeforeDrop
	config.CheckTableBeforeDrop = true
	defer func() {
		config.CheckTableBeforeDrop = oldCheckTableBeforeDrop
	}()
	tk.MustExec("drop table t;")
}

func TestMaintainAffectColumns(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")

	tk.MustExec("create table t (col2 int, key(col2) where col2 > 0);")
	// Now, the offset of col2 is 0
	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	require.Equal(t, 0, tbl.Meta().Indices[0].AffectColumn[0].Offset)

	tk.MustExec("alter table t add column col1 int first;")
	// Now, the offset of col2 should be 1
	tbl, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	require.Equal(t, 1, tbl.Meta().Indices[0].AffectColumn[0].Offset)

	tk.MustExec("alter table t add column col3 int after col1;")
	// Now, the offset of col2 should be 2
	tbl, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	require.Equal(t, 2, tbl.Meta().Indices[0].AffectColumn[0].Offset)

	tk.MustExec("alter table t drop column col1;")
	// Now, the offset of col2 should be 1
	tbl, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	require.Equal(t, 1, tbl.Meta().Indices[0].AffectColumn[0].Offset)
}

func TestModifyOrRenameColumnReferencedByPartialIndex(t *testing.T) {
	t.Run("single-session", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		t.Cleanup(func() { tk.MustExec("drop table if exists t") })
		tk.MustExec("create table t (id int primary key, a int, v int, index idx_partial(v) where a > 0)")
		tk.MustExec("insert into t values (1, 1, 10), (2, -1, 20)")

		for _, sql := range []string{
			"alter table t rename column a to b",
			"alter table t change column a b varchar(20)",
			"alter table t modify column a varchar(20)",
			"alter table t drop column a",
		} {
			tk.MustGetDBError(sql, dbterror.ErrModifyColumnReferencedByPartialCondition)
		}

		// Same-name and case-only RENAME COLUMN remain no-ops.
		tk.MustExec("alter table t rename column a to a")
		tk.MustExec("alter table t rename column a to A")

		// Renaming a non-predicate column succeeds.
		tk.MustExec("alter table t rename column v to v2")
		tk.MustQuery("show create table t").CheckContain("idx_partial")
		tk.MustExec("set tidb_enable_fast_table_check = on")
		tk.MustExec("admin check table t")

		// Constant-folded partial predicates on NOT NULL columns still keep column dependencies.
		dropFoldedTable := func() {
			_, _ = tk.Exec("alter table t_folded drop index idx_partial")
			tk.MustExec("drop table if exists t_folded")
		}
		dropFoldedTable()
		t.Cleanup(dropFoldedTable)
		for _, cond := range []string{"a is not null", "a is null"} {
			dropFoldedTable()
			tk.MustExec("create table t_folded (id int primary key, a int not null, v int, index idx_partial(v) where " + cond + ")")
			for _, sql := range []string{
				"alter table t_folded rename column a to b",
				"alter table t_folded change column a b varchar(20)",
				"alter table t_folded modify column a varchar(20)",
				"alter table t_folded drop column a",
			} {
				tk.MustGetDBError(sql, dbterror.ErrModifyColumnReferencedByPartialCondition)
			}
			tk.MustExec("alter table t_folded drop index idx_partial")
		}
	})

	t.Run("concurrent with add partial index", func(t *testing.T) {
		if *testkit.WithTiKV == "" {
			if kerneltype.IsClassic() && testargsv1.ForceV1 {
				t.Skip("standalone TiDB uses DDL job v2")
			}
			standalone := kv.StandAloneTiDB
			fastReorg := vardef.EnableFastReorg.Swap(true)
			kv.StandAloneTiDB = true
			t.Cleanup(func() {
				kv.StandAloneTiDB = standalone
				vardef.EnableFastReorg.Store(fastReorg)
			})
		}

		const defaultAddPartialSQL = "alter table t add index idx_partial(v) where a > 0"
		const defaultInsertSQL = "insert into t values (1, 1, 10, 'x'), (2, 0, 20, 'y')"
		cases := []struct {
			name           string
			createSQL      string
			insertSQL      string
			addPartialSQL  string
			secondSQL      string
			forbidSub      string
			skipAdminCheck bool
		}{
			{
				name:      "reorg change column",
				createSQL: "create table t (id int primary key, a int, v int, pad varchar(64))",
				secondSQL: "alter table t change column a b varchar(20)",
			},
			{
				name:          "folded predicate reorg change column",
				createSQL:     "create table t (id int primary key, a int not null, v int, pad varchar(64))",
				addPartialSQL: "alter table t add index idx_partial(v) where a is not null",
				secondSQL:     "alter table t change column a b varchar(20)",
				// Pre-existing planner/fast-check-table bugs panic on constant-folded
				// IS NOT NULL partial indexes on NOT NULL columns
				// (partidx.canBeImpliedFromExprs / quickPassGlobalChecksum).
				skipAdminCheck: true,
			},
			{
				name:          "index-reorg change column",
				createSQL:     "create table t (id int primary key, a char(10) collate utf8mb4_bin, v int, pad varchar(64), index idx_a(a))",
				insertSQL:     "insert into t values (1, 'x', 10, 'p'), (2, null, 20, 'q')",
				addPartialSQL: "alter table t add index idx_partial(v) where a is not null",
				secondSQL:     "alter table t change column a b varchar(20) collate utf8mb4_bin",
			},
			{
				name:      "no-reorg change column",
				createSQL: "create table t (id int primary key, a int, v int, pad varchar(64))",
				secondSQL: "alter table t change column a b bigint",
			},
			{
				name:      "no-reorg-with-check change column",
				createSQL: "create table t (id int primary key, a int, v int, pad varchar(64))",
				secondSQL: "alter table t change column a b int not null",
			},
			{
				name:      "rename column",
				createSQL: "create table t (id int primary key, a int, v int, pad varchar(64))",
				secondSQL: "alter table t rename column a to b",
			},
			{
				name:      "multi-schema change",
				createSQL: "create table t (id int primary key, a int, v int, pad varchar(64))",
				secondSQL: "alter table t add index idx_pad(pad), change column a b varchar(20)",
				forbidSub: "idx_pad",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				addPartialSQL := tc.addPartialSQL
				if addPartialSQL == "" {
					addPartialSQL = defaultAddPartialSQL
				}
				insertSQL := tc.insertSQL
				if insertSQL == "" {
					insertSQL = defaultInsertSQL
				}

				store := testkit.CreateMockStore(t)
				tk := testkit.NewTestKit(t, store)
				other := testkit.NewTestKit(t, store)
				tk.MustExec("use test")
				other.MustExec("use test")
				if tc.skipAdminCheck {
					_, _ = tk.Exec("alter table t drop index idx_partial")
				}
				tk.MustExec("drop table if exists t")
				t.Cleanup(func() {
					cleanupTK := testkit.NewTestKit(t, store)
					cleanupTK.MustExec("use test")
					if tc.skipAdminCheck {
						_, _ = cleanupTK.Exec("alter table t drop index idx_partial")
					}
					cleanupTK.MustExec("drop table if exists t")
				})
				tk.MustExec(tc.createSQL)
				tk.MustExec(insertSQL)

				submitted := make(chan struct{}, 2)
				runAddPartial, runSecond := make(chan struct{}), make(chan struct{})
				releaseAddPartial := sync.OnceFunc(func() { close(runAddPartial) })
				releaseSecond := sync.OnceFunc(func() { close(runSecond) })
				var wg sync.WaitGroup
				defer wg.Wait()
				defer releaseAddPartial()
				defer releaseSecond()

				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/waitJobSubmitted", func() {
					submitted <- struct{}{}
				})
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
					if job.Query == addPartialSQL {
						<-runAddPartial
					} else if job.Query == tc.secondSQL {
						<-runSecond
					}
				})

				waitSubmitted := func(done <-chan error) {
					t.Helper()
					select {
					case <-submitted:
					case err := <-done:
						t.Fatalf("DDL returned before submission: %v", err)
					case <-time.After(10 * time.Second):
						t.Fatal("timed out waiting for DDL submission")
					}
				}

				addDone, secondDone := make(chan error, 1), make(chan error, 1)
				wg.Add(1)
				go func() {
					defer wg.Done()
					addDone <- tk.ExecToErr(addPartialSQL)
				}()
				waitSubmitted(addDone)
				wg.Add(1)
				go func() {
					defer wg.Done()
					secondDone <- other.ExecToErr(tc.secondSQL)
				}()
				waitSubmitted(secondDone)

				releaseAddPartial()
				require.NoError(t, <-addDone)
				releaseSecond()
				err := <-secondDone
				require.True(t, dbterror.ErrModifyColumnReferencedByPartialCondition.Equal(err), "got error: %v", err)

				testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/waitJobSubmitted")
				testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")

				showRes := tk.MustQuery("show create table t")
				showRes.CheckContain("`a`")
				showRes.CheckContain("idx_partial")
				if tc.forbidSub != "" {
					require.NotContains(t, showRes.Rows()[0][1], tc.forbidSub)
				}
				tbl, err := domain.GetDomain(tk.Session()).InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
				require.NoError(t, err)
				idx := tbl.Meta().FindIndexByName("idx_partial")
				require.NotNil(t, idx)
				require.Len(t, idx.AffectColumn, 1)
				require.Equal(t, "a", idx.AffectColumn[0].Name.L)
				if !tc.skipAdminCheck {
					tk.MustQuery("select count(*) from t").Check(testkit.Rows("2"))
					tk.MustExec("set tidb_enable_fast_table_check = on")
					tk.MustExec("admin check table t")
				}
			})
		}
	})

	t.Run("unrelated column reorg with partial index", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		t.Cleanup(func() { tk.MustExec("drop table if exists t") })
		tk.MustExec("create table t (id int primary key, a int, v int, pad int, index idx_partial(v) where a > 0)")
		tk.MustExec("insert into t values (1, 1, 10, 5)")

		tk.MustExec("alter table t change column pad pad2 varchar(20)")
		tk.MustQuery("show create table t").CheckContain("idx_partial")
		tk.MustExec("set tidb_enable_fast_table_check = on")
		tk.MustExec("admin check table t")
		tk.MustQuery("select id, a, v, pad2 from t").Check(testkit.Rows("1 1 10 5"))
	})

	t.Run("legacy empty affect column", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		dropLegacyTable := func() {
			_, _ = tk.Exec("alter table t_legacy drop index p")
			tk.MustExec("drop table if exists t_legacy")
		}
		dropLegacyTable()
		t.Cleanup(dropLegacyTable)

		tk.MustExec("create table t_legacy (id int primary key, a int not null, v int, unique index p(v) where a is not null)")
		tk.MustExec("insert into t_legacy values (1, 1, 10)")

		// Simulate legacy metadata where constant folding persisted an empty AffectColumn.
		dom := domain.GetDomain(tk.Session())
		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_legacy"))
		require.NoError(t, err)
		info := tbl.Meta().Clone()
		idx := info.FindIndexByName("p")
		require.NotNil(t, idx)
		idx.AffectColumn = nil
		ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
		require.NoError(t, kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
			return meta.NewMutator(txn).UpdateTable(info.DBID, info)
		}))
		tk.MustExec("alter table t_legacy comment = 'reload'")
		tbl, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_legacy"))
		require.NoError(t, err)
		idx = tbl.Meta().FindIndexByName("p")
		require.NotNil(t, idx)
		require.Empty(t, idx.AffectColumn)
		require.NotEmpty(t, idx.ConditionExprString)

		for _, sql := range []string{
			"alter table t_legacy modify column a int null",
			"alter table t_legacy change column a b varchar(20)",
			"alter table t_legacy rename column a to b",
			"alter table t_legacy drop column a",
		} {
			tk.MustGetDBError(sql, dbterror.ErrModifyColumnReferencedByPartialCondition)
		}
	})

	t.Run("folded predicate backfill scan excludes folded column", func(t *testing.T) {
		if *testkit.WithTiKV == "" {
			if kerneltype.IsClassic() && testargsv1.ForceV1 {
				t.Skip("standalone TiDB uses DDL job v2")
			}
			standalone := kv.StandAloneTiDB
			fastReorg := vardef.EnableFastReorg.Swap(true)
			kv.StandAloneTiDB = true
			t.Cleanup(func() {
				kv.StandAloneTiDB = standalone
				vardef.EnableFastReorg.Store(fastReorg)
			})
		}

		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		dropFoldedScanTable := func() {
			_, _ = tk.Exec("alter table t_folded_scan drop index idx_folded")
			_, _ = tk.Exec("alter table t_folded_scan drop index idx_folded_false")
			tk.MustExec("drop table if exists t_folded_scan")
		}
		dropFoldedScanTable()
		t.Cleanup(dropFoldedScanTable)

		tk.MustExec("create table t_folded_scan (id int primary key, payload longblob not null, v int, b int)")
		tk.MustExec("insert into t_folded_scan values (1, 'big-payload', 10, 5)")
		tk.MustExec("alter table t_folded_scan add index idx_folded(v) where payload is not null")
		tk.MustExec("alter table t_folded_scan add index idx_folded_false(v) where payload is null")
		tk.MustExec("alter table t_folded_scan add index idx_unfolded(v) where b > 0")

		tbl, err := domain.GetDomain(tk.Session()).InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_folded_scan"))
		require.NoError(t, err)
		tblInfo := tbl.Meta()
		payloadCol := model.FindColumnInfo(tblInfo.Columns, "payload")
		require.NotNil(t, payloadCol)
		idxFolded := tblInfo.FindIndexByName("idx_folded")
		idxFoldedFalse := tblInfo.FindIndexByName("idx_folded_false")
		idxUnfolded := tblInfo.FindIndexByName("idx_unfolded")
		require.NotNil(t, idxFolded)
		require.NotNil(t, idxFoldedFalse)
		require.NotNil(t, idxUnfolded)

		require.Len(t, idxFolded.AffectColumn, 1)
		require.Equal(t, "payload", idxFolded.AffectColumn[0].Name.L)
		require.Len(t, idxFoldedFalse.AffectColumn, 1)
		require.Equal(t, "payload", idxFoldedFalse.AffectColumn[0].Name.L)
		tk.MustGetDBError("alter table t_folded_scan rename column payload to payload2", dbterror.ErrModifyColumnReferencedByPartialCondition)

		exprCtx := tk.Session().GetExprCtx()
		pushDownFlags := tk.Session().GetSessionVars().StmtCtx.PushDownFlags()
		scanColNames := func(base *copr.CopContextBase) []string {
			names := make([]string, 0, len(base.ScanColumnInfos))
			for _, col := range base.ScanColumnInfos {
				names = append(names, col.Name.L)
			}
			return names
		}

		singleCtx, err := copr.NewCopContextSingleIndex(exprCtx, pushDownFlags, tblInfo, idxFolded, "")
		require.NoError(t, err)
		require.Equal(t, []string{"id", "v"}, scanColNames(singleCtx.GetBase()))
		cond, err := singleCtx.GetCondition()
		require.NoError(t, err)
		require.NotNil(t, cond)
		require.Empty(t, expression.ExtractColumns(cond))
		val, isNull, err := cond.EvalInt(exprCtx.GetEvalCtx(), chunk.Row{})
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(1), val)

		singleFalseCtx, err := copr.NewCopContextSingleIndex(exprCtx, pushDownFlags, tblInfo, idxFoldedFalse, "")
		require.NoError(t, err)
		require.Equal(t, []string{"id", "v"}, scanColNames(singleFalseCtx.GetBase()))
		cond, err = singleFalseCtx.GetCondition()
		require.NoError(t, err)
		require.NotNil(t, cond)
		require.Empty(t, expression.ExtractColumns(cond))
		val, isNull, err = cond.EvalInt(exprCtx.GetEvalCtx(), chunk.Row{})
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(0), val)

		multiCtx, err := copr.NewCopContextMultiIndex(exprCtx, pushDownFlags, tblInfo, []*model.IndexInfo{idxFolded, idxUnfolded}, "")
		require.NoError(t, err)
		require.Equal(t, []string{"id", "v", "b"}, scanColNames(multiCtx.GetBase()))
		cond, err = multiCtx.GetCondition()
		require.NoError(t, err)
		require.NotNil(t, cond)
		for _, c := range expression.ExtractColumns(cond) {
			require.NotEqual(t, payloadCol.ID, c.ID)
		}

		multiFoldedCtx, err := copr.NewCopContextMultiIndex(exprCtx, pushDownFlags, tblInfo, []*model.IndexInfo{idxFolded, idxFoldedFalse}, "")
		require.NoError(t, err)
		require.Equal(t, []string{"id", "v"}, scanColNames(multiFoldedCtx.GetBase()))
		cond, err = multiFoldedCtx.GetCondition()
		require.NoError(t, err)
		require.NotNil(t, cond)
		require.Empty(t, expression.ExtractColumns(cond))
		val, isNull, err = cond.EvalInt(exprCtx.GetEvalCtx(), chunk.Row{})
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, int64(1), val)
	})
}

func TestJobVersionAndGlobalIndexV1SupportForNextGen(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("nextgen only")
	}
	integration.BeforeTestExternal(t)

	// This test temporarily sets `global config.Store=TiKV` to initialize DDL in a
	// next-gen-like mode. It must not leak ingest global env state to other UTs
	// in the same test binary (for example, tests that run with the default
	// unistore config).
	origLitInitialized := ingest.LitInitialized
	origLitMemRoot := ingest.LitMemRoot
	origLitDiskRoot := ingest.LitDiskRoot
	t.Cleanup(func() {
		ingest.LitInitialized = origLitInitialized
		ingest.LitMemRoot = origLitMemRoot
		ingest.LitDiskRoot = origLitDiskRoot
	})

	originJobVer := model.GetJobVerInUse()
	originGlobalIdxV1 := model.GetGlobalIndexV1Supported()
	t.Cleanup(func() {
		model.SetJobVerInUse(originJobVer)
		model.SetGlobalIndexV1Supported(originGlobalIdxV1)
	})
	require.Equal(t, model.JobVersion2, model.GetJobVerInUse())
	require.True(t, model.GetGlobalIndexV1Supported())

	serverInfos := map[string]*serverinfo.ServerInfo{
		"node0": {
			StaticInfo: serverinfo.StaticInfo{
				VersionInfo: serverinfo.VersionInfo{Version: "8.0.11-TiDB-CLOUD.202510.1"},
			},
		},
	}
	bytes, err := json.Marshal(serverInfos)
	require.NoError(t, err)
	testfailpoint.Enable(t,
		"github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo",
		fmt.Sprintf("return(`%s`)", string(bytes)),
	)

	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer cluster.Terminate(t)

	store, dom := testkit.CreateMockStoreAndDomainWithSchemaLease(t, testLease)
	mockStore := &mockEtcdBackend{
		Storage: store,
		pdAddrs: []string{cluster.Members[0].GRPCURL()},
	}
	storeTypeBak := config.GetGlobalConfig().Store
	config.GetGlobalConfig().Store = config.StoreTypeTiKV
	t.Cleanup(func() {
		config.GetGlobalConfig().Store = storeTypeBak
		ddl.CloseOwnerManager(mockStore)
	})
	require.NoError(t, ddl.StartOwnerManager(context.Background(), mockStore))

	newDDL, _ := ddl.NewDDL(context.Background(),
		ddl.WithStore(mockStore),
		ddl.WithInfoCache(dom.InfoCache()),
		ddl.WithLease(testLease),
		ddl.WithSchemaLoader(dom),
		ddl.WithEtcdClient(cluster.RandClient()),
	)
	err = newDDL.Start(ddl.Normal, pools.NewResourcePool(func() (pools.Resource, error) {
		session := testkit.NewTestKit(t, mockStore).Session()
		session.GetSessionVars().CommonGlobalLoaded = true
		return session, nil
	}, 1, 1, time.Second))
	require.NoError(t, err)
	require.NoError(t, newDDL.Stop())

	// The only meaningful assert in this test. It makes sure that the JobVersion is 2
	// and the global index v1 is always supported for next-gen cluster.
	require.Equal(t, model.JobVersion2, model.GetJobVerInUse())
	require.True(t, model.GetGlobalIndexV1Supported())
}
