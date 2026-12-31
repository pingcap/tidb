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

package admintest

import (
	"context"
	"fmt"
	"math/rand"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/domain"
	mysql "github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	ast "github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/server"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/testkit/testutil"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/logutil/consistency"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/redact"
	"github.com/pingcap/tipb/go-tipb"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/testutils"
	"go.uber.org/zap"
)

func TestAdminRecoverIndex(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists admin_test")
	tk.MustExec("create table admin_test (c1 int, c2 int, c3 int default 1, index (c1), unique key(c2))")
	tk.MustExec("insert admin_test (c1, c2) values (1, 1), (2, 2), (NULL, NULL)")

	r := tk.MustQuery("admin recover index admin_test c1")
	r.Check(testkit.Rows("0 3"))

	r = tk.MustQuery("admin recover index admin_test c2")
	r.Check(testkit.Rows("0 3"))

	tk.MustExec("admin check index admin_test c1")
	tk.MustExec("admin check index admin_test c2")

	tk.MustExec("drop table if exists admin_test")
	tk.MustExec("create table admin_test (c1 int, c2 int, c3 int default 1, primary key(c1), unique key(c2))")
	tk.MustExec("insert admin_test (c1, c2) values (1, 1), (2, 2), (3, 3), (10, 10), (20, 20)")
	// pk is handle, no additional unique index, no way to recover
	err := tk.ExecToErr("admin recover index admin_test c1")
	// err:index is not found
	require.Error(t, err)

	r = tk.MustQuery("admin recover index admin_test c2")
	r.Check(testkit.Rows("0 5"))
	tk.MustExec("admin check index admin_test c2")

	// Make some corrupted index.
	sctx := mock.NewContext()
	sctx.Store = store
	ctx := sctx.GetTableCtx()
	is := domain.InfoSchema()
	dbName := ast.NewCIStr("test")
	tblName := ast.NewCIStr("admin_test")
	tbl, err := is.TableByName(context.Background(), dbName, tblName)
	require.NoError(t, err)

	tblInfo := tbl.Meta()
	idxInfo := tblInfo.FindIndexByName("c2")
	indexOpr, err := tables.NewIndex(tblInfo.ID, tblInfo, idxInfo)
	require.NoError(t, err)
	require.NoError(t, err)
	txn, err := store.Begin()
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums(1), kv.IntHandle(1))
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err))
	err = tk.ExecToErr("admin check index admin_test c2")
	require.Error(t, err)

	r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c2)")
	r.Check(testkit.Rows("4"))

	r = tk.MustQuery("admin recover index admin_test c2")
	r.Check(testkit.Rows("1 5"))

	r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c2)")
	r.Check(testkit.Rows("5"))
	tk.MustExec("admin check index admin_test c2")
	tk.MustExec("admin check table admin_test")

	txn, err = store.Begin()
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums(10), kv.IntHandle(10))
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)

	err = tk.ExecToErr("admin check index admin_test c2")
	require.Error(t, err)
	r = tk.MustQuery("admin recover index admin_test c2")
	r.Check(testkit.Rows("1 5"))
	tk.MustExec("admin check index admin_test c2")
	tk.MustExec("admin check table admin_test")

	txn, err = store.Begin()
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums(1), kv.IntHandle(1))
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums(2), kv.IntHandle(2))
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums(3), kv.IntHandle(3))
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums(10), kv.IntHandle(10))
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums(20), kv.IntHandle(20))
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)

	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	err = tk.ExecToErr("admin check index admin_test c2")
	require.Error(t, err)

	r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c2)")
	r.Check(testkit.Rows("0"))

	r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX()")
	r.Check(testkit.Rows("5"))

	r = tk.MustQuery("admin recover index admin_test c2")
	r.Check(testkit.Rows("5 5"))

	r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c2)")
	r.Check(testkit.Rows("5"))

	tk.MustExec("admin check index admin_test c2")
	tk.MustExec("admin check table admin_test")

	tk.MustExec("drop table if exists admin_test")
	tk.MustExec("create table admin_test (c1 int, c2 int, c3 int default 1, primary key(c1), unique key i1((c2+1)))")
	tk.MustExec("insert admin_test (c1, c2) values (1, 1), (2, 2), (3, 3), (10, 10), (20, 20)")
	r = tk.MustQuery("admin recover index admin_test i1")
	r.Check(testkit.Rows("0 5"))
	tk.MustExec("admin check table admin_test")
	sctx = mock.NewContext()
	sctx.Store = store
	ctx = sctx.GetTableCtx()
	is = domain.InfoSchema()
	dbName = ast.NewCIStr("test")
	tblName = ast.NewCIStr("admin_test")
	tbl, err = is.TableByName(context.Background(), dbName, tblName)
	require.NoError(t, err)

	tblInfo = tbl.Meta()
	idxInfo = tblInfo.FindIndexByName("i1")
	indexOpr, err = tables.NewIndex(tblInfo.ID, tblInfo, idxInfo)
	require.NoError(t, err)
	txn, err = store.Begin()
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums(2), kv.IntHandle(1))
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(i1)")
	r.Check(testkit.Rows("4"))
	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	r = tk.MustQuery("admin recover index admin_test i1")
	r.Check(testkit.Rows("1 5"))
	tk.MustExec("admin check table admin_test")

	tk.MustExec("drop table if exists admin_test")
	tk.MustExec("create table admin_test (c1 int, c2 int, c3 int default 1, primary key(c1), unique key i1(c1, c2));")
	tk.MustExec("insert admin_test (c1, c2) values (1, 1), (2, 2), (3, 3), (10, 10), (20, 20);")
	tk.MustExec("admin recover index admin_test i1;")
}

func TestAdminRecoverMVIndex(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	// Test slow admin check path explicitly; fast MV-index check is covered by
	// TestFastAdminCheckTableWithMultiValuedIndex.
	tk.MustExec("set tidb_enable_fast_table_check = off")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(pk int primary key, a json, index idx((cast(a as signed array))))")
	tk.MustExec("insert into t values (0, '[0,1,2]')")
	tk.MustExec("insert into t values (1, '[1,2,3]')")
	tk.MustExec("insert into t values (2, '[2,3,4]')")
	tk.MustExec("insert into t values (3, '[3,4,5]')")
	tk.MustExec("insert into t values (4, '[4,5,6]')")
	tk.MustExec("admin check table t")

	sctx := mock.NewContext()
	sctx.Store = store
	ctx := sctx.GetTableCtx()
	is := domain.InfoSchema()
	dbName := ast.NewCIStr("test")
	tblName := ast.NewCIStr("t")
	tbl, err := is.TableByName(context.Background(), dbName, tblName)
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	idxInfo := tblInfo.Indices[0]
	tk.Session().GetSessionVars().IndexLookupSize = 3
	tk.Session().GetSessionVars().MaxChunkSize = 3

	cpIdx := idxInfo.Clone()
	cpIdx.MVIndex = false
	indexOpr, err := tables.NewIndex(tblInfo.ID, tblInfo, cpIdx)
	require.NoError(t, err)
	require.NoError(t, err)

	txn, err := store.Begin()
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums(2), kv.IntHandle(1))
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	err = tk.ExecToErr("admin check table t")
	require.Error(t, err)
	r := tk.MustQuery("admin recover index t idx")
	r.Check(testkit.Rows("1 5"))
	tk.MustExec("admin check table t")
}

func TestAdminCleanupMVIndex(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	// Test slow admin check path explicitly; fast MV-index check is covered by
	// TestFastAdminCheckTableWithMultiValuedIndex.
	tk.MustExec("set tidb_enable_fast_table_check = off")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(pk int primary key, a json, index idx((cast(a as signed array))))")
	tk.MustExec("insert into t values (0, '[0,1,2]')")
	tk.MustExec("insert into t values (1, '[1,2,3]')")
	tk.MustExec("insert into t values (2, '[2,3,4]')")
	tk.MustExec("insert into t values (3, '[3,4,5]')")
	tk.MustExec("insert into t values (4, '[4,5,6]')")
	tk.MustExec("admin check table t")

	// Make some corrupted index. Build the index information.
	sctx := mock.NewContext()
	sctx.Store = store
	ctx := sctx.GetTableCtx()
	is := domain.InfoSchema()
	dbName := ast.NewCIStr("test")
	tblName := ast.NewCIStr("t")
	tbl, err := is.TableByName(context.Background(), dbName, tblName)
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	idxInfo := tblInfo.Indices[0]
	tk.Session().GetSessionVars().IndexLookupSize = 3
	tk.Session().GetSessionVars().MaxChunkSize = 3

	cpIdx := idxInfo.Clone()
	cpIdx.MVIndex = false
	indexOpr, err := tables.NewIndex(tblInfo.ID, tblInfo, cpIdx)
	require.NoError(t, err)
	txn, err := store.Begin()
	require.NoError(t, err)
	_, err = indexOpr.Create(ctx, txn, types.MakeDatums(9), kv.IntHandle(9), nil)
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	err = tk.ExecToErr("admin check table t")
	require.Error(t, err)

	r := tk.MustQuery("admin cleanup index t idx")
	r.Check(testkit.Rows("1"))
	tk.MustExec("admin check table t")
}

func TestClusteredIndexAdminRecoverIndex(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("drop database if exists test_cluster_index_admin_recover;")
	tk.MustExec("create database test_cluster_index_admin_recover;")
	tk.MustExec("use test_cluster_index_admin_recover;")
	tk.Session().GetSessionVars().EnableClusteredIndex = vardef.ClusteredIndexDefModeOn
	dbName := ast.NewCIStr("test_cluster_index_admin_recover")
	tblName := ast.NewCIStr("t")

	// Test no corruption case.
	tk.MustExec("create table t (a varchar(255), b int, c char(10), primary key(a, c), index idx(b), index idx1(c));")
	tk.MustExec("insert into t values ('1', 2, '3'), ('1', 2, '4'), ('1', 2, '5');")
	tk.MustQuery("admin recover index t `primary`;").Check(testkit.Rows("0 0"))
	tk.MustQuery("admin recover index t `idx`;").Check(testkit.Rows("0 3"))
	tk.MustExec("admin check table t;")

	sctx := mock.NewContext()
	sctx.Store = store
	ctx := sctx.GetTableCtx()
	is := domain.InfoSchema()
	tbl, err := is.TableByName(context.Background(), dbName, tblName)
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	idxInfo := tblInfo.FindIndexByName("idx")
	indexOpr, err := tables.NewIndex(tblInfo.ID, tblInfo, idxInfo)
	require.NoError(t, err)

	// Some index entries are missed.
	// Recover an index don't covered by clustered index.
	txn, err := store.Begin()
	require.NoError(t, err)
	cHandle := testutil.MustNewCommonHandle(t, "1", "3")
	err = indexOpr.Delete(ctx, txn, types.MakeDatums(2), cHandle)
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	tk.MustGetErrCode("admin check table t", mysql.ErrDataInconsistent)
	tk.MustGetErrCode("admin check index t idx", mysql.ErrDataInconsistent)

	tk.MustQuery("SELECT COUNT(*) FROM t USE INDEX(idx)").Check(testkit.Rows("2"))
	tk.MustQuery("admin recover index t idx").Check(testkit.Rows("1 3"))
	tk.MustQuery("SELECT COUNT(*) FROM t USE INDEX(idx)").Check(testkit.Rows("3"))
	tk.MustExec("admin check table t;")

	// Recover an index covered by clustered index.
	idx1Info := tblInfo.FindIndexByName("idx1")
	indexOpr1, err := tables.NewIndex(tblInfo.ID, tblInfo, idx1Info)
	require.NoError(t, err)
	txn, err = store.Begin()
	require.NoError(t, err)
	err = indexOpr1.Delete(ctx, txn, types.MakeDatums("3"), cHandle)
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	tk.MustGetErrCode("admin check table t", mysql.ErrDataInconsistent)
	tk.MustGetErrCode("admin check index t idx1", mysql.ErrDataInconsistent)

	tk.MustQuery("SELECT COUNT(*) FROM t USE INDEX(idx1)").Check(testkit.Rows("2"))
	tk.MustQuery("admin recover index t idx1").Check(testkit.Rows("1 3"))
	tk.MustQuery("SELECT COUNT(*) FROM t USE INDEX(idx1)").Check(testkit.Rows("3"))
	tk.MustExec("admin check table t;")
}

func TestAdminRecoverPartitionTableIndex(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	getTable := func() table.Table {
		ctx := mock.NewContext()
		ctx.Store = store
		is := domain.InfoSchema()
		dbName := ast.NewCIStr("test")
		tblName := ast.NewCIStr("admin_test")
		tbl, err := is.TableByName(context.Background(), dbName, tblName)
		require.NoError(t, err)
		return tbl
	}

	checkFunc := func(tbl table.Table, pid int64, idxValue int) {
		idxInfo := tbl.Meta().FindIndexByName("c2")
		indexOpr, err := tables.NewIndex(pid, tbl.Meta(), idxInfo)
		require.NoError(t, err)
		ctx := mock.NewContext()
		txn, err := store.Begin()
		require.NoError(t, err)
		err = indexOpr.Delete(ctx.GetTableCtx(), txn, types.MakeDatums(idxValue), kv.IntHandle(idxValue))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		err = tk.ExecToErr("admin check table admin_test")
		require.Error(t, err)
		require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err))

		r := tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c2)")
		r.Check(testkit.Rows("2"))

		r = tk.MustQuery("admin recover index admin_test c2")
		r.Check(testkit.Rows("1 3"))

		r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c2)")
		r.Check(testkit.Rows("3"))
		tk.MustExec("admin check table admin_test")
	}

	// Test for hash partition table.
	tk.MustExec("drop table if exists admin_test")
	tk.MustExec("create table admin_test (c1 int, c2 int, c3 int default 1, primary key (c1), index (c2)) partition by hash(c1) partitions 3;")
	tk.MustExec("insert admin_test (c1, c2) values (0, 0), (1, 1), (2, 2)")
	r := tk.MustQuery("admin recover index admin_test c2")
	r.Check(testkit.Rows("0 3"))
	tbl := getTable()
	pi := tbl.Meta().GetPartitionInfo()
	require.NotNil(t, pi)
	for i, p := range pi.Definitions {
		checkFunc(tbl, p.ID, i)
	}

	// Test for range partition table.
	tk.MustExec("drop table if exists admin_test")
	tk.MustExec(`create table admin_test (c1 int, c2 int, c3 int default 1, primary key (c1), index (c2)) PARTITION BY RANGE ( c1 ) (
		PARTITION p0 VALUES LESS THAN (5),
		PARTITION p1 VALUES LESS THAN (10),
		PARTITION p2 VALUES LESS THAN (MAXVALUE))`)
	tk.MustExec("insert admin_test (c1, c2) values (0, 0), (6, 6), (12, 12)")
	r = tk.MustQuery("admin recover index admin_test c2")
	r.Check(testkit.Rows("0 3"))
	tbl = getTable()
	pi = tbl.Meta().GetPartitionInfo()
	require.NotNil(t, pi)
	for i, p := range pi.Definitions {
		checkFunc(tbl, p.ID, i*6)
	}
}

func TestAdminRecoverIndex1(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	sctx := mock.NewContext()
	sctx.Store = store
	ctx := sctx.GetTableCtx()
	dbName := ast.NewCIStr("test")
	tblName := ast.NewCIStr("admin_test")
	tk.MustExec("use test")
	tk.MustExec("drop table if exists admin_test")
	tk.Session().GetSessionVars().EnableClusteredIndex = vardef.ClusteredIndexDefModeIntOnly
	tk.MustExec("create table admin_test (c1 varchar(255), c2 int, c3 int default 1, primary key(c1), unique key(c2))")
	tk.MustExec("insert admin_test (c1, c2) values ('1', 1), ('2', 2), ('3', 3), ('10', 10), ('20', 20)")

	r := tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(`primary`)")
	r.Check(testkit.Rows("5"))

	is := domain.InfoSchema()
	tbl, err := is.TableByName(context.Background(), dbName, tblName)
	require.NoError(t, err)

	tblInfo := tbl.Meta()
	idxInfo := tblInfo.FindIndexByName("primary")
	require.NotNil(t, idxInfo)
	indexOpr, err := tables.NewIndex(tblInfo.ID, tblInfo, idxInfo)
	require.NoError(t, err)

	txn, err := store.Begin()
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums("1"), kv.IntHandle(1))
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums("2"), kv.IntHandle(2))
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums("3"), kv.IntHandle(3))
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums("10"), kv.IntHandle(4))
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)

	r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(`primary`)")
	r.Check(testkit.Rows("1"))

	r = tk.MustQuery("admin recover index admin_test `primary`")
	r.Check(testkit.Rows("4 5"))

	r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(`primary`)")
	r.Check(testkit.Rows("5"))

	tk.MustExec("admin check table admin_test")
	tk.MustExec("admin check index admin_test c2")
	tk.MustExec("admin check index admin_test `primary`")
}

func TestAdminCleanupIndex(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists admin_test")
	tk.MustExec("create table admin_test (c1 int, c2 int, c3 int default 1, primary key (c1), unique key(c2), key (c3))")
	tk.MustExec("insert admin_test (c1, c2) values (1, 2), (3, 4), (-5, NULL)")
	tk.MustExec("insert admin_test (c1, c3) values (7, 100), (9, 100), (11, NULL)")

	// pk is handle, no need to cleanup
	err := tk.ExecToErr("admin cleanup index admin_test `primary`")
	require.Error(t, err)
	r := tk.MustQuery("admin cleanup index admin_test c2")
	r.Check(testkit.Rows("0"))
	r = tk.MustQuery("admin cleanup index admin_test c3")
	r.Check(testkit.Rows("0"))

	// Make some dangling index.
	sctx := mock.NewContext()
	sctx.Store = store
	ctx := sctx.GetTableCtx()
	is := domain.InfoSchema()
	dbName := ast.NewCIStr("test")
	tblName := ast.NewCIStr("admin_test")
	tbl, err := is.TableByName(context.Background(), dbName, tblName)
	require.NoError(t, err)

	tblInfo := tbl.Meta()
	idxInfo2 := tblInfo.FindIndexByName("c2")
	indexOpr2, err := tables.NewIndex(tblInfo.ID, tblInfo, idxInfo2)
	require.NoError(t, err)
	idxInfo3 := tblInfo.FindIndexByName("c3")
	indexOpr3, err := tables.NewIndex(tblInfo.ID, tblInfo, idxInfo3)
	require.NoError(t, err)

	txn, err := store.Begin()
	require.NoError(t, err)
	_, err = indexOpr2.Create(ctx, txn, types.MakeDatums(1), kv.IntHandle(-100), nil)
	require.NoError(t, err)
	_, err = indexOpr2.Create(ctx, txn, types.MakeDatums(6), kv.IntHandle(100), nil)
	require.NoError(t, err)
	_, err = indexOpr2.Create(ctx, txn, types.MakeDatums(8), kv.IntHandle(100), nil)
	require.NoError(t, err)
	_, err = indexOpr2.Create(ctx, txn, types.MakeDatums(nil), kv.IntHandle(101), nil)
	require.NoError(t, err)
	_, err = indexOpr2.Create(ctx, txn, types.MakeDatums(nil), kv.IntHandle(102), nil)
	require.NoError(t, err)
	_, err = indexOpr3.Create(ctx, txn, types.MakeDatums(6), kv.IntHandle(200), nil)
	require.NoError(t, err)
	_, err = indexOpr3.Create(ctx, txn, types.MakeDatums(6), kv.IntHandle(-200), nil)
	require.NoError(t, err)
	_, err = indexOpr3.Create(ctx, txn, types.MakeDatums(8), kv.IntHandle(-200), nil)
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)

	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	err = tk.ExecToErr("admin check index admin_test c2")
	require.Error(t, err)
	r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c2)")
	r.Check(testkit.Rows("11"))
	r = tk.MustQuery("admin cleanup index admin_test c2")
	r.Check(testkit.Rows("5"))
	r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c2)")
	r.Check(testkit.Rows("6"))
	tk.MustExec("admin check index admin_test c2")

	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	err = tk.ExecToErr("admin check index admin_test c3")
	require.Error(t, err)
	r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c3)")
	r.Check(testkit.Rows("9"))
	r = tk.MustQuery("admin cleanup index admin_test c3")
	r.Check(testkit.Rows("3"))
	r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c3)")
	r.Check(testkit.Rows("6"))
	tk.MustExec("admin check index admin_test c3")

	tk.MustExec("admin check table admin_test")
}

func TestAdminCleanupIndexForPartitionTable(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	getTable := func() table.Table {
		ctx := mock.NewContext()
		ctx.Store = store
		is := domain.InfoSchema()
		dbName := ast.NewCIStr("test")
		tblName := ast.NewCIStr("admin_test")
		tbl, err := is.TableByName(context.Background(), dbName, tblName)
		require.NoError(t, err)
		return tbl
	}

	checkFunc := func(tbl table.Table, pid int64, idxValue, handle int) {
		idxInfo2 := tbl.Meta().FindIndexByName("c2")
		indexOpr2, err := tables.NewIndex(pid, tbl.Meta(), idxInfo2)
		require.NoError(t, err)
		idxInfo3 := tbl.Meta().FindIndexByName("c3")
		indexOpr3, err := tables.NewIndex(pid, tbl.Meta(), idxInfo3)
		require.NoError(t, err)

		txn, err := store.Begin()
		sctx := mock.NewContext()
		require.NoError(t, err)
		ctx := sctx.GetTableCtx()
		_, err = indexOpr2.Create(ctx, txn, types.MakeDatums(idxValue), kv.IntHandle(handle), nil)
		require.NoError(t, err)
		_, err = indexOpr3.Create(ctx, txn, types.MakeDatums(idxValue), kv.IntHandle(handle), nil)
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)

		err = tk.ExecToErr("admin check table admin_test")
		require.Error(t, err)

		r := tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c2)")
		r.Check(testkit.Rows("4"))
		r = tk.MustQuery("admin cleanup index admin_test c2")
		r.Check(testkit.Rows("1"))
		r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c2)")
		r.Check(testkit.Rows("3"))

		r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c3)")
		r.Check(testkit.Rows("4"))
		r = tk.MustQuery("admin cleanup index admin_test c3")
		r.Check(testkit.Rows("1"))
		r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c3)")
		r.Check(testkit.Rows("3"))
		tk.MustExec("admin check table admin_test")
	}

	// Test for hash partition table.
	tk.MustExec("drop table if exists admin_test")
	tk.MustExec("create table admin_test (c1 int, c2 int, c3 int default 1, primary key (c2), unique index c2(c2), index c3(c3)) partition by hash(c2) partitions 3;")
	tk.MustExec("insert admin_test (c2, c3) values (0, 0), (1, 1), (2, 2)")
	r := tk.MustQuery("admin cleanup index admin_test c2")
	r.Check(testkit.Rows("0"))
	tbl := getTable()
	pi := tbl.Meta().GetPartitionInfo()
	require.NotNil(t, pi)
	for i, p := range pi.Definitions {
		checkFunc(tbl, p.ID, i+6, i+6)
	}

	// Test for range partition table.
	tk.MustExec("drop table if exists admin_test")
	tk.MustExec(`create table admin_test (c1 int, c2 int, c3 int default 1, primary key (c2), unique index c2 (c2), index c3(c3)) PARTITION BY RANGE ( c2 ) (
		PARTITION p0 VALUES LESS THAN (5),
		PARTITION p1 VALUES LESS THAN (10),
		PARTITION p2 VALUES LESS THAN (MAXVALUE))`)
	tk.MustExec("insert admin_test (c1, c2) values (0, 0), (6, 6), (12, 12)")
	r = tk.MustQuery("admin cleanup index admin_test c2")
	r.Check(testkit.Rows("0"))
	tbl = getTable()
	pi = tbl.Meta().GetPartitionInfo()
	require.NotNil(t, pi)
	for i, p := range pi.Definitions {
		checkFunc(tbl, p.ID, i*6+1, i*6+1)
	}
}

func TestAdminCleanupIndexPKNotHandle(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists admin_test")
	tk.Session().GetSessionVars().EnableClusteredIndex = vardef.ClusteredIndexDefModeIntOnly
	tk.MustExec("create table admin_test (c1 int, c2 int, c3 int, primary key (c1, c2))")
	tk.MustExec("insert admin_test (c1, c2) values (1, 2), (3, 4), (-5, 5)")

	r := tk.MustQuery("admin cleanup index admin_test `primary`")
	r.Check(testkit.Rows("0"))

	// Make some dangling index.
	sctx := mock.NewContext()
	sctx.Store = store
	ctx := sctx.GetTableCtx()
	is := domain.InfoSchema()
	dbName := ast.NewCIStr("test")
	tblName := ast.NewCIStr("admin_test")
	tbl, err := is.TableByName(context.Background(), dbName, tblName)
	require.NoError(t, err)

	tblInfo := tbl.Meta()
	idxInfo := tblInfo.FindIndexByName("primary")
	indexOpr, err := tables.NewIndex(tblInfo.ID, tblInfo, idxInfo)
	require.NoError(t, err)

	txn, err := store.Begin()
	require.NoError(t, err)
	_, err = indexOpr.Create(ctx, txn, types.MakeDatums(7, 10), kv.IntHandle(-100), nil)
	require.NoError(t, err)
	_, err = indexOpr.Create(ctx, txn, types.MakeDatums(4, 6), kv.IntHandle(100), nil)
	require.NoError(t, err)
	_, err = indexOpr.Create(ctx, txn, types.MakeDatums(-7, 4), kv.IntHandle(101), nil)
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)

	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	err = tk.ExecToErr("admin check index admin_test `primary`")
	require.Error(t, err)
	r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(`primary`)")
	r.Check(testkit.Rows("6"))
	r = tk.MustQuery("admin cleanup index admin_test `primary`")
	r.Check(testkit.Rows("3"))
	r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(`primary`)")
	r.Check(testkit.Rows("3"))
	tk.MustExec("admin check index admin_test `primary`")
	tk.MustExec("admin check table admin_test")
}

func TestAdminCleanupIndexMore(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists admin_test")
	tk.MustExec("create table admin_test (c1 int, c2 int, unique key (c1, c2), key (c2))")
	tk.MustExec("insert admin_test values (1, 2), (3, 4), (5, 6)")

	tk.MustExec("admin cleanup index admin_test c1")
	tk.MustExec("admin cleanup index admin_test c2")

	// Make some dangling index.
	sctx := mock.NewContext()
	sctx.Store = store
	ctx := sctx.GetTableCtx()
	is := domain.InfoSchema()
	dbName := ast.NewCIStr("test")
	tblName := ast.NewCIStr("admin_test")
	tbl, err := is.TableByName(context.Background(), dbName, tblName)
	require.NoError(t, err)

	tblInfo := tbl.Meta()
	idxInfo1 := tblInfo.FindIndexByName("c1")
	indexOpr1, err := tables.NewIndex(tblInfo.ID, tblInfo, idxInfo1)
	require.NoError(t, err)
	idxInfo2 := tblInfo.FindIndexByName("c2")
	indexOpr2, err := tables.NewIndex(tblInfo.ID, tblInfo, idxInfo2)
	require.NoError(t, err)

	txn, err := store.Begin()
	require.NoError(t, err)
	for i := range 2000 {
		c1 := int64(2*i + 7)
		c2 := int64(2*i + 8)
		_, err = indexOpr1.Create(ctx, txn, types.MakeDatums(c1, c2), kv.IntHandle(c1), nil)
		require.NoErrorf(t, err, errors.ErrorStack(err))
		_, err = indexOpr2.Create(ctx, txn, types.MakeDatums(c2), kv.IntHandle(c1), nil)
		require.NoError(t, err)
	}
	err = txn.Commit(context.Background())
	require.NoError(t, err)

	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	err = tk.ExecToErr("admin check index admin_test c1")
	require.Error(t, err)
	err = tk.ExecToErr("admin check index admin_test c2")
	require.Error(t, err)
	r := tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX()")
	r.Check(testkit.Rows("3"))
	r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c1)")
	r.Check(testkit.Rows("2003"))
	r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c2)")
	r.Check(testkit.Rows("2003"))
	r = tk.MustQuery("admin cleanup index admin_test c1")
	r.Check(testkit.Rows("2000"))
	r = tk.MustQuery("admin cleanup index admin_test c2")
	r.Check(testkit.Rows("2000"))
	r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c1)")
	r.Check(testkit.Rows("3"))
	r = tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c2)")
	r.Check(testkit.Rows("3"))
	tk.MustExec("admin check index admin_test c1")
	tk.MustExec("admin check index admin_test c2")
	tk.MustExec("admin check table admin_test")
}

func TestClusteredAdminCleanupIndex(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists admin_test")
	tk.Session().GetSessionVars().EnableClusteredIndex = vardef.ClusteredIndexDefModeOn
	tk.MustExec("create table admin_test (c1 varchar(255), c2 int, c3 char(10) default 'c3', primary key (c1, c3), unique key(c2), key (c3))")
	tk.MustExec("insert admin_test (c1, c2) values ('c1_1', 2), ('c1_2', 4), ('c1_3', NULL)")
	tk.MustExec("insert admin_test (c1, c3) values ('c1_4', 'c3_4'), ('c1_5', 'c3_5'), ('c1_6', default)")

	// Normally, there is no dangling index.
	tk.MustQuery("admin cleanup index admin_test `primary`").Check(testkit.Rows("0"))
	tk.MustQuery("admin cleanup index admin_test `c2`").Check(testkit.Rows("0"))
	tk.MustQuery("admin cleanup index admin_test `c3`").Check(testkit.Rows("0"))

	// Make some dangling index.
	sctx := mock.NewContext()
	sctx.Store = store
	ctx := sctx.GetTableCtx()
	tbl, err := domain.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("admin_test"))
	require.NoError(t, err)
	// cleanup clustered primary key takes no effect.

	tblInfo := tbl.Meta()
	idxInfo2 := tblInfo.FindIndexByName("c2")
	indexOpr2, err := tables.NewIndex(tblInfo.ID, tblInfo, idxInfo2)
	require.NoError(t, err)
	idxInfo3 := tblInfo.FindIndexByName("c3")
	indexOpr3, err := tables.NewIndex(tblInfo.ID, tblInfo, idxInfo3)
	require.NoError(t, err)

	c2DanglingIdx := []struct {
		handle kv.Handle
		idxVal []types.Datum
	}{
		{testutil.MustNewCommonHandle(t, "c1_10", "c3_10"), types.MakeDatums(10)},
		{testutil.MustNewCommonHandle(t, "c1_10", "c3_11"), types.MakeDatums(11)},
		{testutil.MustNewCommonHandle(t, "c1_12", "c3_12"), types.MakeDatums(12)},
	}
	c3DanglingIdx := []struct {
		handle kv.Handle
		idxVal []types.Datum
	}{
		{testutil.MustNewCommonHandle(t, "c1_13", "c3_13"), types.MakeDatums("c3_13")},
		{testutil.MustNewCommonHandle(t, "c1_14", "c3_14"), types.MakeDatums("c3_14")},
		{testutil.MustNewCommonHandle(t, "c1_15", "c3_15"), types.MakeDatums("c3_15")},
	}
	txn, err := store.Begin()
	require.NoError(t, err)
	for _, di := range c2DanglingIdx {
		_, err := indexOpr2.Create(ctx, txn, di.idxVal, di.handle, nil)
		require.NoError(t, err)
	}
	for _, di := range c3DanglingIdx {
		_, err := indexOpr3.Create(ctx, txn, di.idxVal, di.handle, nil)
		require.NoError(t, err)
	}
	err = txn.Commit(context.Background())
	require.NoError(t, err)

	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	err = tk.ExecToErr("admin check index admin_test c2")
	require.Error(t, err)
	tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c2)").Check(testkit.Rows("9"))
	tk.MustQuery("admin cleanup index admin_test c2").Check(testkit.Rows("3"))
	tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c2)").Check(testkit.Rows("6"))
	tk.MustExec("admin check index admin_test c2")

	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	err = tk.ExecToErr("admin check index admin_test c3")
	require.Error(t, err)
	tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c3)").Check(testkit.Rows("9"))
	tk.MustQuery("admin cleanup index admin_test c3").Check(testkit.Rows("3"))
	tk.MustQuery("SELECT COUNT(*) FROM admin_test USE INDEX(c3)").Check(testkit.Rows("6"))
	tk.MustExec("admin check index admin_test c3")
	tk.MustExec("admin check table admin_test")
}

func TestAdminCheckTableWithMultiValuedIndex(t *testing.T) {
	var cluster testutils.Cluster
	store, domain := testkit.CreateMockStoreAndDomain(t, mockstore.WithClusterInspector(func(c testutils.Cluster) {
		mockstore.BootstrapWithSingleStore(c)
		cluster = c
	}))

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	// Test slow admin check path explicitly; fast MV-index check is covered by
	// TestFastAdminCheckTableWithMultiValuedIndex.
	tk.MustExec("set tidb_enable_fast_table_check = off")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(pk int primary key, a json, index idx((cast(a as signed array))))")
	tk.MustExec("insert into t values (0, '[0,2,4]')")
	tk.MustExec("insert into t values (1, '[1,2,3]')")
	tk.MustExec("insert into t values (2, '[2,3,4]')")
	tk.MustExec("insert into t values (3, '[3,4,5]')")
	tk.MustExec("insert into t values (4, '[4,5,6]')")

	// Make some corrupted index. Build the index information.
	sctx := mock.NewContext()
	sctx.Store = store
	ctx := sctx.GetTableCtx()
	is := domain.InfoSchema()
	dbName := ast.NewCIStr("test")
	tblName := ast.NewCIStr("t")
	tbl, err := is.TableByName(context.Background(), dbName, tblName)
	require.NoError(t, err)
	tblInfo := tbl.Meta()

	// Split inside the point range of handle 0. ADMIN CHECK sees the same handle
	// once for every multi-valued index entry, but the table reader must only
	// receive one point range for it.
	splitKey := tablecodec.EncodeRowKeyWithHandle(tblInfo.ID, kv.IntHandle(0)).Next()
	if kerneltype.IsNextGen() {
		splitKey = store.GetCodec().EncodeKey(splitKey)
	}
	region, _, _, _ := cluster.GetRegionByKey(splitKey)
	peerID := cluster.AllocID()
	cluster.Split(region.GetId(), cluster.AllocID(), splitKey, []uint64{peerID}, peerID)
	var checkedRequest atomic.Bool
	checkCtx := context.WithValue(context.Background(), "CheckSelectRequestHook", func(req *kv.Request) {
		checkedRequest.Store(true)
		req.KeyRanges.ForEachPartition(func(ranges []kv.KeyRange) {
			for i := 1; i < len(ranges); i++ {
				assert.LessOrEqual(t, ranges[i-1].EndKey.Cmp(ranges[i].StartKey), 0, "ADMIN CHECK request ranges must not overlap")
			}
		})
	})
	tk.MustExecWithContext(checkCtx, "admin check table t")
	require.True(t, checkedRequest.Load())

	idxInfo := tblInfo.Indices[0]
	tk.Session().GetSessionVars().IndexLookupSize = 100
	tk.Session().GetSessionVars().MaxChunkSize = 100

	cpIdx := idxInfo.Clone()
	cpIdx.MVIndex = false
	indexOpr, err := tables.NewIndex(tblInfo.ID, tblInfo, cpIdx)
	require.NoError(t, err)

	// Check corrupt entries both between valid entries and after the last one
	// for the same handle. Keep all entries in one lookup batch.
	for _, value := range []int64{1, 5} {
		txn, err := store.Begin()
		require.NoError(t, err)
		_, err = indexOpr.Create(ctx, txn, types.MakeDatums(value), kv.IntHandle(0), nil)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(context.Background()))
		err = tk.ExecToErr("admin check table t")
		require.Error(t, err)
		require.True(t, consistency.ErrAdminCheckInconsistentWithColInfo.Equal(err))

		txn, err = store.Begin()
		require.NoError(t, err)
		require.NoError(t, indexOpr.Delete(ctx, txn, types.MakeDatums(value), kv.IntHandle(0)))
		require.NoError(t, txn.Commit(context.Background()))
		tk.MustExec("admin check table t")
	}

	tk.Session().GetSessionVars().IndexLookupSize = 3
	tk.Session().GetSessionVars().MaxChunkSize = 3

	txn, err := store.Begin()
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums(0), kv.IntHandle(0))
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	err = tk.ExecToErr("admin check table t")
	require.Error(t, err)
	require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err))

	txn, err = store.Begin()
	require.NoError(t, err)
	_, err = indexOpr.Create(ctx, txn, types.MakeDatums(0), kv.IntHandle(0), nil)
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	tk.MustExec("admin check table t")

	txn, err = store.Begin()
	require.NoError(t, err)
	_, err = indexOpr.Create(ctx, txn, types.MakeDatums(9), kv.IntHandle(9), nil)
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	err = tk.ExecToErr("admin check table t")
	require.Error(t, err)

	// Slow checker rejects partial MV indexes, while fast checker supports them.
	tk.MustExec("create table t_partial(a json, flag set('a','b'), index idx((cast(a as signed array))) where flag = 1)")
	for _, withRows := range []bool{false, true} {
		if withRows {
			tk.MustExec("insert into t_partial values ('[1,2]', 'a'), ('[3,4]', 'b'), ('[5]', null)")
		}
		tk.MustExec("set tidb_enable_fast_table_check = off")
		tk.MustGetErrCode("admin check table t_partial", mysql.ErrCheckPartialIndexWithoutFastCheck)
		tk.MustGetErrCode("admin check index t_partial idx", mysql.ErrCheckPartialIndexWithoutFastCheck)

		tk.MustExec("set tidb_enable_fast_table_check = on")
		tk.MustExec("admin check table t_partial")
		tk.MustExec("admin check index t_partial idx")
	}

	tk.MustExec(`create table t_partial_ts (ts timestamp, j json, flag int,
		index idx((cast(j as signed array))) where ts >= '2025-01-01 08:00:00',
		index by_flag(ts, (cast(j as signed array))) where flag = 1)`)
	tk.MustExec("insert into t_partial_ts values ('2025-01-01 01:00:00', '[1]', 1), ('2025-01-01 08:00:00', '[2]', 0)")
	for _, tz := range []string{"+00:00", "+08:00"} {
		tk.MustExec("set time_zone = ?", tz)
		tk.MustGetErrCode("admin check index t_partial_ts idx", mysql.ErrNotSupportedYet)
		tk.MustGetErrCode("admin check table t_partial_ts", mysql.ErrNotSupportedYet)
		tk.MustExec("admin check index t_partial_ts by_flag")
	}

	for _, push := range []bool{true, false} {
		if !push {
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/expression/PushDownTestSwitcher", `return("")`)
		}
		var sawTableScan, sawIndexScan atomic.Bool
		checkCtx := context.WithValue(context.Background(), "CheckSelectRequestHook", func(req *kv.Request) {
			var dag tipb.DAGRequest
			if !assert.NoError(t, dag.Unmarshal(req.Data)) || !assert.NotEmpty(t, dag.Executors) {
				return
			}
			assert.Same(t, tk.Session().GetSessionVars().StmtCtx.MemTracker, req.MemTracker)
			if dag.Executors[0].IdxScan != nil {
				sawIndexScan.Store(true)
			}
			if dag.Executors[0].TblScan != nil {
				sawTableScan.Store(true)
				assert.Equal(t, push, dag.Executors[len(dag.Executors)-1].Selection != nil)
			}
		})
		tk.MustExecWithContext(checkCtx, "admin check index t_partial_ts by_flag")
		require.True(t, sawTableScan.Load())
		require.True(t, sawIndexScan.Load())
	}
}

func TestFastAdminCheckTableWithMultiValuedIndex(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set tidb_enable_fast_table_check = on")

	// 1. Various array element types, NULLs, empty arrays, duplicate elements, collations, and JSON path expressions.
	tk.MustExec(`create table t_types (
		pk int primary key,
		j_signed json,
		j_unsigned json,
		j_char json,
		j_date json,
		j_dt json,
		j_double json,
		j_obj json,
		index idx_signed ((cast(j_signed as signed array))),
		index idx_unsigned ((cast(j_unsigned as unsigned array))),
		index idx_char ((cast(j_char as char(16) array))),
		index idx_date ((cast(j_date as date array))),
		index idx_dt ((cast(j_dt as datetime array))),
		index idx_double ((cast(j_double as double array))),
		index idx_path ((cast(j_obj->'$.tags' as char(16) array)))
	) charset=utf8mb4 collate=utf8mb4_general_ci`)
	tk.MustExec(`insert into t_types values
		(1, '[-10, 0, 10, 10]', '[0, 1, 2]', '["Abc", "def", "abc", "a", "a "]', json_array(date '2024-01-01', date '2024-12-31'), json_array(timestamp '2024-01-01 12:34:56'), '[1.25, 3.5, -0.0, 0.0]', '{"tags": ["go", "tidb"]}'),
		(2, '[]', '[]', '[]', '[]', '[]', '[]', '{"tags": []}'),
		(3, null, null, null, null, null, null, null),
		(4, '[42]', '[99, 100]', '["hello"]', json_array(date '2025-06-15'), json_array(timestamp '2025-06-15 00:00:00'), '[0.0, -5.5]', '{"tags": ["mv"]}')`)
	tk.MustExec("admin check table t_types")

	// 2. Composite MV-index (including PK column inside composite MV-index) and non-clustered (_tidb_rowid) table.
	tk.MustExec(`create table t_comp (
		pk int primary key,
		a int,
		b varchar(16),
		j json,
		index idx_comp (a, (cast(j as unsigned array)), b),
		index idx_pk_mv (pk, (cast(j as unsigned array)))
	)`)
	tk.MustExec(`insert into t_comp values (1, 10, 'x', '[1, 2, 3]'), (2, 20, 'y', '[]'), (3, 30, null, null)`)
	tk.MustExec("admin check table t_comp")

	tk.MustExec(`create table t_rowid (
		a int,
		j json,
		index idx_mv ((cast(j as signed array)))
	)`)
	tk.MustExec(`insert into t_rowid values (1, '[1, 2]'), (2, '[]'), (3, null), (4, '[2, 3, 3]')`)
	tk.MustExec("admin check table t_rowid")

	// 3. Clustered common handle (composite primary key) + unique MV-index.
	tk.MustExec(`create table t_common (
		k1 varchar(16),
		k2 int,
		j json,
		primary key (k1, k2) clustered,
		unique index idx_umv ((cast(j as signed array)))
	)`)
	tk.MustExec(`insert into t_common values ('a', 1, '[1, 2]'), ('b', 2, '[3, 4]'), ('c', 3, '[]'), ('d', 4, null), ('e', 5, null)`)
	tk.MustExec("admin check table t_common")

	// 4. Partitioned table with local MV-index.
	tk.MustExec(`create table t_part (
		pk int primary key,
		j json,
		index idx_mv ((cast(j as signed array)))
	) partition by hash(pk) partitions 4`)
	tk.MustExec(`insert into t_part values (0, '[0, 1]'), (1, '[1, 2]'), (2, '[2, 3]'), (3, '[]'), (4, null), (5, '[5, 6]')`)
	tk.MustExec("admin check table t_part")

	// 5. Force bucketed path on consistent table via failpoint.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/forceAdminCheckBucketed", "return(true)")
	tk.MustExec("admin check table t_types")
	tk.MustExec("admin check table t_common")
	tk.MustExec("admin check table t_part")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/executor/forceAdminCheckBucketed")

	// 6. Corruption detection with small bucket size to exercise multi-round bucketing.
	oldBucketSize := executor.CheckTableFastBucketSize.Swap(4)
	defer executor.CheckTableFastBucketSize.Store(oldBucketSize)

	tk.MustExec("create table t_corrupt (pk int primary key, a json, index idx((cast(a as signed array))))")
	for i := range 30 {
		tk.MustExec("insert into t_corrupt values (?, ?)", i, fmt.Sprintf("[%d, %d]", i, i+100))
	}
	tk.MustExec("admin check table t_corrupt")

	sctx := mock.NewContext()
	sctx.Store = store
	tctx := sctx.GetTableCtx()
	is := domain.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_corrupt"))
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	cpIdx := tblInfo.Indices[0].Clone()
	cpIdx.MVIndex = false
	indexOpr, err := tables.NewIndex(tblInfo.ID, tblInfo, cpIdx)
	require.NoError(t, err)

	// 6a. Extra index entry on an existing handle.
	txn, err := store.Begin()
	require.NoError(t, err)
	_, err = indexOpr.Create(tctx, txn, types.MakeDatums(int64(999)), kv.IntHandle(5), nil)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(context.Background()))
	err = tk.ExecToErr("admin check table t_corrupt")
	require.Error(t, err)
	require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err), err)
	require.Contains(t, err.Error(), "handle: 5")

	txn, err = store.Begin()
	require.NoError(t, err)
	require.NoError(t, indexOpr.Delete(tctx, txn, types.MakeDatums(int64(999)), kv.IntHandle(5)))
	require.NoError(t, txn.Commit(context.Background()))
	tk.MustExec("admin check table t_corrupt")

	// 6b. Missing index entry on an existing handle.
	tk.MustExec("set session transaction isolation level repeatable read")
	tk.MustExec("begin")
	tk.MustQuery("select pk from t_corrupt where pk = 12").Check(testkit.Rows("12"))

	txn, err = store.Begin()
	require.NoError(t, err)
	require.NoError(t, indexOpr.Delete(tctx, txn, types.MakeDatums(int64(12)), kv.IntHandle(12)))
	require.NoError(t, txn.Commit(context.Background()))
	tk.MustExec("admin check index t_corrupt idx")
	tk.MustExec("admin check table t_corrupt")
	tk.MustExec("commit")
	err = tk.ExecToErr("admin check table t_corrupt")
	require.Error(t, err)
	require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err), err)
	require.Contains(t, err.Error(), "handle: 12")

	txn, err = store.Begin()
	require.NoError(t, err)
	_, err = indexOpr.Create(tctx, txn, types.MakeDatums(int64(12)), kv.IntHandle(12), nil)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(context.Background()))
	tk.MustExec("admin check table t_corrupt")

	// 6c. Orphan index entry for a non-existent handle.
	txn, err = store.Begin()
	require.NoError(t, err)
	_, err = indexOpr.Create(tctx, txn, types.MakeDatums(int64(777)), kv.IntHandle(777), nil)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(context.Background()))
	err = tk.ExecToErr("admin check index t_corrupt idx")
	require.Error(t, err)
	require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err), err)
	require.Contains(t, err.Error(), "handle: 777")

	txn, err = store.Begin()
	require.NoError(t, err)
	require.NoError(t, indexOpr.Delete(tctx, txn, types.MakeDatums(int64(777)), kv.IntHandle(777)))
	require.NoError(t, txn.Commit(context.Background()))
	tk.MustExec("admin check table t_corrupt")

	// 6d. Corruption in a specific partition of a partitioned table.
	partTbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_part"))
	require.NoError(t, err)
	partTblInfo := partTbl.Meta()
	partIdxInfo := partTblInfo.Indices[0].Clone()
	partIdxInfo.MVIndex = false
	pid := partTblInfo.GetPartitionInfo().Definitions[1].ID
	partIdxOpr, err := tables.NewIndex(pid, partTblInfo, partIdxInfo)
	require.NoError(t, err)

	txn, err = store.Begin()
	require.NoError(t, err)
	require.NoError(t, partIdxOpr.Delete(tctx, txn, types.MakeDatums(int64(1)), kv.IntHandle(1)))
	require.NoError(t, txn.Commit(context.Background()))
	err = tk.ExecToErr("admin check table t_part")
	require.Error(t, err)
	require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err), err)
	require.Contains(t, err.Error(), "handle: 1")

	// 7. Partial MV-index corruption detection (extra entry for row failing WHERE condition).
	tk.MustExec("create table t_partial_mv (pk int primary key, a json, flag int, index idx((cast(a as signed array))) where flag = 1)")
	tk.MustExec("insert into t_partial_mv values (1, '[1, 2]', 1), (2, '[3, 4]', 0), (3, '[5]', null)")
	tk.MustExec("admin check table t_partial_mv")

	partialTbl, err := domain.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_partial_mv"))
	require.NoError(t, err)
	partialTblInfo := partialTbl.Meta()
	partialIdxInfo := partialTblInfo.Indices[0].Clone()
	partialIdxInfo.MVIndex = false
	partialIdxOpr, err := tables.NewIndex(partialTblInfo.ID, partialTblInfo, partialIdxInfo)
	require.NoError(t, err)

	txn, err = store.Begin()
	require.NoError(t, err)
	_, err = partialIdxOpr.Create(tctx, txn, types.MakeDatums(int64(3)), kv.IntHandle(2), nil)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(context.Background()))
	err = tk.ExecToErr("admin check table t_partial_mv")
	require.Error(t, err)
	require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err), err)
	require.Contains(t, err.Error(), "handle: 2")

	// 8. Regression: swapped MV-index values between two rows must not cancel out in XOR.
	tk.MustExec("create table t_swap (pk int primary key, a json, index idx((cast(a as signed array))))")
	tk.MustExec("insert into t_swap values (1, '[1]'), (2, '[2]')")
	tk.MustExec("admin check table t_swap")

	swapTbl, err := domain.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_swap"))
	require.NoError(t, err)
	swapTblInfo := swapTbl.Meta()
	swapIdxInfo := swapTblInfo.Indices[0].Clone()
	swapIdxInfo.MVIndex = false
	swapIdxOpr, err := tables.NewIndex(swapTblInfo.ID, swapTblInfo, swapIdxInfo)
	require.NoError(t, err)

	txn, err = store.Begin()
	require.NoError(t, err)
	require.NoError(t, swapIdxOpr.Delete(tctx, txn, types.MakeDatums(int64(1)), kv.IntHandle(1)))
	require.NoError(t, swapIdxOpr.Delete(tctx, txn, types.MakeDatums(int64(2)), kv.IntHandle(2)))
	_, err = swapIdxOpr.Create(tctx, txn, types.MakeDatums(int64(2)), kv.IntHandle(1), nil)
	require.NoError(t, err)
	_, err = swapIdxOpr.Create(tctx, txn, types.MakeDatums(int64(1)), kv.IntHandle(2), nil)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(context.Background()))
	err = tk.ExecToErr("admin check table t_swap")
	require.Error(t, err)
	require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err), err)

	// 9. Regression: single row with > lookupCheckThreshold (100) array elements hitting
	// bucket refinement overflow boundary must still preserve a valid (offset, mod) filter.
	executor.CheckTableFastBucketSize.Store(1024)
	tk.MustExec("create table t_big_array (pk int primary key, a json, index idx((cast(a as signed array))))")
	var arrBuf strings.Builder
	arrBuf.WriteByte('[')
	for i := range 150 {
		if i > 0 {
			arrBuf.WriteByte(',')
		}
		fmt.Fprintf(&arrBuf, "%d", i)
	}
	arrBuf.WriteByte(']')
	tk.MustExec("insert into t_big_array values (1, ?)", arrBuf.String())
	tk.MustExec("admin check table t_big_array")

	bigArrTbl, err := domain.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_big_array"))
	require.NoError(t, err)
	bigArrTblInfo := bigArrTbl.Meta()
	bigArrIdxInfo := bigArrTblInfo.Indices[0].Clone()
	bigArrIdxInfo.MVIndex = false
	bigArrIdxOpr, err := tables.NewIndex(bigArrTblInfo.ID, bigArrTblInfo, bigArrIdxInfo)
	require.NoError(t, err)

	txn, err = store.Begin()
	require.NoError(t, err)
	require.NoError(t, bigArrIdxOpr.Delete(tctx, txn, types.MakeDatums(int64(5)), kv.IntHandle(1)))
	require.NoError(t, txn.Commit(context.Background()))
	err = tk.ExecToErr("admin check table t_big_array")
	require.Error(t, err)
	require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err), err)
	require.Contains(t, err.Error(), "handle: 1")

	// 10. Regression: composite MV-index containing a STORED generated column must not panic.
	tk.MustExec("create table t_stored_gen (pk int primary key, g int as (pk + 1) stored, a json, index idx(g, (cast(a as signed array))))")
	tk.MustExec("insert into t_stored_gen (pk, a) values (1, '[1, 2]'), (2, '[]'), (3, null)")
	tk.MustExec("admin check table t_stored_gen")

	// 11. Regression: chained virtual generated columns (g1 -> g2) referenced by composite MV-index.
	tk.MustExec("create table t_chained_vgen (pk int primary key, g1 int as (pk + 1) virtual, g2 int as (g1 + 1) virtual, a json, index idx(g2, (cast(a as signed array))))")
	tk.MustExec("insert into t_chained_vgen (pk, a) values (1, '[10, 20]'), (2, '[]'), (3, null)")
	tk.MustExec("admin check table t_chained_vgen")

	// 12. Regression: virtual generated column whose expression type differs from declared column type (INT -> VARCHAR).
	tk.MustExec("create table t_typed_vgen (pk int primary key, g varchar(10) as (pk) virtual, a json, index idx(g, (cast(a as signed array))))")
	tk.MustExec("insert into t_typed_vgen (pk, a) values (1, '[1, 2]'), (42, '[3]'), (100, null)")
	tk.MustExec("admin check table t_typed_vgen")

	// 13. Regression: virtual generated column depending on div_precision_increment (3 / 2 = 1.5 -> rounds to 2).
	tk.MustExec("create table t_div_vgen (pk int primary key, j json, g int as (pk / 2) virtual, index idx(g, (cast(j as signed array))))")
	tk.MustExec("insert into t_div_vgen (pk, j) values (3, '[1]'), (5, '[2, 3]')")
	tk.MustExec("admin check table t_div_vgen")

	// 14. Regression: non-UTC session time_zone with TIMESTAMP column in composite MV-index.
	tk.MustExec("set time_zone = '+08:00'")
	defer tk.MustExec("set time_zone = DEFAULT")
	tk.MustExec("create table t_tz_mv (pk int primary key, ts timestamp, j json, index idx(ts, (cast(j as signed array))))")
	tk.MustExec("insert into t_tz_mv values (1, '2025-01-01 08:00:00', '[1, 2]'), (2, '2025-06-15 23:30:00', '[3]')")
	tk.MustExec("admin check table t_tz_mv")

	// 15. Regression: table scan column projection skips unused leading BLOB and unrelated virtual columns.
	tk.MustExec("create table t_proj (unused_blob blob, unused_vgen int as (pk + 100) virtual, pk int primary key, j json, index idx((cast(j as signed array))))")
	tk.MustExec("insert into t_proj (unused_blob, pk, j) values (repeat('x', 1024), 1, '[1, 2]'), (repeat('y', 1024), 2, '[]'), (null, 3, null)")
	tk.MustExec("admin check table t_proj")
}

func TestAdminCheckPartitionTableFailed(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists admin_test_p")
	tk.MustExec("create table admin_test_p (c1 int key,c2 int,c3 int,index idx(c2)) partition by hash(c1) partitions 4")
	tk.MustExec("insert admin_test_p (c1, c2, c3) values (0,0,0), (1,1,1),(2,2,2),(3,3,3),(4,4,4),(5,5,5)")
	tk.MustExec("admin check table admin_test_p")

	// Make some corrupted index. Build the index information.
	sctx := mock.NewContext()
	sctx.Store = store
	ctx := sctx.GetTableCtx()
	is := domain.InfoSchema()
	dbName := ast.NewCIStr("test")
	tblName := ast.NewCIStr("admin_test_p")
	tbl, err := is.TableByName(context.Background(), dbName, tblName)
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	idxInfo := tblInfo.Indices[0]
	tk.Session().GetSessionVars().IndexLookupSize = 3
	tk.Session().GetSessionVars().MaxChunkSize = 3

	// Reduce one row of index on partitions.
	// Table count > index count.
	for i := 0; i <= 5; i++ {
		partitionIdx := i % len(tblInfo.GetPartitionInfo().Definitions)
		indexOpr, err := tables.NewIndex(tblInfo.GetPartitionInfo().Definitions[partitionIdx].ID, tblInfo, idxInfo)
		require.NoError(t, err)
		txn, err := store.Begin()
		require.NoError(t, err)
		err = indexOpr.Delete(ctx, txn, types.MakeDatums(i), kv.IntHandle(i))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		err = tk.ExecToErr("admin check table admin_test_p")
		require.Error(t, err)
		require.EqualError(t, err, fmt.Sprintf("[admin:8223]data inconsistency in table: admin_test_p, index: idx, handle: %d, index-values:\"\" != record-values:\"handle: %d, values: [KindInt64 %d]\"", i, i, i))
		require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err))
		// TODO: fix admin recover for partition table.
		// r := tk.MustQuery("admin recover index admin_test_p idx")
		// r.Check(testkit.Rows("0 0"))
		// tk.MustExec("admin check table admin_test_p")
		// Manual recover index.
		txn, err = store.Begin()
		require.NoError(t, err)
		_, err = indexOpr.Create(ctx, txn, types.MakeDatums(i), kv.IntHandle(i), nil)
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		tk.MustExec("admin check table admin_test_p")
	}

	// Add one row of index on partitions.
	// Table count < index count.
	for i := 0; i <= 5; i++ {
		partitionIdx := i % len(tblInfo.GetPartitionInfo().Definitions)
		indexOpr, err := tables.NewIndex(tblInfo.GetPartitionInfo().Definitions[partitionIdx].ID, tblInfo, idxInfo)
		require.NoError(t, err)
		txn, err := store.Begin()
		require.NoError(t, err)
		_, err = indexOpr.Create(ctx, txn, types.MakeDatums(i+8), kv.IntHandle(i+8), nil)
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		err = tk.ExecToErr("admin check table admin_test_p")
		require.Error(t, err)
		require.EqualError(t, err, fmt.Sprintf("[admin:8223]data inconsistency in table: admin_test_p, index: idx, handle: %d, index-values:\"handle: %d, values: [KindInt64 %d]\" != record-values:\"\"", i+8, i+8, i+8))
		// TODO: fix admin recover for partition table.
		txn, err = store.Begin()
		require.NoError(t, err)
		err = indexOpr.Delete(ctx, txn, types.MakeDatums(i+8), kv.IntHandle(i+8))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		tk.MustExec("admin check table admin_test_p")
	}

	// Table count = index count, but the index value was wrong.
	for i := 0; i <= 5; i++ {
		partitionIdx := i % len(tblInfo.GetPartitionInfo().Definitions)
		indexOpr, err := tables.NewIndex(tblInfo.GetPartitionInfo().Definitions[partitionIdx].ID, tblInfo, idxInfo)
		require.NoError(t, err)
		txn, err := store.Begin()
		require.NoError(t, err)
		_, err = indexOpr.Create(ctx, txn, types.MakeDatums(i+8), kv.IntHandle(i), nil)
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		err = tk.ExecToErr("admin check table admin_test_p")
		require.Error(t, err)
		require.EqualError(t, err, fmt.Sprintf("[admin:8223]data inconsistency in table: admin_test_p, index: idx, handle: %d, index-values:\"handle: %d, values: [KindInt64 %d]\" != record-values:\"handle: %d, values: [KindInt64 %d]\"", i, i, i+8, i, i))
		// TODO: fix admin recover for partition table.
		txn, err = store.Begin()
		require.NoError(t, err)
		err = indexOpr.Delete(ctx, txn, types.MakeDatums(i+8), kv.IntHandle(i))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		tk.MustExec("admin check table admin_test_p")
	}
}

const dbName, tblName = "test", "admin_test"

type inconsistencyTestKit struct {
	*testkit.AsyncTestKit
	uniqueIndex table.Index
	plainIndex  table.Index
	ctx         context.Context
	sctx        sessionctx.Context
	t           *testing.T
}

type kitOpt struct {
	pkColType  string
	idxColType string
	ukColType  string
	clustered  string
}

func newDefaultOpt() *kitOpt {
	return &kitOpt{
		pkColType:  "int",
		idxColType: "int",
		ukColType:  "varchar(255)",
	}
}

func newInconsistencyKit(t *testing.T, tk *testkit.AsyncTestKit, opt *kitOpt) *inconsistencyTestKit {
	ctx := tk.OpenSession(context.Background(), dbName)
	se := testkit.TryRetrieveSession(ctx)
	i := &inconsistencyTestKit{
		AsyncTestKit: tk,
		ctx:          ctx,
		sctx:         se,
		t:            t,
	}
	tk.MustExec(i.ctx, "drop table if exists "+tblName)
	tk.MustExec(i.ctx,
		fmt.Sprintf("create table %s (c1 %s, c2 %s, c3 %s, primary key(c1) %s, index uk1(c2), index k2(c3))",
			tblName, opt.pkColType, opt.idxColType, opt.ukColType, opt.clustered),
	)
	i.rebuild()
	return i
}

func (tk *inconsistencyTestKit) rebuild() {
	tk.MustExec(tk.ctx, "truncate table "+tblName)
	is := domain.GetDomain(testkit.TryRetrieveSession(tk.ctx)).InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr(dbName), ast.NewCIStr(tblName))
	require.NoError(tk.t, err)
	tk.uniqueIndex, err = tables.NewIndex(tbl.Meta().ID, tbl.Meta(), tbl.Meta().Indices[0])
	require.NoError(tk.t, err)
	tk.plainIndex, err = tables.NewIndex(tbl.Meta().ID, tbl.Meta(), tbl.Meta().Indices[1])
	require.NoError(tk.t, err)
}

func TestCheckFailReport(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newInconsistencyKit(t, testkit.NewAsyncTestKit(t, store), newDefaultOpt())

	rmode := tk.sctx.GetSessionVars().EnableRedactLog

	// row more than unique index
	func() {
		defer tk.rebuild()

		tk.MustExec(tk.ctx, fmt.Sprintf("insert into %s values(1, 1, '10')", tblName))
		txn, err := store.Begin()
		require.NoError(t, err)
		require.NoError(t, tk.uniqueIndex.Delete(tk.sctx.GetTableCtx(), txn, types.MakeDatums(1), kv.IntHandle(1)))
		require.NoError(t, txn.Commit(tk.ctx))

		ctx, hook := testutil.WithLogHook(tk.ctx, t, "inconsistency")
		tk.MustGetErrMsg(ctx, "admin check table admin_test", "[admin:8223]data inconsistency in table: admin_test, index: uk1, handle: 1, index-values:\"\" != record-values:\"handle: 1, values: [KindInt64 1]\"")
		hook.CheckLogCount(t, 1)
		hook.Logs[0].CheckMsg(t, "admin check found data inconsistency")
		hook.Logs[0].CheckField(t,
			zap.String("table_name", "admin_test"),
			zap.String("index_name", "uk1"),
			zap.Stringer("row_id", redact.Stringer(rmode, kv.IntHandle(1))),
		)
		hook.Logs[0].CheckFieldNotEmpty(t, "row_mvcc")
	}()

	// row more than plain index
	func() {
		defer tk.rebuild()

		tk.MustExec(tk.ctx, fmt.Sprintf("insert into %s values(1, 1, '10')", tblName))
		txn, err := store.Begin()
		require.NoError(t, err)
		require.NoError(t, tk.plainIndex.Delete(tk.sctx.GetTableCtx(), txn, []types.Datum{types.NewStringDatum("10")}, kv.IntHandle(1)))
		require.NoError(t, txn.Commit(tk.ctx))

		ctx, hook := testutil.WithLogHook(tk.ctx, t, "inconsistency")
		tk.MustGetErrMsg(ctx, "admin check table admin_test", "[admin:8223]data inconsistency in table: admin_test, index: k2, handle: 1, index-values:\"\" != record-values:\"handle: 1, values: [KindString 10]\"")
		hook.CheckLogCount(t, 1)
		hook.Logs[0].CheckMsg(t, "admin check found data inconsistency")
		hook.Logs[0].CheckField(t,
			zap.String("table_name", "admin_test"),
			zap.String("index_name", "k2"),
			zap.Stringer("row_id", redact.Stringer(rmode, kv.IntHandle(1))),
		)
		hook.Logs[0].CheckFieldNotEmpty(t, "row_mvcc")
	}()

	// row is missed for plain key
	func() {
		defer tk.rebuild()

		txn, err := store.Begin()
		require.NoError(t, err)
		_, err = tk.plainIndex.Create(mock.NewContext().GetTableCtx(), txn, []types.Datum{types.NewStringDatum("100")}, kv.IntHandle(1), nil)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(tk.ctx))

		ctx, hook := testutil.WithLogHook(tk.ctx, t, "inconsistency")
		tk.MustGetErrMsg(ctx, "admin check table admin_test",
			"[admin:8223]data inconsistency in table: admin_test, index: k2, handle: 1, index-values:\"handle: 1, values: [KindString 100]\" != record-values:\"\"")
		hook.CheckLogCount(t, 1)
		logEntry := hook.Logs[0]
		logEntry.CheckMsg(t, "admin check found data inconsistency")
		logEntry.CheckField(t,
			zap.String("table_name", "admin_test"),
			zap.String("index_name", "k2"),
			zap.Stringer("row_id", redact.Stringer(rmode, kv.IntHandle(1))),
		)
		logEntry.CheckFieldNotEmpty(t, "row_mvcc")
		logEntry.CheckFieldNotEmpty(t, "index_mvcc")

		// test inconsistency check in index lookup
		ctx, hook = testutil.WithLogHook(tk.ctx, t, "")
		rs, err := tk.Exec(ctx, "select * from admin_test use index(k2) where c3 = '100'")
		require.NoError(t, err)
		_, err = session.GetRows4Test(ctx, testkit.TryRetrieveSession(ctx), rs)
		require.Error(t, err)
		require.Equal(t, "[executor:8133]data inconsistency in table: admin_test, index: k2, index-count:1 != record-count:0", err.Error())
		hook.CheckLogCount(t, 1)
		logEntry = hook.Logs[0]
		logEntry.CheckMsg(t, "indexLookup found data inconsistency")
		logEntry.CheckField(t,
			zap.String("table_name", "admin_test"),
			zap.String("index_name", "k2"),
			zap.Int64("table_cnt", 0),
			zap.Int64("index_cnt", 1),
			zap.String("missing_handles", `[1]`),
		)
		logEntry.CheckFieldNotEmpty(t, "row_mvcc_0")
	}()

	// row is missed for unique key
	func() {
		defer tk.rebuild()

		txn, err := store.Begin()
		require.NoError(t, err)
		_, err = tk.uniqueIndex.Create(mock.NewContext().GetTableCtx(), txn, []types.Datum{types.NewIntDatum(10)}, kv.IntHandle(1), nil)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(tk.ctx))

		ctx, hook := testutil.WithLogHook(tk.ctx, t, "inconsistency")
		tk.MustGetErrMsg(ctx, "admin check table admin_test",
			"[admin:8223]data inconsistency in table: admin_test, index: uk1, handle: 1, index-values:\"handle: 1, values: [KindInt64 10]\" != record-values:\"\"")
		hook.CheckLogCount(t, 1)
		logEntry := hook.Logs[0]
		logEntry.CheckMsg(t, "admin check found data inconsistency")
		logEntry.CheckField(t,
			zap.String("table_name", "admin_test"),
			zap.String("index_name", "uk1"),
			zap.Stringer("row_id", redact.Stringer(rmode, kv.IntHandle(1))),
		)
		logEntry.CheckFieldNotEmpty(t, "row_mvcc")
		logEntry.CheckFieldNotEmpty(t, "index_mvcc")

		// test inconsistency check in point-get
		ctx, hook = testutil.WithLogHook(tk.ctx, t, "")
		rs, err := tk.Exec(ctx, "select * from admin_test use index(uk1) where c2 = 10")
		require.NoError(t, err)
		_, err = session.GetRows4Test(ctx, testkit.TryRetrieveSession(ctx), rs)
		require.Error(t, err)
		hook.CheckLogCount(t, 1)
		logEntry = hook.Logs[0]
		logEntry.CheckMsg(t, "indexLookup found data inconsistency")
		logEntry.CheckField(t,
			zap.String("table_name", "admin_test"),
			zap.String("index_name", "uk1"),
			zap.Int64("table_cnt", 0),
			zap.Int64("index_cnt", 1),
			zap.String("missing_handles", `[1]`),
		)
		logEntry.CheckFieldNotEmpty(t, "row_mvcc_0")
	}()

	// handle match but value is different for uk
	func() {
		defer tk.rebuild()

		tk.MustExec(tk.ctx, fmt.Sprintf("insert into %s values(1, 10, '100')", tblName))
		txn, err := store.Begin()
		require.NoError(t, err)
		require.NoError(t, tk.uniqueIndex.Delete(tk.sctx.GetTableCtx(), txn, []types.Datum{types.NewIntDatum(10)}, kv.IntHandle(1)))
		_, err = tk.uniqueIndex.Create(mock.NewContext().GetTableCtx(), txn, []types.Datum{types.NewIntDatum(20)}, kv.IntHandle(1), nil)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(tk.ctx))
		ctx, hook := testutil.WithLogHook(tk.ctx, t, "inconsistency")
		tk.MustGetErrMsg(ctx, "admin check table admin_test", "[admin:8223]data inconsistency in table: admin_test, index: uk1, handle: 1, index-values:\"handle: 1, values: [KindInt64 20]\" != record-values:\"handle: 1, values: [KindInt64 10]\"")
		hook.CheckLogCount(t, 1)
		logEntry := hook.Logs[0]
		logEntry.CheckMsg(t, "admin check found data inconsistency")
		logEntry.CheckField(t,
			zap.String("table_name", "admin_test"),
			zap.String("index_name", "uk1"),
			zap.Stringer("row_id", redact.Stringer(rmode, kv.IntHandle(1))),
		)
		logEntry.CheckFieldNotEmpty(t, "row_mvcc")
		logEntry.CheckFieldNotEmpty(t, "index_mvcc")
	}()

	// handle match but value is different for plain key
	func() {
		defer tk.rebuild()

		tk.MustExec(tk.ctx, fmt.Sprintf("insert into %s values(1, 10, '100')", tblName))
		txn, err := store.Begin()
		require.NoError(t, err)
		require.NoError(t, tk.plainIndex.Delete(tk.sctx.GetTableCtx(), txn, []types.Datum{types.NewStringDatum("100")}, kv.IntHandle(1)))
		_, err = tk.plainIndex.Create(mock.NewContext().GetTableCtx(), txn, []types.Datum{types.NewStringDatum("200")}, kv.IntHandle(1), nil)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(tk.ctx))
		ctx, hook := testutil.WithLogHook(tk.ctx, t, "inconsistency")
		tk.MustGetErrMsg(ctx, "admin check table admin_test",
			"[admin:8223]data inconsistency in table: admin_test, index: k2, handle: 1, index-values:\"handle: 1, values: [KindString 200]\" != record-values:\"handle: 1, values: [KindString 100]\"")
		hook.CheckLogCount(t, 1)
		logEntry := hook.Logs[0]
		logEntry.CheckMsg(t, "admin check found data inconsistency")
		logEntry.CheckField(t,
			zap.String("table_name", "admin_test"),
			zap.String("index_name", "k2"),
			zap.Stringer("row_id", redact.Stringer(rmode, kv.IntHandle(1))),
		)
		logEntry.CheckFieldNotEmpty(t, "row_mvcc")
		logEntry.CheckFieldNotEmpty(t, "index_mvcc")
	}()

	// test binary column.
	opt := newDefaultOpt()
	opt.clustered = "clustered"
	opt.pkColType = "varbinary(300)"
	opt.idxColType = "varbinary(300)"
	opt.ukColType = "varbinary(300)"
	tk = newInconsistencyKit(t, testkit.NewAsyncTestKit(t, store), newDefaultOpt())
	func() {
		defer tk.rebuild()

		txn, err := store.Begin()
		require.NoError(t, err)
		encoded, err := codec.EncodeKey(time.UTC, nil, types.NewBytesDatum([]byte{1, 0, 1, 0, 0, 1, 1}))
		require.NoError(t, err)
		hd, err := kv.NewCommonHandle(encoded)
		require.NoError(t, err)
		_, err = tk.uniqueIndex.Create(mock.NewContext().GetTableCtx(), txn, []types.Datum{types.NewBytesDatum([]byte{1, 1, 0, 1, 1, 1, 1, 0})}, hd, nil)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(tk.ctx))

		ctx, hook := testutil.WithLogHook(tk.ctx, t, "inconsistency")

		// TODO(tiancaiamao): admin check doesn't support the chunk protocol.
		// Remove this after https://github.com/pingcap/tidb/issues/35156
		tk.MustExec(ctx, "set @@tidb_enable_chunk_rpc = off")

		tk.MustGetErrMsg(ctx, "admin check table admin_test",
			`[admin:8223]data inconsistency in table: admin_test, index: uk1, handle: 282574488403969, index-values:"handle: 282574488403969, values: [KindInt64 282578800083201]" != record-values:""`)
		hook.CheckLogCount(t, 1)
		logEntry := hook.Logs[0]
		logEntry.CheckMsg(t, "admin check found data inconsistency")
		logEntry.CheckField(t,
			zap.String("table_name", "admin_test"),
			zap.String("index_name", "uk1"),
			zap.Stringer("row_id", redact.Stringer(rmode, kv.IntHandle(282574488403969))),
		)
		logEntry.CheckFieldNotEmpty(t, "row_mvcc")
		logEntry.CheckFieldNotEmpty(t, "index_mvcc")
	}()
}

func TestAdminCheckWithSnapshot(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists admin_t_s")
	tk.MustExec("create table admin_t_s (a int, b int, key(a));")
	tk.MustExec("insert into admin_t_s values (0,0),(1,1);")
	tk.MustExec("admin check table admin_t_s;")
	tk.MustExec("admin check index admin_t_s a;")

	snapshotTime := time.Now()

	sctx := mock.NewContext()
	sctx.Store = store
	ctx := sctx.GetTableCtx()
	is := domain.InfoSchema()
	dbName := ast.NewCIStr("test")
	tblName := ast.NewCIStr("admin_t_s")
	tbl, err := is.TableByName(context.Background(), dbName, tblName)
	require.NoError(t, err)

	tblInfo := tbl.Meta()
	idxInfo := tblInfo.FindIndexByName("a")
	idxOpr, err := tables.NewIndex(tblInfo.ID, tblInfo, idxInfo)
	require.NoError(t, err)
	tk.MustExec("set tidb_enable_fast_table_check = on")
	tk.MustExec("set session transaction isolation level repeatable read")
	tk.MustExec("begin")
	tk.MustQuery("select b from admin_t_s where a = 0").Check(testkit.Rows("0"))
	txn, err := store.Begin()
	require.NoError(t, err)
	_, err = idxOpr.Create(ctx, txn, types.MakeDatums(2), kv.IntHandle(100), nil)
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	tk.MustExec("admin check index admin_t_s a")
	tk.MustExec("admin check table admin_t_s")
	tk.MustExec("commit")
	err = tk.ExecToErr("admin check table admin_t_s")
	require.Error(t, err)
	err = tk.ExecToErr("admin check index admin_t_s a")
	require.Error(t, err)

	// For mocktikv, safe point is not initialized, we manually insert it for snapshot to use.
	safePointName := "tikv_gc_safe_point"
	safePointValue := "20060102-15:04:05 -0700"
	safePointComment := "All versions after safe point can be accessed. (DO NOT EDIT)"
	updateSafePoint := fmt.Sprintf(`INSERT INTO mysql.tidb VALUES ('%[1]s', '%[2]s', '%[3]s')
	ON DUPLICATE KEY
	UPDATE variable_value = '%[2]s', comment = '%[3]s'`, safePointName, safePointValue, safePointComment)
	tk.MustExec(updateSafePoint)
	// For admin check table when use snapshot.
	tk.MustExec("set @@tidb_snapshot = '" + snapshotTime.Format("2006-01-02 15:04:05.999999") + "'")
	tk.MustExec("admin check table admin_t_s;")
	tk.MustExec("admin check index admin_t_s a;")

	tk.MustExec("set @@tidb_snapshot = ''")
	err = tk.ExecToErr("admin check table admin_t_s")
	require.Error(t, err)
	err = tk.ExecToErr("admin check index admin_t_s a")
	require.Error(t, err)

	r := tk.MustQuery("admin cleanup index admin_t_s a")
	r.Check(testkit.Rows("1"))
	tk.MustExec("admin check table admin_t_s;")
	tk.MustExec("admin check index admin_t_s a;")
	tk.MustExec("drop table if exists admin_t_s")
}

func TestAdminCheckTableWithSnapshot(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	sv := server.CreateMockServer(t, store)

	sv.SetDomain(dom)
	dom.InfoSyncer().SetSessionManager(sv)
	defer sv.Close()

	conn1 := server.CreateMockConn(t, sv)
	tk := testkit.NewTestKitWithSession(t, store, conn1.Context().Session)
	conn2 := server.CreateMockConn(t, sv)
	tk2 := testkit.NewTestKitWithSession(t, store, conn2.Context().Session)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int);")
	tk.MustExec("insert into t values(1), (2), (3);")
	tk.MustExec("alter table t add index(a)")
	tk2.MustExec("use test")

	// For mocktikv, safe point is not initialized, we manually insert it for snapshot to use.
	safePointName := "tikv_gc_safe_point"
	safePointValue := "20060102-15:04:05 -0700"
	safePointComment := "All versions after safe point can be accessed. (DO NOT EDIT)"
	updateSafePoint := fmt.Sprintf(`INSERT INTO mysql.tidb VALUES ('%[1]s', '%[2]s', '%[3]s')
			ON DUPLICATE KEY UPDATE variable_value = '%[2]s', comment = '%[3]s'`, safePointName, safePointValue, safePointComment)
	tk.MustExec(updateSafePoint)

	var (
		wg      sync.WaitGroup
		startTS uint64
	)
	wg.Add(1)
	ch := make(chan uint64)

	go func() {
		defer wg.Done()

		for tso := range ch {
			tk2.MustExec(fmt.Sprintf("set @@tidb_snapshot = '%d'", tso))
			tk2.MustExec("ADMIN CHECK TABLE t")
		}

		tk2.MustExec("set @@tidb_snapshot = ''")
		tk2.MustExec("ADMIN CHECK TABLE t")
	}()

	for _, alterTableSQL := range []string{
		"ALTER TABLE t MODIFY COLUMN a VARCHAR(4)",
		"ALTER TABLE t MODIFY COLUMN a INT",
		"ALTER TABLE t RENAME COLUMN a TO aa",
		"ALTER TABLE t ADD INDEX idx(aa)",
		"ALTER TABLE t DROP INDEX idx",
	} {
		tk.MustExec("BEGIN")
		startTS = tk.Session().GetSessionVars().TxnCtx.StartTS
		tk.MustExec(alterTableSQL)
		tk.MustExec("COMMIT")
		ch <- startTS
	}
	close(ch)

	wg.Wait()
}

func TestAdminCheckTableFailed(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists admin_test")
	tk.MustExec("create table admin_test (c1 int, c2 int, c3 varchar(255) default '1', primary key(c1), key(c3), unique key(c2), key(c2, c3))")
	tk.MustExec("insert admin_test (c1, c2, c3) values (-10, -20, 'y'), (-1, -10, 'z'), (1, 11, 'a'), (2, 12, 'b'), (5, 15, 'c'), (10, 20, 'd'), (20, 30, 'e')")

	// Make some corrupted index. Build the index information.
	sctx := mock.NewContext()
	sctx.Store = store
	ctx := sctx.GetTableCtx()
	is := domain.InfoSchema()
	dbName := ast.NewCIStr("test")
	tblName := ast.NewCIStr("admin_test")
	tbl, err := is.TableByName(context.Background(), dbName, tblName)
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	idxInfo := tblInfo.Indices[1]
	indexOpr, err := tables.NewIndex(tblInfo.ID, tblInfo, idxInfo)
	require.NoError(t, err)
	tk.Session().GetSessionVars().IndexLookupSize = 3
	tk.Session().GetSessionVars().MaxChunkSize = 3

	// Reduce one row of index.
	// Table count > index count.
	// Index c2 is missing 11.
	txn, err := store.Begin()
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums(-10), kv.IntHandle(-1))
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	require.EqualError(t, err, "[admin:8223]data inconsistency in table: admin_test, index: c2, handle: -1, index-values:\"\" != record-values:\"handle: -1, values: [KindInt64 -10]\"")
	require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err))
	tk.MustExec("set @@global.tidb_redact_log=1;")
	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	require.EqualError(t, err, "[admin:8223]data inconsistency in table: admin_test, index: c2, handle: ?, index-values:\"?\" != record-values:\"?\"")

	tk.MustExec("set @@global.tidb_redact_log=marker;")
	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	require.EqualError(t, err, "[admin:8223]data inconsistency in table: admin_test, index: c2, handle: ‹-1›, index-values:‹\"\"› != record-values:‹\"handle: -1, values: [KindInt64 -10]\"›")
	tk.MustExec("set @@global.tidb_redact_log=0;")
	r := tk.MustQuery("admin recover index admin_test c2")
	r.Check(testkit.Rows("1 7"))
	tk.MustExec("admin check table admin_test")

	// Add one row of index.
	// Table count < index count.
	// Index c2 has one more values than table data: 0, and the handle 0 hasn't correlative record.
	txn, err = store.Begin()
	require.NoError(t, err)
	_, err = indexOpr.Create(ctx, txn, types.MakeDatums(0), kv.IntHandle(0), nil)
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	require.EqualError(t, err, "[admin:8223]data inconsistency in table: admin_test, index: c2, handle: 0, index-values:\"handle: 0, values: [KindInt64 0]\" != record-values:\"\"")
	tk.MustExec("set @@global.tidb_redact_log=1;")
	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	require.EqualError(t, err, "[admin:8223]data inconsistency in table: admin_test, index: c2, handle: ?, index-values:\"?\" != record-values:\"?\"")
	tk.MustExec("set @@global.tidb_redact_log=marker;")
	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	require.EqualError(t, err, "[admin:8223]data inconsistency in table: admin_test, index: c2, handle: ‹0›, index-values:‹\"handle: 0, values: [KindInt64 0]\"› != record-values:‹\"\"›")
	tk.MustExec("set @@global.tidb_redact_log=0;")

	// Add one row of index.
	// Table count < index count.
	// Index c2 has two more values than table data: 10, 13, and these handles have correlative record.
	txn, err = store.Begin()
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums(0), kv.IntHandle(0))
	require.NoError(t, err)
	// Make sure the index value "19" is smaller "21". Then we scan to "19" before "21".
	_, err = indexOpr.Create(ctx, txn, types.MakeDatums(19), kv.IntHandle(10), nil)
	require.NoError(t, err)
	_, err = indexOpr.Create(ctx, txn, types.MakeDatums(13), kv.IntHandle(2), nil)
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	require.EqualError(t, err, "[admin:8223]data inconsistency in table: admin_test, index: c2, handle: 10, index-values:\"handle: 10, values: [KindInt64 19]\" != record-values:\"handle: 10, values: [KindInt64 20]\"")
	tk.MustExec("set @@global.tidb_redact_log=1;")
	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	require.EqualError(t, err, "[admin:8223]data inconsistency in table: admin_test, index: c2, handle: ?, index-values:\"?\" != record-values:\"?\"")
	tk.MustExec("set @@global.tidb_redact_log=marker;")
	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	require.EqualError(t, err, "[admin:8223]data inconsistency in table: admin_test, index: c2, handle: ‹10›, index-values:‹\"handle: 10, values: [KindInt64 19]\"› != record-values:‹\"handle: 10, values: [KindInt64 20]\"›")
	tk.MustExec("set @@global.tidb_redact_log=0;")

	// Table count = index count.
	// Two indices have the same handle.
	txn, err = store.Begin()
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums(13), kv.IntHandle(2))
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums(12), kv.IntHandle(2))
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	require.ErrorContains(t, err, "[admin:8223]data inconsistency in table: admin_test, index: c2")
	tk.MustExec("set @@global.tidb_redact_log=1;")
	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	require.EqualError(t, err, "[admin:8223]data inconsistency in table: admin_test, index: c2, handle: ?, index-values:\"?\" != record-values:\"?\"")
	tk.MustExec("set @@global.tidb_redact_log=marker;")
	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	require.EqualError(t, err, "[admin:8223]data inconsistency in table: admin_test, index: c2, handle: ‹10›, index-values:‹\"handle: 10, values: [KindInt64 19]\"› != record-values:‹\"handle: 10, values: [KindInt64 20]\"›")
	tk.MustExec("set @@global.tidb_redact_log=0;")

	// Table count = index count.
	// Index c2 has one line of data is 19, the corresponding table data is 20.
	txn, err = store.Begin()
	require.NoError(t, err)
	_, err = indexOpr.Create(ctx, txn, types.MakeDatums(12), kv.IntHandle(2), nil)
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums(20), kv.IntHandle(10))
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	require.EqualError(t, err, "[admin:8223]data inconsistency in table: admin_test, index: c2, handle: 10, index-values:\"handle: 10, values: [KindInt64 19]\" != record-values:\"handle: 10, values: [KindInt64 20]\"")
	tk.MustExec("set @@global.tidb_redact_log=1;")
	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	require.EqualError(t, err, "[admin:8223]data inconsistency in table: admin_test, index: c2, handle: ?, index-values:\"?\" != record-values:\"?\"")
	tk.MustExec("set @@global.tidb_redact_log=marker;")
	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	require.EqualError(t, err, "[admin:8223]data inconsistency in table: admin_test, index: c2, handle: ‹10›, index-values:‹\"handle: 10, values: [KindInt64 19]\"› != record-values:‹\"handle: 10, values: [KindInt64 20]\"›")
	tk.MustExec("set @@global.tidb_redact_log=0;")

	tk.MustExec("create table other (a int);")
	tk.MustGetErrMsg("admin check table other, admin_test;",
		"admin check only supports one table at a time")

	// Recover records.
	txn, err = store.Begin()
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums(19), kv.IntHandle(10))
	require.NoError(t, err)
	_, err = indexOpr.Create(ctx, txn, types.MakeDatums(20), kv.IntHandle(10), nil)
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	tk.MustExec("admin check table admin_test")
}

func TestAdminCheckTableErrorLocate(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	executor.CheckTableFastBucketSize.Store(8)

	seed := time.Now().UnixNano()
	rand := rand.New(rand.NewSource(seed))
	logutil.BgLogger().Info("random generator", zap.Int64("seed", seed))

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists admin_test")
	tk.MustExec("create table admin_test (c1 int, c2 int, primary key(c1), key(c2))")
	tk.MustExec("set cte_max_recursion_depth=10000;")
	tk.MustExec("insert into admin_test with recursive cte(a, b) as (select 1, 1 union select a+1, b+1 from cte where cte.a< 10000) select * from cte;")

	sctx := mock.NewContext()
	ctx := sctx.GetTableCtx()

	// Make some corrupted index. Build the index information.
	getIndex := func() table.Index {
		sctx.Store = store
		is := domain.InfoSchema()
		dbName := ast.NewCIStr("test")
		tblName := ast.NewCIStr("admin_test")
		tbl, err := is.TableByName(context.Background(), dbName, tblName)
		require.NoError(t, err)
		tblInfo := tbl.Meta()
		idxInfo := tblInfo.Indices[0]
		indexOpr, err := tables.NewIndex(tblInfo.ID, tblInfo, idxInfo)
		require.NoError(t, err)
		return indexOpr
	}

	indexOpr := getIndex()

	pattern := "handle:\\s(\\d+)"
	r := regexp.MustCompile(pattern)

	// No index record
	for i := range 10001 {
		txn, err := store.Begin()
		require.NoError(t, err)
		err = indexOpr.Delete(ctx, txn, types.MakeDatums(i), kv.IntHandle(i))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
	}
	err := tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)

	// Reset table.
	tk.MustExec("truncate admin_test")
	indexOpr = getIndex()
	// No table record
	for i := range 100 {
		txn, err := store.Begin()
		require.NoError(t, err)
		_, err = indexOpr.Create(ctx, txn, types.MakeDatums(i), kv.IntHandle(i), nil)
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
	}
	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)

	tk.MustExec("truncate admin_test")
	tk.MustExec("insert into admin_test with recursive cte(a, b) as (select 1, 1 union select a+1, b+1 from cte where cte.a< 10000) select * from cte;")
	indexOpr = getIndex()
	// Delete an index record randomly.
	for i := range 10 {
		txn, err := store.Begin()
		require.NoError(t, err)
		randomRow := rand.Intn(10000) + 1
		err = indexOpr.Delete(ctx, txn, types.MakeDatums(randomRow), kv.IntHandle(randomRow))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		err = tk.ExecToErr("admin check table admin_test")
		require.Error(t, err)
		match := r.FindStringSubmatch(err.Error())
		require.Greater(t, len(match), 0)
		handle, err := strconv.Atoi(match[1])
		require.NoError(t, err)
		require.Equalf(t, randomRow, handle, "i :%d", i)
		tk.MustQuery("admin recover index admin_test c2")
		tk.MustExec("set @@tidb_enable_fast_table_check = 0")
		tk.MustExec("admin check table admin_test")
		tk.MustExec("set @@tidb_enable_fast_table_check = 1")
	}

	// Add an index record randomly on exists row.
	for i := range 10 {
		txn, err := store.Begin()
		require.NoError(t, err)
		randomRow := rand.Intn(10000) + 1
		_, err = indexOpr.Create(ctx, txn, types.MakeDatums(randomRow+1), kv.IntHandle(randomRow), nil)
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		err = tk.ExecToErr("admin check table admin_test")
		require.Error(t, err)
		match := r.FindStringSubmatch(err.Error())
		require.Greater(t, len(match), 0)
		handle, err := strconv.Atoi(match[1])
		require.NoError(t, err)
		require.Equalf(t, randomRow, handle, "i :%d", i)
		txn, err = store.Begin()
		require.NoError(t, err)
		err = indexOpr.Delete(ctx, txn, types.MakeDatums(randomRow+1), kv.IntHandle(randomRow))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		tk.MustExec("admin check table admin_test")
	}

	// Add an index record randomly on not exists row.
	for i := range 10 {
		txn, err := store.Begin()
		require.NoError(t, err)
		randomRow := rand.Intn(10000) + 10000
		_, err = indexOpr.Create(ctx, txn, types.MakeDatums(randomRow+1), kv.IntHandle(randomRow), nil)
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		err = tk.ExecToErr("admin check table admin_test")
		require.Error(t, err)
		match := r.FindStringSubmatch(err.Error())
		require.Greater(t, len(match), 0)
		handle, err := strconv.Atoi(match[1])
		require.NoError(t, err)
		require.Equalf(t, randomRow, handle, "i :%d", i)
		txn, err = store.Begin()
		require.NoError(t, err)
		err = indexOpr.Delete(ctx, txn, types.MakeDatums(randomRow+1), kv.IntHandle(randomRow))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		tk.MustExec("admin check table admin_test")
	}

	// Modify an index record randomly.
	for i := range 10 {
		txn, err := store.Begin()
		require.NoError(t, err)
		randomRow := rand.Intn(10000) + 1
		err = indexOpr.Delete(ctx, txn, types.MakeDatums(randomRow), kv.IntHandle(randomRow))
		require.NoError(t, err)
		_, err = indexOpr.Create(ctx, txn, types.MakeDatums(randomRow+1), kv.IntHandle(randomRow), nil)
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		err = tk.ExecToErr("admin check table admin_test")
		require.Error(t, err)
		match := r.FindStringSubmatch(err.Error())
		require.Greater(t, len(match), 0)
		handle, err := strconv.Atoi(match[1])
		require.NoError(t, err)
		require.Equalf(t, randomRow, handle, "i :%d", i)

		txn, err = store.Begin()
		require.NoError(t, err)
		err = indexOpr.Delete(ctx, txn, types.MakeDatums(randomRow+1), kv.IntHandle(randomRow))
		require.NoError(t, err)
		_, err = indexOpr.Create(ctx, txn, types.MakeDatums(randomRow), kv.IntHandle(randomRow), nil)
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		tk.MustExec("admin check table admin_test")
	}
}

func TestAdminCheckTableErrorLocateForClusterIndex(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	executor.CheckTableFastBucketSize.Store(8)

	seed := time.Now().UnixNano()
	rand := rand.New(rand.NewSource(seed))
	logutil.BgLogger().Info("random generator", zap.Int64("seed", seed))

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists admin_test")
	tk.MustExec("create table admin_test (c1 mediumint, c2 int, primary key(c1) clustered, key(c2))")
	tk.MustExec("set cte_max_recursion_depth=10000;")
	tk.MustExec("insert into admin_test with recursive cte(a, b) as (select 1, 1 union select a+1, b+1 from cte where cte.a< 10000) select * from cte;")

	// Make some corrupted index. Build the index information.
	sctx := mock.NewContext()
	sctx.Store = store
	ctx := sctx.GetTableCtx()
	is := domain.InfoSchema()
	dbName := ast.NewCIStr("test")
	tblName := ast.NewCIStr("admin_test")
	tbl, err := is.TableByName(context.Background(), dbName, tblName)
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	idxInfo := tblInfo.Indices[0]
	indexOpr, err := tables.NewIndex(tblInfo.ID, tblInfo, idxInfo)
	require.NoError(t, err)

	pattern := "handle:\\s(\\d+)"
	r := regexp.MustCompile(pattern)

	getCommonHandle := func(randomRow int) *kv.CommonHandle {
		h, err := codec.EncodeKey(ctx.GetExprCtx().GetEvalCtx().Location(), nil, types.MakeDatums(randomRow)...)
		require.NoError(t, err)
		ch, err := kv.NewCommonHandle(h)
		require.NoError(t, err)
		return ch
	}

	// Delete an index record randomly.
	for i := range 10 {
		txn, err := store.Begin()
		require.NoError(t, err)
		randomRow := rand.Intn(10000) + 1
		err = indexOpr.Delete(ctx, txn, types.MakeDatums(randomRow), getCommonHandle(randomRow))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		err = tk.ExecToErr("admin check table admin_test")
		require.Error(t, err)
		match := r.FindStringSubmatch(err.Error())
		require.Greater(t, len(match), 0)
		handle, err := strconv.Atoi(match[1])
		require.NoError(t, err)
		require.Equalf(t, randomRow, handle, "i :%d", i)
		tk.MustQuery("admin recover index admin_test c2")
		tk.MustExec("set @@tidb_enable_fast_table_check = 0")
		tk.MustExec("admin check table admin_test")
		tk.MustExec("set @@tidb_enable_fast_table_check = 1")
	}

	// Add an index record randomly on exists row.
	for i := range 10 {
		txn, err := store.Begin()
		require.NoError(t, err)
		randomRow := rand.Intn(10000) + 1
		_, err = indexOpr.Create(ctx, txn, types.MakeDatums(randomRow+1), getCommonHandle(randomRow), nil)
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		err = tk.ExecToErr("admin check table admin_test")
		require.Error(t, err)
		match := r.FindStringSubmatch(err.Error())
		require.Greater(t, len(match), 0)
		handle, err := strconv.Atoi(match[1])
		require.NoError(t, err)
		require.Equalf(t, randomRow, handle, "i :%d", i)
		txn, err = store.Begin()
		require.NoError(t, err)
		err = indexOpr.Delete(ctx, txn, types.MakeDatums(randomRow+1), getCommonHandle(randomRow))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		tk.MustExec("admin check table admin_test")
	}

	// Add an index record randomly on not exists row.
	for i := range 10 {
		txn, err := store.Begin()
		require.NoError(t, err)
		randomRow := rand.Intn(10000) + 10000
		_, err = indexOpr.Create(ctx, txn, types.MakeDatums(randomRow+1), getCommonHandle(randomRow), nil)
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		err = tk.ExecToErr("admin check table admin_test")
		require.Error(t, err)
		match := r.FindStringSubmatch(err.Error())
		require.Greater(t, len(match), 0)
		handle, err := strconv.Atoi(match[1])
		require.NoError(t, err)
		require.Equalf(t, randomRow, handle, "i :%d", i)
		txn, err = store.Begin()
		require.NoError(t, err)
		err = indexOpr.Delete(ctx, txn, types.MakeDatums(randomRow+1), getCommonHandle(randomRow))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		tk.MustExec("admin check table admin_test")
	}

	// Modify an index record randomly.
	for i := range 10 {
		txn, err := store.Begin()
		require.NoError(t, err)
		randomRow := rand.Intn(10000) + 1
		err = indexOpr.Delete(ctx, txn, types.MakeDatums(randomRow), getCommonHandle(randomRow))
		require.NoError(t, err)
		_, err = indexOpr.Create(ctx, txn, types.MakeDatums(randomRow+1), getCommonHandle(randomRow), nil)
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		err = tk.ExecToErr("admin check table admin_test")
		require.Error(t, err)
		match := r.FindStringSubmatch(err.Error())
		require.Greater(t, len(match), 0)
		handle, err := strconv.Atoi(match[1])
		require.NoError(t, err)
		require.Equalf(t, randomRow, handle, "i :%d", i)

		txn, err = store.Begin()
		require.NoError(t, err)
		err = indexOpr.Delete(ctx, txn, types.MakeDatums(randomRow+1), getCommonHandle(randomRow))
		require.NoError(t, err)
		_, err = indexOpr.Create(ctx, txn, types.MakeDatums(randomRow), getCommonHandle(randomRow), nil)
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		tk.MustExec("admin check table admin_test")
	}
}

func TestAdminCleanUpGlobalIndex(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists admin_test")

	tk.MustExec("create table admin_test (a int, b int, c int, unique key uidx_a(a) global) partition by hash(c) partitions 5")
	tk.MustExec("insert admin_test values (-10, -20, 1), (-1, -10, 2), (1, 11, 3), (2, 12, 0), (5, 15, -1), (10, 20, -2), (20, 30, -3)")
	tk.MustExec("analyze table admin_test")

	// Make some corrupted index. Build the index information.
	sctx := mock.NewContext()
	sctx.Store = store
	is := domain.InfoSchema()
	dbName := ast.NewCIStr("test")
	tblName := ast.NewCIStr("admin_test")
	tbl, err := is.TableByName(context.Background(), dbName, tblName)
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	idxInfo := tblInfo.Indices[0]
	require.True(t, idxInfo.Global)
	idx := tbl.Indices()[0]
	require.NotNil(t, idx)

	// Reduce one row of table.
	// Index count > table count, (2, 12, 0) is deleted.
	txn, err := store.Begin()
	require.NoError(t, err)
	err = txn.Delete(tablecodec.EncodeRowKey(tblInfo.GetPartitionInfo().Definitions[0].ID, kv.IntHandle(4).Encoded()))
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err))

	r := tk.MustQuery("admin cleanup index admin_test uidx_a")
	r.Check(testkit.Rows("1"))
	err = tk.ExecToErr("admin check table admin_test")
	require.NoError(t, err)
	require.Len(t, tk.MustQuery("select * from admin_test use index(uidx_a)").Rows(), 6)
}

func TestAdminRecoverGlobalIndex(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists admin_test")

	tk.MustExec("create table admin_test (a int, b int, c int, unique key uidx_a(a) global) partition by hash(c) partitions 5")
	tk.MustExec("insert admin_test values (-10, -20, 1), (-1, -10, 2), (1, 11, 3), (2, 12, 0), (5, 15, -1), (10, 20, -2), (20, 30, -3)")
	tk.MustExec("analyze table admin_test")

	// Make some corrupted index. Build the index information.
	sctx := mock.NewContext()
	sctx.Store = store
	is := domain.InfoSchema()
	dbName := ast.NewCIStr("test")
	tblName := ast.NewCIStr("admin_test")
	tbl, err := is.TableByName(context.Background(), dbName, tblName)
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	idxInfo := tblInfo.Indices[0]
	require.True(t, idxInfo.Global)
	idx := tbl.Indices()[0]
	require.NotNil(t, idx)

	indexOpr, err := tables.NewIndex(tblInfo.GetPartitionInfo().Definitions[2].ID, tblInfo, idxInfo)
	require.NoError(t, err)

	// Reduce one row of index.
	// Index count < table count, (-1, -10, 2) is deleted.
	txn, err := store.Begin()
	require.NoError(t, err)
	err = indexOpr.Delete(tk.Session().GetTableCtx(), txn, []types.Datum{types.NewIntDatum(-1)}, kv.IntHandle(2))
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	err = tk.ExecToErr("admin check table admin_test")
	require.Error(t, err)
	require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err))

	r := tk.MustQuery("admin recover index admin_test uidx_a")
	r.Check(testkit.Rows("1 7"))
	err = tk.ExecToErr("admin check table admin_test")
	require.NoError(t, err)
	require.Len(t, tk.MustQuery("select * from admin_test use index(uidx_a)").Rows(), 7)
}

func TestAdminCheckGlobalIndex(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	var enableFastCheck = []bool{false, true}
	for _, enabled := range enableFastCheck {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists admin_test")

		tk.MustExec(fmt.Sprintf("set tidb_enable_fast_table_check = %v", enabled))

		tk.MustExec("create table admin_test (a int, b int, c int, unique key uidx_a(a) global) partition by hash(c) partitions 5")
		tk.MustExec("insert admin_test values (-10, -20, 1), (-1, -10, 2), (1, 11, 3), (2, 12, 0), (5, 15, -1), (10, 20, -2), (20, 30, -3)")

		// Make some corrupted index. Build the index information.
		sctx := mock.NewContext()
		sctx.Store = store
		is := domain.InfoSchema()
		dbName := ast.NewCIStr("test")
		tblName := ast.NewCIStr("admin_test")
		tbl, err := is.TableByName(context.Background(), dbName, tblName)
		require.NoError(t, err)
		tblInfo := tbl.Meta()
		idxInfo := tblInfo.Indices[0]
		require.True(t, idxInfo.Global)
		idx := tbl.Indices()[0]
		require.NotNil(t, idx)

		// Reduce one row of table.
		// Index count > table count, (2, 12, 0) is deleted.
		txn, err := store.Begin()
		require.NoError(t, err)
		err = txn.Delete(tablecodec.EncodeRowKey(tblInfo.GetPartitionInfo().Definitions[0].ID, kv.IntHandle(4).Encoded()))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		err = tk.ExecToErr("admin check table admin_test")
		require.Error(t, err)
		require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err))
		require.ErrorContains(t, err, "[admin:8223]data inconsistency in table: admin_test, index: uidx_a, handle: 4, index-values:\"handle: 4, values: [KindInt64 2")

		indexOpr, err := tables.NewIndex(tblInfo.GetPartitionInfo().Definitions[0].ID, tblInfo, idxInfo)
		require.NoError(t, err)
		// Remove corresponding index key/value.
		// Admin check table will success.
		txn, err = store.Begin()
		require.NoError(t, err)
		err = indexOpr.Delete(tk.Session().GetTableCtx(), txn, []types.Datum{types.NewIntDatum(2)}, kv.IntHandle(4))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		tk.MustExec("admin check table admin_test")

		indexOpr, err = tables.NewIndex(tblInfo.GetPartitionInfo().Definitions[2].ID, tblInfo, idxInfo)
		require.NoError(t, err)

		// Reduce one row of index.
		// Index count < table count, (-1, -10, 2) is deleted.
		txn, err = store.Begin()
		require.NoError(t, err)
		err = indexOpr.Delete(tk.Session().GetTableCtx(), txn, []types.Datum{types.NewIntDatum(-1)}, kv.IntHandle(2))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		err = tk.ExecToErr("admin check table admin_test")
		require.Error(t, err)
		require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err))
		require.EqualError(t, err, "[admin:8223]data inconsistency in table: admin_test, index: uidx_a, handle: 2, index-values:\"\" != record-values:\"handle: 2, values: [KindInt64 -1]\"")

		// Add one row of index with inconsistent value.
		// Index count = table count, but data is different.
		txn, err = store.Begin()
		require.NoError(t, err)
		_, err = indexOpr.Create(tk.Session().GetTableCtx(), txn, []types.Datum{types.NewIntDatum(100)}, kv.IntHandle(2), nil)
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		err = tk.ExecToErr("admin check table admin_test")
		require.Error(t, err)
		if !enabled {
			require.True(t, consistency.ErrAdminCheckInconsistentWithColInfo.Equal(err))
			require.EqualError(t, err, "[executor:8134]data inconsistency in table: admin_test, index: uidx_a, col: a, handle: \"2\", index-values:\"KindInt64 100\" != record-values:\"KindInt64 -1\", compare err:<nil>")
		} else {
			require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err))
			require.EqualError(t, err, "[admin:8223]data inconsistency in table: admin_test, index: uidx_a, handle: 2, index-values:\"handle: 2, values: [KindInt64 100]\" != record-values:\"handle: 2, values: [KindInt64 -1]\"")
		}
	}
}

func TestAdminCheckGlobalIndexWithClusterIndex(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)

	getCommonHandle := func(row int) *kv.CommonHandle {
		h, err := codec.EncodeKey(tk.Session().GetSessionVars().StmtCtx.TimeZone(), nil, types.MakeDatums(row)...)
		require.NoError(t, err)
		ch, err := kv.NewCommonHandle(h)
		require.NoError(t, err)
		return ch
	}

	var enableFastCheck = []bool{false, true}
	for _, enabled := range enableFastCheck {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists admin_test")

		tk.MustExec(fmt.Sprintf("set tidb_enable_fast_table_check = %v", enabled))

		tk.MustExec("create table admin_test (a int, b int, c int, unique key uidx_a(a) global, primary key(c)) partition by hash(c) partitions 5")
		tk.MustExec("insert admin_test values (-10, -20, 1), (-1, -10, 2), (1, 11, 3), (2, 12, 0), (5, 15, -1), (10, 20, -2), (20, 30, -3)")

		// Make some corrupted index. Build the index information.
		sctx := mock.NewContext()
		sctx.Store = store
		is := domain.InfoSchema()
		dbName := ast.NewCIStr("test")
		tblName := ast.NewCIStr("admin_test")
		tbl, err := is.TableByName(context.Background(), dbName, tblName)
		require.NoError(t, err)
		tblInfo := tbl.Meta()
		idxInfo := tblInfo.Indices[0]
		require.True(t, idxInfo.Global)
		df := tblInfo.GetPartitionInfo().Definitions[0]

		// Reduce one row of table.
		// Index count > table count, (2, 12, 0) is deleted.
		txn, err := store.Begin()
		require.NoError(t, err)
		txn.Delete(tablecodec.EncodeRowKey(df.ID, kv.IntHandle(0).Encoded()))
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		err = tk.ExecToErr("admin check table admin_test")
		require.Error(t, err)
		require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err))
		require.ErrorContains(t, err, "[admin:8223]data inconsistency in table: admin_test, index: uidx_a, handle: 0, index-values:\"handle: 0, values: [KindInt64 2")

		indexOpr, err := tables.NewIndex(tblInfo.GetPartitionInfo().Definitions[0].ID, tblInfo, idxInfo)
		require.NoError(t, err)
		// Remove corresponding index key/value.
		// Admin check table will success.
		txn, err = store.Begin()
		require.NoError(t, err)
		err = indexOpr.Delete(tk.Session().GetTableCtx(), txn, []types.Datum{types.NewIntDatum(2)}, getCommonHandle(0))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		tk.MustExec("admin check table admin_test")

		indexOpr, err = tables.NewIndex(tblInfo.GetPartitionInfo().Definitions[2].ID, tblInfo, idxInfo)
		require.NoError(t, err)
		// Reduce one row of index.
		// Index count < table count, (-1, -10, 2) is deleted.
		txn, err = store.Begin()
		require.NoError(t, err)
		err = indexOpr.Delete(tk.Session().GetTableCtx(), txn, []types.Datum{types.NewIntDatum(-1)}, getCommonHandle(2))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		err = tk.ExecToErr("admin check table admin_test")
		require.Error(t, err)
		require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err))
		require.EqualError(t, err, "[admin:8223]data inconsistency in table: admin_test, index: uidx_a, handle: 2, index-values:\"\" != record-values:\"handle: 2, values: [KindInt64 -1]\"")

		// Add one row with inconsistent value.
		// Index count = table count, but data is different.
		txn, err = store.Begin()
		require.NoError(t, err)
		_, err = indexOpr.Create(tk.Session().GetTableCtx(), txn, []types.Datum{types.NewIntDatum(100)}, getCommonHandle(2), nil)
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		err = tk.ExecToErr("admin check table admin_test")
		require.Error(t, err)
		if !enabled {
			require.True(t, consistency.ErrAdminCheckInconsistentWithColInfo.Equal(err))
			require.EqualError(t, err, "[executor:8134]data inconsistency in table: admin_test, index: uidx_a, col: a, handle: \"2\", index-values:\"KindInt64 100\" != record-values:\"KindInt64 -1\", compare err:<nil>")
		} else {
			require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err))
			require.EqualError(t, err, "[admin:8223]data inconsistency in table: admin_test, index: uidx_a, handle: 2, index-values:\"handle: 2, values: [KindInt64 100]\" != record-values:\"handle: 2, values: [KindInt64 -1]\"")
		}
	}
}

func TestAdminCheckGlobalIndexDuringDDL(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	var schemaMap = make(map[model.SchemaState]struct{})

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	onJobUpdatedExportedFunc := func(job *model.Job) {
		schemaMap[job.SchemaState] = struct{}{}
		_, err := tk1.Exec("admin check table admin_test")
		assert.NoError(t, err)
	}

	// check table after delete some index key/value pairs.
	ddl.MockDMLExecution = func() {
		_, err := tk1.Exec("admin check table admin_test")
		assert.NoError(t, err)
	}

	batchSize := 32
	tk.MustExec(fmt.Sprintf("set @@tidb_ddl_reorg_batch_size = %d", batchSize))

	var enableFastCheck = []bool{false, true}
	for _, enabled := range enableFastCheck {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists admin_test")

		tk.MustExec(fmt.Sprintf("set tidb_enable_fast_table_check = %v", enabled))

		tk.MustExec("create table admin_test (a int, b int, c int, unique key uidx_a(a) global, primary key(c)) partition by hash(c) partitions 5")
		tk.MustExec("insert admin_test values (-10, -20, 1), (-1, -10, 2), (1, 11, 3), (2, 12, 0), (5, 15, -1), (10, 20, -2), (20, 30, -3)")
		for i := 1; i <= batchSize*2; i++ {
			tk.MustExec(fmt.Sprintf("insert admin_test values (%d, %d, %d)", i*5+1, i, i*5+1))
		}

		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", onJobUpdatedExportedFunc)
		require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockDMLExecution", "1*return(true)->return(false)"))
		tk.MustExec("alter table admin_test truncate partition p1")
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockDMLExecution"))
		testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")

		// Should have 4 different schema states, `none`, `writeOnly`, `deleteOnly`, `deleteReorg`
		require.Len(t, schemaMap, 4)
		for ss := range schemaMap {
			delete(schemaMap, ss)
		}
	}
}

func TestAdminCheckGeneratedColumns(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("DROP TABLE IF EXISTS t")
	tk.MustExec("CREATE TABLE t(pk int PRIMARY KEY CLUSTERED, val int, gen int GENERATED ALWAYS AS (val * pk) VIRTUAL, KEY idx_gen(gen))")
	tk.MustExec("INSERT INTO t(pk, val) VALUES (2, 5)")
	tk.MustExec("ADMIN CHECK TABLE t")

	// Make some corrupted index. Build the index information.
	sctx := mock.NewContext()
	sctx.Store = store
	ctx := sctx.GetTableCtx()
	is := domain.InfoSchema()
	dbName := ast.NewCIStr("test")
	tblName := ast.NewCIStr("t")
	tbl, err := is.TableByName(context.Background(), dbName, tblName)
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	idxInfo := tblInfo.Indices[0]
	tk.Session().GetSessionVars().IndexLookupSize = 3
	tk.Session().GetSessionVars().MaxChunkSize = 3

	// Simulate inconsistent index column
	indexOpr, err := tables.NewIndex(tblInfo.ID, tblInfo, idxInfo)
	require.NoError(t, err)
	txn, err := store.Begin()
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums(10), kv.IntHandle(2))
	require.NoError(t, err)
	_, err = indexOpr.Create(ctx, txn, types.MakeDatums(5), kv.IntHandle(2), nil)
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)

	for _, enabled := range []bool{false, true} {
		tk.MustExec(fmt.Sprintf("set tidb_enable_fast_table_check = %v", enabled))
		err = tk.ExecToErr("admin check table t")
		require.Error(t, err)
	}
}

func TestFastAdminCheckWithError(t *testing.T) {
	store := testkit.CreateMockStore(t)

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/mockFastCheckTableError", "return(true)")

	// Create a table with number of indexes larger than the worker pool size in check executor.
	// And the admin check shouldn't be blocked when meeting error.
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists admin_test")
	tk.MustExec(`
		create table admin_test (c1 int, c2 int,
		key idx1(c1), key idx2(c1), key idx3(c1), key idx4(c1), key idx5(c1),
		key idx6(c1), key idx7(c1), key idx8(c1), key idx9(c1), key idx10(c1))
	`)
	tk.MustExecToErr("admin check table admin_test")
}

func TestFastAdminCheckQuickPassSkipBucketed(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set tidb_enable_fast_table_check = 1")

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (id int primary key, k int, key(k))")
	tk.MustExec("insert into t values (1, 1), (2, 2), (3, 3)")

	// If this failpoint is hit, it means we entered the bucketed refinement path.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/mockFastCheckTableBucketedCalled", "return(true)")

	// Consistent case: should exit from global checksum quick pass and not enter bucketed refinement.
	tk.MustExec("admin check table t")

	// Inconsistent case: should fall back to bucketed refinement (failpoint triggers).
	sctx := mock.NewContext()
	sctx.Store = store
	ctx := sctx.GetTableCtx()
	is := domain.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	idxInfo := tblInfo.Indices[0]
	indexOpr, err := tables.NewIndex(tblInfo.ID, tblInfo, idxInfo)
	require.NoError(t, err)

	txn, err := store.Begin()
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums(1), kv.IntHandle(1))
	require.NoError(t, err)
	require.NoError(t, txn.Commit(context.Background()))

	err = tk.ExecToErr("admin check table t")
	require.Error(t, err)
	require.EqualError(t, err, "mock fast check table bucketed called")
}

func TestFastAdminCheckIndexNameWithBacktick(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set tidb_enable_fast_table_check = 1")

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (id int primary key, k int, key ```idx`(k))")
	tk.MustExec("insert into t values (1, 1), (2, 2), (3, 3)")

	// Consistent table: only the global checksum queries run.
	tk.MustExec("admin check table t")
	tk.MustExec("admin check index t ```idx`")

	// Delete one index record so the check falls back to the bucketed
	// comparison and then to the query that locates the broken row.
	sctx := mock.NewContext()
	sctx.Store = store
	ctx := sctx.GetTableCtx()
	is := domain.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	idxInfo := tblInfo.FindIndexByName("`idx")
	require.NotNil(t, idxInfo)
	indexOpr, err := tables.NewIndex(tblInfo.ID, tblInfo, idxInfo)
	require.NoError(t, err)

	txn, err := store.Begin()
	require.NoError(t, err)
	err = indexOpr.Delete(ctx, txn, types.MakeDatums(1), kv.IntHandle(1))
	require.NoError(t, err)
	require.NoError(t, txn.Commit(context.Background()))

	err = tk.ExecToErr("admin check table t")
	require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err), "got %v", err)
}

func TestAdminCheckTableWithEnumAndPointGet(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// Test 1: Table with enum column and unique index
	// This scenario can generate PointGet plan
	tk.MustExec("drop table if exists admin_test")
	tk.MustExec("create table admin_test (id int primary key, status enum('active', 'inactive', 'pending'), unique key uk_status(status))")
	tk.MustExec("insert into admin_test values (1, 'active'), (2, 'inactive'), (3, 'pending')")

	// Verify that a query with unique index on enum column generates PointGet plan
	rows := tk.MustQuery("explain select * from admin_test use index(uk_status) where status = 'active'").Rows()
	hasPointGet := false
	hasIndexAccess := false
	for _, row := range rows {
		planType := fmt.Sprintf("%v", row[0])
		if strings.Contains(planType, "Point_Get") || strings.Contains(planType, "PointGet") {
			hasPointGet = true
			// Verify that access object contains ", index:" to ensure it's using secondary index
			if len(row) > 3 {
				accessObject := fmt.Sprintf("%v", row[3])
				if strings.Contains(accessObject, ", index:") {
					hasIndexAccess = true
				}
			}
			break
		}
	}
	// This verifies that the scenario actually generates PointGet plan with index access
	require.True(t, hasPointGet, "Expected PointGet plan for unique index query on enum column")
	require.True(t, hasIndexAccess, "Expected PointGet plan to use secondary index (access object should contain ', index:')")

	// Fast check mode - this is where verifyIndexSideQuery is called
	tk.MustExec("set tidb_enable_fast_table_check = 1")
	// This should pass with the fix (would fail without fix when running with --tags=intest)
	tk.MustExec("admin check table admin_test")
	tk.MustExec("admin check index admin_test uk_status")

	// Regular check mode - for comparison
	tk.MustExec("set tidb_enable_fast_table_check = 0")
	tk.MustExec("admin check table admin_test")
	tk.MustExec("admin check index admin_test uk_status")

	// Test 2: Table with unique index (can also generate PointGet)
	tk.MustExec("drop table if exists admin_test")
	tk.MustExec("create table admin_test (id int primary key, name varchar(50), unique key uk_name(name))")
	tk.MustExec("insert into admin_test values (1, 'alice'), (2, 'bob'), (3, 'charlie')")

	tk.MustExec("set tidb_enable_fast_table_check = 1")
	tk.MustExec("admin check table admin_test")
	tk.MustExec("admin check index admin_test uk_name")

	tk.MustExec("set tidb_enable_fast_table_check = 0")
	tk.MustExec("admin check table admin_test")
	tk.MustExec("admin check index admin_test uk_name")

	// Test 3: Composite unique index with enum (can generate BatchPointGet)
	tk.MustExec("drop table if exists admin_test")
	tk.MustExec("create table admin_test (id int, type enum('A', 'B', 'C'), value int, unique key uk_composite(id, type))")
	tk.MustExec("insert into admin_test values (1, 'A', 100), (2, 'B', 200), (3, 'C', 300)")

	// Verify that a query with composite unique index can generate BatchPointGet plan
	rows = tk.MustQuery("explain select * from admin_test use index(uk_composite) where id in (1, 2) and type = 'A'").Rows()
	hasBatchPointGet := false
	for _, row := range rows {
		planType := fmt.Sprintf("%v", row[0])
		if strings.Contains(planType, "Batch_Point_Get") || strings.Contains(planType, "BatchPointGet") {
			hasBatchPointGet = true
			break
		}
	}
	// This verifies that the scenario can generate BatchPointGet plan
	// Note: optimizer may choose different plans depending on data, so we don't require.True here
	// The important thing is that IF BatchPointGet is used, it should be recognized
	if hasBatchPointGet {
		t.Logf("BatchPointGet plan detected for composite unique index query")
	}

	tk.MustExec("set tidb_enable_fast_table_check = 1")
	tk.MustExec("admin check table admin_test")
	tk.MustExec("admin check index admin_test uk_composite")

	tk.MustExec("set tidb_enable_fast_table_check = 0")
	tk.MustExec("admin check table admin_test")
	tk.MustExec("admin check index admin_test uk_composite")

	// Clean up
	tk.MustExec("set tidb_enable_fast_table_check = default")

	// Test 4: Direct test to verify PointGet with index access is recognized
	// This test creates a scenario where a simple query (not aggregation) generates PointGet
	// to ensure the verifyIndexSideQuery logic works correctly
	tk.MustExec("drop table if exists admin_test")
	tk.MustExec("create table admin_test (id int primary key, code varchar(10), unique key uk_code(code))")
	tk.MustExec("insert into admin_test values (1, 'A001'), (2, 'A002'), (3, 'A003')")

	// Verify PointGet plan with index access
	rows = tk.MustQuery("explain select * from admin_test use index(uk_code) where code = 'A001'").Rows()
	hasPointGet4 := false
	hasIndexAccess4 := false
	for _, row := range rows {
		planType := fmt.Sprintf("%v", row[0])
		if strings.Contains(planType, "Point_Get") || strings.Contains(planType, "PointGet") {
			hasPointGet4 = true
			if len(row) > 3 {
				accessObject := fmt.Sprintf("%v", row[3])
				if strings.Contains(accessObject, ", index:") {
					hasIndexAccess4 = true
				}
			}
			break
		}
	}
	require.True(t, hasPointGet4, "Expected PointGet plan for unique index query")
	require.True(t, hasIndexAccess4, "Expected PointGet plan to use secondary index")

	// Test BatchPointGet with index access
	rows = tk.MustQuery("explain select * from admin_test use index(uk_code) where code in ('A001', 'A002')").Rows()
	hasBatchPointGet4 := false
	hasIndexAccess4Batch := false
	for _, row := range rows {
		planType := fmt.Sprintf("%v", row[0])
		if strings.Contains(planType, "Batch_Point_Get") || strings.Contains(planType, "BatchPointGet") {
			hasBatchPointGet4 = true
			if len(row) > 3 {
				accessObject := fmt.Sprintf("%v", row[3])
				if strings.Contains(accessObject, ", index:") {
					hasIndexAccess4Batch = true
				}
			}
			break
		}
	}
	require.True(t, hasBatchPointGet4, "Expected BatchPointGet plan for unique index IN query")
	require.True(t, hasIndexAccess4Batch, "Expected BatchPointGet plan to use secondary index")

	// Run admin check to ensure it works with the fix
	tk.MustExec("set tidb_enable_fast_table_check = 1")
	tk.MustExec("admin check table admin_test")
	tk.MustExec("admin check index admin_test uk_code")
}

func TestFastCheckTableConcurrent(t *testing.T) {
	// This test verifies that concurrent execution of admin check table works correctly.
	// Note: The data race in ExecDetails (fixed by using ContextWithInitializedExecDetails
	// in getCheckSum) cannot be detected in unit tests because mocktikv doesn't trigger
	// the network traffic writes to ExecDetails that happen in real TiKV environments.
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_concurrent")
	tk.MustExec("create table t_concurrent (id int primary key, val int, key idx_val(val))")

	// Insert enough data to trigger parallel execution in checkIndexWorker
	for i := 0; i < 100; i++ {
		tk.MustExec(fmt.Sprintf("insert into t_concurrent values (%d, %d)", i, i*10))
	}

	tk.MustExec("set tidb_enable_fast_table_check = 1")

	// Run multiple admin check table concurrently
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tkConcurrent := testkit.NewTestKit(t, store)
			tkConcurrent.MustExec("use test")
			tkConcurrent.MustExec("set tidb_enable_fast_table_check = 1")
			tkConcurrent.MustExec("admin check table t_concurrent")
		}()
	}
	wg.Wait()
}

func TestFastAdminCheckPropagateSessionVarsToSysSession(t *testing.T) {
	store := testkit.CreateMockStore(t)

	const (
		expectedMemQuotaQuery           = int64(2 * 1024 * 1024 * 1024)
		expectedDistSQLScanConcurrency  = 7
		expectedExecutorConcurrency     = 9
		expectedMaxExecutionTimeMS      = uint64(10 * 60 * 1000)
		expectedTiKVClientReadTimeoutMS = uint64(10 * 60 * 1000)
	)

	var called atomic.Bool

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/fastCheckTableAfterInitSessCtx", func(sysVars *variable.SessionVars, _ *error) {
		called.Store(true)
		assert.Equal(t, expectedMemQuotaQuery, sysVars.MemQuotaQuery)
		assert.NotNil(t, sysVars.MemTracker)
		assert.Equal(t, expectedMemQuotaQuery, sysVars.MemTracker.GetBytesLimit())
		assert.Equal(t, expectedDistSQLScanConcurrency, sysVars.DistSQLScanConcurrency())
		assert.Equal(t, expectedExecutorConcurrency, sysVars.ExecutorConcurrency)
		assert.Equal(t, expectedMaxExecutionTimeMS, sysVars.MaxExecutionTime)
		assert.Equal(t, expectedTiKVClientReadTimeoutMS, sysVars.TiKVClientReadTimeout)
	})

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set tidb_enable_fast_table_check = 1")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (id int primary key, k int, key(k))")
	tk.MustExec("insert into t values (1, 1)")

	tk.MustExec(fmt.Sprintf("set @@tidb_mem_quota_query = %d", expectedMemQuotaQuery))
	tk.MustExec(fmt.Sprintf("set @@tidb_distsql_scan_concurrency = %d", expectedDistSQLScanConcurrency))
	tk.MustExec(fmt.Sprintf("set @@tidb_executor_concurrency = %d", expectedExecutorConcurrency))
	tk.MustExec(fmt.Sprintf("set @@max_execution_time = %d", expectedMaxExecutionTimeMS))
	tk.MustExec(fmt.Sprintf("set @@tikv_client_read_timeout = %d", expectedTiKVClientReadTimeoutMS))

	tk.MustExec("admin check table t")
	require.True(t, called.Load(), "failpoint callback not triggered")

	tk.MustExec("set time_zone = 'SYSTEM'")
	tk.MustExec("create table t_partial (id int primary key, ts timestamp, key idx(id) where ts = '2025-01-01 08:00:00')")
	// These instants are 08:00 in UTC and +08:00 respectively. Write both in
	// the system time zone so index membership agrees with the ordinary checker.
	tk.MustExec("insert into t_partial values (1, from_unixtime(1735718400)), (2, from_unixtime(1735689600))")
	for _, tz := range []string{"+00:00", "+08:00"} {
		tk.MustExec("set time_zone = ?", tz)
		tk.MustExec("admin check index t_partial idx")
	}
}

func TestFastAdminCheckMVHashPushdown(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set tidb_enable_fast_table_check = on, tidb_executor_concurrency = 4")
	oldSize := executor.CheckTableFastBucketSize.Swap(2)
	defer executor.CheckTableFastBucketSize.Store(oldSize)

	tk.MustExec(`create table t (j json, flag int, id int primary key,
		index m ((cast(j->'$.tags' as signed array))) where flag = 1)`)
	tk.MustExec(`insert into t with recursive s as (select 1 n union all select n+1 from s where n<512)
		select json_object('tags', json_array(n,n,n+1,n+2)), n%3<>0, n from s`)
	for _, shift := range []int{512, 1024, 2048} {
		tk.MustExec("insert into t select j, flag, id+? from t", shift)
	}
	tk.MustExec("admin check index t m")
	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	idx := tbl.Meta().Indices[0].Clone()
	idx.MVIndex = false
	op, err := tables.NewIndex(tbl.Meta().ID, tbl.Meta(), idx)
	require.NoError(t, err)
	txn, err := store.Begin()
	require.NoError(t, err)
	require.NoError(t, op.Delete(mock.NewContext().GetTableCtx(), txn, types.MakeDatums(int64(5)), kv.IntHandle(5)))
	require.NoError(t, txn.Commit(context.Background()))

	const switcher = "github.com/pingcap/tidb/pkg/expression/PushDownTestSwitcher"
	var localScans int32
	for _, mode := range []string{"push", "local", "fallback"} {
		switch mode {
		case "local":
			testfailpoint.Enable(t, switcher, `return("")`)
		case "fallback":
			// Allow handle hashing but avoid caching a JSON projection across passes.
			testfailpoint.Enable(t, switcher, `return("eq,mod,crc32,md5,concat_ws,cast")`)
		}
		var scans, filtered [2]atomic.Int32
		ctx := context.WithValue(context.Background(), "CheckSelectRequestHook", func(req *kv.Request) {
			var dag tipb.DAGRequest
			if !assert.NoError(t, dag.Unmarshal(req.Data)) {
				return
			}
			side := 0
			if dag.Executors[0].IdxScan != nil {
				side = 1
			}
			round := scans[side].Add(1)
			proj := dag.Executors[len(dag.Executors)-1].Projection.GetExprs()
			if mode == "local" || (mode == "fallback" && round > 3) {
				assert.Empty(t, proj)
				assert.Len(t, dag.Executors, 1)
				return
			}
			if mode == "push" && side == 0 {
				assert.True(t, slices.ContainsFunc(proj, func(e *tipb.Expr) bool { return e.Sig == tipb.ScalarFuncSig_JsonExtractSig }))
			}
			if round == 1 {
				return
			}
			if assert.NotEmpty(t, proj) {
				assert.Equal(t, tipb.ScalarFuncSig_CRC32, proj[len(proj)-1].Sig)
				assert.Len(t, dag.OutputOffsets, len(proj))
			}
			if round > 2 {
				conds := dag.Executors[1].Selection.GetConditions()
				if assert.NotEmpty(t, conds) {
					eq := conds[len(conds)-1]
					assert.Equal(t, tipb.ScalarFuncSig_EQInt, eq.Sig)
					assert.Equal(t, tipb.ScalarFuncSig_ModIntUnsignedUnsigned, eq.Children[0].Sig)
					assert.Equal(t, tipb.ScalarFuncSig_CRC32, eq.Children[0].Children[0].Sig)
					_, divisor, err := codec.DecodeUint(eq.Children[0].Children[1].Val)
					if assert.NoError(t, err) {
						assert.Equal(t, uint64(1)<<(round-2), divisor)
					}
					filtered[side].Add(1)
					if mode == "fallback" && side == 0 && round == 3 {
						// Both sides of this pass are already built. Force the next pass to restart locally.
						testfailpoint.Enable(t, switcher, `return("")`)
					}
				}
			}
		})
		_, err = tk.ExecWithContext(ctx, "admin check index t m")
		require.True(t, consistency.ErrAdminCheckInconsistent.Equal(err), err)
		require.Contains(t, err.Error(), "handle: 5")
		require.Equal(t, scans[0].Load(), scans[1].Load())
		if mode == "push" {
			require.GreaterOrEqual(t, filtered[0].Load(), int32(2))
			require.Equal(t, filtered[0].Load(), filtered[1].Load())
		} else {
			testfailpoint.Disable(t, switcher)
			if mode == "local" {
				localScans = scans[0].Load()
			} else {
				require.Equal(t, int32(1), filtered[0].Load())
				require.Equal(t, int32(1), filtered[1].Load())
				// Both runs share the initial checksum scan. Fallback adds two pushed bucket passes.
				require.Equal(t, localScans+2, scans[0].Load())
			}
		}
	}

	tk.MustExec(`create table p (k varchar(16), j json, primary key(k(3)) clustered, index m ((cast(j as signed array))))`)
	tk.MustExec(`insert into p values ('abcdef','[1,2]')`)
	tk.MustExec(`create table g (id int primary key, j json, unique index m ((cast(j as unsigned array))) global) partition by hash(id) partitions 2`)
	tk.MustExec(`insert into g values (1,'[1,2]'),(2,'[3,4]')`)
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/forceAdminCheckBucketed", "return(true)")
	checkLocalHashing := func(t *testing.T, sql string) {
		t.Helper()
		var indexes atomic.Int32
		ctx := context.WithValue(context.Background(), "CheckSelectRequestHook", func(req *kv.Request) {
			var dag tipb.DAGRequest
			if assert.NoError(t, dag.Unmarshal(req.Data)) {
				assert.Len(t, dag.Executors, 1, "expected a scan without projection")
				if dag.Executors[0].IdxScan != nil {
					indexes.Add(1)
				}
			}
		})
		tk.MustExecWithContext(ctx, sql)
		// The forced bucket pass must run after the initial checksum scan.
		require.Equal(t, int32(2), indexes.Load())
	}
	for _, name := range []string{"p", "g"} {
		checkLocalHashing(t, "admin check index "+name+" m")
	}
	t.Run("SET column prevents hash pushdown", func(t *testing.T) {
		tk.MustExec(`create table mv_set (id int primary key, s set('a','b','c'), j json,
			key idx (s, (cast(j as unsigned array))))`)
		tk.MustExec(`insert into mv_set values (1, 'a,c', '[1,2]')`)
		checkLocalHashing(t, "admin check table mv_set")
	})
}

func TestFastAdminCheckMVOOMCancel(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_enable_fast_table_check = on")
	origOOMAction := tk.MustQuery("select @@global.tidb_mem_oom_action").Rows()[0][0].(string)
	tk.MustExec("set global tidb_mem_oom_action = 'CANCEL'")
	t.Cleanup(func() {
		tk.MustExec(fmt.Sprintf("set global tidb_mem_oom_action = '%s'", origOOMAction))
	})

	tk.MustExec(`create table t_mv_oom (
		id int primary key,
		j json,
		key idx_mv ((cast(j as signed array)))
	)`)
	tk.MustExec(`insert into t_mv_oom (id, j)
		with recursive
			a(x) as (select 0 union all select x + 1 from a where x < 99),
			b(y) as (select 0 union all select y + 1 from b where y < 99)
		select 1, json_arrayagg(x * 100 + y) from a cross join b`)

	// Control: normal quota succeeds with single-worker path.
	tk.MustExec("set session tidb_executor_concurrency = 1, tidb_mem_quota_query = 1073741824")
	tk.MustExec("admin check index t_mv_oom idx_mv")
	tk.MustExec("admin check table t_mv_oom")

	panicCounter := metrics.PanicCounter.WithLabelValues("fast_check_table")
	checkOOM := func(sql string) {
		before := promtestutil.ToFloat64(panicCounter)
		err := tk.ExecToErr(sql)
		require.True(t, exeerrors.ErrMemoryExceedForQuery.Equal(err), "sql=%s err=%v", sql, err)
		require.Equal(t, before, promtestutil.ToFloat64(panicCounter), "sql=%s incremented fast_check_table panic counter", sql)
	}

	// Both multi-worker (concurrency=4) and single-worker (concurrency=1) must
	// return ErrMemoryExceedForQuery (8175) without incrementing the panic counter.
	for _, conc := range []int{4, 1} {
		tk.MustExec(fmt.Sprintf("set session tidb_executor_concurrency = %d, tidb_mem_quota_query = 150000", conc))
		checkOOM("admin check index t_mv_oom idx_mv")
		checkOOM("admin check table t_mv_oom")
	}

	// Multi-index table where per-index chunk worker concurrency rounds to 1
	// (executor_concurrency=2 with 2 indexes => chunkWorkerConcurrency() == 1).
	tk.MustExec(`create table t_mv_oom2 (
		id int primary key,
		j1 json,
		j2 json,
		key idx_mv1 ((cast(j1 as signed array))),
		key idx_mv2 ((cast(j2 as signed array)))
	)`)
	tk.MustExec("set session tidb_mem_quota_query = 1073741824")
	tk.MustExec("insert into t_mv_oom2 select id, j, j from t_mv_oom")
	tk.MustExec("set session tidb_executor_concurrency = 2, tidb_mem_quota_query = 150000")
	checkOOM("admin check table t_mv_oom2")

	// Verify chunk and virtual-column memory tracking on the single-worker path
	// when per-row key deduplication stays below mvRowSeenKeysMemBatch (64 KiB).
	tk.MustExec("set session tidb_mem_quota_query = 1073741824")
	tk.MustExec(`create table t_mv_chunk_oom (
		id int primary key,
		j json,
		key idx_mv ((cast(j as signed array)))
	)`)
	tk.MustExec(`insert into t_mv_chunk_oom (id, j)
		with recursive
			a(x) as (select 0 union all select x + 1 from a where x < 39),
			b(y) as (select 0 union all select y + 1 from b where y < 49)
		select 1, json_arrayagg(x * 50 + y) from a cross join b`)
	for _, conc := range []int{4, 1} {
		tk.MustExec(fmt.Sprintf("set session tidb_executor_concurrency = %d, tidb_mem_quota_query = 24000", conc))
		checkOOM("admin check index t_mv_chunk_oom idx_mv")
	}
}
