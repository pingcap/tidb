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
	"testing"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/ingest"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/domain/serverinfo"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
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
			tk.MustExec("insert into standalone_ts values (2, 20, null)")
			tk.MustExec("set time_zone = '+08:00'")

			// UTC-normalized TIMESTAMP predicates succeed on transactional backfill (unistore).
			tk.MustExec("create unique index idx_ts_eq on standalone_ts(k) where ts = '2025-07-28 08:00:00'")
			tk.MustExec("create unique index idx_ts_ge on standalone_ts(k) where ts >= '2025-07-28 08:00:00'")
			tk.MustExec("create unique index idx_ts_rev on standalone_ts(k) where '2025-07-28 08:00:00' <= ts")
			showCreate := tk.MustQuery("show create table standalone_ts").Rows()[0][1].(string)
			require.Contains(t, showCreate, "WHERE `ts` = _utf8mb4'2025-07-28 00:00:00+00:00'")
			require.Contains(t, showCreate, "WHERE `ts` >= _utf8mb4'2025-07-28 00:00:00+00:00'")
			require.Contains(t, showCreate, "WHERE _utf8mb4'2025-07-28 00:00:00+00:00' <= `ts`")

			// Row 1 (2025-07-28 00:00:00 UTC) was backfilled; matching writes in other TZs conflict while earlier instants do not.
			tk.MustExec("set time_zone = '-05:00'")
			tk.MustGetDBError("insert into standalone_ts values (3, 10, '2025-07-27 19:00:00')", kv.ErrKeyExists)
			tk.MustExec("insert into standalone_ts values (4, 10, '2025-07-27 18:59:59')")
			tk.MustExec("set time_zone = '+00:00'")
			tk.MustGetDBError("insert into standalone_ts values (5, 10, '2025-07-28 00:00:00')", kv.ErrKeyExists)

			// NULL predicates remain supported as well.
			tk.MustExec("create unique index idx_not_null on standalone_ts(id) where ts is not null")
			tk.MustExec("create unique index idx_null on standalone_ts(k) where ts is null")
			tk.MustExec("create index idx_ts_key on standalone_ts(ts) where k > 0")
			tk.MustGetDBError("insert into standalone_ts values (6, 20, null)", kv.ErrKeyExists)

			tk.MustExec("set tidb_enable_fast_table_check = on")
			for _, tz := range []string{"+00:00", "+08:00", "-05:00"} {
				tk.MustExec("set time_zone = '" + tz + "'")
				tk.MustExec("admin check table standalone_ts")
			}
			tk.MustExec("set time_zone = default")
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

	// Test temporal column validation and canonical normalization regardless of session sql_mode.
	tk.MustExec("set time_zone = '+08:00'")
	defer tk.MustExec("set time_zone = default")
	temporalCases := []struct {
		colType            string
		allowed            []string
		expectedNormalized map[string]string
		rejected           []string
	}{
		{
			colType: "timestamp",
			allowed: []string{"'2025-07-28 12:34:56'", "'2025-07-28'", "'2025-07-28 12:34:56.123'", "'2025-07-28 12:34:56+08:00'"},
			expectedNormalized: map[string]string{
				"'2025-07-28 12:34:56'":     "'2025-07-28 04:34:56+00:00'",
				"'2025-07-28'":              "'2025-07-27 16:00:00+00:00'",
				"'2025-07-28 12:34:56.123'": "'2025-07-28 04:34:56.123+00:00'",
			},
			rejected: []string{"1", "1.0", "true", "null", "'12:34:56'", "'0000-00-00 00:00:00'", "'0000-00-00 12:00:00'", "'2025-02-30 00:00:00'", "'1969-12-31 23:59:59'", "'2038-01-20 00:00:00'", "'2025-07-28 garbage'"},
		},
		{
			colType: "datetime",
			allowed: []string{"'2025-07-28 12:34:56'", "'2025-07-28'", "'2026-01-01 00:00:00+00:00'"},
			expectedNormalized: map[string]string{
				"'2025-07-28'":                "'2025-07-28'",
				"'2026-01-01 00:00:00+00:00'": "'2026-01-01 08:00:00'",
			},
			rejected: []string{"1", "1.0", "true", "null", "'12:34:56'", "'0000-00-00 00:00:00'", "'2025-02-30 00:00:00'", "'2025-00-01 00:00:00'", "'not-a-date'"},
		},
		{
			colType: "date",
			allowed: []string{"'2025-07-28'", "'2025-07-28 12:34:56'", "'2026-01-01 00:00:00+00:00'"},
			expectedNormalized: map[string]string{
				"'2025-07-28'":                "'2025-07-28'",
				"'2026-01-01 00:00:00+00:00'": "'2026-01-01 08:00:00'",
				"'2025-12-31 16:00:00+00:00'": "'2026-01-01'",
			},
			rejected: []string{"1", "1.0", "true", "null", "'12:34:56'", "'0000-00-00'", "'2025-02-30'"},
		},
		{
			colType: "time",
			allowed: []string{"'12:34:56'", "'-100:00:00'", "'12:34:56.5'", "'12:34:56.500'", "'2025-07-28 12:34:56'", "'2026-01-01 00:00:00+00:00'"},
			expectedNormalized: map[string]string{
				"'2026-01-01 00:00:00+00:00'": "'08:00:00'",
				"'2025-07-28 12:34:56'":       "'2025-07-28 12:34:56'",
				"'12:34:56.500'":              "'12:34:56.500'",
			},
			rejected: []string{"1", "1.0", "true", "null", "'2025-07-28'", "'900:00:00'", "'not-a-time'"},
		},
	}
	for _, tc := range temporalCases {
		checkColumnTypes([]string{tc.colType}, tc.allowed, true)
		checkColumnTypes([]string{tc.colType}, tc.rejected, false)
		for rawLit, wantLit := range tc.expectedNormalized {
			tk.MustExec("drop table if exists t;")
			tk.MustExec(fmt.Sprintf("create table t (a %s, b int, key idx_b(b) where a = %s);", tc.colType, rawLit))
			show := tk.MustQuery("show create table t").Rows()[0][1].(string)
			require.Contains(t, show, "WHERE `a` = _utf8mb4"+wantLit)
			tk.MustExec("drop table t;")
		}
	}
	// ALLOW_INVALID_DATES and ALTER TABLE ADD INDEX also enforce temporal literal validation.
	tk.MustExec("set sql_mode = 'ALLOW_INVALID_DATES'")
	tk.MustGetDBError("create table t_invalid_mode (ts timestamp, b int, key(b) where ts < '2025-02-30 00:00:00')", dbterror.ErrUnsupportedAddPartialIndex)
	tk.MustGetDBError("create table t_invalid_mode (dt datetime, b int, key(b) where dt < '0000-00-00 00:00:00')", dbterror.ErrUnsupportedAddPartialIndex)
	tk.MustExec("create table t_alter_bad (b int, dt datetime)")
	tk.MustGetDBError("alter table t_alter_bad add index idx_b(b) where dt > '2025-02-30 00:00:00'", dbterror.ErrUnsupportedAddPartialIndex)
	tk.MustExec("set sql_mode = default")
	// DST spring-forward gap in America/New_York is rejected at DDL time.
	tk.MustExec("set time_zone = 'America/New_York'")
	tk.MustGetDBError("create table t_dst_gap (ts timestamp, b int, key(b) where ts >= '2025-03-09 02:30:00')", dbterror.ErrUnsupportedAddPartialIndex)
	tk.MustExec("set time_zone = '+08:00'")

	// test comparing between enum/set column and int/string constant is allowed.
	enumSetColumnTypes := []string{"enum('a', 'b', 'c')", "set('a', 'b', 'c')"}
	allowedLiterals := []string{"1", "'1'", "'a'"}
	notAllowedLiterals := []string{"1.0", "null"}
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
