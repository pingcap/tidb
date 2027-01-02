// Copyright 2022 PingCAP, Inc.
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
	"math"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/server"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/external"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	contextutil "github.com/pingcap/tidb/pkg/util/context"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

const tiflashReplicaLease = 600 * time.Millisecond

func TestSetTableFlashReplica(t *testing.T) {
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount", `return(true)`))
	store := testkit.CreateMockStoreWithSchemaLease(t, tiflashReplicaLease)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_flash(a int, b int)")

	tbl := external.GetTableByName(t, tk, "test", "t_flash")
	require.Nil(t, tbl.Meta().TiFlashReplica)

	tk.MustExec("alter table t_flash set tiflash replica 2 location labels 'a','b';")
	tbl = external.GetTableByName(t, tk, "test", "t_flash")
	require.NotNil(t, tbl.Meta().TiFlashReplica)
	require.Equal(t, uint64(2), tbl.Meta().TiFlashReplica.Count)
	require.Equal(t, "a,b", strings.Join(tbl.Meta().TiFlashReplica.LocationLabels, ","))

	tk.MustExec("alter table t_flash set tiflash replica 0")
	tbl = external.GetTableByName(t, tk, "test", "t_flash")
	require.Nil(t, tbl.Meta().TiFlashReplica)

	// Test set tiflash replica for partition table.
	tk.MustExec("drop table if exists t_flash;")
	tk.MustExec("create table t_flash(a int, b int) partition by hash(a) partitions 3")
	tk.MustExec("alter table t_flash set tiflash replica 2 location labels 'a','b';")
	tbl = external.GetTableByName(t, tk, "test", "t_flash")
	require.NotNil(t, tbl.Meta().TiFlashReplica)
	require.Equal(t, uint64(2), tbl.Meta().TiFlashReplica.Count)
	require.Equal(t, "a,b", strings.Join(tbl.Meta().TiFlashReplica.LocationLabels, ","))

	// Use table ID as physical ID, mock for partition feature was not enabled.
	err := domain.GetDomain(tk.Session()).DDLExecutor().UpdateTableReplicaInfo(tk.Session(), tbl.Meta().ID, true)
	require.NoError(t, err)
	tbl = external.GetTableByName(t, tk, "test", "t_flash")
	require.NotNil(t, tbl.Meta().TiFlashReplica)
	require.True(t, tbl.Meta().TiFlashReplica.Available)
	require.Len(t, tbl.Meta().TiFlashReplica.AvailablePartitionIDs, 0)

	err = domain.GetDomain(tk.Session()).DDLExecutor().UpdateTableReplicaInfo(tk.Session(), tbl.Meta().ID, false)
	require.NoError(t, err)
	tbl = external.GetTableByName(t, tk, "test", "t_flash")
	require.False(t, tbl.Meta().TiFlashReplica.Available)

	// Mock for partition 0 replica was available.
	partition := tbl.Meta().Partition
	require.Len(t, partition.Definitions, 3)
	err = domain.GetDomain(tk.Session()).DDLExecutor().UpdateTableReplicaInfo(tk.Session(), partition.Definitions[0].ID, true)
	require.NoError(t, err)
	tbl = external.GetTableByName(t, tk, "test", "t_flash")
	require.False(t, tbl.Meta().TiFlashReplica.Available)
	require.Equal(t, []int64{partition.Definitions[0].ID}, tbl.Meta().TiFlashReplica.AvailablePartitionIDs)

	// Mock for partition 0 replica become unavailable.
	err = domain.GetDomain(tk.Session()).DDLExecutor().UpdateTableReplicaInfo(tk.Session(), partition.Definitions[0].ID, false)
	require.NoError(t, err)
	tbl = external.GetTableByName(t, tk, "test", "t_flash")
	require.False(t, tbl.Meta().TiFlashReplica.Available)
	require.Len(t, tbl.Meta().TiFlashReplica.AvailablePartitionIDs, 0)

	// Mock for partition 0, 1,2 replica was available.
	err = domain.GetDomain(tk.Session()).DDLExecutor().UpdateTableReplicaInfo(tk.Session(), partition.Definitions[0].ID, true)
	require.NoError(t, err)
	err = domain.GetDomain(tk.Session()).DDLExecutor().UpdateTableReplicaInfo(tk.Session(), partition.Definitions[1].ID, true)
	require.NoError(t, err)
	err = domain.GetDomain(tk.Session()).DDLExecutor().UpdateTableReplicaInfo(tk.Session(), partition.Definitions[2].ID, true)
	require.NoError(t, err)
	tbl = external.GetTableByName(t, tk, "test", "t_flash")
	require.True(t, tbl.Meta().TiFlashReplica.Available)
	require.Equal(t, []int64{partition.Definitions[0].ID, partition.Definitions[1].ID, partition.Definitions[2].ID}, tbl.Meta().TiFlashReplica.AvailablePartitionIDs)

	// Mock for partition 1 replica was unavailable.
	err = domain.GetDomain(tk.Session()).DDLExecutor().UpdateTableReplicaInfo(tk.Session(), partition.Definitions[1].ID, false)
	require.NoError(t, err)
	tbl = external.GetTableByName(t, tk, "test", "t_flash")
	require.Equal(t, false, tbl.Meta().TiFlashReplica.Available)
	require.Equal(t, []int64{partition.Definitions[0].ID, partition.Definitions[2].ID}, tbl.Meta().TiFlashReplica.AvailablePartitionIDs)

	// Test for update table replica with unknown table ID.
	err = domain.GetDomain(tk.Session()).DDLExecutor().UpdateTableReplicaInfo(tk.Session(), math.MaxInt64, false)
	require.EqualError(t, err, "[schema:1146]Table which ID = 9223372036854775807 does not exist.")

	// Test for FindTableByPartitionID.
	is := domain.GetDomain(tk.Session()).InfoSchema()
	tbl, dbInfo, _ := is.FindTableByPartitionID(partition.Definitions[0].ID)
	require.NotNil(t, tbl)
	require.NotNil(t, dbInfo)
	require.Equal(t, "t_flash", tbl.Meta().Name.L)
	tbl, dbInfo, _ = is.FindTableByPartitionID(tbl.Meta().ID)
	require.Nil(t, tbl)
	require.Nil(t, dbInfo)
	err = failpoint.Disable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount")
	require.NoError(t, err)

	// Test for set replica count more than the tiflash store count.
	tk.MustExec("drop table if exists t_flash;")
	tk.MustExec("create table t_flash(a int, b int)")
	tk.MustGetErrMsg("alter table t_flash set tiflash replica 2 location labels 'a','b';", "the tiflash replica count: 2 should be less than the total tiflash server count: 0")
}

func TestSetTiFlashReplicaZeroWarnsVectorIndexUnavailable(t *testing.T) {
	store, _ := testkit.CreateMockStoreAndDomainWithSchemaLease(
		t,
		tiflashReplicaLease,
		mockstore.WithMockTiFlash(2),
	)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_vector (id int, v vector(3), vector index idx((vec_cosine_distance(v))) using hnsw)")
	tk.MustExec("alter table t_vector set tiflash replica 0")

	warnings := tk.Session().GetSessionVars().StmtCtx.GetWarnings()
	require.Len(t, warnings, 1)
	require.Equal(t, contextutil.WarnLevelWarning, warnings[0].Level)
	require.Contains(t, warnings[0].Err.Error(), "test.t_vector")
	require.Contains(t, warnings[0].Err.Error(), "vector index")

	tk.MustExec("create database db_vector")
	tk.MustExec("create table db_vector.t_vector (id int, v vector(3), vector index idx((vec_cosine_distance(v))) using hnsw)")
	tk.MustExec("create table db_vector.t_plain (id int)")
	tk.MustExec("alter table db_vector.t_plain set tiflash replica 1")
	tk.MustExec("alter database db_vector set tiflash replica 0")

	warnings = tk.Session().GetSessionVars().StmtCtx.GetWarnings()
	require.Len(t, warnings, 1)
	require.Equal(t, contextutil.WarnLevelWarning, warnings[0].Level)
	require.Contains(t, warnings[0].Err.Error(), "db_vector.t_vector")
	require.Contains(t, warnings[0].Err.Error(), "vector index")
}

// setUpRPCService setup grpc server to handle cop request for test.
func setUpRPCService(t *testing.T, addr string, dom *domain.Domain, sm sessmgr.Manager) (*grpc.Server, string) {
	lis, err := net.Listen("tcp", addr)
	require.NoError(t, err)
	srv := server.NewRPCServer(config.GetGlobalConfig(), dom, sm)
	port := lis.Addr().(*net.TCPAddr).Port
	addr = fmt.Sprintf("127.0.0.1:%d", port)
	go func() {
		err = srv.Serve(lis)
		require.NoError(t, err)
	}()
	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Status.StatusPort = uint(port)
		conf.AdvertiseAddress = "127.0.0.1"
	})
	return srv, addr
}

func updateTableMeta(t *testing.T, store kv.Storage, dbID int64, tableInfo *model.TableInfo) {
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	err := kv.RunInNewTxn(ctx, store, true, func(ctx context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		return m.UpdateTable(dbID, tableInfo)
	})
	require.NoError(t, err)
}

func setUpMockTiFlash(t *testing.T) *infosync.MockTiFlash {
	tiflash := infosync.NewMockTiFlash()
	infosync.SetMockTiFlash(tiflash)
	t.Cleanup(func() {
		tiflash.Lock()
		tiflash.StatusServer.Close()
		tiflash.Unlock()
	})
	return tiflash
}

func TestInfoSchemaForTiFlashReplica(t *testing.T) {
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount", `return(true)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount"))
	}()

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tiflash := setUpMockTiFlash(t)
	tiflash.NotAvailable = true
	rpcserver, _ := setUpRPCService(t, "127.0.0.1:0", domain.GetDomain(tk.Session()), nil)
	defer rpcserver.Stop()
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a int, b int, index idx(a))")
	tk.MustExec("alter table t set tiflash replica 2 location labels 'a','b';")
	tk.MustQuery("select TABLE_SCHEMA,TABLE_NAME,REPLICA_COUNT,LOCATION_LABELS,AVAILABLE,PROGRESS from information_schema.tiflash_replica").Check(testkit.Rows("test t 2 a,b 0 0"))
	dom := domain.GetDomain(tk.Session())
	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tbl.Meta().TiFlashReplica.Available = true
	updateTableMeta(t, store, tbl.Meta().DBID, tbl.Meta())
	dom.Reload()
	tk.MustQuery("select TABLE_SCHEMA,TABLE_NAME,REPLICA_COUNT,LOCATION_LABELS,AVAILABLE,PROGRESS from information_schema.tiflash_replica").Check(testkit.Rows("test t 2 a,b 1 0"))
}

func TestSetTiFlashReplicaForTemporaryTable(t *testing.T) {
	// test for tiflash replica
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount", `return(true)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount"))
	}()

	store := testkit.CreateMockStoreWithSchemaLease(t, tiflashReplicaLease)
	tk := testkit.NewTestKit(t, store)
	setUpMockTiFlash(t)
	rpcserver, _ := setUpRPCService(t, "127.0.0.1:0", domain.GetDomain(tk.Session()), nil)
	defer rpcserver.Stop()
	tk.MustExec("use test")
	// previously, projection won't generate cop plan, because memTable can't be pushed to cop.
	// so projection is always attached as root operator.
	// tk.MustExec("set @@tidb_opt_projection_push_down = off")
	tk.MustExec("create global temporary table temp(id int) on commit delete rows")
	tk.MustExec("create temporary table temp2(id int)")
	tk.MustGetErrCode("alter table temp set tiflash replica 1", errno.ErrOptOnTemporaryTable)
	tk.MustGetErrCode("alter table temp2 set tiflash replica 1", errno.ErrUnsupportedDDLOperation)
	tk.MustExec("drop table temp, temp2")

	tk.MustExec("drop table if exists normal")
	tk.MustExec("create table normal(id int)")
	tk.MustExec("alter table normal set tiflash replica 1")
	tk.MustQuery("select REPLICA_COUNT from information_schema.tiflash_replica where table_schema='test' and table_name='normal'").Check(testkit.Rows("1"))
	tk.MustExec("create global temporary table temp like normal on commit delete rows")
	tk.MustQuery("select REPLICA_COUNT from information_schema.tiflash_replica where table_schema='test' and table_name='temp'").Check(testkit.Rows())
	tk.MustExec("drop table temp")
	tk.MustExec("create temporary table temp like normal")
	tk.MustQuery("select REPLICA_COUNT from information_schema.tiflash_replica where table_schema='test' and table_name='temp'").Check(testkit.Rows())
}

func TestSetTiFlashReplicaForAddGBKColumn(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, tiflashReplicaLease, mockstore.WithMockTiFlash(1))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// GBK
	tk.MustExec("create table t (id int);")
	tk.MustExec("alter table t set tiflash replica 1;")
	tbl := external.GetTableByName(t, tk, "test", "t")
	require.NotNil(t, tbl.Meta().TiFlashReplica)
	require.Equal(t, uint64(1), tbl.Meta().TiFlashReplica.Count)
	tk.MustContainErrMsg("alter table t add column c1 varchar(10) character set gbk;", "[ddl:8200]unsupported add column 'c1' when altering 't' with TiFlash replicas and gbk encoding")
	tk.MustGetErrCode("alter table t add column c1 varchar(10) character set gbk, add column c2 varchar(10) character set gbk;", errno.ErrUnsupportedDDLOperation)

	tk.MustExec("create table tgbk (id int) charset = gbk;")
	tk.MustExec("alter table tgbk set tiflash replica 1;")
	tbl = external.GetTableByName(t, tk, "test", "tgbk")
	require.NotNil(t, tbl.Meta().TiFlashReplica)
	require.Equal(t, uint64(1), tbl.Meta().TiFlashReplica.Count)
	tk.MustGetErrCode("alter table tgbk add column c1 varchar(10);", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("alter table tgbk add column c1 varchar(10), add column c2 varchar(10);", errno.ErrUnsupportedDDLOperation)
	tk.MustExec("alter table tgbk add column c1 varchar(10) character set utf8;")

	// GB18030
	tk.MustExec("create table t1 (id int);")
	tk.MustExec("alter table t1 set tiflash replica 1;")
	tbl = external.GetTableByName(t, tk, "test", "t1")
	require.NotNil(t, tbl.Meta().TiFlashReplica)
	require.Equal(t, uint64(1), tbl.Meta().TiFlashReplica.Count)
	tk.MustContainErrMsg("alter table t1 add column c1 varchar(10) character set GB18030;", "[ddl:8200]unsupported add column 'c1' when altering 't1' with TiFlash replicas and gb18030 encoding")
	tk.MustGetErrCode("alter table t1 add column c1 varchar(10) character set GB18030, add column c2 varchar(10) character set GB18030;", errno.ErrUnsupportedDDLOperation)

	tk.MustExec("create table tgb18030 (id int) charset = GB18030;")
	tk.MustExec("alter table tgb18030 set tiflash replica 1;")
	tbl = external.GetTableByName(t, tk, "test", "tgb18030")
	require.NotNil(t, tbl.Meta().TiFlashReplica)
	require.Equal(t, uint64(1), tbl.Meta().TiFlashReplica.Count)
	tk.MustGetErrCode("alter table tgb18030 add column c1 varchar(10);", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("alter table tgb18030 add column c1 varchar(10), add column c2 varchar(10);", errno.ErrUnsupportedDDLOperation)
	tk.MustExec("alter table tgb18030 add column c1 varchar(10) character set utf8;")
}

func TestSetTiFlashReplicaForGeometryColumn(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomainWithSchemaLease(t, tiflashReplicaLease, mockstore.WithMockTiFlash(1))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// TiFlash does not support geometry, so a geometry column can't be added to a table
	// with a TiFlash replica, and a table with one can't get a replica.
	tk.MustExec("create table t (id int);")
	tk.MustExec("alter table t set tiflash replica 1;")
	tbl := external.GetTableByName(t, tk, "test", "t")
	require.NotNil(t, tbl.Meta().TiFlashReplica)
	require.Equal(t, uint64(1), tbl.Meta().TiFlashReplica.Count)
	tk.MustGetErrMsg("alter table t add column g point;", "[ddl:8200]unsupported add column 'g' when altering 't' with TiFlash replicas and geometry type")
	tk.MustGetErrCode("alter table t add column c int, add column g geometry srid 0;", errno.ErrUnsupportedDDLOperation)
	tk.MustExec("alter table t add column c int;")

	tk.MustExec("create table tgeo (id int, g geometry);")
	tk.MustGetErrMsg("alter table tgeo set tiflash replica 1;", "[ddl:8200]Unsupported `set TiFlash replica` settings for table contains geometry column 'g'")
	tk.MustGetErrMsg("alter table tgeo set tiflash replica 0;", "[ddl:8200]Unsupported `set TiFlash replica` settings for table contains geometry column 'g'")
	tbl = external.GetTableByName(t, tk, "test", "tgeo")
	require.Nil(t, tbl.Meta().TiFlashReplica)

	// The job checks again, for a statement that checked the table before the column was added.
	db, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	tk.Session().SetValue(sessionctx.QueryString, "skip")
	for _, count := range []uint64{1, 0} {
		job := &model.Job{
			Version:    model.GetJobVerInUse(),
			SchemaID:   db.ID,
			TableID:    tbl.Meta().ID,
			SchemaName: "test",
			TableName:  "tgeo",
			Type:       model.ActionSetTiFlashReplica,
			BinlogInfo: &model.HistoryInfo{},
		}
		args := &model.SetTiFlashReplicaArgs{TiflashReplica: ast.TiFlashReplicaSpec{Count: count}}
		err := dom.DDLExecutor().(ddl.ExecutorForTest).DoDDLJobWrapper(tk.Session(), ddl.NewJobWrapperWithArgs(job, args, true))
		if count > 0 {
			require.True(t, dbterror.ErrUnsupportedTiFlashOperationForGeometryTable.Equal(err), "%v", err)
		} else {
			require.NoError(t, err)
		}
		tbl = external.GetTableByName(t, tk, "test", "tgeo")
		require.Nil(t, tbl.Meta().TiFlashReplica)
	}
}

func TestSetTableFlashReplicaForSystemTable(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomainWithSchemaLease(t, tiflashReplicaLease)

	tk := testkit.NewTestKit(t, store)
	sysTables := make([]string, 0, 24)
	memOrSysDB := []string{"MySQL", "INFORMATION_SCHEMA", "PERFORMANCE_SCHEMA", "METRICS_SCHEMA", "SYS"}
	for _, db := range memOrSysDB {
		tk.MustExec("use " + db)
		tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil)
		rows := tk.MustQuery("show tables").Rows()
		for i := range rows {
			sysTables = append(sysTables, rows[i][0].(string))
		}
		for _, one := range sysTables {
			_, err := tk.Exec(fmt.Sprintf("alter table `%s` set tiflash replica 1", one))
			if db == "MySQL" || db == "SYS" {
				tbl, err1 := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr(db), ast.NewCIStr(one))
				require.NoError(t, err1)
				if tbl.Meta().View != nil {
					require.ErrorIs(t, err, dbterror.ErrWrongObject)
				} else {
					require.Equal(t, "[ddl:8200]Unsupported `set TiFlash replica` settings for system table and memory table", err.Error())
				}
			} else {
				require.Equal(t, fmt.Sprintf("[planner:1142]ALTER command denied to user 'root'@'%%' for table '%s'", strings.ToLower(one)), err.Error())
			}
		}
		sysTables = sysTables[:0]
	}
}

func TestSkipSchemaChecker(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("MDL is always enabled and read only in nextgen")
	}
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount", `return(true)`))
	defer func() {
		err := failpoint.Disable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount")
		require.NoError(t, err)
	}()

	store := testkit.CreateMockStoreWithSchemaLease(t, tiflashReplicaLease)
	tk := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("set global tidb_enable_metadata_lock=0")
	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1 (a int)")
	tk2.MustExec("use test")

	// Test skip schema checker for ActionSetTiFlashReplica.
	tk.MustExec("begin")
	tk.MustExec("insert into t1 set a=1;")
	tk2.MustExec("alter table t1 set tiflash replica 2 location labels 'a','b';")
	tk.MustExec("commit")

	// Test skip schema checker for ActionUpdateTiFlashReplicaStatus.
	tk.MustExec("begin")
	tk.MustExec("insert into t1 set a=1;")
	tb := external.GetTableByName(t, tk, "test", "t1")
	err := domain.GetDomain(tk.Session()).DDLExecutor().UpdateTableReplicaInfo(tk.Session(), tb.Meta().ID, true)
	require.NoError(t, err)
	err = tk.ExecToErr("commit")
	if err != nil {
		// If infoschema is changed betewen v1 and v2, it may trigger full reload.
		// The delta(schema diffs) in schema validator maybe `Reset()` and lost.
		// As a result, the schema validator cannot determine if a txn is valid.
		// Since this is only happened when metadata lock is disabled, we can ignore this error.
		require.True(t, terror.ErrorEqual(domain.ErrInfoSchemaChanged, err))
	}

	// Test can't skip schema checker.
	tk.MustExec("begin")
	tk.MustExec("insert into t1 set a=1;")
	tk2.MustExec("alter table t1 add column b int;")
	err = tk.ExecToErr("commit")
	require.True(t, terror.ErrorEqual(domain.ErrInfoSchemaChanged, err))
}

// TestCreateTableWithLike2 tests create table with like when refer table have non-public column/index.
func TestCreateTableWithLike2(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, tiflashReplicaLease)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1 (a int, b int, c int, index idx1(c));")

	tbl1 := external.GetTableByName(t, tk, "test", "t1")
	doneCh := make(chan error, 2)
	var onceChecker sync.Map
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type != model.ActionAddColumn && job.Type != model.ActionDropColumn &&
			job.Type != model.ActionAddIndex && job.Type != model.ActionDropIndex {
			return
		}
		if job.TableID != tbl1.Meta().ID {
			return
		}

		if job.SchemaState == model.StateDeleteOnly {
			if _, ok := onceChecker.Load(job.ID); ok {
				return
			}

			onceChecker.Store(job.ID, true)
			go backgroundExec(store, "test", "create table t2 like t1", doneCh)
		}
	})

	// create table when refer table add column
	tk.MustExec("alter table t1 add column d int")
	checkTbl2 := func() {
		err := <-doneCh
		require.NoError(t, err)
		tk.MustExec("alter table t2 add column e int")
		t2Info := external.GetTableByName(t, tk, "test", "t2")
		require.Equal(t, len(t2Info.Cols()), len(t2Info.Meta().Columns))
	}
	checkTbl2()

	// create table when refer table drop column
	tk.MustExec("drop table t2;")
	tk.MustExec("alter table t1 drop column b;")
	checkTbl2()

	// create table when refer table add index
	tk.MustExec("drop table t2;")
	tk.MustExec("alter table t1 add index idx2(a);")
	checkTbl2 = func() {
		err := <-doneCh
		require.NoError(t, err)
		tk.MustExec("alter table t2 add column e int")
		tbl2 := external.GetTableByName(t, tk, "test", "t2")
		require.Equal(t, len(tbl2.Cols()), len(tbl2.Meta().Columns))

		for i := range tbl2.Meta().Indices {
			require.Equal(t, model.StatePublic, tbl2.Meta().Indices[i].State)
		}
	}
	checkTbl2()

	// create table when refer table drop index.
	tk.MustExec("drop table t2;")
	tk.MustExec("alter table t1 drop index idx2;")
	checkTbl2()

	// Test for table has tiflash  replica.
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount", `return(true)`))
	defer func() {
		err := failpoint.Disable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount")
		require.NoError(t, err)
	}()

	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")
	tk.MustExec("drop table if exists t1,t2;")
	tk.MustExec("create table t1 (a int) partition by hash(a) partitions 2;")
	tk.MustExec("alter table t1 set tiflash replica 3 location labels 'a','b';")
	t1 := external.GetTableByName(t, tk, "test", "t1")
	// Mock for all partitions replica was available.
	partition := t1.Meta().Partition
	require.Equal(t, 2, len(partition.Definitions))
	err := domain.GetDomain(tk.Session()).DDLExecutor().UpdateTableReplicaInfo(tk.Session(), partition.Definitions[0].ID, true)
	require.NoError(t, err)
	err = domain.GetDomain(tk.Session()).DDLExecutor().UpdateTableReplicaInfo(tk.Session(), partition.Definitions[1].ID, true)
	require.NoError(t, err)
	t1 = external.GetTableByName(t, tk, "test", "t1")
	require.NotNil(t, t1.Meta().TiFlashReplica)
	require.True(t, t1.Meta().TiFlashReplica.Available)
	require.Equal(t, []int64{partition.Definitions[0].ID, partition.Definitions[1].ID}, t1.Meta().TiFlashReplica.AvailablePartitionIDs)

	tk.MustExec("create table t2 like t1")
	t2 := external.GetTableByName(t, tk, "test", "t2")
	require.Equal(t, t1.Meta().TiFlashReplica.Count, t2.Meta().TiFlashReplica.Count)
	require.Equal(t, t1.Meta().TiFlashReplica.LocationLabels, t2.Meta().TiFlashReplica.LocationLabels)
	require.False(t, t2.Meta().TiFlashReplica.Available)
	require.Len(t, t2.Meta().TiFlashReplica.AvailablePartitionIDs, 0)
	// Test for not affecting the original table.
	t1 = external.GetTableByName(t, tk, "test", "t1")
	require.NotNil(t, t1.Meta().TiFlashReplica)
	require.True(t, t1.Meta().TiFlashReplica.Available)
	require.Equal(t, []int64{partition.Definitions[0].ID, partition.Definitions[1].ID}, t1.Meta().TiFlashReplica.AvailablePartitionIDs)
}

func TestTruncateTable2(t *testing.T) {
	t.Logf("IsEmulatorGCEnable = %v", util.IsEmulatorGCEnable())
	util.EmulatorGCEnable()
	store := testkit.CreateMockStoreWithSchemaLease(t, tiflashReplicaLease)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table truncate_table (c1 int, c2 int)")
	tk.MustExec("insert truncate_table values (1, 1), (2, 2)")
	is := domain.GetDomain(tk.Session()).InfoSchema()
	oldTblInfo, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("truncate_table"))
	require.NoError(t, err)
	oldTblID := oldTblInfo.Meta().ID

	tk.MustExec("truncate table truncate_table")

	tk.MustExec("insert truncate_table values (3, 3), (4, 4)")
	tk.MustQuery("select * from truncate_table").Check(testkit.Rows("3 3", "4 4"))

	is = domain.GetDomain(tk.Session()).InfoSchema()
	newTblInfo, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("truncate_table"))
	require.NoError(t, err)
	require.Greater(t, newTblInfo.Meta().ID, oldTblID)

	// Verify that the old table data has been deleted by background worker.
	tablePrefix := tablecodec.EncodeTablePrefix(oldTblID)
	hasOldTableData := true
	require.Eventually(t, func() bool {
		ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
		err = kv.RunInNewTxn(ctx, store, false, func(ctx context.Context, txn kv.Transaction) error {
			it, err1 := txn.Iter(tablePrefix, nil)
			if err1 != nil {
				return err1
			}
			if !it.Valid() {
				hasOldTableData = false
			} else {
				hasOldTableData = it.Key().HasPrefix(tablePrefix)
			}
			it.Close()
			return nil
		})
		require.NoError(t, err)
		return !hasOldTableData
	}, 30*time.Second, 100*time.Millisecond)

	// Test for truncate table should clear the tiflash available status.
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount", `return(true)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount"))
	}()

	tk.MustExec("drop table if exists t1;")
	tk.MustExec("create table t1 (a int);")
	tk.MustExec("alter table t1 set tiflash replica 3 location labels 'a','b';")
	t1 := external.GetTableByName(t, tk, "test", "t1")
	// Mock for table tiflash replica was available.
	err = domain.GetDomain(tk.Session()).DDLExecutor().UpdateTableReplicaInfo(tk.Session(), t1.Meta().ID, true)
	require.NoError(t, err)
	t1 = external.GetTableByName(t, tk, "test", "t1")
	require.NotNil(t, t1.Meta().TiFlashReplica)
	require.True(t, t1.Meta().TiFlashReplica.Available)

	tk.MustExec("truncate table t1")
	t2 := external.GetTableByName(t, tk, "test", "t1")
	require.Equal(t, t1.Meta().TiFlashReplica.Count, t2.Meta().TiFlashReplica.Count)
	require.Equal(t, t1.Meta().TiFlashReplica.LocationLabels, t2.Meta().TiFlashReplica.LocationLabels)
	require.False(t, t2.Meta().TiFlashReplica.Available)
	require.Len(t, t2.Meta().TiFlashReplica.AvailablePartitionIDs, 0)

	// Test for truncate partition should clear the tiflash available status.
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("create table t1 (a int) partition by hash(a) partitions 2;")
	tk.MustExec("alter table t1 set tiflash replica 3 location labels 'a','b';")
	t1 = external.GetTableByName(t, tk, "test", "t1")
	// Mock for all partitions replica was available.
	partition := t1.Meta().Partition
	require.Equal(t, 2, len(partition.Definitions))
	err = domain.GetDomain(tk.Session()).DDLExecutor().UpdateTableReplicaInfo(tk.Session(), partition.Definitions[0].ID, true)
	require.NoError(t, err)
	err = domain.GetDomain(tk.Session()).DDLExecutor().UpdateTableReplicaInfo(tk.Session(), partition.Definitions[1].ID, true)
	require.NoError(t, err)
	t1 = external.GetTableByName(t, tk, "test", "t1")
	require.NotNil(t, t1.Meta().TiFlashReplica)
	require.True(t, t1.Meta().TiFlashReplica.Available)
	require.Equal(t, []int64{partition.Definitions[0].ID, partition.Definitions[1].ID}, t1.Meta().TiFlashReplica.AvailablePartitionIDs)

	tk.MustExec("alter table t1 truncate partition p0")
	t2 = external.GetTableByName(t, tk, "test", "t1")
	require.Equal(t, t1.Meta().TiFlashReplica.Count, t2.Meta().TiFlashReplica.Count)
	require.Equal(t, t1.Meta().TiFlashReplica.LocationLabels, t2.Meta().TiFlashReplica.LocationLabels)
	require.False(t, t2.Meta().TiFlashReplica.Available)
	require.Equal(t, []int64{partition.Definitions[1].ID}, t2.Meta().TiFlashReplica.AvailablePartitionIDs)
	// Test for truncate twice.
	tk.MustExec("alter table t1 truncate partition p0")
	t2 = external.GetTableByName(t, tk, "test", "t1")
	require.Equal(t, t1.Meta().TiFlashReplica.Count, t2.Meta().TiFlashReplica.Count)
	require.Equal(t, t1.Meta().TiFlashReplica.LocationLabels, t2.Meta().TiFlashReplica.LocationLabels)
	require.False(t, t2.Meta().TiFlashReplica.Available)
	require.Equal(t, []int64{partition.Definitions[1].ID}, t2.Meta().TiFlashReplica.AvailablePartitionIDs)
}

func TestColumnarStorageEnabledGate(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)

	store := testkit.CreateMockStoreWithSchemaLease(t, tiflashReplicaLease)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_col(a int)")
	tk.MustExec("create database db_col")
	tk.MustExec("create table db_col.t1(a int)")
	tk.MustExec("create table db_col.t2(a int)")

	config.UpdateGlobal(func(conf *config.Config) {
		conf.CSE.ColumnarStoreType = "columnar"
	})

	// Default ON: SET TIFLASH REPLICA succeeds without an explicit SET GLOBAL.
	tk.MustExec("alter table t_col set tiflash replica 1")
	tbl := external.GetTableByName(t, tk, "test", "t_col")
	require.NotNil(t, tbl.Meta().TiFlashReplica)
	require.Equal(t, uint64(1), tbl.Meta().TiFlashReplica.Count)

	// OFF + count>0: rejected, metadata unchanged, no job persisted.
	tk.MustExec("set global tidb_columnar_storage_enabled = 'OFF'")
	tk.MustGetErrCode("alter table t_col set tiflash replica 2", errno.ErrUnsupportedDDLOperation)
	tk.MustContainErrMsg("alter table t_col set tiflash replica 2", "Columnar Storage is not enabled")
	tbl = external.GetTableByName(t, tk, "test", "t_col")
	require.Equal(t, uint64(1), tbl.Meta().TiFlashReplica.Count)

	tk.MustGetErrCode("alter database db_col set tiflash replica 1", errno.ErrUnsupportedDDLOperation)
	tk.MustContainErrMsg("alter database db_col set tiflash replica 1", "Columnar Storage is not enabled")
	require.Nil(t, external.GetTableByName(t, tk, "db_col", "t1").Meta().TiFlashReplica)
	require.Nil(t, external.GetTableByName(t, tk, "db_col", "t2").Meta().TiFlashReplica)

	// OFF + ALTER DATABASE is a no-op when every table already has the target replica count.
	tk.MustExec("set global tidb_columnar_storage_enabled = 'ON'")
	tk.MustExec("alter table db_col.t1 set tiflash replica 1")
	tk.MustExec("alter table db_col.t2 set tiflash replica 1")
	tk.MustExec("set global tidb_columnar_storage_enabled = 'OFF'")
	tk.MustExec("alter database db_col set tiflash replica 1")
	require.Equal(t, uint64(1), external.GetTableByName(t, tk, "db_col", "t1").Meta().TiFlashReplica.Count)
	require.Equal(t, uint64(1), external.GetTableByName(t, tk, "db_col", "t2").Meta().TiFlashReplica.Count)
	tk.MustGetErrCode("alter database db_col set tiflash replica 2", errno.ErrUnsupportedDDLOperation)

	// OFF + count=0: cleanup is always allowed.
	tk.MustExec("alter table t_col set tiflash replica 0")
	tbl = external.GetTableByName(t, tk, "test", "t_col")
	require.Nil(t, tbl.Meta().TiFlashReplica)

	// ON + count>0: succeeds.
	tk.MustExec("set global tidb_columnar_storage_enabled = 'ON'")
	tk.MustExec("alter table t_col set tiflash replica 1")
	tbl = external.GetTableByName(t, tk, "test", "t_col")
	require.NotNil(t, tbl.Meta().TiFlashReplica)
	require.Equal(t, uint64(1), tbl.Meta().TiFlashReplica.Count)
	tk.MustExec("alter table t_col set tiflash replica 0")

	// both + OFF + count>0: rejected (replica availability depends on the columnar path).
	config.UpdateGlobal(func(conf *config.Config) {
		conf.CSE.ColumnarStoreType = "both"
	})
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount", `return(true)`))
	t.Cleanup(func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount"))
	})
	tk.MustExec("set global tidb_columnar_storage_enabled = 'OFF'")
	tk.MustGetErrCode("alter table t_col set tiflash replica 1", errno.ErrUnsupportedDDLOperation)

	// classic tiflash + OFF: gate is skipped, existing store-count check still applies.
	config.UpdateGlobal(func(conf *config.Config) {
		conf.CSE.ColumnarStoreType = "tiflash"
	})
	tk.MustExec("alter table t_col set tiflash replica 1")
	tbl = external.GetTableByName(t, tk, "test", "t_col")
	require.NotNil(t, tbl.Meta().TiFlashReplica)
	require.Equal(t, uint64(1), tbl.Meta().TiFlashReplica.Count)
}

func TestColumnarStorageEnabledGateFailClosed(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.CSE.ColumnarStoreType = "columnar"
	})

	store := testkit.CreateMockStoreWithSchemaLease(t, tiflashReplicaLease)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_fail(a int)")

	checkFailFP := "github.com/pingcap/tidb/pkg/ddl/mockColumnarStorageEnabledCheckFail"
	require.NoError(t, failpoint.Enable(checkFailFP, `return(true)`))
	tk.MustGetErrCode("alter table t_fail set tiflash replica 1", errno.ErrUnsupportedDDLOperation)
	tk.MustContainErrMsg("alter table t_fail set tiflash replica 1", "cannot be verified")
	require.Nil(t, external.GetTableByName(t, tk, "test", "t_fail").Meta().TiFlashReplica)
	require.NoError(t, failpoint.Disable(checkFailFP))

	// Non-normalized cache values are not treated as enabled.
	fpName := "github.com/pingcap/tidb/pkg/ddl/mockColumnarStorageEnabledValue"
	for _, raw := range []string{"0", "off", "garbage", ""} {
		require.NoError(t, failpoint.Enable(fpName, fmt.Sprintf(`return("%s")`, raw)))
		tk.MustGetErrCode("alter table t_fail set tiflash replica 1", errno.ErrUnsupportedDDLOperation)
		tk.MustContainErrMsg("alter table t_fail set tiflash replica 1", "Columnar Storage is not enabled")
		require.NoError(t, failpoint.Disable(fpName))
	}
	require.Nil(t, external.GetTableByName(t, tk, "test", "t_fail").Meta().TiFlashReplica)

	// Rejected error includes the unexpected cached value for diagnosis.
	require.NoError(t, failpoint.Enable(fpName, `return("0")`))
	tk.MustContainErrMsg("alter table t_fail set tiflash replica 1", `(tidb_columnar_storage_enabled="0")`)
	require.NoError(t, failpoint.Disable(fpName))

	// "1" is an explicit opt-in, same as ON.
	require.NoError(t, failpoint.Enable(fpName, `return("1")`))
	tk.MustExec("alter table t_fail set tiflash replica 1")
	require.NotNil(t, external.GetTableByName(t, tk, "test", "t_fail").Meta().TiFlashReplica)
	require.NoError(t, failpoint.Disable(fpName))

	// count=0 is not gated, so fail-closed does not block replica cleanup.
	tk.MustExec("alter table t_fail set tiflash replica 0")
}

func TestColumnarStorageEnabledGateJobSide(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.CSE.ColumnarStoreType = "columnar"
	})

	store := testkit.CreateMockStoreWithSchemaLease(t, tiflashReplicaLease)
	tk := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_job(a int)")

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionSetTiFlashReplica {
			tk2.MustExec("set global tidb_columnar_storage_enabled = 'OFF'")
		}
	})
	tk.MustGetErrCode("alter table t_job set tiflash replica 1", errno.ErrUnsupportedDDLOperation)
	tk.MustContainErrMsg("alter table t_job set tiflash replica 1", "Columnar Storage is not enabled")
	require.Nil(t, external.GetTableByName(t, tk, "test", "t_job").Meta().TiFlashReplica)
}

func TestColumnarStorageEnabledGateSkipBypass(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.CSE.ColumnarStoreType = "columnar"
	})

	store := testkit.CreateMockStoreWithSchemaLease(t, tiflashReplicaLease)
	tk := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_skip_gate(a int)")

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/forceSetTiFlashReplicaSkipColumnarStorageGate", `return(true)`)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionSetTiFlashReplica {
			tk2.MustExec("set global tidb_columnar_storage_enabled = 'OFF'")
		}
	})
	tk.MustExec("alter table t_skip_gate set tiflash replica 1")
	tbl := external.GetTableByName(t, tk, "test", "t_skip_gate")
	require.NotNil(t, tbl.Meta().TiFlashReplica)
	require.Equal(t, uint64(1), tbl.Meta().TiFlashReplica.Count)
}

func TestColumnarStorageEnabledGateCreateTableLike(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)

	store := testkit.CreateMockStoreWithSchemaLease(t, tiflashReplicaLease)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_src(a int)")
	tk.MustExec("create table t_plain(a int)")

	config.UpdateGlobal(func(conf *config.Config) {
		conf.CSE.ColumnarStoreType = "columnar"
	})
	tk.MustExec("alter table t_src set tiflash replica 1")

	tk.MustExec("set global tidb_columnar_storage_enabled = 'OFF'")
	tk.MustGetErrCode("create table t_like like t_src", errno.ErrUnsupportedDDLOperation)
	tk.MustContainErrMsg("create table t_like like t_src", "Columnar Storage is not enabled")
	tk.MustQuery("show tables like 't_like'").Check(testkit.Rows())
	tbl := external.GetTableByName(t, tk, "test", "t_src")
	require.Equal(t, uint64(1), tbl.Meta().TiFlashReplica.Count)

	// LIKE of a table without replica is not gated.
	tk.MustExec("create table t_plain_like like t_plain")
	require.Nil(t, external.GetTableByName(t, tk, "test", "t_plain_like").Meta().TiFlashReplica)

	tk.MustExec("set global tidb_columnar_storage_enabled = 'ON'")
	tk.MustExec("create table t_like like t_src")
	tbl = external.GetTableByName(t, tk, "test", "t_like")
	require.NotNil(t, tbl.Meta().TiFlashReplica)
	require.Equal(t, uint64(1), tbl.Meta().TiFlashReplica.Count)
	require.False(t, tbl.Meta().TiFlashReplica.Available)

	// classic tiflash + OFF: gate is skipped, LIKE still copies replica metadata.
	config.UpdateGlobal(func(conf *config.Config) {
		conf.CSE.ColumnarStoreType = "tiflash"
	})
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount", `return(true)`))
	t.Cleanup(func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount"))
	})
	tk.MustExec("set global tidb_columnar_storage_enabled = 'OFF'")
	tk.MustExec("create table t_like_classic like t_src")
	tbl = external.GetTableByName(t, tk, "test", "t_like_classic")
	require.NotNil(t, tbl.Meta().TiFlashReplica)
	require.Equal(t, uint64(1), tbl.Meta().TiFlashReplica.Count)
}

func TestColumnarStorageEnabledGateCreateTableLikeJobSide(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.CSE.ColumnarStoreType = "columnar"
	})

	store := testkit.CreateMockStoreWithSchemaLease(t, tiflashReplicaLease)
	tk := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_src(a int)")
	tk.MustExec("alter table t_src set tiflash replica 1")

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionCreateTable {
			tk2.MustExec("set global tidb_columnar_storage_enabled = 'OFF'")
		}
	})
	tk.MustGetErrCode("create table t_like_job like t_src", errno.ErrUnsupportedDDLOperation)
	tk.MustContainErrMsg("create table t_like_job like t_src", "Columnar Storage is not enabled")
	tk.MustQuery("show tables like 't_like_job'").Check(testkit.Rows())
}

func TestColumnarStorageEnabledGateColumnarIndex(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.CSE.ColumnarStoreType = "columnar"
	})

	store := testkit.CreateMockStoreWithSchemaLease(t, tiflashReplicaLease)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("set global tidb_columnar_storage_enabled = 'OFF'")
	tk.MustGetErrCode("create table t_idx(a int, b int, columnar index idx(b) using inverted)", errno.ErrUnsupportedDDLOperation)
	tk.MustContainErrMsg("create table t_idx(a int, b int, columnar index idx(b) using inverted)",
		"Unsupported add columnar index: Columnar Storage is not enabled")
	tk.MustQuery("show tables like 't_idx'").Check(testkit.Rows())

	tk.MustExec("set global tidb_columnar_storage_enabled = 'ON'")
	tk.MustExec("create table t_add(a int, b int)")
	tk.MustExec("alter table t_add set tiflash replica 1")
	tk.MustExec("set global tidb_columnar_storage_enabled = 'OFF'")
	tk.MustGetErrCode("alter table t_add add columnar index idx(a) using inverted", errno.ErrUnsupportedDDLOperation)
	tk.MustContainErrMsg("alter table t_add add columnar index idx(a) using inverted",
		"Unsupported add columnar index: Columnar Storage is not enabled")
	require.Empty(t, external.GetTableByName(t, tk, "test", "t_add").Meta().Indices)

	tk.MustExec("set global tidb_columnar_storage_enabled = 'ON'")
	tk.MustExec("create table t_idx(a int, b int, columnar index idx(b) using inverted)")
	tbl := external.GetTableByName(t, tk, "test", "t_idx")
	require.NotNil(t, tbl.Meta().TiFlashReplica)
	require.Equal(t, uint64(1), tbl.Meta().TiFlashReplica.Count)
	require.Equal(t, 1, len(tbl.Meta().Indices))
}

func TestColumnarStorageEnabledGateColumnarIndexJobSide(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.CSE.ColumnarStoreType = "columnar"
	})

	store := testkit.CreateMockStoreWithSchemaLease(t, tiflashReplicaLease)
	tk := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_add_job(a int, b vector(3))")
	tk.MustExec("alter table t_add_job set tiflash replica 1")

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionAddColumnarIndex {
			tk2.MustExec("set global tidb_columnar_storage_enabled = 'OFF'")
		}
	})
	tk.MustGetErrCode("alter table t_add_job add vector index idx((vec_cosine_distance(b))) using hnsw", errno.ErrUnsupportedDDLOperation)
	tk.MustContainErrMsg("alter table t_add_job add vector index idx((vec_cosine_distance(b))) using hnsw",
		"Unsupported add columnar index: Columnar Storage is not enabled")
	require.Empty(t, external.GetTableByName(t, tk, "test", "t_add_job").Meta().Indices)
}

func TestKillCancelsBatchSetDatabaseTiFlashReplica(t *testing.T) {
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount", `return(true)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount"))
	}()

	store := testkit.CreateMockStoreWithSchemaLease(t, tiflashReplicaLease)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database shop")
	tk.MustExec("create table shop.t1 (a int)")
	tk.MustExec("create table shop.t2 (a int)")

	// Hold the scheduler so the first SET TIFLASH REPLICA job stays queued.
	// KILL then cancels that in-flight job and doDDLJob2 returns ErrCancelledDDLJob,
	// which must abort the batch instead of counting it as a per-table failure.
	schedulerBlocked := make(chan struct{})
	resumeScheduler := make(chan struct{})
	var blockSchedulerOnce sync.Once
	var resumeSchedulerOnce sync.Once
	releaseScheduler := func() {
		resumeSchedulerOnce.Do(func() {
			close(resumeScheduler)
		})
	}
	t.Cleanup(releaseScheduler)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeLoadAndDeliverJobs", func() {
		blockSchedulerOnce.Do(func() {
			close(schedulerBlocked)
			<-resumeScheduler
		})
	})
	require.Eventually(t, func() bool {
		select {
		case <-schedulerBlocked:
			return true
		default:
			return false
		}
	}, 5*time.Second, 10*time.Millisecond)

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/waitJobSubmitted", func() {
		tk.Session().GetSessionVars().SQLKiller.SendKillSignal(sqlkiller.QueryInterrupted)
	})

	errCh := make(chan error, 1)
	go func() {
		errCh <- tk.ExecToErr("alter database shop set tiflash replica 1")
	}()

	checkTK := testkit.NewTestKit(t, store)
	require.Eventually(t, func() bool {
		jobs, err := ddl.GetAllDDLJobs(context.Background(), checkTK.Session())
		if err != nil {
			return false
		}
		for _, job := range jobs {
			if job.Type == model.ActionSetTiFlashReplica && job.State == model.JobStateCancelling {
				return true
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond)
	releaseScheduler()

	var execErr error
	require.Eventually(t, func() bool {
		select {
		case execErr = <-errCh:
			return true
		default:
			return false
		}
	}, 10*time.Second, 10*time.Millisecond)
	require.True(t, dbterror.ErrCancelledDDLJob.Equal(execErr), execErr)
	require.Nil(t, external.GetTableByName(t, tk, "shop", "t1").Meta().TiFlashReplica)
	require.Nil(t, external.GetTableByName(t, tk, "shop", "t2").Meta().TiFlashReplica)
}
